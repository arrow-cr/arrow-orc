require "arrow-array"
require "arrow-file"
require "arrow-select"
require "./column_storage"
require "./compression"
require "./decimal_codec"
require "./encryption"
require "./proto"
require "./rle"
require "./schema_mapper"
require "./writer_timezone"

module Arrow
  module ORC
    # :nodoc:
    # Decodes columns of one stripe, for ranges of its row groups.
    #
    # Data ranges are located with the row index. Without one, whole columns are
    # decoded and then cut.
    class StripeDecoder
      # How a stripe's stored timestamps map to Arrow values. Only those of wall clock
      # (timezone-less) columns are relative to the writer timezone.
      private struct TimestampContext
        @location : Time::Location?
        @local_epoch : Int64

        def initialize(@floor_seconds : Bool, @borrow_above : Int32, writer_timezone : String?)
          @location = WriterTimezone.find(writer_timezone || "")
          @local_epoch = (loc = @location) ? Time.local(2015, 1, 1, location: loc).to_unix : TimestampCodec::ORC_EPOCH_SECONDS
        end

        @[AlwaysInline]
        def join(seconds : Int64, nanos : Int32, unit : Arrow::TimeUnit) : Int64
          TimestampCodec.join_timestamp(seconds, nanos, unit, @local_epoch, @floor_seconds, @location, @borrow_above)
        end
      end

      # A range of row groups.
      record GroupRange, first : Int32, last : Int32

      # Where decoding starts: a chunk of the stream, a byte offset in its
      # decompressed form, and the values to skip in the run found there.
      private record Position, chunk : Int64 = 0_i64, offset : Int32 = 0, values : Int32 = 0, bits : Int32 = 0

      # The stored bytes of a stream to decode from. If other row groups follow, `limit`
      # is where the next one starts.
      private record Part, bytes : Bytes, start : Position = Position.new, limit : Position? = nil

      # What a stream's positions consist of.
      private enum StreamLayout
        Bytes = 1
        Runs  = 2
        Bits  = 3
      end

      # Slots of one column to decode, with the validity known so far.
      private record Column,
        id : Int32,
        type : OrcType,
        data_type : Arrow::DataType,
        encoding : ColumnEncoding,
        groups : GroupRange?,
        length : Int32,
        validity : Arrow::ValidityBitmap?,
        non_null : Int32

      private class Dictionary
        getter views : Slice(Arrow::StringView)
        getter buffer : Arrow::AlignedBuffer?

        def initialize(@views : Slice(Arrow::StringView), @buffer : Arrow::AlignedBuffer?)
        end
      end

      # Streams up to this size are kept while their stripe is decoded in parts.
      private MAX_CACHED_STREAM = 32 * 1024 * 1024

      # Encoded bytes that a run may extend past the position of the next row group.
      private MAX_RUN_SIZE = 4400

      # Most values encoded per byte: bits in a run of repeated bytes.
      private MAX_VALUES_PER_BYTE = 520_i64

      # Most bytes that a number takes in a run of its own.
      private MAX_NUMBER_SIZE = 22

      # A batch may take this much memory, or `MAX_EXPANSION` times the size of the data
      # of its stripe if that is more.
      private MAX_BATCH_BYTES = 1_i64 << 30
      private MAX_EXPANSION   = 64

      # Writers in the footer.
      private CPP    = 1_u32
      private PRESTO = 2_u32
      private TRINO  = 4_u32

      # Rows in the stripe.
      getter rows : Int32

      # Number of row groups the stripe is divided into.
      getter row_groups : Int32

      # Footer of the stripe.
      getter footer : StripeFooter

      @compression : CompressionKind
      @block_size : Int32
      @stride : Int32
      @base : Int64
      @data_base : Int64
      @data_length : Int64
      @streams = {} of {Int32, StreamKind} => {Int64, Int64}
      @cached = {} of {Int32, StreamKind} => Bytes
      @shared_chunks = {} of {Int32, StreamKind} => CompressionChunkCodec::SharedChunk
      @ciphers = {} of Int32 => StreamCipher
      @row_indexes = {} of Int32 => RowIndex?
      @dictionaries = {} of Int32 => Dictionary
      @longs = Slice(Int64).empty
      @ints = Slice(Int32).empty

      # `whole` reads the data of all columns at once if it is small enough.
      def initialize(@io : IO, @meta : OrcFileMeta, stripe_idx : Int32, @pool : Arrow::MemoryPool, whole : Bool)
        stripe = @meta.footer.stripes[stripe_idx]
        @compression = @meta.postscript.compression
        @block_size = @meta.block_size
        @rows = stripe.number_of_rows.to_i32
        @stride = Math.min(@meta.footer.row_index_stride, Int32::MAX.to_u32).to_i32
        @row_groups = @stride > 0 ? ((@rows.to_i64 + @stride - 1) // @stride).to_i32 : 1

        @base = stripe.offset.to_i64
        @data_base = @base + stripe.index_length.to_i64
        @data_length = data_length = stripe.data_length.to_i64
        footer_length = stripe.footer_length.to_i32
        footer_bytes = if whole && data_length + footer_length <= 2 * MAX_CACHED_STREAM
                         bytes = read(@data_base, data_length + footer_length)
                         @data = bytes[0, data_length.to_i32]
                         bytes + data_length.to_i32
                       else
                         read(@data_base + data_length, footer_length.to_i64)
                       end
        @footer = StripeFooter.decode(CompressionChunkCodec.decompress_metadata(footer_bytes, @compression, @block_size))
        locate_streams(stripe_idx)
        @scratch = CompressionScratch.acquire
      end

      # Finds the streams of all columns, those of encrypted ones that there is a key for in
      # the encrypted form.
      private def locate_streams(stripe_idx : Int32) : Nil
        encryption = @meta.encryption
        offset = @base
        @footer.streams.each do |stream|
          length = stream.length.to_i64
          if encryption && (stream.kind.encrypted_index? || stream.kind.encrypted_data?)
            locate_encrypted_streams(encryption, offset, length, stream.kind.encrypted_index?)
          elsif encryption.nil? || encryption.variant(stream.column.to_i32).nil?
            @streams[{stream.column.to_i32, stream.kind}] = {offset, length}
          end
          offset += length
        end
        return unless encryption
        encryption.variants.each do |variant|
          unless columns = @footer.encryption[variant.index]?.try(&.columns)
            raise FormatError.new("ORC stripe #{stripe_idx} lacks encryption variant #{variant.index}")
          end
          raise FormatError.new("ORC stripe #{stripe_idx} lacks encodings of encrypted columns") if columns.size <= variant.last - variant.root
          @ciphers[variant.index] = encryption.cipher(variant, stripe_idx)
        end
      end

      # The streams of all variants follow each other where the placeholder is.
      private def locate_encrypted_streams(encryption : FileEncryption, offset : Int64, length : Int64, index : Bool) : Nil
        limit = offset + length
        @footer.encryption.each_with_index do |variant, i|
          variant.streams.each do |stream|
            next unless stream.kind.index? == index
            size = stream.length.to_i64
            raise FormatError.new("Encrypted ORC streams exceed their space") if size > limit - offset
            column = stream.column.to_i32
            @streams[{column, stream.kind}] = {offset, size} if encryption.variant(column).try(&.index) == i
            offset += size
          end
        end
      end

      # Decrypts `bytes` from `offset` of a stream, if its column is encrypted.
      private def decrypt(id : Int32, kind : StreamKind, offset : Int64, bytes : Bytes) : Bytes
        return bytes unless variant = @meta.encryption.try(&.variant(id))
        @ciphers[variant.index].decrypt(id, kind.value, offset, bytes)
      end

      @batch_bytes = 0_i64

      # Forgets how much memory the columns decoded so far take.
      def start_batch : Nil
        @batch_bytes = 0_i64
      end

      # Few bytes can hold very many equal values.
      private def expect_bytes(count : Int64) : Nil
        @batch_bytes += count
        return if @batch_bytes <= MAX_BATCH_BYTES || @batch_bytes // MAX_EXPANSION <= @data_length
        raise FormatError.new("ORC stripe of #{@data_length} bytes expands to #{@batch_bytes} bytes in one batch")
      end

      private def slot_size(kind : TypeKind) : Int32
        case kind
        in .boolean?, .byte?                      then 1
        in .short?                                then 2
        in .int?, .date?, .float?, .list?, .map?  then 4
        in .union?                                then 5
        in .long?, .double?                       then 8
        in .timestamp?, .timestamp_instant?       then 8
        in .decimal?, .string?, .char?, .varchar? then 16
        in .binary?, .geometry?, .geography?      then 16
        in .struct?                               then 0
        end
      end

      @data : Bytes? = nil
      @timestamps : TimestampContext? = nil

      # Files without timestamps can be read whatever their timezone is.
      private def timestamps(wall_clock : Bool) : TimestampContext
        floor_seconds = OrcSchemaMapper.legacy_timestamps?(@meta.footer)
        return TimestampContext.new(floor_seconds, 999_999, nil) unless wall_clock
        borrow_above = @meta.footer.writer.in?(PRESTO, TRINO) ? 999 : 999_999
        @timestamps ||= TimestampContext.new(floor_seconds, borrow_above, @footer.writer_timezone)
      end

      def release : Nil
        @dictionaries.each_value(&.buffer.try(&.release))
        @dictionaries.clear
        @cached.clear
        @shared_chunks.each_value(&.release)
        @shared_chunks.clear
        @data = nil
        @scratch.release
      end

      # Number of rows in `groups`.
      def row_count(groups : GroupRange) : Int32
        first_row(groups.last) - first_row(groups.first)
      end

      # Compressed size of the data of the columns below each of `ids`.
      def data_size(ids : Array(Int32)) : Int64
        wanted = Set(Int32).new
        ids.each { |id| each_column(id) { |column| wanted << column } }
        @streams.sum(0_i64) do |(id, kind), (_, length)|
          kind.row_index? || kind.bloom_filter? || kind.bloom_filter_utf8? || !wanted.includes?(id) ? 0_i64 : length
        end
      end

      # Decodes the rows of `ranges` in column `id`.
      def decode(id : Int32, dt : Arrow::DataType, ranges : Array(GroupRange)) : Arrow::ColumnArray
        return decode_column(id, dt, nil, @rows, nil) if ranges.size == 1 && row_count(ranges[0]) == @rows
        unless seekable?(id)
          column = decode_column(id, dt, nil, @rows, nil)
          begin
            return concat(ranges) { |groups| column.slice(first_row(groups.first), row_count(groups)) }
          ensure
            column.release
          end
        end
        concat(ranges) { |groups| decode_column(id, dt, groups, row_count(groups), nil) }
      end

      # Returns the row index of a column, if it has one.
      def row_index(id : Int32) : RowIndex?
        @row_indexes.put_if_absent(id) do
          read_index(id, StreamKind::RowIndex).try { |bytes| RowIndex.decode(bytes) }
        end
      end

      # Returns the bloom filters of a column, if it has usable ones.
      def bloom_filters(id : Int32, dt : Arrow::DataType) : Array(BloomFilter)?
        return nil if faulty_bloom_filters?(dt)
        encoding = stored_encoding(id).try(&.bloom_encoding) || 0_u32
        return nil if encoding > 1
        if bytes = read_index(id, StreamKind::BloomFilterUtf8)
          # Without the encoding, timestamps were hashed in local time.
          return nil if dt.kind.timestamp? && encoding != 1
        else
          case dt.kind
          when .timestamp?, .decimal128?, .binary_view? then return nil
          when .utf8_view?
            # Before HIVE-12055, strings were hashed in the platform's charset.
            return nil if @meta.postscript.writer_version < 3
          end
          bytes = read_index(id, StreamKind::BloomFilter) || return nil
        end
        BloomFilterIndex.decode(bytes).filters
      end

      # ORC-1024: bloom filters of ORC C++ before 1.6.12 and 1.7.1 miss values. Those of
      # bytes and booleans still do in 2.2: it hashes the values after it overwrote them.
      private def faulty_bloom_filters?(dt : Arrow::DataType) : Bool
        return false unless @meta.footer.writer == CPP
        return true if dt.kind.int8? || dt.kind.boolean?
        version = @meta.footer.software_version
        return true unless version && (match = version.match(/\A(\d+)\.(\d+)\.(\d+)/))
        major, minor, patch = match[1].to_i64, match[2].to_i64, match[3].to_i64
        major == 1 && (minor < 6 || (minor == 6 && patch < 12) || (minor == 7 && patch < 1))
      end

      private def read_index(id : Int32, kind : StreamKind) : Bytes?
        return nil unless location = @streams[{id, kind}]?
        CompressionChunkCodec.decompress_metadata(decrypt(id, kind, 0_i64, read(*location)), @compression, @block_size)
      end

      private def read(offset : Int64, length : Int64) : Bytes
        if offset < 0 || length < 0 || offset > @meta.file_size - length
          raise FormatError.new("ORC data range #{offset}+#{length} exceeds the file size #{@meta.file_size}")
        end
        Arrow::File::IOUtils.read_range(@io, offset, length.to_i32)
      end

      private def first_row(group : Int32) : Int32
        @stride > 0 ? Math.min(group.to_i64 * @stride, @rows.to_i64).to_i32 : (group == 0 ? 0 : @rows)
      end

      private def concat(ranges : Array(GroupRange), & : GroupRange -> Arrow::ColumnArray) : Arrow::ColumnArray
        parts = Array(Arrow::ColumnArray).new(ranges.size)
        begin
          ranges.each { |groups| parts << yield groups }
          ColumnStorage.concat(parts, @pool)
        ensure
          parts.each(&.release)
        end
      end

      # Yields `id` and the ids of all columns below it.
      private def each_column(id : Int32, &block : Int32 ->) : Nil
        block.call(id)
        @meta.footer.types[id].subtypes.each { |child| each_column(child.to_i32, &block) }
      end

      private def encoding(id : Int32) : ColumnEncoding
        # ORC Java labels its integer decimals DIRECT, though they use RLEv2.
        return ColumnEncoding.new(ColumnEncodingKind::DirectV2) if @meta.decimal64?(@meta.footer.types[id])
        stored_encoding(id) || ColumnEncoding.new(ColumnEncodingKind::DirectV2)
      end

      private def stored_encoding(id : Int32) : ColumnEncoding?
        if variant = @meta.encryption.try(&.variant(id))
          return @footer.encryption[variant.index].columns[id - variant.root]
        end
        @footer.columns[id]?
      end

      # Whether the row index has the positions of all streams at and below `id`.
      private def seekable?(id : Int32) : Bool
        seekable = true
        each_column(id) do |column|
          next unless seekable
          width = streams_of(@meta.footer.types[column], encoding(column)).sum { |(_, layout)| slots(layout) }
          width += slots(StreamLayout::Bits) if @streams.has_key?({column, StreamKind::Present})
          next if width == 0
          index = row_index(column)
          seekable = !index.nil? && index.entries.size >= @row_groups && index.entries.all? { |entry| entry.positions.size >= width }
        end
        seekable
      end

      private def slots(layout : StreamLayout) : Int32
        @compression.none? ? layout.value : layout.value + 1
      end

      # The streams of a column in the order of its positions, except for PRESENT.
      private def streams_of(type : OrcType, encoding : ColumnEncoding) : Array({StreamKind, StreamLayout})
        case type.kind
        in .boolean?
          [{StreamKind::Data, StreamLayout::Bits}]
        in .byte?, .short?, .int?, .long?, .date?, .union?
          [{StreamKind::Data, StreamLayout::Runs}]
        in .float?, .double?
          [{StreamKind::Data, StreamLayout::Bytes}]
        in .string?, .char?, .varchar?, .binary?, .geometry?, .geography?
          if dictionary?(encoding)
            [{StreamKind::Data, StreamLayout::Runs}]
          else
            [{StreamKind::Data, StreamLayout::Bytes}, {StreamKind::Length, StreamLayout::Runs}]
          end
        in .decimal?
          if @meta.decimal64?(type)
            [{StreamKind::Data, StreamLayout::Runs}]
          else
            [{StreamKind::Data, StreamLayout::Bytes}, {StreamKind::Secondary, StreamLayout::Runs}]
          end
        in .timestamp?, .timestamp_instant?
          [{StreamKind::Data, StreamLayout::Runs}, {StreamKind::Secondary, StreamLayout::Runs}]
        in .list?, .map?
          [{StreamKind::Length, StreamLayout::Runs}]
        in .struct?
          [] of {StreamKind, StreamLayout}
        end
      end

      private def dictionary?(encoding : ColumnEncoding) : Bool
        encoding.kind.dictionary? || encoding.kind.dictionary_v2?
      end

      private def position(id : Int32, group : Int32, kind : StreamKind) : Position
        positions = row_index(id).not_nil!.entries[group].positions
        slot = 0
        layout = StreamLayout::Bits
        unless kind.present?
          slot += slots(layout) if @streams.has_key?({id, StreamKind::Present})
          streams_of(@meta.footer.types[id], encoding(id)).each do |stream, stream_layout|
            layout = stream_layout
            break if stream == kind
            slot += slots(stream_layout)
          end
        end
        chunk = positions[slot].to_i64
        slot += 1
        if @compression.none?
          offset = 0
        else
          offset = positions[slot].to_i32
          slot += 1
        end
        values = layout.bytes? ? 0 : positions[slot].to_i32
        bits = layout.bits? ? positions[slot + 1].to_i32 : 0
        raise FormatError.new("Invalid ORC bit position #{bits}") if bits > 7
        Position.new(chunk, offset, values, bits)
      end

      # Yields the decompressed part of a stream that holds `groups`, and the
      # position in it to start from. The bytes are only valid within the block.
      # `needed` is the number of bytes that the values take at most.
      private def with_stream(id : Int32, kind : StreamKind, groups : GroupRange?, needed : Int64, & : Bytes, Position -> T) : T forall T
        part = locate(id, kind, groups)
        # The first run may hold values of the previous row group, the last one of the next.
        needed += part.start.offset.to_i64 + 2 * MAX_RUN_SIZE
        return yield part.bytes, part.start if @compression.none?
        @scratch.borrow_buffer do |buffer|
          if limit = part.limit
            decompress(buffer, part, limit, shared_chunk(id, kind), needed)
          elsif part.start.chunk > 0
            decompress(buffer, part, Position.new(Int64::MAX), shared_chunk(id, kind), needed)
          else
            CompressionChunkCodec.decompress_stream_into(buffer, part.bytes, @compression, @block_size, @scratch, needed)
          end
          yield buffer.to_slice, part.start
        end
      end

      private def decompress(buffer : RawBuffer, part : Part, limit : Position, shared : CompressionChunkCodec::SharedChunk?, needed : Int64) : Nil
        CompressionChunkCodec.decompress_part_into(buffer, part.bytes, @compression, @block_size, @scratch,
          part.start.chunk, limit.chunk, limit.offset + MAX_RUN_SIZE, shared, needed)
      end

      private def shared_chunk(id : Int32, kind : StreamKind) : CompressionChunkCodec::SharedChunk?
        @shared_chunks[{id, kind}] ||= CompressionChunkCodec::SharedChunk.new if @keep_streams
      end

      # Like `#with_stream`, returning a buffer that the caller releases.
      private def stream_buffer(id : Int32, kind : StreamKind, groups : GroupRange?, needed : Int64) : {Arrow::AlignedBuffer, Int32, Int32}
        unless groups
          buffer, size = CompressionChunkCodec.decompress_stream_to_aligned(locate(id, kind, nil).bytes, @compression, @pool, @block_size, needed)
          return {buffer, size, 0}
        end
        with_stream(id, kind, groups, needed) do |raw, position|
          buffer = Arrow::AlignedBuffer.allocate(raw.size.to_i64, pool: @pool, zero: false)
          buffer.data_ptr.copy_from(raw.to_unsafe, raw.size)
          {buffer, raw.size, position.offset}
        end
      end

      private def locate(id : Int32, kind : StreamKind, groups : GroupRange?) : Part
        key = {id, kind}
        location = @streams[key]?
        return Part.new(Bytes.empty) if location.nil? || location[1] == 0
        base, length = location
        return Part.new(fetch(key, base, length, 0_i64, length)) unless groups

        start = position(id, groups.first, kind)
        raise FormatError.new("ORC stream position #{start.chunk} is out of range") unless 0 <= start.chunk <= length
        stop = length
        limit = nil
        if groups.last < @row_groups
          limit = position(id, groups.last, kind)
          stop = limit.chunk
          unless limit.offset == 0 && limit.values == 0 && limit.bits == 0
            # The last run continues past the position, maybe into further chunks.
            stop += @compression.none? ? MAX_RUN_SIZE : (MAX_RUN_SIZE // @block_size + 2) * (@block_size.to_i64 + 3)
          end
          stop = stop.clamp(start.chunk, length)
        end
        Part.new(fetch(key, base, length, start.chunk, stop - start.chunk), start, limit)
      end

      # Returns `size` compressed bytes from `offset` of a stream.
      private def fetch(key : {Int32, StreamKind}, base : Int64, length : Int64, offset : Int64, size : Int64) : Bytes
        return Bytes.empty if size == 0
        decrypt(key[0], key[1], offset, stored(key, base, length, offset, size))
      end

      private def stored(key : {Int32, StreamKind}, base : Int64, length : Int64, offset : Int64, size : Int64) : Bytes
        if (data = @data) && base >= @data_base && base + length <= @data_base + data.size
          return data[(base - @data_base + offset).to_i32, size.to_i32]
        end
        if cached = @cached[key]?
          return cached[offset.to_i32, size.to_i32]
        end
        # Later parts of the stripe will need the rest of the stream.
        if size < length && length <= MAX_CACHED_STREAM && @keep_streams
          return (@cached[key] = read(base, length))[offset.to_i32, size.to_i32]
        end
        read(base + offset, size)
      end

      # Whether the whole stripe is going to be decoded, in several parts.
      property? keep_streams : Bool = false

      # Corrupt counts must not cause large allocations.
      private def check_plausible(count : Int32, bytes : Bytes) : Nil
        if count > bytes.size * MAX_VALUES_PER_BYTE
          raise FormatError.new("ORC stream of #{bytes.size} bytes cannot hold #{count} values")
        end
      end

      # Decodes `length` slots of column `id`, of which only those set in `parent`
      # are stored.
      private def decode_column(
        id : Int32,
        dt : Arrow::DataType,
        groups : GroupRange?,
        length : Int32,
        parent : Arrow::ValidityBitmap?,
      ) : Arrow::ColumnArray
        type = @meta.footer.types[id]
        expect_bytes(length.to_i64 * slot_size(type.kind))
        validity, non_null = decode_validity(id, groups, length, parent)
        column = Column.new(id, type, dt, encoding(id), groups, length, validity, non_null)
        begin
          case type.kind
          in .boolean?                   then decode_booleans(column)
          in .byte?                      then decode_bytes(column)
          in .short?                     then decode_ints(column, Int16)
          in .int?, .date?               then decode_ints(column, Int32)
          in .long?                      then decode_ints(column, Int64)
          in .float?                     then decode_floats(column, Float32)
          in .double?                    then decode_floats(column, Float64)
          in .timestamp?                 then decode_timestamps(column)
          in .timestamp_instant?         then decode_timestamps(column)
          in .string?, .char?, .varchar? then decode_views(column, Arrow::Utf8ViewArray)
          in .binary?                    then decode_views(column, Arrow::BinaryViewArray)
          in .geometry?, .geography?     then decode_views(column, Arrow::BinaryViewArray)
          in .decimal?                   then decode_decimals(column)
          in .struct?                    then decode_struct(column)
          in .list?                      then decode_list(column)
          in .map?                       then decode_map(column)
          in .union?                     then decode_union(column)
          end
        rescue ex
          validity.try(&.release)
          raise ex
        end
      end

      # Returns the validity of the slots of a column, or `nil` without nulls, and the
      # number of its non-null values.
      private def decode_validity(id : Int32, groups : GroupRange?, length : Int32, parent : Arrow::ValidityBitmap?) : {Arrow::ValidityBitmap?, Int32}
        stored = parent ? parent.valid_count : length
        unless @streams.has_key?({id, StreamKind::Present})
          return {parent.try(&.retain), stored} if stored < length
          return {nil, length}
        end
        bitmap, valid = with_stream(id, StreamKind::Present, groups, stored.to_i64) do |bytes, position|
          check_plausible(stored, bytes)
          BooleanRle.decode_to_validity_bitmap(bytes, position.offset, position.values, position.bits, stored, @pool)
        end
        if valid == length
          bitmap.release
          return {nil, length}
        elsif parent.nil? || stored == length
          return {bitmap, valid}
        end
        begin
          {spread(bitmap, parent, length, valid), valid}
        ensure
          bitmap.release
        end
      end

      # Moves the bits of `bits` to the positions set in `mask`.
      private def spread(bits : Arrow::ValidityBitmap, mask : Arrow::ValidityBitmap, length : Int32, valid : Int32) : Arrow::ValidityBitmap
        words = Arrow::ValidityBitmap.words_for_bits(length)
        buffer = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: @pool, zero: true)
        src = bits.buffer.as_ptr(UInt64)
        masks = mask.buffer.as_ptr(UInt64)
        dst = buffer.as_ptr(UInt64)
        index = 0
        words.times do |w|
          rest = masks[w]
          word = 0_u64
          while rest != 0
            lowest = rest & (~rest &+ 1)
            word |= lowest if src[index >> 6].bit(index & 63) == 1
            index &+= 1
            rest ^= lowest
          end
          dst[w] = word
        end
        Arrow::ValidityBitmap.new(buffer, 0, length, length - valid)
      ensure
        Arrow.keep_alive(mask)
      end

      # Allocates the values of a column, lets the block decode the non-null ones
      # densely from stream `kind`, and moves them to their slots.
      private def fill(column : Column, kind : StreamKind, zero : T, & : Pointer(T), Bytes, Position ->) : Arrow::AlignedBuffer forall T
        size = column.length.to_i64 * sizeof(T)
        if column.non_null == 0
          return Arrow::AlignedBuffer.allocate(size, pool: @pool, zero: true)
        end
        unless @streams.has_key?({column.id, kind})
          raise FormatError.new("ORC column #{column.id} has #{column.non_null} values but no #{kind} stream")
        end
        with_stream(column.id, kind, column.groups, column.non_null.to_i64 * MAX_NUMBER_SIZE) do |bytes, position|
          check_plausible(column.non_null, bytes)
          buffer = Arrow::AlignedBuffer.allocate(size, pool: @pool, zero: false)
          wrap(buffer) do
            yield buffer.as_ptr(T), bytes, position
            column.validity.try(&.scatter_dense_in_place(buffer.as_ptr(T), column.length, column.non_null, zero))
            buffer
          end
        end
      end

      # Returns the value of the block, or releases `buffer` if it raises.
      private def wrap(buffer : Arrow::AlignedBuffer, & : -> T) : T forall T
        yield
      rescue ex
        buffer.release
        raise ex
      end

      private def decode_booleans(column : Column) : Arrow::ColumnArray
        validity = column.validity
        values = if column.non_null == 0
                   nil
                 else
                   with_stream(column.id, StreamKind::Data, column.groups, column.non_null.to_i64) do |bytes, position|
                     check_plausible(column.non_null, bytes)
                     BooleanRle.decode_to_validity_bitmap(bytes, position.offset, position.values, position.bits, column.non_null, @pool)[0]
                   end
                 end
        if values.nil?
          buffer = Arrow::AlignedBuffer.allocate(Arrow::ValidityBitmap.words_for_bits(column.length).to_i64 * 8, pool: @pool, zero: true)
          values = Arrow::ValidityBitmap.new(buffer, 0, column.length)
        elsif validity
          dense = values
          begin
            values = spread(dense, validity, column.length, dense.valid_count)
          ensure
            dense.release
          end
        end
        Arrow::BooleanArray.new(values, validity, column.length)
      end

      private def decode_bytes(column : Column) : Arrow::ColumnArray
        Arrow::PrimitiveArray(Int8).new(tags(column), column.length, column.validity, column.data_type)
      end

      private def tags(column : Column) : Arrow::AlignedBuffer
        fill(column, StreamKind::Data, 0_i8) do |dst, bytes, position|
          ByteRle.decode_into(bytes, position.offset, position.values, column.non_null, dst.as(Pointer(UInt8)))
        end
      end

      private def decode_ints(column : Column, type : T.class) : Arrow::ColumnArray forall T
        buffer = fill(column, StreamKind::Data, T.zero) do |dst, bytes, position|
          unpack_ints(bytes, position, column.non_null, true, column.encoding, dst)
        end
        Arrow::PrimitiveArray(T).new(buffer, column.length, column.validity, column.data_type)
      end

      private def unpack_ints(bytes : Bytes, position : Position, count : Int32, signed : Bool, encoding : ColumnEncoding, dst : Pointer(T)) : Nil forall T
        if encoding.kind.direct? || encoding.kind.dictionary?
          IntegerRleV1.decode_into(bytes, position.offset, position.values, count, signed, dst)
        else
          IntegerRleV2.decode_into(bytes, position.offset, position.values, count, signed, dst)
        end
      end

      private def decode_floats(column : Column, type : T.class) : Arrow::ColumnArray forall T
        size = column.non_null.to_i64 * sizeof(T)
        if column.validity.nil? && column.groups.nil? && size > 0
          buffer, available, _ = stream_buffer(column.id, StreamKind::Data, nil, size)
          wrap(buffer) { check_float_bytes(available, size) }
          return Arrow::PrimitiveArray(T).new(buffer, column.length, nil, column.data_type)
        end
        buffer = fill(column, StreamKind::Data, T.zero) do |dst, bytes, position|
          check_float_bytes(bytes.size - position.offset, size)
          dst.as(Pointer(UInt8)).copy_from(bytes.to_unsafe + position.offset, size)
        end
        Arrow::PrimitiveArray(T).new(buffer, column.length, column.validity, column.data_type)
      end

      private def check_float_bytes(available : Int32, needed : Int64) : Nil
        raise FormatError.new("Truncated ORC float stream: got #{available} bytes, need #{needed}") if available < needed
      end

      private def longs(count : Int32) : Slice(Int64)
        @longs = Slice(Int64).new(count) if @longs.size < count
        @longs[0, count]
      end

      private def ints(count : Int32) : Slice(Int32)
        @ints = Slice(Int32).new(count) if @ints.size < count
        @ints[0, count]
      end

      # Reads integers of a second stream into a buffer that is valid until the next call.
      private def read_longs(column : Column, kind : StreamKind, *, signed : Bool) : Slice(Int64)
        with_stream(column.id, kind, column.groups, column.non_null.to_i64 * MAX_NUMBER_SIZE) do |bytes, position|
          check_plausible(column.non_null, bytes)
          values = longs(column.non_null)
          unpack_ints(bytes, position, column.non_null, signed, column.encoding, values.to_unsafe)
          values
        end
      end

      private def decode_timestamps(column : Column) : Arrow::ColumnArray
        dt = column.data_type
        unit = dt.time_unit || Arrow::TimeUnit::Nanosecond
        wall_clock = dt.timezone.nil?
        buffer = fill(column, StreamKind::Data, 0_i64) do |dst, bytes, position|
          unpack_ints(bytes, position, column.non_null, true, column.encoding, dst)
          nanos = read_longs(column, StreamKind::Secondary, signed: false)
          context = timestamps(wall_clock)
          nanos.each_with_index do |encoded, i|
            dst[i] = context.join(dst[i], TimestampCodec.decode_nanos(encoded), unit)
          end
        rescue ex : OverflowError
          raise FormatError.new("ORC timestamp of column #{column.id} is out of range for #{dt}", cause: ex)
        end
        Arrow::PrimitiveArray(Int64).new(buffer, column.length, column.validity, dt)
      end

      private def decode_decimals(column : Column) : Arrow::ColumnArray
        dt = column.data_type
        scale = dt.scale.not_nil!.to_i32
        buffer = fill(column, StreamKind::Data, 0_i128) do |dst, bytes, position|
          if @meta.decimal64?(column.type)
            values = longs(column.non_null)
            unpack_ints(bytes, position, column.non_null, true, column.encoding, values.to_unsafe)
            values.each_with_index { |value, i| dst[i] = value.to_i128 }
          else
            DecimalCodec.decode_into(bytes, position.offset, column.non_null, dst)
            read_longs(column, StreamKind::Secondary, signed: true).each_with_index do |from, i|
              dst[i] = DecimalCodec.rescale(dst[i], from, scale) unless from == scale
            end
          end
        end
        Arrow::Decimal128Array.new(buffer, column.length, column.validity, dt)
      end

      private def decode_views(column : Column, type : T.class) : Arrow::ColumnArray forall T
        if column.non_null == 0
          views = Arrow::AlignedBuffer.allocate(column.length.to_i64 * sizeof(Arrow::StringView), pool: @pool, zero: true)
          return T.new(views, [] of Arrow::AlignedBuffer, column.length, column.validity)
        end
        views, data = dictionary?(column.encoding) ? dictionary_views(column) : direct_views(column)
        T.new(views, data ? [data] : [] of Arrow::AlignedBuffer, column.length, column.validity)
      end

      private def dictionary_views(column : Column) : {Arrow::AlignedBuffer, Arrow::AlignedBuffer?}
        dictionary = @dictionaries[column.id] ||= read_dictionary(column)
        entries = dictionary.views
        views = fill(column, StreamKind::Data, Arrow::StringView.new) do |dst, bytes, position|
          indices = ints(column.non_null)
          unpack_ints(bytes, position, column.non_null, false, column.encoding, indices.to_unsafe)
          max = 0_u32
          indices.each { |index| max = Math.max(max, index.to_u32!) }
          raise FormatError.new("ORC dictionary index out of range (dictionary size #{entries.size})") if max >= entries.size
          src = entries.to_unsafe
          indices.each_with_index { |index, i| dst[i] = src[index] }
        end
        {views, dictionary.buffer.try(&.retain)}
      end

      private def read_dictionary(column : Column) : Dictionary
        size = column.encoding.dictionary_size.to_i32
        return Dictionary.new(Slice(Arrow::StringView).empty, nil) if size == 0
        lengths = with_stream(column.id, StreamKind::Length, nil, size.to_i64 * MAX_NUMBER_SIZE) do |bytes, position|
          check_plausible(size, bytes)
          values = Slice(Int32).new(size)
          unpack_ints(bytes, position, size, false, column.encoding, values.to_unsafe)
          values
        end
        total = total_length(lengths)
        buffer, available, _ = stream_buffer(column.id, StreamKind::DictionaryData, nil, total)
        wrap(buffer) do
          check_available(total, available)
          entries = Slice(Arrow::StringView).new(size, Arrow::StringView.new)
          outline = build_views(buffer, 0, lengths, entries.to_unsafe)
          buffer.release unless outline
          Dictionary.new(entries, outline ? buffer : nil)
        end
      end

      private def direct_views(column : Column) : {Arrow::AlignedBuffer, Arrow::AlignedBuffer?}
        data : Arrow::AlignedBuffer? = nil
        begin
          views = fill(column, StreamKind::Length, Arrow::StringView.new) do |dst, bytes, position|
            lengths = ints(column.non_null)
            unpack_ints(bytes, position, column.non_null, false, column.encoding, lengths.to_unsafe)
            total = total_length(lengths)
            data, available, start = stream_buffer(column.id, StreamKind::Data, column.groups, total)
            check_available(total, available - start)
            unless build_views(data, start, lengths, dst)
              data.release
              data = nil
            end
          end
          {views, data}
        rescue ex
          data.try(&.release)
          raise ex
        end
      end

      private def total_length(lengths : Slice(Int32)) : Int64
        total = 0_i64
        negative = 0
        lengths.each do |length|
          total &+= length
          negative |= length
        end
        raise FormatError.new("Negative ORC string length") if negative < 0
        expect_bytes(total)
        total
      end

      private def check_available(total : Int64, available : Int32) : Nil
        raise FormatError.new("ORC string lengths exceed the #{available} available data bytes") if total > available
      end

      # Writes a view for each of the consecutive strings from `start` in `data`, and
      # returns whether any of them refers to `data`.
      private def build_views(data : Arrow::AlignedBuffer, start : Int32, lengths : Slice(Int32), dst : Pointer(Arrow::StringView)) : Bool
        outline = false
        ptr = data.data_ptr
        offset = start
        lengths.each_with_index do |length, i|
          if length <= Arrow::StringView::INLINE_MAX_LEN
            dst[i] = Arrow::StringView.make_inline(ptr + offset, length)
          else
            outline = true
            dst[i] = Arrow::StringView.make_outline(ptr + offset, length, 0, offset)
          end
          offset &+= length
        end
        outline
      ensure
        Arrow.keep_alive(data)
      end

      private def decode_struct(column : Column) : Arrow::ColumnArray
        fields = column.data_type.struct_fields
        children = Array(Arrow::ColumnArray).new(fields.size)
        begin
          fields.each_with_index do |(_, dt), i|
            children << decode_column(column.type.subtypes[i].to_i32, dt, column.groups, column.length, column.validity)
          end
          Arrow::StructArray.new(fields.map(&.[0]), children, column.length, column.validity, column.data_type)
        rescue ex
          children.each(&.release)
          raise ex
        end
      end

      private def decode_list(column : Column) : Arrow::ColumnArray
        offsets, total = decode_offsets(column)
        wrap(offsets) do
          values = decode_column(column.type.subtypes[0].to_i32, column.data_type.list_element_type, column.groups, total, nil)
          Arrow::ListArray.new(offsets, values, column.length, column.validity, 0, column.data_type)
        end
      end

      private def decode_map(column : Column) : Arrow::ColumnArray
        dt = column.data_type
        offsets, total = decode_offsets(column)
        children = Array(Arrow::ColumnArray).new(2)
        begin
          children << decode_column(column.type.subtypes[0].to_i32, dt.map_key_type, column.groups, total, nil)
          children << decode_column(column.type.subtypes[1].to_i32, dt.map_value_type, column.groups, total, nil)
          entries = Arrow::StructArray.new([dt.map_key_name, dt.map_value_name], children, total)
          Arrow::MapArray.new(offsets, entries, column.length, column.validity, 0, dt)
        rescue ex
          children.each(&.release)
          offsets.release
          raise ex
        end
      end

      # Turns the lengths of lists into offsets, and returns them with their total.
      private def decode_offsets(column : Column) : {Arrow::AlignedBuffer, Int32}
        lengths = Slice(Int32).empty
        if column.non_null > 0
          raise FormatError.new("ORC column #{column.id} has no LENGTH stream") unless @streams.has_key?({column.id, StreamKind::Length})
          with_stream(column.id, StreamKind::Length, column.groups, column.non_null.to_i64 * MAX_NUMBER_SIZE) do |bytes, position|
            check_plausible(column.non_null, bytes)
            lengths = ints(column.non_null)
            unpack_ints(bytes, position, column.non_null, false, column.encoding, lengths.to_unsafe)
          end
        end
        total = 0_i64
        lengths.each do |length|
          raise FormatError.new("Negative ORC list length #{length}") if length < 0
          total += length
        end
        raise FormatError.new("ORC lists of #{total} elements exceed one batch") if total > Int32::MAX

        buffer = Arrow::AlignedBuffer.allocate((column.length.to_i64 + 1) * 4, pool: @pool, zero: false)
        dst = buffer.as_ptr(Int32)
        validity = column.validity
        offset = 0
        index = 0
        dst[0] = 0
        column.length.times do |i|
          if validity.nil? || validity.valid?(i)
            offset &+= lengths.to_unsafe[index]
            index &+= 1
          end
          dst[i + 1] = offset
        end
        {buffer, offset}
      end

      # Empty slots of a union become nulls of its first type.
      private def decode_union(column : Column) : Arrow::ColumnArray
        members = column.type.subtypes.size
        types = column.data_type.child_types.not_nil!
        length = column.length
        validity = column.validity
        counts = Array(Int32).new(members, 0)
        Arrow::Handles.collect do |handles|
          tags = handles.add(tags(column))
          offsets = handles.add(Arrow::AlignedBuffer.allocate(length.to_i64 * 4, pool: @pool, zero: false))
          filled = handles.add(first_member(tags.as_ptr(Int8), column))
          tag = tags.as_ptr(Int8)
          length.times do |i|
            member = tag[i]
            raise FormatError.new("ORC union tag #{member} is out of range") unless 0 <= member < members
            offsets.as_ptr(Int32)[i] = counts[member]
            counts[member] += 1
          end
          children = Array(Arrow::ColumnArray).new(members) do |i|
            handles.add(decode_column(column.type.subtypes[i].to_i32, types[i], column.groups, counts[i], i == 0 ? filled : nil))
          end
          union = Arrow::UnionArray.new(tags, children, length, column.data_type, offsets)
          filled.try(&.release)
          validity.try(&.release)
          union
        end
      end

      # Returns which values of the first type a union column stores, or `nil` if all.
      private def first_member(tags : Pointer(Int8), column : Column) : Arrow::ValidityBitmap?
        return nil unless validity = column.validity
        builder = Arrow::ValidityBitmapBuilder.new(column.length, pool: @pool)
        begin
          column.length.times { |i| builder.append(validity.valid?(i)) if tags[i] == 0 }
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end
  end
end
