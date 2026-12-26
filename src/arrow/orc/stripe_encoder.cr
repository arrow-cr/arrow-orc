require "arrow-array"
require "arrow-select"
require "./bloom_filter"
require "./column_storage"
require "./compression"
require "./decimal_codec"
require "./proto"
require "./rle"

module Arrow
  module ORC
    # :nodoc:
    # Encodes the columns of one stripe, depth first, into its streams.
    #
    # `starts` holds the first element of each row group and the element count of
    # the column: rows for top-level columns, list elements below a list.
    class StripeEncoder
      # Buffers one stream, compressing whatever is written to it in blocks.
      private class OutStream
        getter info : StreamInfo
        @io = RawBuffer.new
        @raw = RawBuffer.new
        # Positions at the end of the stream, and where the last chunk starts and ends.
        @end_marks = [] of {Array(UInt64), Int32}
        @last_chunk = {0_u64, 0_u64}

        def initialize(@info : StreamInfo, @compression : CompressionKind, @block_size : Int32, @scratch : CompressionScratch)
        end

        # Appends the current position to those of a row group.
        def mark(positions : Array(UInt64), *, rle : Bool) : Nil
          @end_marks << {positions, positions.size} unless @compression.none?
          positions << @io.size.to_u64
          positions << 0_u64 unless @compression.none?
          positions << 0_u64 if rle
        end

        # Lets the row groups after the last value start at the end of the last chunk, as
        # those of other writers do. Trino refuses positions behind it.
        def settle : Nil
          return if @last_chunk[1] == 0
          @end_marks.each { |positions, at| positions[at, 2] = @last_chunk.to_a }
          @end_marks.clear
        end

        def write(raw : Bytes) : Nil
          return if raw.empty?
          @end_marks.clear
          CompressionChunkCodec.write_compressed_chunks(@io, raw, @compression, @block_size, @scratch) do |size|
            @last_chunk = {@io.size.to_u64, size.to_u64}
          end
        end

        def write_ints(values : Slice(Int64) | Array(Int64), *, signed : Bool) : Nil
          return if values.empty?
          @raw.clear
          IntegerRleV2.encode(values, signed: signed, io: @raw)
          write(@raw.to_slice)
        end

        def write_bytes_rle(values : Bytes) : Nil
          @raw.clear
          ByteRle.encode(values, @raw)
          write(@raw.to_slice)
        end

        def write_encoded(bytes : Bytes) : Nil
          @io.write(bytes)
        end

        # Returns the stream, which is valid until `#release`.
        def to_slice : Bytes
          @io.to_slice
        end

        def release : Nil
          @io.free
          @raw.free
        end
      end

      # Column encodings by column id.
      getter encodings : Array(ColumnEncoding)

      # Stripe statistics by column id.
      getter statistics : Array(ColumnStatistics)

      @index_streams = [] of OutStream
      @data_streams = [] of OutStream

      # `bloom_columns` holds the ids of the columns that get a bloom filter.
      def initialize(
        @types : Array(OrcType),
        @options : WriterOptions,
        @bloom_columns : Set(Int32),
        @scratch : CompressionScratch,
        @pool : Arrow::MemoryPool,
      )
        @encodings = Array(ColumnEncoding).new(@types.size) { ColumnEncoding.new(ColumnEncodingKind::Direct) }
        @statistics = Array(ColumnStatistics).new(@types.size) { ColumnStatistics.new }
      end

      def encode(batch : Arrow::RecordBatch) : Nil
        rows = batch.row_count
        starts = (0...rows).step(@options.row_index_stride).to_a << rows
        group_stats = Array(ColumnStatistics).new(starts.size - 1) do |rg|
          ColumnStatistics.new(number_of_values: (starts[rg + 1] - starts[rg]).to_u64)
        end
        add_index(0, Array(Array(UInt64)).new(group_stats.size) { [] of UInt64 }, group_stats)
        @types[0].subtypes.each_with_index do |id, i|
          encode_column(batch[i], batch.schema[i].data_type, id.to_i32, starts)
        end
      end

      # Yields the streams in file order: all indexes, then all data.
      def each_stream(& : StreamInfo, Bytes ->) : Nil
        {@index_streams, @data_streams}.each do |streams|
          streams.each do |stream|
            bytes = stream.to_slice
            yield StreamInfo.new(stream.info.kind, stream.info.column, bytes.size.to_u64), bytes
          end
        end
      end

      def release : Nil
        @index_streams.each(&.release)
        @data_streams.each(&.release)
      end

      private def encode_column(col : Arrow::ColumnArray, dt : Arrow::DataType, id : Int32, starts : Array(Int32)) : Nil
        case col
        when Arrow::ConstantArray
          return encode_temporary(ColumnStorage.materialize(col, @pool), dt, id, starts)
        when Arrow::DictionaryArray
          keys = Array(Int32).new(col.length) { |i| col.valid?(i) ? col.key_at(i) : -1 }
          return encode_temporary(Arrow::Kernels.take_nullable(col.values, keys, @pool), dt.dict_value_type, id, starts)
        end

        type = @types[id]
        if type.kind.char? || type.kind.varchar?
          if padded = sized_strings(col.as(Arrow::Utf8ViewArray), type)
            return encode_sized(padded, id, starts)
          end
        end
        encode_plain(col, dt, id, starts)
      end

      private def encode_temporary(col : Arrow::ColumnArray, dt : Arrow::DataType, id : Int32, starts : Array(Int32)) : Nil
        encode_column(col, dt, id, starts)
      ensure
        col.release
      end

      private def encode_sized(col : Arrow::Utf8ViewArray, id : Int32, starts : Array(Int32)) : Nil
        encode_plain(col.as(Arrow::ColumnArray), col.data_type, id, starts)
      ensure
        col.release
      end

      private def encode_plain(col : Arrow::ColumnArray, dt : Arrow::DataType, id : Int32, starts : Array(Int32)) : Nil
        first_stream = @data_streams.size
        positions = encode_present(col, id, starts)
        stats = case kind = @types[id].kind
                when .boolean?     then encode_booleans(col.as(Arrow::BooleanArray), id, starts, positions)
                when .byte?        then encode_bytes(col.as(Arrow::Int8Array), id, starts, positions)
                when .short?       then encode_ints(col.as(Arrow::Int16Array), id, starts, positions)
                when .int?, .date? then encode_ints(col.as(Arrow::Int32Array), id, starts, positions)
                when .long?        then encode_ints(col.as(Arrow::Int64Array), id, starts, positions)
                when .float?       then encode_floats(col.as(Arrow::Float32Array), id, starts, positions)
                when .double?      then encode_floats(col.as(Arrow::Float64Array), id, starts, positions)
                when .timestamp?, .timestamp_instant?
                  encode_timestamps(col.as(Arrow::Int64Array), dt.time_unit || Arrow::TimeUnit::Nanosecond, id, starts, positions)
                when .string?, .char?, .varchar? then encode_strings(col.as(Arrow::Utf8ViewArray), id, starts, positions)
                when .binary?                    then encode_binary(col.as(Arrow::BinaryViewArray), id, starts, positions)
                when .decimal?                   then encode_decimals(col.as(Arrow::Decimal128Array), id, starts, positions)
                when .union?                     then encode_union(col.as(Arrow::UnionArray), dt, id, starts, positions)
                when .struct?, .list?, .map?     then encode_nested(col, dt, id, starts, positions)
                else
                  raise UnsupportedError.new("Cannot write ORC columns of type #{kind}")
                end
        (first_stream...@data_streams.size).each { |i| @data_streams[i].settle }
        add_index(id, positions, stats)
        if @bloom_columns.includes?(id)
          @encodings[id] = ColumnEncoding.new(@encodings[id].kind, @encodings[id].dictionary_size, bloom_encoding: 1_u32)
          add_bloom_filters(col, dt, id, starts)
        end
      end

      private def add_stream(kind : StreamKind, id : Int32) : OutStream
        stream = OutStream.new(StreamInfo.new(kind, id.to_u32, 0_u64), @options.compression, @options.compression_block_size, @scratch)
        (kind.row_index? || kind.bloom_filter_utf8? ? @index_streams : @data_streams) << stream
        stream
      end

      private def add_index(id : Int32, positions : Array(Array(UInt64)), stats : Array(ColumnStatistics)) : Nil
        entries = positions.map_with_index do |group, rg|
          @statistics[id].merge!(stats[rg])
          RowIndexEntry.new(group, stats[rg])
        end
        add_stream(StreamKind::RowIndex, id).write(RowIndex.new(entries).encode)
      end

      private def add_bloom_filters(col : Arrow::ColumnArray, dt : Arrow::DataType, id : Int32, starts : Array(Int32)) : Nil
        filters = Array(BloomFilter).new(starts.size - 1) do |rg|
          filter = BloomFilter.for(starts[rg + 1] - starts[rg], @options.bloom_filter_fpp)
          (starts[rg]...starts[rg + 1]).each do |i|
            add_to_filter(filter, col, dt, i) if col.valid?(i)
          end
          filter
        end
        add_stream(StreamKind::BloomFilterUtf8, id).write(BloomFilterIndex.new(filters).encode)
      end

      private def add_to_filter(filter : BloomFilter, col : Arrow::ColumnArray, dt : Arrow::DataType, i : Int32) : Nil
        case col
        when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array
          filter.add(col.raw_value(i).to_i64)
        when Arrow::Int64Array
          value = col.raw_value(i)
          filter.add(dt.kind.timestamp? ? to_unix_millis(value, dt.time_unit || Arrow::TimeUnit::Nanosecond) : value)
        when Arrow::Float32Array, Arrow::Float64Array
          filter.add(col.raw_value(i).to_f64)
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          filter.add(col.raw_bytes(i))
        when Arrow::Decimal128Array
          filter.add(DecimalText.format(col.raw_value(i), col.scale.to_i32).to_slice)
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def largest_group(starts : Array(Int32)) : Int32
        largest = 0
        starts.each_cons_pair { |from, to| largest = Math.max(largest, to - from) }
        largest
      end

      # Yields each non-null index in `from...to`, and returns whether there are nulls.
      @[AlwaysInline]
      private def each_valid(validity : Arrow::ValidityBitmap?, from : Int32, to : Int32, & : Int32 ->) : Bool
        i = from
        unless validity
          while i < to
            yield i
            i += 1
          end
          return false
        end
        has_null = false
        while i < to
          if validity.valid?(i)
            yield i
          else
            has_null = true
          end
          i += 1
        end
        has_null
      end

      private def validity_of(col : Arrow::ColumnArray) : Arrow::ValidityBitmap?
        col.null_count > 0 ? col.validity : nil
      end

      # Writes the PRESENT stream of a column with nulls, and returns the start of
      # the positions of each row group.
      private def encode_present(col : Arrow::ColumnArray, id : Int32, starts : Array(Int32)) : Array(Array(UInt64))
        group_starts = starts[0...-1]
        # A union has no nulls of its own. They are those of its members.
        validity = validity_of(col) unless col.is_a?(Arrow::UnionArray)
        return Array(Array(UInt64)).new(group_starts.size) { [] of UInt64 } unless validity
        bytes, positions = encode_bitmap(validity, col.length, group_starts)
        add_stream(StreamKind::Present, id).write_encoded(bytes)
        positions
      end

      private def encode_bitmap(bitmap : Arrow::ValidityBitmap, length : Int32, group_starts : Array(Int32)) : {Bytes, Array(Array(UInt64))}
        if bitmap.bit_offset & 7 == 0
          encode_continuous_boolean_stream_from_lsb_bitmap(bitmap.buffer.data_ptr + (bitmap.bit_offset >> 3), length, group_starts)
        else
          encode_continuous_boolean_stream(length, group_starts) { |i| bitmap.valid?(i) }
        end
      ensure
        Arrow.keep_alive(bitmap)
      end

      private def encode_booleans(arr : Arrow::BooleanArray, id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics)
        validity = validity_of(arr)
        values = Bytes.new(arr.length - arr.null_count)
        count = 0
        group_starts = Array(Int32).new(starts.size - 1)
        stats = Array(ColumnStatistics).new(starts.size - 1) do |rg|
          group_starts << count
          trues = 0_u64
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            if arr.raw_value(i)
              values.to_unsafe[count] = 1_u8
              trues += 1
            end
            count += 1
          end
          ColumnStatistics.new(
            number_of_values: (count - group_starts[rg]).to_u64,
            bucket_statistics: BucketStatistics.new([trues]),
            has_null: has_null,
          )
        end
        bytes, data_positions = encode_continuous_boolean_stream(count, group_starts) { |i| values.to_unsafe[i] != 0 }
        data_positions.each_with_index { |group, rg| positions[rg].concat(group) }
        add_stream(StreamKind::Data, id).write_encoded(bytes)
        stats
      end

      private def encode_bytes(arr : Arrow::Int8Array, id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics)
        data = add_stream(StreamKind::Data, id)
        validity = validity_of(arr)
        ptr = arr.values_ptr
        values = Bytes.new(largest_group(starts))
        Array(ColumnStatistics).new(starts.size - 1) do |rg|
          data.mark(positions[rg], rle: true)
          count = 0
          min = Int64::MAX
          max = Int64::MIN
          sum = 0_i64
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            value = ptr[i].to_i64
            values.to_unsafe[count] = value.to_u8!
            count += 1
            min = value if value < min
            max = value if value > max
            sum += value
          end
          data.write_bytes_rle(values[0, count])
          ColumnStatistics.new(
            number_of_values: count.to_u64,
            int_statistics: count > 0 ? IntegerStatistics.new(min, max, sum) : nil,
            has_null: has_null,
          )
        end
      ensure
        Arrow.keep_alive(arr)
      end

      private def encode_ints(arr : Arrow::PrimitiveArray(T), id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics) forall T
        @encodings[id] = ColumnEncoding.new(ColumnEncodingKind::DirectV2)
        data = add_stream(StreamKind::Data, id)
        date = @types[id].kind.date?
        validity = validity_of(arr)
        ptr = arr.values_ptr
        values = Slice(Int64).new(largest_group(starts))
        dst = values.to_unsafe
        Array(ColumnStatistics).new(starts.size - 1) do |rg|
          data.mark(positions[rg], rle: true)
          count = 0
          min = Int64::MAX
          max = Int64::MIN
          sum = 0_i64
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            value = ptr[i].to_i64
            dst[count] = value
            count &+= 1
            min = value if value < min
            max = value if value > max
            sum &+= value
          end
          data.write_ints(values[0, count], signed: true)
          ColumnStatistics.new(
            number_of_values: count.to_u64,
            int_statistics: count > 0 && !date ? integer_statistics(min, max, sum, count) : nil,
            date_statistics: count > 0 && date ? DateStatistics.new(min.to_i32, max.to_i32) : nil,
            has_null: has_null,
          )
        end
      ensure
        Arrow.keep_alive(arr)
      end

      private def encode_floats(arr : Arrow::PrimitiveArray(T), id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics) forall T
        data = add_stream(StreamKind::Data, id)
        validity = validity_of(arr)
        ptr = arr.values_ptr
        values = Slice(T).new(validity ? largest_group(starts) : 0)
        Array(ColumnStatistics).new(starts.size - 1) do |rg|
          data.mark(positions[rg], rle: false)
          count = 0
          has_bounds = false
          min = max = sum = 0.0
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            raw = ptr[i]
            values.to_unsafe[count] = raw if validity
            count &+= 1
            value = raw.to_f64
            sum += value # NaN propagates, which is how readers learn NaNs are present
            if !has_bounds
              unless value.nan?
                min = max = value
                has_bounds = true
              end
            elsif value < min
              min = value
            elsif value > max
              max = value
            end
          end
          dense = validity ? values.to_unsafe : ptr + starts[rg]
          data.write(Slice.new(dense, count).to_unsafe_bytes)
          ColumnStatistics.new(
            number_of_values: count.to_u64,
            double_statistics: double_statistics(has_bounds, count, min, max, sum),
            has_null: has_null,
          )
        end
      ensure
        Arrow.keep_alive(arr)
      end

      private def encode_timestamps(arr : Arrow::Int64Array, unit : Arrow::TimeUnit, id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics)
        @encodings[id] = ColumnEncoding.new(ColumnEncodingKind::DirectV2)
        data = add_stream(StreamKind::Data, id)
        secondary = add_stream(StreamKind::Secondary, id)
        validity = validity_of(arr)
        ptr = arr.values_ptr
        largest = largest_group(starts)
        seconds = Slice(Int64).new(largest)
        nanos = Slice(Int64).new(largest)
        Array(ColumnStatistics).new(starts.size - 1) do |rg|
          data.mark(positions[rg], rle: true)
          secondary.mark(positions[rg], rle: true)
          count = 0
          min = Int64::MAX
          max = Int64::MIN
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            value = ptr[i]
            second, nano = TimestampCodec.split_timestamp(value, unit)
            seconds.to_unsafe[count] = second
            nanos.to_unsafe[count] = TimestampCodec.encode_nanos(nano)
            count &+= 1
            min = value if value < min
            max = value if value > max
          end
          data.write_ints(seconds[0, count], signed: true)
          secondary.write_ints(nanos[0, count], signed: false)
          ColumnStatistics.new(
            number_of_values: count.to_u64,
            timestamp_statistics: count > 0 ? timestamp_statistics(min, max, unit) : nil,
            has_null: has_null,
          )
        end
      ensure
        Arrow.keep_alive(arr)
      end

      # Statistics hold milliseconds, which some seconds are out of range for.
      private def timestamp_statistics(min : Int64, max : Int64, unit : Arrow::TimeUnit) : TimestampStatistics
        limit = Int64::MAX // 1000
        return TimestampStatistics.new if unit.second? && !(-limit <= min && max <= limit)
        TimestampStatistics.new(to_unix_millis(min, unit), to_unix_millis(max, unit))
      end

      private def encode_binary(arr : Arrow::BinaryViewArray, id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics)
        @encodings[id] = ColumnEncoding.new(ColumnEncodingKind::DirectV2)
        data = add_stream(StreamKind::Data, id)
        lengths = add_stream(StreamKind::Length, id)
        validity = validity_of(arr)
        raw = IO::Memory.new
        sizes = Slice(Int64).new(largest_group(starts))
        Array(ColumnStatistics).new(starts.size - 1) do |rg|
          data.mark(positions[rg], rle: false)
          lengths.mark(positions[rg], rle: true)
          raw.clear
          count = 0
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            bytes = arr.raw_bytes(i)
            raw.write(bytes)
            sizes[count] = bytes.size.to_i64
            count += 1
          end
          data.write(raw.to_slice)
          lengths.write_ints(sizes[0, count], signed: false)
          ColumnStatistics.new(
            number_of_values: count.to_u64,
            binary_statistics: BinaryStatistics.new(raw.size.to_i64),
            has_null: has_null,
          )
        end
      ensure
        Arrow.keep_alive(arr)
      end

      private def encode_decimals(arr : Arrow::Decimal128Array, id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics)
        @encodings[id] = ColumnEncoding.new(ColumnEncodingKind::DirectV2)
        data = add_stream(StreamKind::Data, id)
        secondary = add_stream(StreamKind::Secondary, id)
        validity = validity_of(arr)
        ptr = arr.values_ptr
        scale = arr.scale.to_i32
        largest = largest_group(starts)
        raw = RawBuffer.new
        scales = Slice(Int64).new(largest, scale.to_i64)
        Array(ColumnStatistics).new(starts.size - 1) do |rg|
          data.mark(positions[rg], rle: false)
          secondary.mark(positions[rg], rle: true)
          raw.clear
          count = 0
          min = Int128::MAX
          max = Int128::MIN
          sum = 0_i128
          overflow = false
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            value = ptr[i]
            raw.advance(DecimalCodec.write_varint(raw.reserve(DecimalCodec::MAX_VARINT_SIZE), value))
            count &+= 1
            min = value if value < min
            max = value if value > max
            total = sum &+ value
            overflow ||= ((sum ^ total) & (value ^ total)) < 0
            sum = total
          end
          data.write(raw.to_slice)
          secondary.write_ints(scales[0, count], signed: true)
          sum_text = DecimalText.format(sum, scale) unless overflow || sum.abs >= DecimalText.pow10(38)
          ColumnStatistics.new(
            number_of_values: count.to_u64,
            decimal_statistics: count > 0 ? DecimalStatistics.new(DecimalText.format(min, scale), DecimalText.format(max, scale), sum_text) : nil,
            has_null: has_null,
          )
        end
      ensure
        Arrow.keep_alive(arr)
      end

      private def encode_nested(col : Arrow::ColumnArray, dt : Arrow::DataType, id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics)
        case col
        when Arrow::StructArray then encode_struct(col, dt, id, starts)
        when Arrow::ListArray   then encode_lists(col, col.offsets_ptr, [col.values], dt, id, starts, positions)
        when Arrow::MapArray    then encode_lists(col, col.offsets_ptr, col.entries.children, dt, id, starts, positions)
        else                         raise UnsupportedError.new("Unexpected ORC column class: #{col.class}")
        end
      ensure
        Arrow.keep_alive(col)
      end

      # Children only store the elements of non-null parents.
      private def encode_struct(col : Arrow::StructArray, dt : Arrow::DataType, id : Int32, starts : Array(Int32)) : Array(ColumnStatistics)
        validity = validity_of(col)
        kept = validity ? Array(UInt32).new(col.length - col.null_count) : nil
        child_starts = [0]
        stats = Array(ColumnStatistics).new(starts.size - 1) do |rg|
          count = 0
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            kept << i.to_u32 if kept
            count += 1
          end
          child_starts << child_starts.last + count
          ColumnStatistics.new(number_of_values: count.to_u64, has_null: has_null)
        end
        encode_children(col.children, dt, id, child_starts, kept, 0)
        stats
      end

      private def encode_lists(
        col : Arrow::ColumnArray,
        offsets : Pointer(Int32),
        children : Array(Arrow::ColumnArray),
        dt : Arrow::DataType,
        id : Int32,
        starts : Array(Int32),
        positions : Array(Array(UInt64)),
      ) : Array(ColumnStatistics)
        @encodings[id] = ColumnEncoding.new(ColumnEncodingKind::DirectV2)
        lengths = add_stream(StreamKind::Length, id)
        validity = validity_of(col)
        sizes = Slice(Int64).new(largest_group(starts))
        first = -1
        expected = 0
        contiguous = true
        child_starts = [0]
        stats = Array(ColumnStatistics).new(starts.size - 1) do |rg|
          lengths.mark(positions[rg], rle: true)
          count = 0
          total = 0_i64
          min = Int64::MAX
          max = 0_i64
          has_null = each_valid(validity, starts[rg], starts[rg + 1]) do |i|
            from = offsets[i]
            size = offsets[i + 1].to_i64 - from
            raise ArgumentError.new("List offsets must not decrease") if size < 0
            sizes[count] = size
            count += 1
            total += size
            min = size if size < min
            max = size if size > max
            if size > 0
              first = expected = from if first < 0
              contiguous = false unless from == expected
              expected = offsets[i + 1]
            end
          end
          lengths.write_ints(sizes[0, count], signed: false)
          child_starts << (child_starts.last + total).to_i32
          ColumnStatistics.new(
            number_of_values: count.to_u64,
            collection_statistics: count > 0 ? CollectionStatistics.new(min.to_u64, max.to_u64, total.to_u64) : nil,
            has_null: has_null,
          )
        end
        kept = contiguous ? nil : element_indices(validity, offsets, col.length, child_starts.last)
        encode_children(children, dt, id, child_starts, kept, Math.max(first, 0))
        stats
      end

      private def element_indices(validity : Arrow::ValidityBitmap?, offsets : Pointer(Int32), length : Int32, total : Int32) : Array(UInt32)
        kept = Array(UInt32).new(total)
        each_valid(validity, 0, length) do |i|
          (offsets[i]...offsets[i + 1]).each { |element| kept << element.to_u32 }
        end
        kept
      end

      private def encode_union(col : Arrow::UnionArray, dt : Arrow::DataType, id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics)
        data = add_stream(StreamKind::Data, id)
        tags = Bytes.new(largest_group(starts))
        rows = col.offsets_ptr?.not_nil!
        kept = Array(Array(UInt32)).new(col.children.size) { [] of UInt32 }
        child_starts = kept.map { [0] }
        stats = Array(ColumnStatistics).new(starts.size - 1) do |rg|
          data.mark(positions[rg], rle: true)
          (starts[rg]...starts[rg + 1]).each do |i|
            member = col.child_index(i)
            tags[i - starts[rg]] = member.to_u8
            kept[member] << rows[i].to_u32
          end
          data.write_bytes_rle(tags[0, starts[rg + 1] - starts[rg]])
          kept.each_with_index { |indices, member| child_starts[member] << indices.size }
          ColumnStatistics.new(number_of_values: (starts[rg + 1] - starts[rg]).to_u64)
        end
        types = dt.child_types.not_nil!
        col.children.each_with_index do |child, i|
          selection = Arrow::SelectionVector.from_indices(kept[i], pool: @pool)
          begin
            dense = ColumnStorage.take(child, selection, @pool)
          ensure
            selection.release
          end
          encode_temporary(dense, types[i], @types[id].subtypes[i].to_i32, child_starts[i])
        end
        stats
      end

      # Encodes the elements `kept` of each child, or if `nil`, those from `first` on.
      private def encode_children(
        children : Array(Arrow::ColumnArray),
        dt : Arrow::DataType,
        id : Int32,
        starts : Array(Int32),
        kept : Array(UInt32)?,
        first : Int32,
      ) : Nil
        selection = kept.try { |indices| Arrow::SelectionVector.from_indices(indices, pool: @pool) }
        types = dt.child_types.not_nil!
        begin
          children.each_with_index do |child, i|
            dense = if selection
                      ColumnStorage.take(child, selection, @pool)
                    else
                      child.slice(first, starts.last)
                    end
            encode_temporary(dense, types[i], @types[id].subtypes[i].to_i32, starts)
          end
        ensure
          selection.try(&.release)
        end
      end

      # Pads `CHAR(n)` values, or returns `nil` if `arr` can be written as it is.
      private def sized_strings(arr : Arrow::Utf8ViewArray, type : OrcType) : Arrow::Utf8ViewArray?
        limit = (type.maximum_length || 0_u32).to_i32
        short = false
        each_valid(validity_of(arr), 0, arr.length) do |i|
          bytes = arr.raw_bytes(i)
          next if type.kind.varchar? && bytes.size <= limit
          chars = character_count(bytes)
          raise ArgumentError.new("Value of #{chars} characters does not fit #{type.kind.to_s.downcase}(#{limit})") if chars > limit
          short ||= chars < limit
        end
        return nil unless short && type.kind.char?

        builder = Arrow::Utf8ViewArrayBuilder.new(arr.length, pool: @pool)
        begin
          padded = IO::Memory.new
          arr.length.times do |i|
            next builder.append_null if arr.null?(i)
            bytes = arr.raw_bytes(i)
            padded.clear
            padded.write(bytes)
            (limit - character_count(bytes)).times { padded << ' ' }
            builder.append_bytes(padded.to_slice)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      ensure
        Arrow.keep_alive(arr)
      end

      private def character_count(bytes : Bytes) : Int32
        bytes.count { |byte| byte & 0xC0 != 0x80 }
      end

      private struct StringDictSlot
        property hash : UInt64
        property offset : Int32
        property len : Int32
        property id : Int32

        def initialize(@hash = 0_u64, @offset = 0, @len = 0, @id = -1)
        end
      end

      private def encode_strings(arr : Arrow::Utf8ViewArray, id : Int32, starts : Array(Int32), positions : Array(Array(UInt64))) : Array(ColumnStatistics)
        num_rgs = starts.size - 1
        largest = largest_group(starts)
        non_null_total = arr.length - arr.null_count
        has_nulls = arr.null_count > 0
        validity = arr.validity
        v_aligned = has_nulls && !validity.nil? && (validity.bit_offset & 7) == 0
        v_bytes = v_aligned ? (validity.not_nil!.buffer.data_ptr + (validity.not_nil!.bit_offset >> 3)) : Pointer(UInt8).null
        vptr = arr.views_ptr
        buf_ptrs = arr.data_buffers.map(&.data_ptr)
        bptrs = buf_ptrs.to_unsafe

        # Single-pass zero-allocation dictionary builder with early high-cardinality abort.
        use_dict = false
        dict_data_raw = IO::Memory.new(256)
        dict_lens = [] of Int64
        dict_offsets = [] of Int32
        dict_size = 0
        all_indices = Slice(Int64).empty
        rg_idx_counts = Array(Int32).new(num_rgs, 0)
        rg_stats_dict = Array(ColumnStatistics).new(num_rgs)

        if non_null_total > 0 && @options.dictionary_key_size_threshold > 0.0
          threshold = @options.dictionary_key_size_threshold
          max_distinct = Math.max(1, (non_null_total.to_f64 * threshold).to_i32)
          cap = 256
          mask = cap - 1
          table = Slice(StringDictSlot).new(cap) { StringDictSlot.new }
          tptr = table.to_unsafe
          all_indices = Slice(Int64).new(non_null_total)
          idx_ptr = all_indices.to_unsafe
          out_i = 0
          seen = 0
          use_dict = true

          num_rgs.times do |rg|
            rg_start = starts[rg]
            rg_len = starts[rg + 1] - rg_start
            rg_start_out = out_i
            rg_has_null = false
            rg_min_id = -1
            rg_max_id = -1
            rg_sum_len = 0_i64

            rg_len.times do |k|
              idx = rg_start + k
              if has_nulls
                is_valid = v_aligned ? (((v_bytes[idx >> 3] >> (idx & 7)) & 1_u8) != 0_u8) : arr.valid?(idx)
                unless is_valid
                  rg_has_null = true
                  next
                end
              end
              vp = vptr + idx
              slen = vp.value.length
              src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                      vp.as(Pointer(UInt8)) + 4
                    else
                      bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                    end
              seen += 1

              h = Arrow::BytesUtil.fast_hash_bytes(src, slen)
              slot = (h & mask.to_u64).to_i32
              found = -1
              dbuf = dict_data_raw.buffer
              loop do
                e = tptr[slot]
                if e.id == -1
                  break
                elsif e.hash == h && e.len == slen &&
                      Arrow::BytesUtil.bytes_equal_fast?(dbuf + e.offset, src, slen)
                  found = e.id
                  break
                end
                slot = (slot + 1) & mask
              end

              if found == -1
                if dict_size >= max_distinct || (seen >= 512 && dict_size.to_f64 > seen.to_f64 * threshold)
                  use_dict = false
                  break
                end
                if (dict_size + 1) * 10 >= cap * 7
                  new_cap = cap * 2
                  new_mask = new_cap - 1
                  new_table = Slice(StringDictSlot).new(new_cap) { StringDictSlot.new }
                  ntptr = new_table.to_unsafe
                  cap.times do |s|
                    e = tptr[s]
                    next if e.id == -1
                    ns = (e.hash & new_mask.to_u64).to_i32
                    while ntptr[ns].id != -1
                      ns = (ns + 1) & new_mask
                    end
                    ntptr[ns] = e
                  end
                  cap = new_cap
                  mask = new_mask
                  table = new_table
                  tptr = ntptr
                  slot = (h & mask.to_u64).to_i32
                  while tptr[slot].id != -1
                    slot = (slot + 1) & mask
                  end
                end
                off = dict_data_raw.bytesize
                dict_data_raw.write(Bytes.new(src, slen)) if slen > 0
                found = dict_size
                tptr[slot] = StringDictSlot.new(h, off, slen, found)
                dict_offsets << off
                dict_lens << slen.to_i64
                dict_size += 1
              end

              idx_ptr[out_i] = found.to_i64
              out_i += 1
              rg_sum_len &+= slen.to_i64

              # Compare against current RG min/max dictionary entry without allocating Strings!
              if rg_min_id == -1
                rg_min_id = found
                rg_max_id = found
              elsif found != rg_min_id && found != rg_max_id
                dbuf2 = dict_data_raw.buffer
                fp = dbuf2 + dict_offsets[found]
                fl = dict_lens[found].to_i32
                if Arrow::BytesUtil.compare_raw_bytes(fp, fl, dbuf2 + dict_offsets[rg_min_id], dict_lens[rg_min_id].to_i32) < 0
                  rg_min_id = found
                elsif Arrow::BytesUtil.compare_raw_bytes(fp, fl, dbuf2 + dict_offsets[rg_max_id], dict_lens[rg_max_id].to_i32) > 0
                  rg_max_id = found
                end
              end
            end

            break unless use_dict
            rg_count = out_i - rg_start_out
            rg_idx_counts[rg] = rg_count
            rg_stat = if rg_count == 0
                        ColumnStatistics.new(number_of_values: 0_u64, has_null: rg_has_null)
                      else
                        dbuf_s = dict_data_raw.buffer
                        min_bytes = Bytes.new(dbuf_s + dict_offsets[rg_min_id], dict_lens[rg_min_id].to_i32)
                        max_bytes = Bytes.new(dbuf_s + dict_offsets[rg_max_id], dict_lens[rg_max_id].to_i32)
                        ColumnStatistics.new(
                          number_of_values: rg_count.to_u64,
                          string_statistics: StringStatistics.bounded(min_bytes, max_bytes, rg_sum_len),
                          has_null: rg_has_null,
                        )
                      end
            rg_stats_dict << rg_stat
          end
        end

        if use_dict
          @encodings[id] = ColumnEncoding.new(ColumnEncodingKind::DictionaryV2, dict_size.to_u32)
          data = add_stream(StreamKind::Data, id)
          add_stream(StreamKind::DictionaryData, id).write(dict_data_raw.to_slice)
          add_stream(StreamKind::Length, id).write_ints(dict_lens, signed: false)
          idx_cursor = 0
          num_rgs.times do |rg|
            data.mark(positions[rg], rle: true)
            data.write_ints(all_indices[idx_cursor, rg_idx_counts[rg]], signed: false)
            idx_cursor += rg_idx_counts[rg]
          end
          return rg_stats_dict
        end

        # DIRECT_V2: DATA (raw UTF-8 bytes) + LENGTH (RLEv2 unsigned byte lengths)
        @encodings[id] = ColumnEncoding.new(ColumnEncodingKind::DirectV2)
        data = add_stream(StreamKind::Data, id)
        lengths = add_stream(StreamKind::Length, id)
        raw_buf = Bytes.new(largest.to_i64 * 16)
        raw_ptr = raw_buf.to_unsafe
        raw_cap = raw_buf.size
        lens = Slice(Int64).new(largest)
        lens_ptr = lens.to_unsafe

        Array(ColumnStatistics).new(num_rgs) do |rg|
          rg_start = starts[rg]
          rg_len = starts[rg + 1] - rg_start
          data.mark(positions[rg], rle: false)
          lengths.mark(positions[rg], rle: true)

          raw_pos = 0
          lens_c = 0
          has_val = false
          min_ptr = Pointer(UInt8).null
          min_len = 0
          max_ptr = Pointer(UInt8).null
          max_len = 0
          sum_len = 0_i64
          rg_has_null = false

          rg_len.times do |k|
            idx = rg_start + k
            if has_nulls
              is_valid = v_aligned ? (((v_bytes[idx >> 3] >> (idx & 7)) & 1_u8) != 0_u8) : arr.valid?(idx)
              unless is_valid
                rg_has_null = true
                next
              end
            end
            vp = vptr + idx
            slen = vp.value.length
            src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                    vp.as(Pointer(UInt8)) + 4
                  else
                    bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                  end
            if slen > 0
              if raw_pos + slen > raw_cap
                new_cap = Math.max(raw_cap.to_i64 * 2, raw_pos.to_i64 + slen).clamp(..Int32::MAX.to_i64).to_i32
                nb = Bytes.new(new_cap)
                Intrinsics.memcpy(nb.to_unsafe.as(Void*), raw_ptr.as(Void*), raw_pos.to_u64, false) if raw_pos > 0
                raw_buf = nb
                raw_ptr = nb.to_unsafe
                raw_cap = new_cap
              end
              Intrinsics.memcpy((raw_ptr + raw_pos).as(Void*), src.as(Void*), slen.to_u64, false)
              raw_pos += slen
            end
            lens_ptr[lens_c] = slen.to_i64
            lens_c += 1
            sum_len &+= slen.to_i64
            if !has_val
              min_ptr = src; min_len = slen
              max_ptr = src; max_len = slen
              has_val = true
            elsif Arrow::BytesUtil.compare_raw_bytes(src, slen, min_ptr, min_len) < 0
              min_ptr = src; min_len = slen
            elsif Arrow::BytesUtil.compare_raw_bytes(src, slen, max_ptr, max_len) > 0
              max_ptr = src; max_len = slen
            end
          end

          data.write(Bytes.new(raw_ptr, raw_pos))
          lengths.write_ints(lens[0, lens_c], signed: false)
          ColumnStatistics.new(
            number_of_values: lens_c.to_u64,
            string_statistics: has_val ? StringStatistics.bounded(Bytes.new(min_ptr, min_len), Bytes.new(max_ptr, max_len), sum_len) : nil,
            has_null: rg_has_null,
          )
        end
      ensure
        Arrow.keep_alive(arr, raw_buf)
      end

      # Fast byte-aligned LSB-to-MSB bitmap conversion for PRESENT / Boolean streams.
      private def encode_continuous_boolean_stream_from_lsb_bitmap(
        lsb_ptr : Pointer(UInt8),
        total_bits : Int32,
        rg_bit_starts : Array(Int32),
      ) : {Bytes, Array(Array(UInt64))}
        if total_bits == 0
          empty_pos = @options.compression.none? ? [0_u64, 0_u64, 0_u64] : [0_u64, 0_u64, 0_u64, 0_u64]
          return {Bytes.empty, Array(Array(UInt64)).new(rg_bit_starts.size) { empty_pos.dup }}
        end

        num_bytes = (total_bits + 7) >> 3
        packed = Bytes.new(num_bytes)
        pp = packed.to_unsafe
        rev = BooleanRle::BIT_REVERSE_TABLE.to_unsafe
        i = 0
        while i < num_bytes
          pp[i] = rev[lsb_ptr[i]]
          i += 1
        end
        rem = total_bits & 7
        if rem != 0
          # Clear trailing unused low bits (MSB-first)
          pp[num_bytes - 1] &= (~((1_u32 << (8 - rem)) - 1_u32)).to_u8!
        end

        encode_packed_boolean_bytes(packed, total_bits, rg_bit_starts)
      ensure
        Arrow.keep_alive(packed)
      end

      # Encodes a stripe-wide continuous `BooleanRle` stream (for `PRESENT` or `Boolean` `DATA`),
      # computing exact Apache ORC v1 spec `RowIndexEntry.positions` for each row group:
      # - compressed: `[chunk_offset, decompressed_offset, byte_rle_offset, bit_offset]`
      # - uncompressed: `[raw_offset, byte_rle_offset, bit_offset]`
      private def encode_continuous_boolean_stream(
        total_bits : Int32,
        rg_bit_starts : Array(Int32),
        & : Int32 -> Bool
      ) : {Bytes, Array(Array(UInt64))}
        if total_bits == 0
          empty_pos = @options.compression.none? ? [0_u64, 0_u64, 0_u64] : [0_u64, 0_u64, 0_u64, 0_u64]
          return {Bytes.empty, Array(Array(UInt64)).new(rg_bit_starts.size) { empty_pos.dup }}
        end

        num_bytes = (total_bits + 7) >> 3
        packed = Bytes.new(num_bytes, 0_u8)
        total_bits.times do |i|
          if yield i
            packed[i >> 3] |= (0x80_u8 >> (i & 7))
          end
        end

        encode_packed_boolean_bytes(packed, total_bits, rg_bit_starts)
      end

      private def encode_packed_boolean_bytes(
        packed : Bytes,
        total_bits : Int32,
        rg_bit_starts : Array(Int32),
      ) : {Bytes, Array(Array(UInt64))}
        raw_io = IO::Memory.new(packed.size + 8)
        runs = ByteRle.encode_tracked(packed, raw_io)
        raw_bytes = raw_io.to_slice

        comp_io = IO::Memory.new(raw_bytes.size + 16)
        chunks = CompressionChunkCodec.write_compressed_chunks_tracked(comp_io, raw_bytes, @options.compression, @options.compression_block_size, @scratch)
        comp_bytes = comp_io.to_slice

        positions_per_rg = Array(Array(UInt64)).new(rg_bit_starts.size)
        run_idx = 0
        chunk_idx = 0

        rg_bit_starts.each do |bit_start|
          if bit_start >= total_bits
            if @options.compression.none?
              positions_per_rg << [raw_bytes.size.to_u64, 0_u64, 0_u64]
            else
              last = chunks.last
              positions_per_rg << [last.comp_start.to_u64, (last.raw_end - last.raw_start).to_u64, 0_u64, 0_u64]
            end
            next
          end

          byte_idx = bit_start >> 3
          bit_off = bit_start & 7

          while run_idx + 1 < runs.size && byte_idx >= runs[run_idx].out_start + runs[run_idx].out_len
            run_idx += 1
          end
          run = runs[run_idx]
          raw_off = run.raw_offset
          rle_off = byte_idx - run.out_start

          if @options.compression.none?
            positions_per_rg << [raw_off.to_u64, rle_off.to_u64, bit_off.to_u64]
          else
            while chunk_idx + 1 < chunks.size && raw_off >= chunks[chunk_idx].raw_end
              chunk_idx += 1
            end
            chunk = chunks[chunk_idx]
            decomp_off = raw_off - chunk.raw_start
            positions_per_rg << [chunk.comp_start.to_u64, decomp_off.to_u64, rle_off.to_u64, bit_off.to_u64]
          end
        end

        {comp_bytes, positions_per_rg}
      end

      private def double_statistics(has_bounds : Bool, count : Int32, min : Float64, max : Float64, sum : Float64) : DoubleStatistics?
        return nil if count == 0
        has_bounds ? DoubleStatistics.new(min, max, sum) : DoubleStatistics.new(sum: sum)
      end

      # Omits the (wrapped) sum when `count` values within the bounds could overflow it.
      private def integer_statistics(min : Int64?, max : Int64?, sum : Int64, count : Int) : IntegerStatistics
        limit = Int64::MAX.to_i128 // count
        fits = min && max && min.to_i128 >= -limit && max.to_i128 <= limit
        IntegerStatistics.new(min, max, fits ? sum : nil)
      end

      @[AlwaysInline]
      private def to_unix_millis(raw : Int64, unit : Arrow::TimeUnit) : Int64
        case unit
        when .second?      then raw &* 1_000_i64
        when .millisecond? then raw
        when .microsecond? then raw // 1_000_i64
        else                    raw // 1_000_000_i64
        end
      end
    end
  end
end
