require "arrow-array"
require "arrow-select"
require "object-store"
require "./proto"
require "./compression"
require "./rle"

module Arrow
  module ORC
    # Configuration options for `Arrow::ORC::OrcWriter` and `Arrow::ORC::Format`.
    #
    # Controls chunk compression codec and block size, target rows per stripe,
    # `ROW_INDEX` stride, and the distinct-key ratio threshold for switching
    # string columns between `DICTIONARY_V2` and `DIRECT_V2`.
    #
    # ```
    # opts = Arrow::ORC::WriterOptions.new(
    #   compression: Arrow::ORC::CompressionKind::Snappy,
    #   stripe_rows: 100_000,
    #   row_index_stride: 10_000,
    # )
    # ```
    struct WriterOptions
      # Compression codec applied to stripe streams, footers, and metadata.
      getter compression : CompressionKind

      # Uncompressed byte size of each compression chunk.
      getter compression_block_size : Int32

      # Target maximum number of rows buffered per ORC stripe.
      getter stripe_rows : Int32

      # Number of rows per row group recorded in `ROW_INDEX` streams.
      getter row_index_stride : Int32

      # Maximum distinct-values-to-rows ratio (`0.0..1.0`) for encoding string
      # columns with `DICTIONARY_V2`; set to `0.0` to always use `DIRECT_V2`.
      getter dictionary_key_size_threshold : Float64

      # Creates writer options, raising `ArgumentError` if `stripe_rows`,
      # `row_index_stride`, or `compression_block_size` is not positive.
      def initialize(
        @compression : CompressionKind = CompressionKind::Zlib,
        @compression_block_size : Int32 = CompressionChunkCodec::DEFAULT_BLOCK_SIZE,
        @stripe_rows : Int32 = 100_000,
        @row_index_stride : Int32 = 10_000,
        @dictionary_key_size_threshold : Float64 = 0.8,
      )
        raise ArgumentError.new("stripe_rows must be > 0") if @stripe_rows <= 0
        raise ArgumentError.new("row_index_stride must be > 0") if @row_index_stride <= 0
        raise ArgumentError.new("compression_block_size must be > 0") if @compression_block_size <= 0
      end
    end

    # Maps between `Arrow::Schema` and ORC `Array(OrcType)`.
    #
    # ```
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
    #   Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
    # ])
    # orc_types = Arrow::ORC::OrcSchemaMapper.to_orc_types(schema)
    # orc_types[0].kind # => Arrow::ORC::TypeKind::Struct
    # ```
    module OrcSchemaMapper
      extend self

      # User metadata key storing per-column Arrow timestamp `Arrow::TimeUnit` overrides.
      TIME_UNIT_META_KEY = "arrow.time_units"

      # Builds the flattened ORC type tree (root `STRUCT` at index `0` followed by
      # leaf column `OrcType`s) for `schema`.
      def to_orc_types(schema : Arrow::Schema) : Array(OrcType)
        types = Array(OrcType).new(schema.size + 1)
        subtypes = Array(UInt32).new(schema.size) { |i| (i + 1).to_u32 }
        names = schema.fields.map(&.name)
        types << OrcType.new(TypeKind::Struct, subtypes: subtypes, field_names: names)

        schema.fields.each do |f|
          types << OrcType.new(arrow_to_orc_kind(f.data_type))
        end
        types
      end

      # Converts an `Arrow::DataType` to its corresponding ORC `TypeKind`.
      #
      # Raises `UnsupportedError` if the Arrow type is not supported by ORC.
      def arrow_to_orc_kind(dt : Arrow::DataType) : TypeKind
        case dt.kind
        when .boolean?     then TypeKind::Boolean
        when .int8?        then TypeKind::Byte
        when .int16?       then TypeKind::Short
        when .int32?       then TypeKind::Int
        when .int64?       then TypeKind::Long
        when .float32?     then TypeKind::Float
        when .float64?     then TypeKind::Double
        when .utf8_view?   then TypeKind::String
        when .binary_view? then TypeKind::Binary
        when .date32?      then TypeKind::Date
        when .timestamp?   then TypeKind::Timestamp
        else                    raise UnsupportedError.new("Unsupported Arrow type for ORC: #{dt}")
        end
      end

      # Reconstructs an `Arrow::Schema` from an ORC `Footer`'s root `STRUCT` type
      # and optional `TIME_UNIT_META_KEY` metadata.
      def to_arrow_schema(footer : Footer) : Arrow::Schema
        raise FormatError.new("ORC footer has no root type") if footer.types.empty?
        root = footer.types[0]
        raise FormatError.new("ORC root type must be STRUCT, got #{root.kind}") unless root.kind.struct?

        unit_overrides = parse_time_units(footer.metadata[TIME_UNIT_META_KEY]?)
        fields = Array(Arrow::Field).new(root.subtypes.size)
        root.subtypes.each_with_index do |col_id, idx|
          name = root.field_names[idx]? || "col_#{idx}"
          orc_type = footer.types[col_id.to_i32]
          dt = orc_to_arrow_type(orc_type, unit_overrides[idx]?)
          fields << Arrow::Field.new(name, dt, nullable: true)
        end
        Arrow::Schema.new(fields)
      end

      # Encodes timestamp column `Arrow::TimeUnit` metadata for storage under
      # `TIME_UNIT_META_KEY` in the ORC `Footer`, or returns `nil` when `schema`
      # contains no timestamp columns.
      def encode_time_units(schema : Arrow::Schema) : Bytes?
        parts = [] of String
        schema.fields.each_with_index do |f, idx|
          if f.data_type.kind.timestamp?
            u = f.data_type.time_unit || Arrow::TimeUnit::Nanosecond
            parts << "#{idx}:#{u.value}"
          end
        end
        parts.empty? ? nil : parts.join(',').to_slice.dup
      end

      private def parse_time_units(raw : Bytes?) : Hash(Int32, Arrow::TimeUnit)
        res = {} of Int32 => Arrow::TimeUnit
        return res unless raw && !raw.empty?
        String.new(raw).split(',').each do |entry|
          pair = entry.split(':')
          next unless pair.size == 2
          res[pair[0].to_i32] = Arrow::TimeUnit.from_value(pair[1].to_u8)
        end
        res
      end

      private def orc_to_arrow_type(orc_type : OrcType, time_unit : Arrow::TimeUnit?) : Arrow::DataType
        case orc_type.kind
        when .boolean?                   then Arrow::DataType.boolean
        when .byte?                      then Arrow::DataType.int8
        when .short?                     then Arrow::DataType.int16
        when .int?                       then Arrow::DataType.int32
        when .long?                      then Arrow::DataType.int64
        when .float?                     then Arrow::DataType.float32
        when .double?                    then Arrow::DataType.float64
        when .string?, .varchar?, .char? then Arrow::DataType.utf8_view
        when .binary?                    then Arrow::DataType.binary_view
        when .date?                      then Arrow::DataType.date32
        when .timestamp?                 then Arrow::DataType.timestamp(time_unit || Arrow::TimeUnit::Nanosecond, "UTC")
        else                                  raise UnsupportedError.new("Unsupported ORC type: #{orc_type.kind}")
        end
      end
    end

    # Pure-Crystal Apache ORC v0.12 columnar file writer (aliased as `Arrow::ORC::Writer`).
    #
    # Buffers incoming `Arrow::RecordBatch`es into stripes, writes `ROW_INDEX`
    # statistics and seek positions per row group, automatically selects
    # `DICTIONARY_V2` vs `DIRECT_V2` for strings, and emits compressed `FileMetadata`,
    # `Footer`, and `PostScript` trailers on `#close`.
    #
    # ```
    # opts = Arrow::ORC::WriterOptions.new(compression: Arrow::ORC::CompressionKind::Snappy)
    # bytes = Arrow::ORC::Writer.write_batches([batch], schema, opts, pool)
    #
    # # Or stream batches incrementally to an IO:
    # io = IO::Memory.new
    # writer = Arrow::ORC::Writer.new(io, schema, opts, pool)
    # begin
    #   writer.write_batch(batch)
    # ensure
    #   writer.close
    # end
    # ```
    class OrcWriter
      # Arrow schema of the ORC file being written.
      getter schema : Arrow::Schema

      # Active writer configuration options.
      getter options : WriterOptions

      # Total number of rows accepted via `#write_batch` so far.
      getter rows_written : Int64 = 0_i64

      # Returns `true` once `#close` has flushed the final stripe and written the file trailer.
      getter? closed : Bool = false

      @io : IO
      @pool : Arrow::MemoryPool
      @orc_types : Array(OrcType)
      @stripes : Array(StripeInformation)
      @stripe_stats : Array(StripeStatistics)
      @file_stats : Array(ColumnStatistics)
      @buffered_batches : Array(Arrow::RecordBatch)
      @buffered_rows : Int32 = 0
      @current_offset : UInt64 = 0_u64
      @comp_scratch : CompressionScratch? = nil

      # Opens a new ORC writer targeting `io` with `schema`, `options`, and `pool`,
      # immediately writing the 3-byte `"ORC"` file header magic.
      def initialize(
        @io : IO,
        @schema : Arrow::Schema,
        @options : WriterOptions = WriterOptions.new,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        @orc_types = OrcSchemaMapper.to_orc_types(@schema)
        @stripes = [] of StripeInformation
        @stripe_stats = [] of StripeStatistics
        @file_stats = Array(ColumnStatistics).new(@schema.size + 1) { ColumnStatistics.new }
        @buffered_batches = [] of Arrow::RecordBatch

        @io.write(ORC_MAGIC)
        @current_offset = ORC_MAGIC.size.to_u64
      end

      # Appends all active rows of `batch` to the ORC stream (compacting any
      # selection vector and flushing full stripes automatically). Returns rows written.
      def write_batch(batch : Arrow::RecordBatch) : Int64
        raise FormatError.new("OrcWriter is already closed") if @closed
        n = batch.row_count
        return 0_i64 if n == 0

        # Materialize selection vector if filtered so stripe columns are dense
        dense = if batch.filtered?
                  Arrow::Kernels.compact(batch, @pool)
                else
                  batch.retain
                end

        begin
          pos = 0
          while pos < n
            space = @options.stripe_rows - @buffered_rows
            take = Math.min(space, n - pos)
            slice = (pos == 0 && take == n) ? dense.retain : dense.slice(pos, take)
            @buffered_batches << slice
            @buffered_rows += take
            pos += take
            flush_stripe if @buffered_rows >= @options.stripe_rows
          end
        ensure
          dense.release
        end

        @rows_written += n.to_i64
        n.to_i64
      end

      # Flushes any buffered batches into a completed ORC stripe.
      def flush_stripe : Nil
        return if @buffered_rows == 0

        merged = if @buffered_batches.size == 1
                   @buffered_batches.pop
                 else
                   m = Arrow::Kernels.concat_batches(@buffered_batches, @schema, @pool)
                   @buffered_batches.each(&.release)
                   @buffered_batches.clear
                   m
                 end
        @buffered_rows = 0

        begin
          write_stripe_batch(merged)
        ensure
          merged.release
        end
      end

      # Flushes any remaining rows and writes the ORC `FileMetadata`, `Footer`,
      # `PostScript`, and 1-byte postscript length trailer.
      def close : Nil
        return if @closed
        begin
          flush_stripe
          @closed = true

          content_length = @current_offset - ORC_MAGIC.size.to_u64

          # 1. Write compressed FileMetadata (stripe statistics)
          file_meta = FileMetadata.new(@stripe_stats)
          meta_bytes = CompressionChunkCodec.compress_stream(file_meta.encode, @options.compression, @options.compression_block_size)
          @io.write(meta_bytes) unless meta_bytes.empty?

          # 2. Write compressed Footer
          user_meta = {} of String => Bytes
          if tu = OrcSchemaMapper.encode_time_units(@schema)
            user_meta[OrcSchemaMapper::TIME_UNIT_META_KEY] = tu
          end
          footer = Footer.new(
            header_length: ORC_MAGIC.size.to_u64,
            content_length: content_length,
            stripes: @stripes,
            types: @orc_types,
            metadata: user_meta,
            number_of_rows: @rows_written.to_u64,
            statistics: @file_stats,
            row_index_stride: @options.row_index_stride.to_u32,
          )
          footer_bytes = CompressionChunkCodec.compress_stream(footer.encode, @options.compression, @options.compression_block_size)
          @io.write(footer_bytes)

          # 3. Write uncompressed PostScript
          ps = PostScript.new(
            footer_length: footer_bytes.size.to_u64,
            compression: @options.compression,
            compression_block_size: @options.compression_block_size.to_u64,
            version: [0_u32, 12_u32],
            metadata_length: meta_bytes.size.to_u64,
            writer_version: 6_u32,
            magic: "ORC",
          )
          ps_bytes = ps.encode
          raise FormatError.new("ORC PostScript exceeds 255 bytes (#{ps_bytes.size})") if ps_bytes.size > 255
          @io.write(ps_bytes)

          # 4. Write 1-byte postscript length
          @io.write_byte(ps_bytes.size.to_u8)
        ensure
          if sc = @comp_scratch
            @comp_scratch = nil
            sc.release
          end
        end
      end

      private def acquire_comp_scratch : CompressionScratch
        @comp_scratch ||= CompressionScratch.acquire
      end

      # Encodes `batches` into an in-memory ORC file byte slice.
      def self.write_batches(
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        options : WriterOptions = WriterOptions.new,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Bytes
        io = IO::Memory.new
        writer = new(io, schema, options, pool)
        begin
          batches.each { |b| writer.write_batch(b) }
        ensure
          writer.close
        end
        io.to_slice
      end

      # Encodes `batches` directly to an `ObjectStore` at `path` and returns total rows written.
      #
      # ```
      # store = ObjectStore::MemoryObjectStore.new
      # rows = Arrow::ORC::Writer.write_to_store(store, "data.orc", [batch], schema, pool: pool)
      # ```
      def self.write_to_store(
        store : ::ObjectStore,
        path : String,
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        options : WriterOptions = WriterOptions.new,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64
        rows = 0_i64
        store.open_write(path) do |io|
          writer = new(io, schema, options, pool)
          begin
            batches.each { |b| rows += writer.write_batch(b) }
          ensure
            writer.close
          end
        end
        rows
      end

      private def write_stripe_batch(batch : Arrow::RecordBatch) : Nil
        n_rows = batch.row_count
        stride = @options.row_index_stride
        num_rgs = (n_rows + stride - 1) // stride

        stripe_offset = @current_offset
        index_streams = [] of {StreamInfo, Bytes}
        data_streams = [] of {StreamInfo, Bytes}
        col_encodings = Array(ColumnEncoding).new(@schema.size + 1)
        col_encodings << ColumnEncoding.new(ColumnEncodingKind::Direct) # col 0 = root struct

        stripe_col_stats = Array(ColumnStatistics).new(@schema.size + 1)
        root_stat = ColumnStatistics.new(number_of_values: n_rows.to_u64, has_null: false)
        stripe_col_stats << root_stat
        @file_stats[0].merge!(root_stat)

        @schema.fields.each_with_index do |field, ci|
          col_id = (ci + 1).to_u32
          col = batch[ci]
          enc, col_stat, row_index, col_data_streams = encode_column_for_stripe(col, field.data_type, col_id, n_rows, stride, num_rgs)

          col_encodings << enc
          stripe_col_stats << col_stat
          @file_stats[ci + 1].merge!(col_stat)

          # Compress ROW_INDEX stream
          ri_bytes = CompressionChunkCodec.compress_stream(row_index.encode, @options.compression, @options.compression_block_size)
          index_streams << {StreamInfo.new(StreamKind::RowIndex, col_id, ri_bytes.size.to_u64), ri_bytes}

          col_data_streams.each { |ds| data_streams << ds }
        end

        # Emit index streams first, then data streams, then StripeFooter
        all_stream_infos = Array(StreamInfo).new(index_streams.size + data_streams.size)
        index_length = 0_u64
        index_streams.each do |info, bytes|
          @io.write(bytes) unless bytes.empty?
          index_length += bytes.size.to_u64
          all_stream_infos << info
        end

        data_length = 0_u64
        data_streams.each do |info, bytes|
          @io.write(bytes) unless bytes.empty?
          data_length += bytes.size.to_u64
          all_stream_infos << info
        end

        sf = StripeFooter.new(streams: all_stream_infos, columns: col_encodings, writer_timezone: "UTC")
        sf_bytes = CompressionChunkCodec.compress_stream(sf.encode, @options.compression, @options.compression_block_size)
        @io.write(sf_bytes)

        footer_length = sf_bytes.size.to_u64
        @stripes << StripeInformation.new(
          offset: stripe_offset,
          index_length: index_length,
          data_length: data_length,
          footer_length: footer_length,
          number_of_rows: n_rows.to_u64,
        )
        @stripe_stats << StripeStatistics.new(stripe_col_stats)
        @current_offset += index_length + data_length + footer_length
      end

      private def encode_column_for_stripe(
        col : Arrow::ColumnArray,
        dt : Arrow::DataType,
        col_id : UInt32,
        n_rows : Int32,
        stride : Int32,
        num_rgs : Int32,
      ) : {ColumnEncoding, ColumnStatistics, RowIndex, Array({StreamInfo, Bytes})}
        has_any_null = col.null_count > 0
        comp = @options.compression
        bsize = @options.compression_block_size

        present_bytes : Bytes? = nil
        present_positions : Array(Array(UInt64))? = nil
        if has_any_null
          rg_row_starts = Array(Int32).new(num_rgs) { |rg| rg * stride }
          if (v = col.validity) && (v.bit_offset & 7) == 0
            pb, ppos = encode_continuous_boolean_stream_from_lsb_bitmap(
              v.buffer.data_ptr + (v.bit_offset >> 3),
              n_rows,
              rg_row_starts,
              comp,
              bsize,
            )
          else
            pb, ppos = encode_continuous_boolean_stream(n_rows, rg_row_starts, comp, bsize) { |i| col.valid?(i) }
          end
          present_bytes = pb
          present_positions = ppos
        end

        stripe_stat = ColumnStatistics.new
        ri_entries = Array(RowIndexEntry).new(num_rgs)
        out_streams = [] of {StreamInfo, Bytes}

        case dt.kind
        when .boolean?
          arr = col.as(Arrow::BooleanArray)
          all_bools = Array(Bool).new(n_rows - col.null_count)
          rg_bool_starts = Array(Int32).new(num_rgs)
          rg_stats = Array(ColumnStatistics).new(num_rgs)

          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            rg_bool_starts << all_bools.size
            true_c = 0_u64
            non_null_c = 0_u64
            rg_has_null = false
            rg_len.times do |k|
              idx = rg_start + k
              if arr.null?(idx)
                rg_has_null = true
              else
                v = arr.raw_value(idx)
                all_bools << v
                non_null_c += 1_u64
                true_c += 1_u64 if v
              end
            end
            rg_stat = ColumnStatistics.new(
              number_of_values: non_null_c,
              bucket_statistics: BucketStatistics.new([true_c]),
              has_null: rg_has_null,
            )
            stripe_stat.merge!(rg_stat)
            rg_stats << rg_stat
          end

          db, data_positions = encode_continuous_boolean_stream(all_bools.size, rg_bool_starts, comp, bsize) { |i| all_bools[i] }
          num_rgs.times do |rg|
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            positions.concat(data_positions[rg])
            ri_entries << RowIndexEntry.new(positions, rg_stats[rg])
          end

          if pb = present_bytes
            out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
          end
          out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
          {ColumnEncoding.new(ColumnEncodingKind::Direct), stripe_stat, RowIndex.new(ri_entries), out_streams}
        when .int8?
          arr = col.as(Arrow::Int8Array)
          data_io = IO::Memory.new
          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: true)
            vals = IO::Memory.new(rg_len)
            min_v : Int64? = nil
            max_v : Int64? = nil
            sum_v = 0_i64
            non_null_c = 0_u64
            rg_has_null = false
            rg_len.times do |k|
              idx = rg_start + k
              if arr.null?(idx)
                rg_has_null = true
              else
                v = arr.raw_value(idx)
                vals.write_byte(v.to_u8!)
                v64 = v.to_i64
                min_v = min_v.nil? || v64 < min_v ? v64 : min_v
                max_v = max_v.nil? || v64 > max_v ? v64 : max_v
                sum_v &+= v64
                non_null_c += 1_u64
              end
            end
            raw_io = IO::Memory.new
            ByteRle.encode(vals.to_slice, raw_io)
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_io.to_slice, comp, bsize)
            rg_stat = ColumnStatistics.new(
              number_of_values: non_null_c,
              int_statistics: non_null_c > 0 ? IntegerStatistics.new(min_v, max_v, sum_v) : nil,
              has_null: rg_has_null,
            )
            stripe_stat.merge!(rg_stat)
            ri_entries << RowIndexEntry.new(positions, rg_stat)
          end
          if pb = present_bytes
            out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
          end
          db = data_io.to_slice
          out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
          {ColumnEncoding.new(ColumnEncodingKind::Direct), stripe_stat, RowIndex.new(ri_entries), out_streams}
        when .int16?, .int32?, .int64?, .date32?
          data_io = IO::Memory.new
          vals = Array(Int64).new(stride)
          raw_io = IO::Memory.new(stride * 2)
          sc = comp.none? ? nil : acquire_comp_scratch
          validity = col.validity
          v_aligned = has_any_null && !validity.nil? && (validity.bit_offset & 7) == 0
          v_bytes = v_aligned ? (validity.not_nil!.buffer.data_ptr + (validity.not_nil!.bit_offset >> 3)) : Pointer(UInt8).null

          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: true)
            vals.clear
            min_v = Int64::MAX
            max_v = Int64::MIN
            sum_v = 0_i64
            rg_has_null = false

            case col
            when Arrow::Int64Array
              ptr = col.values_ptr
              if !has_any_null
                rg_len.times do |k|
                  v64 = ptr[rg_start + k]
                  vals << v64
                  min_v = v64 if v64 < min_v
                  max_v = v64 if v64 > max_v
                  sum_v &+= v64
                end
              else
                rg_len.times do |k|
                  idx = rg_start + k
                  is_valid = v_aligned ? (((v_bytes[idx >> 3] >> (idx & 7)) & 1_u8) != 0_u8) : col.valid?(idx)
                  if !is_valid
                    rg_has_null = true
                  else
                    v64 = ptr[idx]
                    vals << v64
                    min_v = v64 if v64 < min_v
                    max_v = v64 if v64 > max_v
                    sum_v &+= v64
                  end
                end
              end
            when Arrow::Int32Array
              ptr = col.values_ptr
              rg_len.times do |k|
                idx = rg_start + k
                is_valid = !has_any_null || (v_aligned ? (((v_bytes[idx >> 3] >> (idx & 7)) & 1_u8) != 0_u8) : col.valid?(idx))
                if !is_valid
                  rg_has_null = true
                else
                  v64 = ptr[idx].to_i64
                  vals << v64
                  min_v = v64 if v64 < min_v
                  max_v = v64 if v64 > max_v
                  sum_v &+= v64
                end
              end
            else
              rg_len.times do |k|
                idx = rg_start + k
                if col.null?(idx)
                  rg_has_null = true
                else
                  v64 = extract_int64(col, idx)
                  vals << v64
                  min_v = v64 if v64 < min_v
                  max_v = v64 if v64 > max_v
                  sum_v &+= v64
                end
              end
            end

            raw_io.clear
            IntegerRleV2.encode(vals, signed: true, io: raw_io)
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_io.to_slice, comp, bsize, sc)

            rg_stat = if dt.kind.date32?
                        ColumnStatistics.new(
                          number_of_values: vals.size.to_u64,
                          date_statistics: vals.empty? ? nil : DateStatistics.new(min_v.to_i32, max_v.to_i32),
                          has_null: rg_has_null,
                        )
                      else
                        ColumnStatistics.new(
                          number_of_values: vals.size.to_u64,
                          int_statistics: vals.empty? ? nil : IntegerStatistics.new(min_v, max_v, sum_v),
                          has_null: rg_has_null,
                        )
                      end
            stripe_stat.merge!(rg_stat)
            ri_entries << RowIndexEntry.new(positions, rg_stat)
          end
          if pb = present_bytes
            out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
          end
          db = data_io.to_slice
          out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
          {ColumnEncoding.new(ColumnEncodingKind::DirectV2), stripe_stat, RowIndex.new(ri_entries), out_streams}
        when .float32?
          arr = col.as(Arrow::Float32Array)
          ptr = arr.values_ptr
          data_io = IO::Memory.new
          raw_buf = Slice(Float32).new(stride)
          raw_ptr = raw_buf.to_unsafe
          sc = comp.none? ? nil : acquire_comp_scratch
          validity = arr.validity
          v_aligned = has_any_null && !validity.nil? && (validity.bit_offset & 7) == 0
          v_bytes = v_aligned ? (validity.not_nil!.buffer.data_ptr + (validity.not_nil!.bit_offset >> 3)) : Pointer(UInt8).null

          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: false)
            has_val = false
            min_v = 0.0
            max_v = 0.0
            sum_v = 0.0
            out_c = 0
            rg_has_null = false
            rg_len.times do |k|
              idx = rg_start + k
              is_valid = !has_any_null || (v_aligned ? (((v_bytes[idx >> 3] >> (idx & 7)) & 1_u8) != 0_u8) : arr.valid?(idx))
              if !is_valid
                rg_has_null = true
              else
                v = ptr[idx]
                raw_ptr[out_c] = v
                out_c += 1
                v64 = v.to_f64
                unless v64.nan?
                  if !has_val
                    min_v = v64; max_v = v64; has_val = true
                  elsif v64 < min_v
                    min_v = v64
                  elsif v64 > max_v
                    max_v = v64
                  end
                  sum_v += v64
                end
              end
            end
            raw_slice = Bytes.new(raw_ptr.as(Pointer(UInt8)), out_c * 4)
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_slice, comp, bsize, sc)
            rg_stat = ColumnStatistics.new(
              number_of_values: out_c.to_u64,
              double_statistics: has_val ? DoubleStatistics.new(min_v, max_v, sum_v) : nil,
              has_null: rg_has_null,
            )
            stripe_stat.merge!(rg_stat)
            ri_entries << RowIndexEntry.new(positions, rg_stat)
          end
          if pb = present_bytes
            out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
          end
          db = data_io.to_slice
          out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
          {ColumnEncoding.new(ColumnEncodingKind::Direct), stripe_stat, RowIndex.new(ri_entries), out_streams}
        when .float64?
          arr = col.as(Arrow::Float64Array)
          ptr = arr.values_ptr
          data_io = IO::Memory.new
          raw_buf = Slice(Float64).new(stride)
          raw_ptr = raw_buf.to_unsafe
          sc = comp.none? ? nil : acquire_comp_scratch
          validity = arr.validity
          v_aligned = has_any_null && !validity.nil? && (validity.bit_offset & 7) == 0
          v_bytes = v_aligned ? (validity.not_nil!.buffer.data_ptr + (validity.not_nil!.bit_offset >> 3)) : Pointer(UInt8).null

          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: false)
            has_val = false
            min_v = 0.0
            max_v = 0.0
            sum_v = 0.0
            out_c = 0
            rg_has_null = false
            if !has_any_null
              rg_len.times do |k|
                v = ptr[rg_start + k]
                unless v.nan?
                  if !has_val
                    min_v = v; max_v = v; has_val = true
                  elsif v < min_v
                    min_v = v
                  elsif v > max_v
                    max_v = v
                  end
                  sum_v += v
                end
              end
              out_c = rg_len
              raw_slice = Bytes.new((ptr + rg_start).as(Pointer(UInt8)), out_c * 8)
              CompressionChunkCodec.write_compressed_chunks(data_io, raw_slice, comp, bsize, sc)
            else
              rg_len.times do |k|
                idx = rg_start + k
                is_valid = v_aligned ? (((v_bytes[idx >> 3] >> (idx & 7)) & 1_u8) != 0_u8) : arr.valid?(idx)
                if !is_valid
                  rg_has_null = true
                else
                  v = ptr[idx]
                  raw_ptr[out_c] = v
                  out_c += 1
                  unless v.nan?
                    if !has_val
                      min_v = v; max_v = v; has_val = true
                    elsif v < min_v
                      min_v = v
                    elsif v > max_v
                      max_v = v
                    end
                    sum_v += v
                  end
                end
              end
              raw_slice = Bytes.new(raw_ptr.as(Pointer(UInt8)), out_c * 8)
              CompressionChunkCodec.write_compressed_chunks(data_io, raw_slice, comp, bsize, sc)
            end
            rg_stat = ColumnStatistics.new(
              number_of_values: out_c.to_u64,
              double_statistics: has_val ? DoubleStatistics.new(min_v, max_v, sum_v) : nil,
              has_null: rg_has_null,
            )
            stripe_stat.merge!(rg_stat)
            ri_entries << RowIndexEntry.new(positions, rg_stat)
          end
          if pb = present_bytes
            out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
          end
          db = data_io.to_slice
          out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
          {ColumnEncoding.new(ColumnEncodingKind::Direct), stripe_stat, RowIndex.new(ri_entries), out_streams}
        when .timestamp?
          arr = col.as(Arrow::Int64Array)
          unit = dt.time_unit || Arrow::TimeUnit::Nanosecond
          data_io = IO::Memory.new
          sec_io = IO::Memory.new
          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: true)
            record_stream_pos(positions, comp, sec_io.size.to_u64, is_rle: true)

            secs_arr = Array(Int64).new(rg_len)
            nanos_arr = Array(Int64).new(rg_len)
            min_ms : Int64? = nil
            max_ms : Int64? = nil
            rg_has_null = false

            rg_len.times do |k|
              idx = rg_start + k
              if arr.null?(idx)
                rg_has_null = true
              else
                raw_ts = arr.raw_value(idx)
                unix_ns = to_unix_nanos(raw_ts, unit)
                orc_sec, ns = TimestampCodec.split_unix_nanos(unix_ns)
                secs_arr << orc_sec
                nanos_arr << TimestampCodec.encode_nanos(ns)
                ms = unix_ns >= 0 ? (unix_ns // 1_000_000_i64) : ((unix_ns - 999_999_i64) // 1_000_000_i64)
                min_ms = min_ms.nil? || ms < min_ms ? ms : min_ms
                max_ms = max_ms.nil? || ms > max_ms ? ms : max_ms
              end
            end

            raw_d = IO::Memory.new
            IntegerRleV2.encode(secs_arr, signed: true, io: raw_d)
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_d.to_slice, comp, bsize)

            raw_s = IO::Memory.new
            IntegerRleV2.encode(nanos_arr, signed: false, io: raw_s)
            CompressionChunkCodec.write_compressed_chunks(sec_io, raw_s.to_slice, comp, bsize)

            rg_stat = ColumnStatistics.new(
              number_of_values: secs_arr.size.to_u64,
              timestamp_statistics: secs_arr.empty? ? nil : TimestampStatistics.new(min_ms, max_ms),
              has_null: rg_has_null,
            )
            stripe_stat.merge!(rg_stat)
            ri_entries << RowIndexEntry.new(positions, rg_stat)
          end
          if pb = present_bytes
            out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
          end
          db = data_io.to_slice
          sb = sec_io.to_slice
          out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
          out_streams << {StreamInfo.new(StreamKind::Secondary, col_id, sb.size.to_u64), sb}
          {ColumnEncoding.new(ColumnEncodingKind::DirectV2), stripe_stat, RowIndex.new(ri_entries), out_streams}
        when .utf8_view?
          encode_string_column(col.as(Arrow::Utf8ViewArray), col_id, n_rows, stride, num_rgs, present_bytes, present_positions)
        when .binary_view?
          encode_binary_column(col.as(Arrow::BinaryViewArray), col_id, n_rows, stride, num_rgs, present_bytes, present_positions)
        else
          raise UnsupportedError.new("Unsupported ORC writer column type: #{dt}")
        end
      end

      private struct StringDictSlot
        property hash : UInt64
        property offset : Int32
        property len : Int32
        property id : Int32

        def initialize(@hash = 0_u64, @offset = 0, @len = 0, @id = -1)
        end
      end

      private def encode_string_column(
        arr : Arrow::Utf8ViewArray,
        col_id : UInt32,
        n_rows : Int32,
        stride : Int32,
        num_rgs : Int32,
        present_bytes : Bytes?,
        present_positions : Array(Array(UInt64))?,
      ) : {ColumnEncoding, ColumnStatistics, RowIndex, Array({StreamInfo, Bytes})}
        comp = @options.compression
        bsize = @options.compression_block_size
        sc = comp.none? ? nil : acquire_comp_scratch
        non_null_total = n_rows - arr.null_count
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
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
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
                        min_str = String.new(Bytes.new(dbuf_s + dict_offsets[rg_min_id], dict_lens[rg_min_id].to_i32))
                        max_str = String.new(Bytes.new(dbuf_s + dict_offsets[rg_max_id], dict_lens[rg_max_id].to_i32))
                        ColumnStatistics.new(
                          number_of_values: rg_count.to_u64,
                          string_statistics: StringStatistics.new(min_str, max_str, rg_sum_len),
                          has_null: rg_has_null,
                        )
                      end
            rg_stats_dict << rg_stat
          end
        end

        stripe_stat = ColumnStatistics.new
        ri_entries = Array(RowIndexEntry).new(num_rgs)
        out_streams = [] of {StreamInfo, Bytes}

        if use_dict
          dict_len_raw = IO::Memory.new(dict_size * 2 + 16)
          IntegerRleV2.encode(dict_lens, signed: false, io: dict_len_raw)

          dd_io = IO::Memory.new(dict_data_raw.bytesize + 16)
          CompressionChunkCodec.write_compressed_chunks(dd_io, dict_data_raw.to_slice, comp, bsize, sc)
          dict_data_bytes = dd_io.to_slice

          dl_io = IO::Memory.new(dict_len_raw.bytesize + 16)
          CompressionChunkCodec.write_compressed_chunks(dl_io, dict_len_raw.to_slice, comp, bsize, sc)
          dict_len_bytes = dl_io.to_slice

          data_io = IO::Memory.new
          raw_idx = IO::Memory.new(stride)
          idx_cursor = 0
          num_rgs.times do |rg|
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: true)

            rg_count = rg_idx_counts[rg]
            raw_idx.clear
            if rg_count > 0
              IntegerRleV2.encode(all_indices[idx_cursor, rg_count], signed: false, io: raw_idx)
              idx_cursor += rg_count
            end
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_idx.to_slice, comp, bsize, sc)

            rg_stat = rg_stats_dict[rg]
            stripe_stat.merge!(rg_stat)
            ri_entries << RowIndexEntry.new(positions, rg_stat)
          end

          if pb = present_bytes
            out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
          end
          db = data_io.to_slice
          out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
          out_streams << {StreamInfo.new(StreamKind::DictionaryData, col_id, dict_data_bytes.size.to_u64), dict_data_bytes}
          out_streams << {StreamInfo.new(StreamKind::Length, col_id, dict_len_bytes.size.to_u64), dict_len_bytes}
          {
            ColumnEncoding.new(ColumnEncodingKind::DictionaryV2, dict_size.to_u32),
            stripe_stat,
            RowIndex.new(ri_entries),
            out_streams,
          }
        else
          # DIRECT_V2: DATA (raw UTF-8 bytes) + LENGTH (RLEv2 unsigned byte lengths)
          data_io = IO::Memory.new
          len_io = IO::Memory.new
          raw_buf = Bytes.new(stride * 32)
          raw_ptr = raw_buf.to_unsafe
          raw_cap = raw_buf.size
          raw_len_io = IO::Memory.new(stride * 2)
          lens = Slice(Int64).new(stride)
          lens_ptr = lens.to_unsafe

          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: false)
            record_stream_pos(positions, comp, len_io.size.to_u64, is_rle: true)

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
                  new_cap = Math.max(raw_cap * 2, raw_pos + slen)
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

            CompressionChunkCodec.write_compressed_chunks(data_io, Bytes.new(raw_ptr, raw_pos), comp, bsize, sc)
            raw_len_io.clear
            IntegerRleV2.encode(lens[0, lens_c], signed: false, io: raw_len_io)
            CompressionChunkCodec.write_compressed_chunks(len_io, raw_len_io.to_slice, comp, bsize, sc)

            rg_stat = ColumnStatistics.new(
              number_of_values: lens_c.to_u64,
              string_statistics: has_val ? StringStatistics.new(String.new(Bytes.new(min_ptr, min_len)), String.new(Bytes.new(max_ptr, max_len)), sum_len) : nil,
              has_null: rg_has_null,
            )
            stripe_stat.merge!(rg_stat)
            ri_entries << RowIndexEntry.new(positions, rg_stat)
          end

          if pb = present_bytes
            out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
          end
          db = data_io.to_slice
          lb = len_io.to_slice
          out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
          out_streams << {StreamInfo.new(StreamKind::Length, col_id, lb.size.to_u64), lb}
          {
            ColumnEncoding.new(ColumnEncodingKind::DirectV2),
            stripe_stat,
            RowIndex.new(ri_entries),
            out_streams,
          }
        end
      end

      private def encode_binary_column(
        arr : Arrow::BinaryViewArray,
        col_id : UInt32,
        n_rows : Int32,
        stride : Int32,
        num_rgs : Int32,
        present_bytes : Bytes?,
        present_positions : Array(Array(UInt64))?,
      ) : {ColumnEncoding, ColumnStatistics, RowIndex, Array({StreamInfo, Bytes})}
        comp = @options.compression
        bsize = @options.compression_block_size
        stripe_stat = ColumnStatistics.new
        ri_entries = Array(RowIndexEntry).new(num_rgs)
        out_streams = [] of {StreamInfo, Bytes}
        data_io = IO::Memory.new
        len_io = IO::Memory.new

        num_rgs.times do |rg|
          rg_start = rg * stride
          rg_len = Math.min(stride, n_rows - rg_start)
          positions = [] of UInt64
          if ppos = present_positions
            positions.concat(ppos[rg])
          end
          record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: false)
          record_stream_pos(positions, comp, len_io.size.to_u64, is_rle: true)

          raw_bytes_io = IO::Memory.new
          lens = Array(Int64).new(rg_len)
          sum_len = 0_i64
          rg_has_null = false

          rg_len.times do |k|
            idx = rg_start + k
            if arr.null?(idx)
              rg_has_null = true
            else
              b = arr.raw_bytes(idx)
              raw_bytes_io.write(b) unless b.empty?
              lens << b.size.to_i64
              sum_len &+= b.size.to_i64
            end
          end

          CompressionChunkCodec.write_compressed_chunks(data_io, raw_bytes_io.to_slice, comp, bsize)
          raw_len_io = IO::Memory.new
          IntegerRleV2.encode(lens, signed: false, io: raw_len_io)
          CompressionChunkCodec.write_compressed_chunks(len_io, raw_len_io.to_slice, comp, bsize)

          rg_stat = ColumnStatistics.new(
            number_of_values: lens.size.to_u64,
            binary_statistics: BinaryStatistics.new(sum_len),
            has_null: rg_has_null,
          )
          stripe_stat.merge!(rg_stat)
          ri_entries << RowIndexEntry.new(positions, rg_stat)
        end

        if pb = present_bytes
          out_streams << {StreamInfo.new(StreamKind::Present, col_id, pb.size.to_u64), pb}
        end
        db = data_io.to_slice
        lb = len_io.to_slice
        out_streams << {StreamInfo.new(StreamKind::Data, col_id, db.size.to_u64), db}
        out_streams << {StreamInfo.new(StreamKind::Length, col_id, lb.size.to_u64), lb}
        {
          ColumnEncoding.new(ColumnEncodingKind::DirectV2),
          stripe_stat,
          RowIndex.new(ri_entries),
          out_streams,
        }
      end

      # Fast byte-aligned LSB-to-MSB bitmap conversion for PRESENT / Boolean streams.
      private def encode_continuous_boolean_stream_from_lsb_bitmap(
        lsb_ptr : Pointer(UInt8),
        total_bits : Int32,
        rg_bit_starts : Array(Int32),
        comp : CompressionKind,
        bsize : Int32,
      ) : {Bytes, Array(Array(UInt64))}
        if total_bits == 0
          empty_pos = comp.none? ? [0_u64, 0_u64, 0_u64] : [0_u64, 0_u64, 0_u64, 0_u64]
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

        encode_packed_boolean_bytes(packed, total_bits, rg_bit_starts, comp, bsize)
      end

      # Encodes a stripe-wide continuous `BooleanRle` stream (for `PRESENT` or `Boolean` `DATA`),
      # computing exact Apache ORC v1 spec `RowIndexEntry.positions` for each row group:
      # - compressed: `[chunk_offset, decompressed_offset, byte_rle_offset, bit_offset]`
      # - uncompressed: `[raw_offset, byte_rle_offset, bit_offset]`
      private def encode_continuous_boolean_stream(
        total_bits : Int32,
        rg_bit_starts : Array(Int32),
        comp : CompressionKind,
        bsize : Int32,
        & : Int32 -> Bool
      ) : {Bytes, Array(Array(UInt64))}
        if total_bits == 0
          empty_pos = comp.none? ? [0_u64, 0_u64, 0_u64] : [0_u64, 0_u64, 0_u64, 0_u64]
          return {Bytes.empty, Array(Array(UInt64)).new(rg_bit_starts.size) { empty_pos.dup }}
        end

        num_bytes = (total_bits + 7) >> 3
        packed = Bytes.new(num_bytes, 0_u8)
        total_bits.times do |i|
          if yield i
            packed[i >> 3] |= (0x80_u8 >> (i & 7))
          end
        end

        encode_packed_boolean_bytes(packed, total_bits, rg_bit_starts, comp, bsize)
      end

      private def encode_packed_boolean_bytes(
        packed : Bytes,
        total_bits : Int32,
        rg_bit_starts : Array(Int32),
        comp : CompressionKind,
        bsize : Int32,
      ) : {Bytes, Array(Array(UInt64))}
        sc = comp.none? ? nil : acquire_comp_scratch
        raw_io = IO::Memory.new(packed.size + 8)
        runs = ByteRle.encode_tracked(packed, raw_io)
        raw_bytes = raw_io.to_slice

        comp_io = IO::Memory.new(raw_bytes.size + 16)
        chunks = CompressionChunkCodec.write_compressed_chunks_tracked(comp_io, raw_bytes, comp, bsize, sc)
        comp_bytes = comp_io.to_slice

        positions_per_rg = Array(Array(UInt64)).new(rg_bit_starts.size)
        run_idx = 0
        chunk_idx = 0

        rg_bit_starts.each do |bit_start|
          if bit_start >= total_bits
            if comp.none?
              positions_per_rg << [raw_bytes.size.to_u64, 0_u64, 0_u64]
            else
              positions_per_rg << [comp_bytes.size.to_u64, 0_u64, 0_u64, 0_u64]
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

          if comp.none?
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

      @[AlwaysInline]
      private def record_stream_pos(positions : Array(UInt64), comp : CompressionKind, offset : UInt64, is_rle : Bool) : Nil
        positions << offset
        positions << 0_u64 unless comp.none?
        positions << 0_u64 if is_rle
      end

      @[AlwaysInline]
      private def extract_int64(col : Arrow::ColumnArray, idx : Int32) : Int64
        case col
        when Arrow::Int16Array then col.raw_value(idx).to_i64
        when Arrow::Int32Array then col.raw_value(idx).to_i64
        when Arrow::Int64Array then col.raw_value(idx)
        else                        raise UnsupportedError.new("Unexpected integer column class: #{col.class}")
        end
      end

      @[AlwaysInline]
      private def to_unix_nanos(raw : Int64, unit : Arrow::TimeUnit) : Int64
        case unit
        when .second?      then raw * 1_000_000_000_i64
        when .millisecond? then raw * 1_000_000_i64
        when .microsecond? then raw * 1_000_i64
        else                    raw
        end
      end
    end

    # Short alias for `OrcWriter`.
    alias Writer = OrcWriter
  end
end
