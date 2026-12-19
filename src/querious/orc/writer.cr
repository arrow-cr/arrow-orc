require "querious-columnar"
require "object-store"
require "./proto"
require "./compression"
require "./rle"

module Querious
  module Orc
    struct WriterOptions
      getter compression : CompressionKind
      getter compression_block_size : Int32
      getter stripe_rows : Int32
      getter row_index_stride : Int32
      getter dictionary_key_size_threshold : Float64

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

    # Maps between `Querious::Columnar::Schema` and ORC `Array(OrcType)`.
    module OrcSchemaMapper
      extend self

      TIME_UNIT_META_KEY = "querious.time_units"

      def to_orc_types(schema : Columnar::Schema) : Array(OrcType)
        types = Array(OrcType).new(schema.size + 1)
        subtypes = Array(UInt32).new(schema.size) { |i| (i + 1).to_u32 }
        names = schema.fields.map(&.name)
        types << OrcType.new(TypeKind::Struct, subtypes: subtypes, field_names: names)

        schema.fields.each do |f|
          types << OrcType.new(arrow_to_orc_kind(f.data_type))
        end
        types
      end

      def arrow_to_orc_kind(dt : Columnar::DataType) : TypeKind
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

      def to_arrow_schema(footer : Footer) : Columnar::Schema
        raise FormatError.new("ORC footer has no root type") if footer.types.empty?
        root = footer.types[0]
        raise FormatError.new("ORC root type must be STRUCT, got #{root.kind}") unless root.kind.struct?

        unit_overrides = parse_time_units(footer.metadata[TIME_UNIT_META_KEY]?)
        fields = Array(Columnar::Field).new(root.subtypes.size)
        root.subtypes.each_with_index do |col_id, idx|
          name = root.field_names[idx]? || "col_#{idx}"
          orc_type = footer.types[col_id.to_i32]
          dt = orc_to_arrow_type(orc_type, unit_overrides[idx]?)
          has_null = footer.statistics[col_id.to_i32]?.try(&.has_null?)
          nullable = has_null.nil? ? true : true # ORC columns are nullable by default in schema
          fields << Columnar::Field.new(name, dt, nullable: nullable)
        end
        Columnar::Schema.new(fields)
      end

      def encode_time_units(schema : Columnar::Schema) : Bytes?
        parts = [] of String
        schema.fields.each_with_index do |f, idx|
          if f.data_type.kind.timestamp?
            u = f.data_type.time_unit || Columnar::TimeUnit::Nanosecond
            parts << "#{idx}:#{u.value}"
          end
        end
        parts.empty? ? nil : parts.join(',').to_slice.dup
      end

      private def parse_time_units(raw : Bytes?) : Hash(Int32, Columnar::TimeUnit)
        res = {} of Int32 => Columnar::TimeUnit
        return res unless raw && !raw.empty?
        String.new(raw).split(',').each do |entry|
          pair = entry.split(':')
          next unless pair.size == 2
          res[pair[0].to_i32] = Columnar::TimeUnit.from_value(pair[1].to_u8)
        end
        res
      end

      private def orc_to_arrow_type(orc_type : OrcType, time_unit : Columnar::TimeUnit?) : Columnar::DataType
        case orc_type.kind
        when .boolean?                   then Columnar::DataType.boolean
        when .byte?                      then Columnar::DataType.int8
        when .short?                     then Columnar::DataType.int16
        when .int?                       then Columnar::DataType.int32
        when .long?                      then Columnar::DataType.int64
        when .float?                     then Columnar::DataType.float32
        when .double?                    then Columnar::DataType.float64
        when .string?, .varchar?, .char? then Columnar::DataType.utf8_view
        when .binary?                    then Columnar::DataType.binary_view
        when .date?                      then Columnar::DataType.date32
        when .timestamp?                 then Columnar::DataType.timestamp(time_unit || Columnar::TimeUnit::Nanosecond, "UTC")
        else                                  raise UnsupportedError.new("Unsupported ORC type: #{orc_type.kind}")
        end
      end
    end

    # Pure-Crystal Apache ORC v0.12 columnar file writer.
    class OrcWriter
      getter schema : Columnar::Schema
      getter options : WriterOptions
      getter rows_written : Int64 = 0_i64
      getter? closed : Bool = false

      @io : IO
      @pool : Columnar::MemoryPool
      @orc_types : Array(OrcType)
      @stripes : Array(StripeInformation)
      @stripe_stats : Array(StripeStatistics)
      @file_stats : Array(ColumnStatistics)
      @buffered_batches : Array(Columnar::RecordBatch)
      @buffered_rows : Int32 = 0
      @current_offset : UInt64 = 0_u64

      def initialize(
        @io : IO,
        @schema : Columnar::Schema,
        @options : WriterOptions = WriterOptions.new,
        @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      )
        @orc_types = OrcSchemaMapper.to_orc_types(@schema)
        @stripes = [] of StripeInformation
        @stripe_stats = [] of StripeStatistics
        @file_stats = Array(ColumnStatistics).new(@schema.size + 1) { ColumnStatistics.new }
        @buffered_batches = [] of Columnar::RecordBatch

        @io.write(ORC_MAGIC)
        @current_offset = ORC_MAGIC.size.to_u64
      end

      def write_batch(batch : Columnar::RecordBatch) : Int64
        raise FormatError.new("OrcWriter is already closed") if @closed
        n = batch.row_count
        return 0_i64 if n == 0

        # Materialize selection vector if filtered so stripe columns are dense
        dense = if batch.filtered?
                  Columnar::Kernels.compact(batch, @pool)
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

      def flush_stripe : Nil
        return if @buffered_rows == 0

        merged = if @buffered_batches.size == 1
                   @buffered_batches.pop
                 else
                   m = Columnar::Kernels.concat_batches(@buffered_batches, @schema, @pool)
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

      def close : Nil
        return if @closed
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
      end

      def self.write_batches(
        batches : Array(Columnar::RecordBatch),
        schema : Columnar::Schema,
        options : WriterOptions = WriterOptions.new,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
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

      def self.write_to_store(
        store : ::ObjectStore,
        path : String,
        batches : Array(Columnar::RecordBatch),
        schema : Columnar::Schema,
        options : WriterOptions = WriterOptions.new,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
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

      private def write_stripe_batch(batch : Columnar::RecordBatch) : Nil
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
        col : Columnar::ColumnArray,
        dt : Columnar::DataType,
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
          pb, ppos = encode_continuous_boolean_stream(n_rows, rg_row_starts, comp, bsize) { |i| col.valid?(i) }
          present_bytes = pb
          present_positions = ppos
        end

        stripe_stat = ColumnStatistics.new
        ri_entries = Array(RowIndexEntry).new(num_rgs)
        out_streams = [] of {StreamInfo, Bytes}

        case dt.kind
        when .boolean?
          arr = col.as(Columnar::BooleanArray)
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
          arr = col.as(Columnar::Int8Array)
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
          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: true)
            vals = Array(Int64).new(rg_len)
            min_v : Int64? = nil
            max_v : Int64? = nil
            sum_v = 0_i64
            rg_has_null = false
            rg_len.times do |k|
              idx = rg_start + k
              if col.null?(idx)
                rg_has_null = true
              else
                v64 = extract_int64(col, idx)
                vals << v64
                min_v = min_v.nil? || v64 < min_v ? v64 : min_v
                max_v = max_v.nil? || v64 > max_v ? v64 : max_v
                sum_v &+= v64
              end
            end
            raw_io = IO::Memory.new
            IntegerRleV2.encode(vals, signed: true, io: raw_io)
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_io.to_slice, comp, bsize)

            rg_stat = if dt.kind.date32?
                        ColumnStatistics.new(
                          number_of_values: vals.size.to_u64,
                          date_statistics: vals.empty? ? nil : DateStatistics.new(min_v.not_nil!.to_i32, max_v.not_nil!.to_i32),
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
          arr = col.as(Columnar::Float32Array)
          data_io = IO::Memory.new
          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: false)
            raw_io = IO::Memory.new(rg_len * 4)
            min_v : Float64? = nil
            max_v : Float64? = nil
            sum_v = 0.0
            non_null_c = 0_u64
            rg_has_null = false
            rg_len.times do |k|
              idx = rg_start + k
              if arr.null?(idx)
                rg_has_null = true
              else
                v = arr.raw_value(idx)
                raw_io.write_bytes(v, IO::ByteFormat::LittleEndian)
                v64 = v.to_f64
                unless v64.nan?
                  min_v = min_v.nil? || v64 < min_v ? v64 : min_v
                  max_v = max_v.nil? || v64 > max_v ? v64 : max_v
                  sum_v += v64
                end
                non_null_c += 1_u64
              end
            end
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_io.to_slice, comp, bsize)
            rg_stat = ColumnStatistics.new(
              number_of_values: non_null_c,
              double_statistics: (min_v && max_v) ? DoubleStatistics.new(min_v, max_v, sum_v) : nil,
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
          arr = col.as(Columnar::Float64Array)
          data_io = IO::Memory.new
          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: false)
            raw_io = IO::Memory.new(rg_len * 8)
            min_v : Float64? = nil
            max_v : Float64? = nil
            sum_v = 0.0
            non_null_c = 0_u64
            rg_has_null = false
            rg_len.times do |k|
              idx = rg_start + k
              if arr.null?(idx)
                rg_has_null = true
              else
                v = arr.raw_value(idx)
                raw_io.write_bytes(v, IO::ByteFormat::LittleEndian)
                unless v.nan?
                  min_v = min_v.nil? || v < min_v ? v : min_v
                  max_v = max_v.nil? || v > max_v ? v : max_v
                  sum_v += v
                end
                non_null_c += 1_u64
              end
            end
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_io.to_slice, comp, bsize)
            rg_stat = ColumnStatistics.new(
              number_of_values: non_null_c,
              double_statistics: (min_v && max_v) ? DoubleStatistics.new(min_v, max_v, sum_v) : nil,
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
          arr = col.as(Columnar::Int64Array)
          unit = dt.time_unit || Columnar::TimeUnit::Nanosecond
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
          encode_string_column(col.as(Columnar::Utf8ViewArray), col_id, n_rows, stride, num_rgs, present_bytes, present_positions)
        when .binary_view?
          encode_binary_column(col.as(Columnar::BinaryViewArray), col_id, n_rows, stride, num_rgs, present_bytes, present_positions)
        else
          raise UnsupportedError.new("Unsupported ORC writer column type: #{dt}")
        end
      end

      private def encode_string_column(
        arr : Columnar::Utf8ViewArray,
        col_id : UInt32,
        n_rows : Int32,
        stride : Int32,
        num_rgs : Int32,
        present_bytes : Bytes?,
        present_positions : Array(Array(UInt64))?,
      ) : {ColumnEncoding, ColumnStatistics, RowIndex, Array({StreamInfo, Bytes})}
        comp = @options.compression
        bsize = @options.compression_block_size
        non_null_total = n_rows - arr.null_count

        # Decide between DICTIONARY_V2 and DIRECT_V2 based on cardinality ratio
        dict_map = Hash(String, Int32).new
        dict_values = [] of String
        use_dict = false

        if non_null_total > 0 && @options.dictionary_key_size_threshold > 0.0
          max_distinct = Math.max(1, (non_null_total.to_f64 * @options.dictionary_key_size_threshold).to_i32)
          use_dict = true
          n_rows.times do |i|
            next if arr.null?(i)
            s = String.new(arr.raw_bytes(i))
            unless dict_map.has_key?(s)
              if dict_values.size >= max_distinct
                use_dict = false
                break
              end
              dict_map[s] = dict_values.size
              dict_values << s
            end
          end
        end

        stripe_stat = ColumnStatistics.new
        ri_entries = Array(RowIndexEntry).new(num_rgs)
        out_streams = [] of {StreamInfo, Bytes}

        if use_dict
          # DICTIONARY_V2: DICTIONARY_DATA (bytes) + LENGTH (RLEv2 unsigned) + DATA (RLEv2 unsigned indices)
          dict_data_raw = IO::Memory.new
          dict_lens = Array(Int64).new(dict_values.size)
          dict_values.each do |s|
            sl = s.to_slice
            dict_data_raw.write(sl) unless sl.empty?
            dict_lens << sl.size.to_i64
          end
          dict_len_raw = IO::Memory.new
          IntegerRleV2.encode(dict_lens, signed: false, io: dict_len_raw)

          dict_data_bytes = CompressionChunkCodec.compress_stream(dict_data_raw.to_slice, comp, bsize)
          dict_len_bytes = CompressionChunkCodec.compress_stream(dict_len_raw.to_slice, comp, bsize)

          data_io = IO::Memory.new
          num_rgs.times do |rg|
            rg_start = rg * stride
            rg_len = Math.min(stride, n_rows - rg_start)
            positions = [] of UInt64
            if ppos = present_positions
              positions.concat(ppos[rg])
            end
            record_stream_pos(positions, comp, data_io.size.to_u64, is_rle: true)

            indices = Array(Int64).new(rg_len)
            min_s : String? = nil
            max_s : String? = nil
            sum_len = 0_i64
            rg_has_null = false

            rg_len.times do |k|
              idx = rg_start + k
              if arr.null?(idx)
                rg_has_null = true
              else
                s = String.new(arr.raw_bytes(idx))
                indices << dict_map[s].to_i64
                min_s = min_s.nil? || s < min_s ? s : min_s
                max_s = max_s.nil? || s > max_s ? s : max_s
                sum_len &+= s.bytesize.to_i64
              end
            end

            raw_idx = IO::Memory.new
            IntegerRleV2.encode(indices, signed: false, io: raw_idx)
            CompressionChunkCodec.write_compressed_chunks(data_io, raw_idx.to_slice, comp, bsize)

            rg_stat = ColumnStatistics.new(
              number_of_values: indices.size.to_u64,
              string_statistics: indices.empty? ? nil : StringStatistics.new(min_s, max_s, sum_len),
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
          out_streams << {StreamInfo.new(StreamKind::DictionaryData, col_id, dict_data_bytes.size.to_u64), dict_data_bytes}
          out_streams << {StreamInfo.new(StreamKind::Length, col_id, dict_len_bytes.size.to_u64), dict_len_bytes}
          {
            ColumnEncoding.new(ColumnEncodingKind::DictionaryV2, dict_values.size.to_u32),
            stripe_stat,
            RowIndex.new(ri_entries),
            out_streams,
          }
        else
          # DIRECT_V2: DATA (raw UTF-8 bytes) + LENGTH (RLEv2 unsigned byte lengths)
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
            min_s : String? = nil
            max_s : String? = nil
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
                s = String.new(b)
                min_s = min_s.nil? || s < min_s ? s : min_s
                max_s = max_s.nil? || s > max_s ? s : max_s
                sum_len &+= b.size.to_i64
              end
            end

            CompressionChunkCodec.write_compressed_chunks(data_io, raw_bytes_io.to_slice, comp, bsize)
            raw_len_io = IO::Memory.new
            IntegerRleV2.encode(lens, signed: false, io: raw_len_io)
            CompressionChunkCodec.write_compressed_chunks(len_io, raw_len_io.to_slice, comp, bsize)

            rg_stat = ColumnStatistics.new(
              number_of_values: lens.size.to_u64,
              string_statistics: lens.empty? ? nil : StringStatistics.new(min_s, max_s, sum_len),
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
        arr : Columnar::BinaryViewArray,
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

        raw_io = IO::Memory.new(num_bytes + 8)
        runs = ByteRle.encode_tracked(packed, raw_io)
        raw_bytes = raw_io.to_slice

        comp_io = IO::Memory.new(raw_bytes.size + 16)
        chunks = CompressionChunkCodec.write_compressed_chunks_tracked(comp_io, raw_bytes, comp, bsize)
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
      private def extract_int64(col : Columnar::ColumnArray, idx : Int32) : Int64
        case col
        when Columnar::Int16Array then col.raw_value(idx).to_i64
        when Columnar::Int32Array then col.raw_value(idx).to_i64
        when Columnar::Int64Array then col.raw_value(idx)
        else                           raise UnsupportedError.new("Unexpected integer column class: #{col.class}")
        end
      end

      @[AlwaysInline]
      private def to_unix_nanos(raw : Int64, unit : Columnar::TimeUnit) : Int64
        case unit
        when .second?      then raw * 1_000_000_000_i64
        when .millisecond? then raw * 1_000_000_i64
        when .microsecond? then raw * 1_000_i64
        else                    raw
        end
      end
    end
  end
end
