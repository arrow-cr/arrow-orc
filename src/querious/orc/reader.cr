require "querious-columnar"
require "object-store"
require "./proto"
require "./compression"
require "./rle"
require "./pruner"
require "./writer"

module Querious
  module Orc
    # Parsed ORC file header/footer metadata (read via tail seek without downloading data stripes).
    class OrcFileMeta
      getter file_size : Int64
      getter postscript : PostScript
      getter footer : Footer
      getter metadata : FileMetadata?
      getter schema : Columnar::Schema

      def initialize(
        @file_size : Int64,
        @postscript : PostScript,
        @footer : Footer,
        @metadata : FileMetadata?,
        @schema : Columnar::Schema,
      )
      end

      def stripe_count : Int32
        @footer.stripes.size
      end

      def num_rows : Int64
        @footer.number_of_rows.to_i64
      end
    end

    # Execution counters for verifying stripe & row-group pruning in tests and telemetry.
    class ReadMetrics
      property stripes_read : Int32 = 0
      property stripes_pruned : Int32 = 0
      property row_groups_read : Int32 = 0
      property row_groups_pruned : Int32 = 0
    end

    # Pure-Crystal Apache ORC v0.12 binary columnar reader with column projection,
    # stripe statistics pruning, and row-group statistics pruning.
    module OrcReader
      extend self

      # Reads PostScript, Footer, and FileMetadata by seeking to the end of `io`.
      def read_file_meta(io : IO, file_size : Int64? = nil) : OrcFileMeta
        total_size = file_size || determine_size(io)
        raise FormatError.new("ORC file too small (#{total_size} bytes)") if total_size < 5_i64

        # Read trailing 1-byte postscript length
        io.seek(total_size - 1_i64, IO::Seek::Set)
        ps_len = (io.read_byte || raise FormatError.new("Unexpected EOF reading ORC PostScript length")).to_i64
        raise FormatError.new("Invalid ORC PostScript length #{ps_len} for file size #{total_size}") if ps_len <= 0 || ps_len + 1_i64 > total_size

        ps_offset = total_size - 1_i64 - ps_len
        io.seek(ps_offset, IO::Seek::Set)
        ps_bytes = Bytes.new(ps_len.to_i32)
        io.read_fully(ps_bytes)
        ps = PostScript.decode(ps_bytes)

        footer_len = ps.footer_length.to_i64
        meta_len = ps.metadata_length.to_i64
        footer_offset = ps_offset - footer_len
        meta_offset = footer_offset - meta_len
        raise FormatError.new("ORC Footer/Metadata offset underflow") if meta_offset < 0_i64

        # Read Footer
        io.seek(footer_offset, IO::Seek::Set)
        footer_comp = Bytes.new(footer_len.to_i32)
        io.read_fully(footer_comp) if footer_len > 0
        footer_raw = CompressionChunkCodec.decompress_stream(footer_comp, ps.compression)
        footer = Footer.decode(footer_raw)

        # Read optional FileMetadata (stripe-level ColumnStatistics)
        file_meta : FileMetadata? = nil
        if meta_len > 0_i64
          io.seek(meta_offset, IO::Seek::Set)
          meta_comp = Bytes.new(meta_len.to_i32)
          io.read_fully(meta_comp)
          meta_raw = CompressionChunkCodec.decompress_stream(meta_comp, ps.compression)
          file_meta = FileMetadata.decode(meta_raw)
        end

        schema = OrcSchemaMapper.to_arrow_schema(footer)
        OrcFileMeta.new(total_size, ps, footer, file_meta, schema)
      end

      def read_file_meta(store : ::ObjectStore, path : String) : OrcFileMeta
        io = ObjectStore::RangeReadIO.new(store, path)
        begin
          read_file_meta(io, io.size)
        ensure
          io.close
        end
      end

      # Reads all surviving stripes from `io` into `RecordBatch`es, applying
      # stripe pruning, row-group pruning, projection pushdown, and `fetch` limit.
      def read_all(
        io : IO,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        projection : Array(Int32)? = nil,
        filters : Array(LogicalExpr) = [] of LogicalExpr,
        fetch : Int64? = nil,
        metrics : ReadMetrics? = nil,
        file_size : Int64? = nil,
      ) : Array(Columnar::RecordBatch)
        meta = read_file_meta(io, file_size)
        batches = [] of Columnar::RecordBatch
        emitted = 0_i64

        begin
          meta.footer.stripes.each_index do |si|
            break if fetch && emitted >= fetch

            if !filters.empty? && (fm = meta.metadata) && (ss = fm.stripe_stats[si]?)
              if StatisticsPruner.can_prune_stripe?(ss.col_stats, meta.schema, filters)
                metrics.try { |m| m.stripes_pruned += 1 }
                next
              end
            end

            batch = read_stripe(io, meta, si, projection, filters, pool, metrics)
            next unless batch

            if fetch
              rem = (fetch - emitted).to_i32
              if batch.row_count > rem
                sliced = batch.slice(0, rem)
                batch.release
                batch = sliced
              end
            end

            emitted += batch.row_count.to_i64
            batches << batch
          end
          batches
        rescue ex
          batches.each(&.release)
          raise ex
        end
      end

      # Reads a single stripe (`stripe_idx`) from `io`, applying row-group pruning
      # via `ROW_INDEX` streams and reading ONLY projected column streams.
      def read_stripe(
        io : IO,
        meta : OrcFileMeta,
        stripe_idx : Int32,
        projection : Array(Int32)? = nil,
        filters : Array(LogicalExpr) = [] of LogicalExpr,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        metrics : ReadMetrics? = nil,
      ) : Columnar::RecordBatch?
        stripe = meta.footer.stripes[stripe_idx]
        stripe_rows = stripe.number_of_rows.to_i32
        col_indices = projection || (0...meta.schema.size).to_a
        out_schema = projection ? meta.schema.project(col_indices) : meta.schema

        if stripe_rows == 0
          return build_empty_batch(out_schema, pool)
        end

        comp = meta.postscript.compression
        stride = meta.footer.row_index_stride.to_i32
        num_rgs = stride > 0 ? ((stripe_rows + stride - 1) // stride) : 1

        # 1. Seek directly to StripeFooter and decode stream directory
        sf_offset = stripe.offset.to_i64 + stripe.index_length.to_i64 + stripe.data_length.to_i64
        io.seek(sf_offset, IO::Seek::Set)
        sf_comp = Bytes.new(stripe.footer_length.to_i32)
        io.read_fully(sf_comp)
        sf_raw = CompressionChunkCodec.decompress_stream(sf_comp, comp)
        sf = StripeFooter.decode(sf_raw)

        # Map `{col_id, StreamKind} => {absolute_offset, length}`
        stream_locs = Hash({UInt32, StreamKind}, {Int64, Int32}).new
        cur_off = stripe.offset.to_i64
        sf.streams.each do |s|
          stream_locs[{s.column, s.kind}] = {cur_off, s.length.to_i32}
          cur_off += s.length.to_i64
        end

        # 2. Read ROW_INDEX streams for filter columns (and projected columns)
        needed_ri_cols = Set(Int32).new
        col_indices.each { |ci| needed_ri_cols << ci }
        unless filters.empty?
          StatisticsPruner.filter_column_indices(meta.schema, filters).each { |ci| needed_ri_cols << ci }
        end

        row_indices = Hash(Int32, RowIndex).new
        needed_ri_cols.each do |ci|
          col_id = (ci + 1).to_u32
          if loc = stream_locs[{col_id, StreamKind::RowIndex}]?
            ri_bytes = read_stream_bytes(io, loc[0], loc[1])
            ri_raw = CompressionChunkCodec.decompress_stream(ri_bytes, comp)
            row_indices[ci] = RowIndex.decode(ri_raw)
          end
        end

        # 3. Determine surviving row groups via row-group ColumnStatistics pruning
        surviving_rgs = Array(Int32).new(num_rgs)
        pruned_rgs = 0
        if !filters.empty? && !row_indices.empty?
          num_rgs.times do |rg|
            rg_stats = Hash(Int32, ColumnStatistics).new
            row_indices.each do |ci, ri|
              if (entry = ri.entries[rg]?) && (st = entry.statistics)
                rg_stats[ci] = st
              end
            end
            if !rg_stats.empty? && StatisticsPruner.can_prune_row_group?(rg_stats, meta.schema, filters)
              pruned_rgs += 1
            else
              surviving_rgs << rg
            end
          end
        else
          num_rgs.times { |rg| surviving_rgs << rg }
        end

        metrics.try do |m|
          m.row_groups_pruned += pruned_rgs
        end

        if surviving_rgs.empty?
          metrics.try { |m| m.stripes_pruned += 1 }
          return nil
        end

        metrics.try do |m|
          m.stripes_read += 1
          m.row_groups_read += surviving_rgs.size
        end

        # Compute total surviving rows
        total_out_rows = 0
        surviving_rgs.each do |rg|
          rg_start = rg * stride
          total_out_rows += (stride > 0 ? Math.min(stride, stripe_rows - rg_start) : stripe_rows)
        end

        # 4. Decode ONLY projected columns and ONLY surviving row groups
        cols = Array(Columnar::ColumnArray).new(col_indices.size)
        begin
          col_indices.each do |ci|
            col_id = (ci + 1).to_u32
            dt = meta.schema[ci].data_type
            enc = sf.columns[col_id.to_i32]? || ColumnEncoding.new(ColumnEncodingKind::DirectV2)
            ri = row_indices[ci]?
            cols << decode_column(
              io, comp, col_id, dt, enc, stream_locs, ri,
              stripe_rows, stride, num_rgs, surviving_rgs, total_out_rows, pool,
            )
          end
          Columnar::RecordBatch.new(out_schema, cols, total_out_rows, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      private def decode_column(
        io : IO,
        comp : CompressionKind,
        col_id : UInt32,
        dt : Columnar::DataType,
        enc : ColumnEncoding,
        stream_locs : Hash({UInt32, StreamKind}, {Int64, Int32}),
        ri : RowIndex?,
        stripe_rows : Int32,
        stride : Int32,
        num_rgs : Int32,
        surviving_rgs : Array(Int32),
        total_out_rows : Int32,
        pool : Columnar::MemoryPool,
      ) : Columnar::ColumnArray
        present_loc = stream_locs[{col_id, StreamKind::Present}]?
        data_loc = stream_locs[{col_id, StreamKind::Data}]?
        length_loc = stream_locs[{col_id, StreamKind::Length}]?
        dict_loc = stream_locs[{col_id, StreamKind::DictionaryData}]?
        sec_loc = stream_locs[{col_id, StreamKind::Secondary}]?

        has_present = !present_loc.nil?
        has_ri_pos = !ri.nil? && ri.entries.size == num_rgs && !ri.entries[0].positions.empty?

        # For DICTIONARY_V2, decode stripe-wide dictionary once
        dict_entries : Array(Bytes)? = nil
        if enc.kind.dictionary_v2? || enc.kind.dictionary?
          dict_entries = decode_dictionary(io, comp, enc, dict_loc, length_loc)
        end

        # Helper to slice a stream for a specific row group using RowIndex positions (or full stream if single RG)
        read_rg_stream = ->(loc : {Int64, Int32}?, pos_slot : Int32, rg : Int32) : Bytes {
          return Bytes.empty unless loc
          base_off, total_len = loc
          return Bytes.empty if total_len == 0
          if has_ri_pos
            ri_ref = ri.not_nil!
            start_rel = ri_ref.entries[rg].positions[pos_slot].to_i32
            end_rel = (rg + 1 < num_rgs) ? ri_ref.entries[rg + 1].positions[pos_slot].to_i32 : total_len
            slice_len = end_rel - start_rel
            return Bytes.empty if slice_len <= 0
            comp_bytes = read_stream_bytes(io, base_off + start_rel.to_i64, slice_len)
            CompressionChunkCodec.decompress_stream(comp_bytes, comp)
          else
            comp_bytes = read_stream_bytes(io, base_off, total_len)
            CompressionChunkCodec.decompress_stream(comp_bytes, comp)
          end
        }

        data_pos_slot = has_present ? 1 : 0
        aux_pos_slot = has_present ? 2 : 1

        case dt.kind
        when .boolean?
          builder = Columnar::BooleanArrayBuilder.new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
              non_null = present_bits ? present_bits.count(true) : rg_len
              vals = BooleanRle.decode(read_rg_stream.call(data_loc, data_pos_slot, rg), non_null)
              vi = 0
              rg_len.times do |k|
                if present_bits && !present_bits[k]
                  builder.append_null
                else
                  builder.append(vals[vi])
                  vi += 1
                end
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when .int8?
          builder = Columnar::PrimitiveArrayBuilder(Int8).new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
              non_null = present_bits ? present_bits.count(true) : rg_len
              raw = ByteRle.decode(read_rg_stream.call(data_loc, data_pos_slot, rg), non_null)
              vi = 0
              rg_len.times do |k|
                if present_bits && !present_bits[k]
                  builder.append_null
                else
                  builder.append(raw[vi].to_i8!)
                  vi += 1
                end
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when .int16?
          decode_int_column(Int16, dt, enc, total_out_rows, surviving_rgs, stride, stripe_rows, has_present, present_loc, data_loc, data_pos_slot, read_rg_stream, pool)
        when .int32?, .date32?
          decode_int_column(Int32, dt, enc, total_out_rows, surviving_rgs, stride, stripe_rows, has_present, present_loc, data_loc, data_pos_slot, read_rg_stream, pool)
        when .int64?
          decode_int_column(Int64, dt, enc, total_out_rows, surviving_rgs, stride, stripe_rows, has_present, present_loc, data_loc, data_pos_slot, read_rg_stream, pool)
        when .float32?
          builder = Columnar::PrimitiveArrayBuilder(Float32).new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
              raw = read_rg_stream.call(data_loc, data_pos_slot, rg)
              vi = 0
              rg_len.times do |k|
                if present_bits && !present_bits[k]
                  builder.append_null
                else
                  v = IO::ByteFormat::LittleEndian.decode(Float32, raw[vi * 4, 4])
                  builder.append(v)
                  vi += 1
                end
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when .float64?
          builder = Columnar::PrimitiveArrayBuilder(Float64).new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
              raw = read_rg_stream.call(data_loc, data_pos_slot, rg)
              vi = 0
              rg_len.times do |k|
                if present_bits && !present_bits[k]
                  builder.append_null
                else
                  v = IO::ByteFormat::LittleEndian.decode(Float64, raw[vi * 8, 8])
                  builder.append(v)
                  vi += 1
                end
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when .timestamp?
          unit = dt.time_unit || Columnar::TimeUnit::Nanosecond
          builder = Columnar::PrimitiveArrayBuilder(Int64).new(total_out_rows, pool: pool, data_type: dt)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
              non_null = present_bits ? present_bits.count(true) : rg_len
              secs = decode_ints(read_rg_stream.call(data_loc, data_pos_slot, rg), non_null, signed: true, enc: enc)
              enc_nanos = decode_ints(read_rg_stream.call(sec_loc, aux_pos_slot, rg), non_null, signed: false, enc: enc)
              vi = 0
              rg_len.times do |k|
                if present_bits && !present_bits[k]
                  builder.append_null
                else
                  ns = TimestampCodec.decode_nanos(enc_nanos[vi])
                  unix_ns = TimestampCodec.combine_to_unix_nanos(secs[vi], ns)
                  builder.append(from_unix_nanos(unix_ns, unit))
                  vi += 1
                end
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when .utf8_view?
          builder = Columnar::Utf8ViewArrayBuilder.new(total_out_rows, pool: pool)
          begin
            if dict = dict_entries
              surviving_rgs.each do |rg|
                rg_len = rg_row_count(rg, stride, stripe_rows)
                present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
                non_null = present_bits ? present_bits.count(true) : rg_len
                indices = decode_ints(read_rg_stream.call(data_loc, data_pos_slot, rg), non_null, signed: false, enc: enc)
                vi = 0
                rg_len.times do |k|
                  if present_bits && !present_bits[k]
                    builder.append_null
                  else
                    builder.append_bytes(dict[indices[vi].to_i32])
                    vi += 1
                  end
                end
              end
            else
              surviving_rgs.each do |rg|
                rg_len = rg_row_count(rg, stride, stripe_rows)
                present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
                non_null = present_bits ? present_bits.count(true) : rg_len
                raw_data = read_rg_stream.call(data_loc, data_pos_slot, rg)
                lens = decode_ints(read_rg_stream.call(length_loc, aux_pos_slot, rg), non_null, signed: false, enc: enc)
                byte_pos = 0
                vi = 0
                rg_len.times do |k|
                  if present_bits && !present_bits[k]
                    builder.append_null
                  else
                    slen = lens[vi].to_i32
                    builder.append_bytes(slen > 0 ? raw_data[byte_pos, slen] : Bytes.empty)
                    byte_pos += slen
                    vi += 1
                  end
                end
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when .binary_view?
          builder = Columnar::BinaryViewArrayBuilder.new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
              non_null = present_bits ? present_bits.count(true) : rg_len
              raw_data = read_rg_stream.call(data_loc, data_pos_slot, rg)
              lens = decode_ints(read_rg_stream.call(length_loc, aux_pos_slot, rg), non_null, signed: false, enc: enc)
              byte_pos = 0
              vi = 0
              rg_len.times do |k|
                if present_bits && !present_bits[k]
                  builder.append_null
                else
                  slen = lens[vi].to_i32
                  builder.append_bytes(slen > 0 ? raw_data[byte_pos, slen] : Bytes.empty)
                  byte_pos += slen
                  vi += 1
                end
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        else
          raise UnsupportedError.new("Unsupported ORC reader column type: #{dt}")
        end
      end

      private def decode_int_column(
        type : T.class,
        dt : Columnar::DataType,
        enc : ColumnEncoding,
        total_out_rows : Int32,
        surviving_rgs : Array(Int32),
        stride : Int32,
        stripe_rows : Int32,
        has_present : Bool,
        present_loc : {Int64, Int32}?,
        data_loc : {Int64, Int32}?,
        data_pos_slot : Int32,
        read_rg_stream : Proc({Int64, Int32}?, Int32, Int32, Bytes),
        pool : Columnar::MemoryPool,
      ) : Columnar::PrimitiveArray(T) forall T
        builder = Columnar::PrimitiveArrayBuilder(T).new(total_out_rows, pool: pool, data_type: dt)
        begin
          surviving_rgs.each do |rg|
            rg_len = rg_row_count(rg, stride, stripe_rows)
            present_bits = has_present ? BooleanRle.decode(read_rg_stream.call(present_loc, 0, rg), rg_len) : nil
            non_null = present_bits ? present_bits.count(true) : rg_len
            vals = decode_ints(read_rg_stream.call(data_loc, data_pos_slot, rg), non_null, signed: true, enc: enc)
            vi = 0
            rg_len.times do |k|
              if present_bits && !present_bits[k]
                builder.append_null
              else
                {% if T == Int16 %}
                  builder.append(vals[vi].to_i16)
                {% elsif T == Int32 %}
                  builder.append(vals[vi].to_i32)
                {% else %}
                  builder.append(vals[vi])
                {% end %}
                vi += 1
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      private def decode_dictionary(
        io : IO,
        comp : CompressionKind,
        enc : ColumnEncoding,
        dict_loc : {Int64, Int32}?,
        length_loc : {Int64, Int32}?,
      ) : Array(Bytes)
        dict_size = enc.dictionary_size.to_i32
        return [] of Bytes if dict_size == 0
        dl = dict_loc || raise FormatError.new("ORC DICTIONARY column missing DICTIONARY_DATA stream")
        ll = length_loc || raise FormatError.new("ORC DICTIONARY column missing LENGTH stream")
        dict_raw = CompressionChunkCodec.decompress_stream(read_stream_bytes(io, dl[0], dl[1]), comp)
        len_raw = CompressionChunkCodec.decompress_stream(read_stream_bytes(io, ll[0], ll[1]), comp)
        lens = decode_ints(len_raw, dict_size, signed: false, enc: enc)
        entries = Array(Bytes).new(dict_size)
        pos = 0
        lens.each do |l|
          sz = l.to_i32
          entries << (sz > 0 ? dict_raw[pos, sz] : Bytes.empty)
          pos += sz
        end
        entries
      end

      @[AlwaysInline]
      private def decode_ints(raw : Bytes, count : Int32, signed : Bool, enc : ColumnEncoding) : Array(Int64)
        return [] of Int64 if count == 0
        case enc.kind
        when .direct?, .dictionary?
          IntegerRleV1.decode(raw, count, signed)
        else
          IntegerRleV2.decode(raw, count, signed)
        end
      end

      @[AlwaysInline]
      private def rg_row_count(rg : Int32, stride : Int32, stripe_rows : Int32) : Int32
        return stripe_rows if stride <= 0
        Math.min(stride, stripe_rows - rg * stride)
      end

      private def read_stream_bytes(io : IO, offset : Int64, length : Int32) : Bytes
        return Bytes.empty if length <= 0
        io.seek(offset, IO::Seek::Set)
        buf = Bytes.new(length)
        io.read_fully(buf)
        buf
      end

      private def determine_size(io : IO) : Int64
        case io
        when IO::Memory               then io.bytesize.to_i64
        when ObjectStore::RangeReadIO then io.size
        else
          cur = io.pos
          io.seek(0, IO::Seek::End)
          sz = io.pos.to_i64
          io.seek(cur, IO::Seek::Set)
          sz
        end
      end

      @[AlwaysInline]
      private def from_unix_nanos(unix_ns : Int64, unit : Columnar::TimeUnit) : Int64
        case unit
        when .second?      then unix_ns // 1_000_000_000_i64
        when .millisecond? then unix_ns // 1_000_000_i64
        when .microsecond? then unix_ns // 1_000_i64
        else                    unix_ns
        end
      end

      private def build_empty_batch(schema : Columnar::Schema, pool : Columnar::MemoryPool) : Columnar::RecordBatch
        cols = Array(Columnar::ColumnArray).new(schema.size)
        begin
          schema.fields.each do |f|
            cols << case f.data_type.kind
            when .boolean?            then Columnar::BooleanArrayBuilder.new(0, pool: pool).finish.as(Columnar::ColumnArray)
            when .int8?               then Columnar::PrimitiveArrayBuilder(Int8).new(0, pool: pool).finish.as(Columnar::ColumnArray)
            when .int16?              then Columnar::PrimitiveArrayBuilder(Int16).new(0, pool: pool).finish.as(Columnar::ColumnArray)
            when .int32?, .date32?    then Columnar::PrimitiveArrayBuilder(Int32).new(0, pool: pool, data_type: f.data_type).finish.as(Columnar::ColumnArray)
            when .int64?, .timestamp? then Columnar::PrimitiveArrayBuilder(Int64).new(0, pool: pool, data_type: f.data_type).finish.as(Columnar::ColumnArray)
            when .float32?            then Columnar::PrimitiveArrayBuilder(Float32).new(0, pool: pool).finish.as(Columnar::ColumnArray)
            when .float64?            then Columnar::PrimitiveArrayBuilder(Float64).new(0, pool: pool).finish.as(Columnar::ColumnArray)
            when .utf8_view?          then Columnar::Utf8ViewArrayBuilder.new(0, pool: pool).finish.as(Columnar::ColumnArray)
            when .binary_view?        then Columnar::BinaryViewArrayBuilder.new(0, pool: pool).finish.as(Columnar::ColumnArray)
            else                           raise UnsupportedError.new("Unsupported ORC empty column type: #{f.data_type}")
            end
          end
          Columnar::RecordBatch.new(schema, cols, 0, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end
end
