require "arrow-array"
require "arrow-file"
require "arrow-predicate"
require "arrow-select"
require "arrow-stats"
require "object-store"
require "./proto"
require "./compression"
require "./rle"
require "./writer"

module Arrow
  module Stats
    # Extend `Arrow::Stats::ReadMetrics` with ORC stripe-level atomic counters so
    # `Arrow::ORC::ReadMetrics` aliases `Arrow::Stats::ReadMetrics` seamlessly
    # while tracking both stripe and row-group pruning.
    class ReadMetrics
      @stripes_read = Atomic(Int64).new(0_i64)
      @stripes_pruned = Atomic(Int64).new(0_i64)

      def stripes_read : Int64
        @stripes_read.get(:relaxed)
      end

      def stripes_pruned : Int64
        @stripes_pruned.get(:relaxed)
      end

      def record_stripes_read(count : Int = 1) : Nil
        @stripes_read.add(count.to_i64, :relaxed)
      end

      def record_stripes_pruned(count : Int = 1) : Nil
        @stripes_pruned.add(count.to_i64, :relaxed)
      end

      def merge(other : ReadMetrics) : Nil
        previous_def
        @stripes_read.add(other.stripes_read, :relaxed)
        @stripes_pruned.add(other.stripes_pruned, :relaxed)
      end

      def reset : Nil
        previous_def
        @stripes_read.set(0_i64, :relaxed)
        @stripes_pruned.set(0_i64, :relaxed)
      end
    end
  end

  module ORC
    alias PredicateOp = Arrow::PredicateOp
    alias PredicateValue = Arrow::PredicateValue
    alias ColumnPredicate = Arrow::Predicate
    alias ReadMetrics = Arrow::Stats::ReadMetrics

    # Evaluates `Arrow::Predicate`s (including `Compare`, `InList`, `IsNull`,
    # `IsNotNull`, `And`, `Or`, `Not`, `AlwaysFalse`) against ORC
    # `ColumnStatistics` via `Arrow::Stats::Pruner` to prune entire stripes and
    # individual row groups before reading data streams.
    module StatisticsPruner
      extend self

      # Synthetic row count (>= 2) allowing `ColumnStats` to represent all-null
      # (`null_count == 2`), mixed (`null_count == 1`), and non-null (`null_count == 0`)
      # uniformly across all columns in a single stripe or row group.
      private SYNTHETIC_ROW_COUNT = 2_i64

      def can_prune_stripe?(
        col_stats : Array(ColumnStatistics),
        schema : Arrow::Schema,
        predicates : Array(ColumnPredicate),
      ) : Bool
        return false if predicates.empty?
        columns = build_stats_map(schema, predicates) { |col_idx| col_stats[col_idx + 1]? }
        Arrow::Stats::Pruner.can_prune_all?(predicates, SYNTHETIC_ROW_COUNT, columns, schema: schema)
      end

      def can_prune_row_group?(
        rg_stats : Hash(Int32, ColumnStatistics),
        schema : Arrow::Schema,
        predicates : Array(ColumnPredicate),
      ) : Bool
        return false if predicates.empty?
        columns = build_stats_map(schema, predicates) { |col_idx| rg_stats[col_idx]? }
        Arrow::Stats::Pruner.can_prune_all?(predicates, SYNTHETIC_ROW_COUNT, columns, schema: schema)
      end

      def filter_column_indices(schema : Arrow::Schema, predicates : Array(ColumnPredicate)) : Array(Int32)
        col_names = Set(String).new
        predicates.each(&.collect_columns(col_names))
        indices = Array(Int32).new(col_names.size)
        col_names.each do |name|
          if idx = schema.index_of?(name)
            indices << idx
          end
        end
        indices.sort!
        indices
      end

      private def build_stats_map(
        schema : Arrow::Schema,
        predicates : Array(ColumnPredicate),
        &stats_for_col : Int32 -> ColumnStatistics?
      ) : Hash(String, Arrow::Stats::ColumnStats)
        col_names = Set(String).new
        predicates.each(&.collect_columns(col_names))
        columns = Hash(String, Arrow::Stats::ColumnStats).new(initial_capacity: col_names.size)
        col_names.each do |name|
          next unless idx = schema.index_of?(name)
          next unless stats = yield idx
          columns[name] = to_column_stats(stats, schema[idx].data_type)
        end
        columns
      end

      private def to_column_stats(stats : ColumnStatistics, dt : Arrow::DataType) : Arrow::Stats::ColumnStats
        nv = stats.number_of_values
        if nv == 0_u64
          null_count = stats.has_null? ? SYNTHETIC_ROW_COUNT : 0_i64
          return Arrow::Stats::ColumnStats.new(null_count: null_count)
        end

        null_count = stats.has_null? ? 1_i64 : 0_i64
        min_v : Arrow::PredicateValue = nil
        max_v : Arrow::PredicateValue = nil
        nan_count = 0_i64

        case dt.kind
        when .int8?, .int16?, .int32?, .int64?
          if (is = stats.int_statistics) && (lo = is.minimum) && (hi = is.maximum)
            min_v = lo
            max_v = hi
          end
        when .date32?
          if (ds = stats.date_statistics) && (lo = ds.minimum) && (hi = ds.maximum)
            min_v = lo
            max_v = hi
          end
        when .timestamp?
          if (ts = stats.timestamp_statistics) && (lo = ts.minimum_utc) && (hi = ts.maximum_utc)
            lo_ms = lo - 1_i64
            hi_ms = hi + 1_i64
            case dt.time_unit || Arrow::TimeUnit::Nanosecond
            when .second?
              min_v = (lo_ms >= 0_i64 ? (lo_ms // 1_000_i64) : -((-lo_ms + 999_i64) // 1_000_i64)).to_i128
              max_v = (hi_ms >= 0_i64 ? ((hi_ms + 999_i64) // 1_000_i64) : -((-hi_ms) // 1_000_i64)).to_i128
            when .millisecond?
              min_v = lo_ms.to_i128
              max_v = hi_ms.to_i128
            when .microsecond?
              min_v = lo_ms.to_i128 * 1_000_i128
              max_v = hi_ms.to_i128 * 1_000_i128
            else
              min_v = lo_ms.to_i128 * 1_000_000_i128
              max_v = hi_ms.to_i128 * 1_000_000_i128
            end
          end
        when .float32?, .float64?
          if (ds = stats.double_statistics) && (lo = ds.minimum) && (hi = ds.maximum)
            if lo.nan? || hi.nan?
              nan_count = 1_i64
            else
              min_v = lo
              max_v = hi
            end
          end
        when .utf8_view?
          if (ss = stats.string_statistics) && (lo = ss.minimum) && (hi = ss.maximum)
            min_v = lo
            max_v = hi
          end
        when .boolean?
          if bs = stats.bucket_statistics
            tc = bs.true_count
            min_v = tc == nv
            max_v = tc > 0_u64
          end
        end

        Arrow::Stats::ColumnStats.new(
          null_count: null_count,
          min: min_v,
          max: max_v,
          nan_count: nan_count,
        )
      end
    end

    # Parsed ORC file header/footer metadata (read via tail seek without downloading data stripes).
    class OrcFileMeta
      include Arrow::File::Metadata

      getter file_size : Int64
      getter postscript : PostScript
      getter footer : Footer
      getter metadata : FileMetadata?
      getter schema : Arrow::Schema

      def initialize(
        @file_size : Int64,
        @postscript : PostScript,
        @footer : Footer,
        @metadata : FileMetadata?,
        @schema : Arrow::Schema,
      )
      end

      def stripe_count : Int32
        @footer.stripes.size
      end

      def row_group_count : Int32
        @footer.stripes.size
      end

      def num_rows : Int64
        @footer.number_of_rows.to_i64
      end

      def row_count : Int64
        @footer.number_of_rows.to_i64
      end
    end

    # Pure-Crystal Apache ORC v0.12 binary columnar reader with column projection,
    # stripe statistics pruning, row-group statistics pruning, and direct-to-AlignedBuffer decoding.
    module OrcReader
      extend self

      TAIL_READ_SIZE = 16_384_i64

      # Parsed Apache ORC v1 RowIndexEntry position for a single stream.
      private struct StreamPos
        getter chunk_off : Int32
        getter decomp_off : Int32
        getter rle_off : Int32
        getter bit_off : Int32

        def initialize(@chunk_off : Int32, @decomp_off : Int32, @rle_off : Int32, @bit_off : Int32)
        end

        @[AlwaysInline]
        def clean_boundary? : Bool
          @decomp_off == 0 && @rle_off == 0 && @bit_off == 0
        end
      end

      # Reads PostScript, Footer, and FileMetadata via a single tail read whenever possible.
      def read_file_meta(io : IO, file_size : Int64? = nil) : OrcFileMeta
        total_size = file_size || determine_size(io)
        raise FormatError.new("ORC file too small (#{total_size} bytes)") if total_size < 5_i64

        # Single tail read covering PostScript + Footer + FileMetadata for typical ORC files
        tail_len = Math.min(total_size, TAIL_READ_SIZE).to_i32
        tail_start = total_size - tail_len.to_i64
        io.seek(tail_start, IO::Seek::Set)
        tail = Bytes.new(tail_len)
        io.read_fully(tail)

        ps_len = tail[tail_len - 1].to_i64
        raise FormatError.new("Invalid ORC PostScript length #{ps_len} for file size #{total_size}") if ps_len <= 0 || ps_len + 1_i64 > total_size

        ps_offset = total_size - 1_i64 - ps_len
        ps_bytes = if ps_offset >= tail_start
                     tail[(ps_offset - tail_start).to_i32, ps_len.to_i32]
                   else
                     read_stream_bytes(io, ps_offset, ps_len.to_i32)
                   end
        ps = PostScript.decode(ps_bytes)

        footer_len = ps.footer_length.to_i64
        meta_len = ps.metadata_length.to_i64
        footer_offset = ps_offset - footer_len
        meta_offset = footer_offset - meta_len
        raise FormatError.new("ORC Footer/Metadata offset underflow") if meta_offset < 0_i64

        footer_comp = if footer_len == 0_i64
                        Bytes.empty
                      elsif footer_offset >= tail_start
                        tail[(footer_offset - tail_start).to_i32, footer_len.to_i32]
                      else
                        read_stream_bytes(io, footer_offset, footer_len.to_i32)
                      end
        footer_raw = CompressionChunkCodec.decompress_stream(footer_comp, ps.compression)
        footer = Footer.decode(footer_raw)

        file_meta : FileMetadata? = nil
        if meta_len > 0_i64
          meta_comp = if meta_offset >= tail_start
                        tail[(meta_offset - tail_start).to_i32, meta_len.to_i32]
                      else
                        read_stream_bytes(io, meta_offset, meta_len.to_i32)
                      end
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
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        projection : Array(Int32)? = nil,
        predicates : Array(ColumnPredicate) = [] of ColumnPredicate,
        fetch : Int64? = nil,
        metrics : ReadMetrics? = nil,
        file_size : Int64? = nil,
      ) : Array(Arrow::RecordBatch)
        meta = read_file_meta(io, file_size)
        batches = [] of Arrow::RecordBatch
        emitted = 0_i64

        begin
          meta.footer.stripes.each_index do |si|
            break if fetch && emitted >= fetch

            if !predicates.empty?
              if (fm = meta.metadata) && (ss = fm.stripe_stats[si]?)
                if StatisticsPruner.can_prune_stripe?(ss.col_stats, meta.schema, predicates)
                  metrics.try(&.record_stripes_pruned)
                  next
                end
              elsif predicates.any?(&.kind.always_false?)
                metrics.try(&.record_stripes_pruned)
                next
              end
            end

            batch = read_stripe(io, meta, si, projection, predicates, pool, metrics)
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
            metrics.try(&.record_rows_read(batch.row_count))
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
        predicates : Array(ColumnPredicate) = [] of ColumnPredicate,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        metrics : ReadMetrics? = nil,
      ) : Arrow::RecordBatch?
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

        data_base = stripe.offset.to_i64 + stripe.index_length.to_i64
        sf_offset = data_base + stripe.data_length.to_i64
        sf_len = stripe.footer_length.to_i32

        # 1. Coalesced single-read fast path when scanning unfiltered full stripes
        stripe_buf : Bytes? = nil
        stripe_buf_base = 0_i64
        sf_comp = if predicates.empty? && projection.nil?
                    total_df = stripe.data_length.to_i64 + stripe.footer_length.to_i64
                    if total_df <= 64_i64 * 1024_i64 * 1024_i64
                      buf = read_stream_bytes(io, data_base, total_df.to_i32)
                      stripe_buf = buf
                      stripe_buf_base = data_base
                      buf[stripe.data_length.to_i32, sf_len]
                    else
                      read_stream_bytes(io, sf_offset, sf_len)
                    end
                  else
                    read_stream_bytes(io, sf_offset, sf_len)
                  end

        sf_raw = CompressionChunkCodec.decompress_stream(sf_comp, comp)
        sf = StripeFooter.decode(sf_raw)

        # Map `{col_id, StreamKind} => {absolute_offset, length}`
        stream_locs = Hash({UInt32, StreamKind}, {Int64, Int32}).new(initial_capacity: sf.streams.size)
        cur_off = stripe.offset.to_i64
        sf.streams.each do |s|
          stream_locs[{s.column, s.kind}] = {cur_off, s.length.to_i32}
          cur_off += s.length.to_i64
        end

        # 2. Only read ROW_INDEX streams when filters are present!
        row_indices = Hash(Int32, RowIndex).new
        surviving_rgs = Array(Int32).new(num_rgs)
        pruned_rgs = 0

        if !predicates.empty?
          filter_cols = StatisticsPruner.filter_column_indices(meta.schema, predicates)
          filter_cols.each do |ci|
            col_id = (ci + 1).to_u32
            if loc = stream_locs[{col_id, StreamKind::RowIndex}]?
              ri_bytes = read_stream_bytes(io, loc[0], loc[1])
              ri_raw = CompressionChunkCodec.decompress_stream(ri_bytes, comp)
              row_indices[ci] = RowIndex.decode(ri_raw)
            end
          end

          if !row_indices.empty?
            num_rgs.times do |rg|
              rg_stats = Hash(Int32, ColumnStatistics).new
              row_indices.each do |ci, ri|
                if (entry = ri.entries[rg]?) && (st = entry.statistics)
                  rg_stats[ci] = st
                end
              end
              if !rg_stats.empty? && StatisticsPruner.can_prune_row_group?(rg_stats, meta.schema, predicates)
                pruned_rgs += 1
              else
                surviving_rgs << rg
              end
            end
          else
            num_rgs.times { |rg| surviving_rgs << rg }
          end
        else
          num_rgs.times { |rg| surviving_rgs << rg }
        end

        metrics.try(&.record_row_groups_pruned(pruned_rgs)) if pruned_rgs > 0

        if surviving_rgs.empty?
          metrics.try(&.record_stripes_pruned)
          return nil
        end

        metrics.try do |m|
          m.record_stripes_read
          m.record_row_groups_read(surviving_rgs.size)
        end

        all_rgs_survive = surviving_rgs.size == num_rgs

        # If some row groups were pruned, load ROW_INDEX for projected columns so we can seek
        unless all_rgs_survive
          col_indices.each do |ci|
            next if row_indices.has_key?(ci)
            col_id = (ci + 1).to_u32
            if loc = stream_locs[{col_id, StreamKind::RowIndex}]?
              ri_bytes = read_stream_bytes(io, loc[0], loc[1])
              ri_raw = CompressionChunkCodec.decompress_stream(ri_bytes, comp)
              row_indices[ci] = RowIndex.decode(ri_raw)
            end
          end
        end

        # Compute total surviving rows
        total_out_rows = if all_rgs_survive
                           stripe_rows
                         else
                           tot = 0
                           surviving_rgs.each do |rg|
                             rg_start = rg * stride
                             tot += (stride > 0 ? Math.min(stride, stripe_rows - rg_start) : stripe_rows)
                           end
                           tot
                         end

        # 3. Decode ONLY projected columns
        cols = Array(Arrow::ColumnArray).new(col_indices.size)
        begin
          if all_rgs_survive
            col_indices.each do |ci|
              col_id = (ci + 1).to_u32
              dt = meta.schema[ci].data_type
              enc = sf.columns[col_id.to_i32]? || ColumnEncoding.new(ColumnEncodingKind::DirectV2)
              cols << decode_column_full(
                io, comp, col_id, dt, enc, stream_locs, stripe_buf, stripe_buf_base, stripe_rows, pool,
              )
            end
          else
            col_indices.each do |ci|
              col_id = (ci + 1).to_u32
              dt = meta.schema[ci].data_type
              enc = sf.columns[col_id.to_i32]? || ColumnEncoding.new(ColumnEncodingKind::DirectV2)
              ri = row_indices[ci]?
              cols << decode_column_rgs(
                io, comp, col_id, dt, enc, stream_locs, ri,
                stripe_rows, stride, num_rgs, surviving_rgs, total_out_rows, pool,
              )
            end
          end
          Arrow::RecordBatch.new(out_schema, cols, total_out_rows, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      # -----------------------------------------------------------------------
      # Full-Stripe Fast Path: decodes each column directly into AlignedBuffer
      # with zero intermediate per-row allocations or builders.
      # -----------------------------------------------------------------------

      private def decode_column_full(
        io : IO,
        comp : CompressionKind,
        col_id : UInt32,
        dt : Arrow::DataType,
        enc : ColumnEncoding,
        stream_locs : Hash({UInt32, StreamKind}, {Int64, Int32}),
        stripe_buf : Bytes?,
        stripe_buf_base : Int64,
        stripe_rows : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        present_loc = stream_locs[{col_id, StreamKind::Present}]?
        data_loc = stream_locs[{col_id, StreamKind::Data}]?
        length_loc = stream_locs[{col_id, StreamKind::Length}]?
        dict_loc = stream_locs[{col_id, StreamKind::DictionaryData}]?
        sec_loc = stream_locs[{col_id, StreamKind::Secondary}]?

        # Decode PRESENT directly into Arrow LSB-first ValidityBitmap via bit-reversal LUT
        validity : Arrow::ValidityBitmap? = nil
        non_null = stripe_rows
        if ploc = present_loc
          p_comp = fetch_stream(io, ploc, stripe_buf, stripe_buf_base)
          p_raw = CompressionChunkCodec.decompress_stream(p_comp, comp)
          bm, vc = BooleanRle.decode_to_validity_bitmap(p_raw, 0, 0, 0, stripe_rows, pool)
          non_null = vc
          if vc == stripe_rows
            bm.release
          else
            validity = bm
          end
        end

        begin
          case dt.kind
          when .boolean?
            decode_boolean_full(io, comp, data_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          when .int8?
            decode_int8_full(io, comp, dt, data_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          when .int16?
            decode_int_full(Int16, io, comp, dt, enc, data_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          when .int32?, .date32?
            decode_int_full(Int32, io, comp, dt, enc, data_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          when .int64?
            decode_int_full(Int64, io, comp, dt, enc, data_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          when .float32?
            decode_float_full(Float32, io, comp, dt, data_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          when .float64?
            decode_float_full(Float64, io, comp, dt, data_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          when .timestamp?
            decode_timestamp_full(io, comp, dt, enc, data_loc, sec_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          when .utf8_view?
            if enc.kind.dictionary_v2? || enc.kind.dictionary?
              decode_string_dict_full(io, comp, enc, data_loc, dict_loc, length_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
            else
              decode_view_direct_full(true, io, comp, enc, data_loc, length_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
            end
          when .binary_view?
            decode_view_direct_full(false, io, comp, enc, data_loc, length_loc, stripe_buf, stripe_buf_base, stripe_rows, non_null, validity, pool)
          else
            raise UnsupportedError.new("Unsupported ORC reader column type: #{dt}")
          end
        rescue ex
          validity.try(&.release)
          raise ex
        end
      end

      private def decode_boolean_full(
        io : IO,
        comp : CompressionKind,
        data_loc : {Int64, Int32}?,
        stripe_buf : Bytes?,
        stripe_buf_base : Int64,
        stripe_rows : Int32,
        non_null : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
      ) : Arrow::BooleanArray
        if validity.nil?
          d_comp = data_loc ? fetch_stream(io, data_loc, stripe_buf, stripe_buf_base) : Bytes.empty
          d_raw = CompressionChunkCodec.decompress_stream(d_comp, comp)
          val_bm, _ = BooleanRle.decode_to_validity_bitmap(d_raw, 0, 0, 0, stripe_rows, pool)
          return Arrow::BooleanArray.new(val_bm, nil, stripe_rows)
        end

        words = Arrow::ValidityBitmap.words_for_bits(stripe_rows)
        val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: pool, zero: true)
        begin
          if non_null > 0 && (dloc = data_loc)
            d_comp = fetch_stream(io, dloc, stripe_buf, stripe_buf_base)
            d_raw = CompressionChunkCodec.decompress_stream(d_comp, comp)
            packed = BooleanRle.decode_packed_bytes(d_raw, non_null)
            data_ptr = packed.to_unsafe
            v_words = validity.buffer.as_ptr(UInt64)
            out_words = val_buf.as_ptr(UInt64)
            vi = 0
            w = 0
            while w < words
              m = v_words[w]
              if m != 0_u64
                out_w = 0_u64
                while m != 0_u64
                  tz = m.trailing_zeros_count
                  if ((data_ptr[vi >> 3] >> (7 - (vi & 7))) & 1_u8) != 0_u8
                    out_w |= (1_u64 << tz)
                  end
                  vi += 1
                  m &= m - 1_u64
                end
                out_words[w] = out_w
              end
              w += 1
            end
          end
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, stripe_rows), validity, stripe_rows)
        rescue ex
          val_buf.release
          raise ex
        end
      end

      private def decode_int8_full(
        io : IO,
        comp : CompressionKind,
        dt : Arrow::DataType,
        data_loc : {Int64, Int32}?,
        stripe_buf : Bytes?,
        stripe_buf_base : Int64,
        stripe_rows : Int32,
        non_null : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(Int8)
        val_buf = Arrow::AlignedBuffer.allocate(stripe_rows.to_i64, pool: pool, zero: non_null == 0)
        begin
          if non_null > 0 && (dloc = data_loc)
            d_comp = fetch_stream(io, dloc, stripe_buf, stripe_buf_base)
            d_raw = CompressionChunkCodec.decompress_stream(d_comp, comp)
            if validity.nil?
              ByteRle.decode_into(d_raw, 0, 0, stripe_rows, val_buf.data_ptr)
            else
              tail_off = stripe_rows - non_null
              ByteRle.decode_into(d_raw, 0, 0, non_null, val_buf.data_ptr + tail_off)
              scatter_in_place(val_buf.as_ptr(Int8), stripe_rows, non_null, validity)
            end
          end
          Arrow::PrimitiveArray(Int8).new(val_buf, stripe_rows, validity, dt)
        rescue ex
          val_buf.release
          raise ex
        end
      end

      private def decode_int_full(
        type : T.class,
        io : IO,
        comp : CompressionKind,
        dt : Arrow::DataType,
        enc : ColumnEncoding,
        data_loc : {Int64, Int32}?,
        stripe_buf : Bytes?,
        stripe_buf_base : Int64,
        stripe_rows : Int32,
        non_null : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        val_buf = Arrow::AlignedBuffer.allocate(stripe_rows.to_i64 * sizeof(T).to_i64, pool: pool, zero: non_null == 0)
        begin
          if non_null > 0 && (dloc = data_loc)
            d_comp = fetch_stream(io, dloc, stripe_buf, stripe_buf_base)
            d_raw = CompressionChunkCodec.decompress_stream(d_comp, comp)
            val_ptr = val_buf.as_ptr(T)
            if validity.nil?
              decode_ints_into(d_raw, 0, 0, stripe_rows, signed: true, enc: enc, dst: val_ptr)
            else
              tail_off = stripe_rows - non_null
              decode_ints_into(d_raw, 0, 0, non_null, signed: true, enc: enc, dst: val_ptr + tail_off)
              scatter_in_place(val_ptr, stripe_rows, non_null, validity)
            end
          end
          Arrow::PrimitiveArray(T).new(val_buf, stripe_rows, validity, dt)
        rescue ex
          val_buf.release
          raise ex
        end
      end

      private def decode_float_full(
        type : T.class,
        io : IO,
        comp : CompressionKind,
        dt : Arrow::DataType,
        data_loc : {Int64, Int32}?,
        stripe_buf : Bytes?,
        stripe_buf_base : Int64,
        stripe_rows : Int32,
        non_null : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        if validity.nil?
          d_comp = data_loc ? fetch_stream(io, data_loc, stripe_buf, stripe_buf_base) : Bytes.empty
          val_buf, raw_len = CompressionChunkCodec.decompress_stream_to_aligned(d_comp, comp, pool)
          if raw_len < stripe_rows * sizeof(T)
            val_buf.release
            raise FormatError.new("Truncated ORC float stream: got #{raw_len} bytes, need #{stripe_rows * sizeof(T)}")
          end
          return Arrow::PrimitiveArray(T).new(val_buf, stripe_rows, nil, dt)
        end

        val_buf = Arrow::AlignedBuffer.allocate(stripe_rows.to_i64 * sizeof(T).to_i64, pool: pool, zero: non_null == 0)
        begin
          if non_null > 0 && (dloc = data_loc)
            d_comp = fetch_stream(io, dloc, stripe_buf, stripe_buf_base)
            d_raw = CompressionChunkCodec.decompress_stream(d_comp, comp)
            raise FormatError.new("Truncated ORC float stream: got #{d_raw.size} bytes, need #{non_null * sizeof(T)}") if d_raw.size < non_null * sizeof(T)
            src_ptr = d_raw.to_unsafe.as(Pointer(T))
            val_ptr = val_buf.as_ptr(T)
            scatter_from_src(val_ptr, src_ptr, stripe_rows, validity)
          end
          Arrow::PrimitiveArray(T).new(val_buf, stripe_rows, validity, dt)
        rescue ex
          val_buf.release
          raise ex
        end
      end

      private def decode_timestamp_full(
        io : IO,
        comp : CompressionKind,
        dt : Arrow::DataType,
        enc : ColumnEncoding,
        data_loc : {Int64, Int32}?,
        sec_loc : {Int64, Int32}?,
        stripe_buf : Bytes?,
        stripe_buf_base : Int64,
        stripe_rows : Int32,
        non_null : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(Int64)
        unit = dt.time_unit || Arrow::TimeUnit::Nanosecond
        val_buf = Arrow::AlignedBuffer.allocate(stripe_rows.to_i64 * 8_i64, pool: pool, zero: non_null == 0)
        begin
          if non_null > 0 && (dloc = data_loc) && (sloc = sec_loc)
            secs_raw = CompressionChunkCodec.decompress_stream(fetch_stream(io, dloc, stripe_buf, stripe_buf_base), comp)
            nanos_raw = CompressionChunkCodec.decompress_stream(fetch_stream(io, sloc, stripe_buf, stripe_buf_base), comp)

            val_ptr = val_buf.as_ptr(Int64)
            tail_off = stripe_rows - non_null
            secs_ptr = val_ptr + tail_off
            decode_ints_into(secs_raw, 0, 0, non_null, signed: true, enc: enc, dst: secs_ptr)
            nanos_buf = Slice(Int64).new(non_null)
            decode_ints_into(nanos_raw, 0, 0, non_null, signed: false, enc: enc, dst: nanos_buf.to_unsafe)
            np = nanos_buf.to_unsafe

            k = 0
            while k < non_null
              ns = TimestampCodec.decode_nanos(np[k])
              unix_ns = TimestampCodec.combine_to_unix_nanos(secs_ptr[k], ns)
              secs_ptr[k] = from_unix_nanos(unix_ns, unit)
              k += 1
            end

            if validity
              scatter_in_place(val_ptr, stripe_rows, non_null, validity)
            end
          end
          Arrow::PrimitiveArray(Int64).new(val_buf, stripe_rows, validity, dt)
        rescue ex
          val_buf.release
          raise ex
        end
      end

      private def decode_string_dict_full(
        io : IO,
        comp : CompressionKind,
        enc : ColumnEncoding,
        data_loc : {Int64, Int32}?,
        dict_loc : {Int64, Int32}?,
        length_loc : {Int64, Int32}?,
        stripe_buf : Bytes?,
        stripe_buf_base : Int64,
        stripe_rows : Int32,
        non_null : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
      ) : Arrow::Utf8ViewArray
        dict_size = enc.dictionary_size.to_i32
        dict_buf : Arrow::AlignedBuffer? = nil
        dict_views = Slice(Arrow::StringView).new(dict_size, Arrow::StringView.new)
        used_outline = false

        begin
          if dict_size > 0
            dl = dict_loc || raise FormatError.new("ORC DICTIONARY column missing DICTIONARY_DATA stream")
            ll = length_loc || raise FormatError.new("ORC DICTIONARY column missing LENGTH stream")
            dbuf, _ = CompressionChunkCodec.decompress_stream_to_aligned(fetch_stream(io, dl, stripe_buf, stripe_buf_base), comp, pool)
            dict_buf = dbuf
            len_raw = CompressionChunkCodec.decompress_stream(fetch_stream(io, ll, stripe_buf, stripe_buf_base), comp)
            dlens = Slice(Int32).new(dict_size)
            decode_ints_into(len_raw, 0, 0, dict_size, signed: false, enc: enc, dst: dlens.to_unsafe)

            dp = dbuf.data_ptr
            dlp = dlens.to_unsafe
            dvp = dict_views.to_unsafe
            byte_pos = 0
            i = 0
            while i < dict_size
              slen = dlp[i]
              if slen <= Arrow::StringView::INLINE_MAX_LEN
                dvp[i] = Arrow::StringView.make_inline(dp + byte_pos, slen)
              else
                used_outline = true
                dvp[i] = Arrow::StringView.make_outline(dp + byte_pos, slen, 0, byte_pos)
              end
              byte_pos += slen
              i += 1
            end
          end

          views_buf = Arrow::AlignedBuffer.allocate(stripe_rows.to_i64 * sizeof(Arrow::StringView).to_i64, pool: pool, zero: non_null == 0)
          begin
            if non_null > 0 && (dloc = data_loc)
              idx_raw = CompressionChunkCodec.decompress_stream(fetch_stream(io, dloc, stripe_buf, stripe_buf_base), comp)
              indices = Slice(Int32).new(non_null)
              decode_ints_into(idx_raw, 0, 0, non_null, signed: false, enc: enc, dst: indices.to_unsafe)
              idx_p = indices.to_unsafe
              dvp = dict_views.to_unsafe
              vp = views_buf.as_ptr(Arrow::StringView)

              if validity.nil?
                i = 0
                while i < stripe_rows
                  vp[i] = dvp[idx_p[i]]
                  i += 1
                end
              else
                v_words = validity.buffer.as_ptr(UInt64)
                n_words = stripe_rows >> 6
                zero_view = Arrow::StringView.new
                vi = 0
                row = 0
                w = 0
                while w < n_words
                  word = v_words[w]
                  if word == UInt64::MAX
                    64.times do
                      vp[row] = dvp[idx_p[vi]]
                      vi += 1
                      row += 1
                    end
                  elsif word == 0_u64
                    Intrinsics.memset((vp + row).as(Void*), 0_u8, (64 * sizeof(Arrow::StringView)).to_u64, false)
                    row += 64
                  else
                    64.times do
                      if (word & 1_u64) != 0_u64
                        vp[row] = dvp[idx_p[vi]]
                        vi += 1
                      else
                        vp[row] = zero_view
                      end
                      word >>= 1
                      row += 1
                    end
                  end
                  w += 1
                end
                if row < stripe_rows
                  word = v_words[n_words]
                  while row < stripe_rows
                    if (word & 1_u64) != 0_u64
                      vp[row] = dvp[idx_p[vi]]
                      vi += 1
                    else
                      vp[row] = zero_view
                    end
                    word >>= 1
                    row += 1
                  end
                end
              end
            end

            data_bufs = if used_outline && (db = dict_buf)
                          dict_buf = nil
                          [db]
                        else
                          if db = dict_buf
                            dict_buf = nil
                            db.release
                          end
                          [] of Arrow::AlignedBuffer
                        end
            Arrow::Utf8ViewArray.new(views_buf, data_bufs, stripe_rows, validity)
          rescue ex
            views_buf.release
            raise ex
          end
        rescue ex
          dict_buf.try(&.release)
          raise ex
        end
      end

      private def decode_view_direct_full(
        is_utf8 : Bool,
        io : IO,
        comp : CompressionKind,
        enc : ColumnEncoding,
        data_loc : {Int64, Int32}?,
        length_loc : {Int64, Int32}?,
        stripe_buf : Bytes?,
        stripe_buf_base : Int64,
        stripe_rows : Int32,
        non_null : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        data_buf : Arrow::AlignedBuffer? = nil
        views_buf = Arrow::AlignedBuffer.allocate(stripe_rows.to_i64 * sizeof(Arrow::StringView).to_i64, pool: pool, zero: non_null == 0)
        used_outline = false

        begin
          if non_null > 0 && (dloc = data_loc) && (lloc = length_loc)
            # Decompress raw string/binary bytes DIRECTLY into AlignedBuffer (zero extra copy!)
            dbuf, _ = CompressionChunkCodec.decompress_stream_to_aligned(fetch_stream(io, dloc, stripe_buf, stripe_buf_base), comp, pool)
            data_buf = dbuf
            len_raw = CompressionChunkCodec.decompress_stream(fetch_stream(io, lloc, stripe_buf, stripe_buf_base), comp)
            lens = Slice(Int32).new(non_null)
            decode_ints_into(len_raw, 0, 0, non_null, signed: false, enc: enc, dst: lens.to_unsafe)

            dp = dbuf.data_ptr
            lp = lens.to_unsafe
            vp = views_buf.as_ptr(Arrow::StringView)
            byte_pos = 0

            if validity.nil?
              i = 0
              while i < stripe_rows
                slen = lp[i]
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  vp[i] = Arrow::StringView.make_inline(dp + byte_pos, slen)
                else
                  used_outline = true
                  vp[i] = Arrow::StringView.make_outline(dp + byte_pos, slen, 0, byte_pos)
                end
                byte_pos += slen
                i += 1
              end
            else
              v_words = validity.buffer.as_ptr(UInt64)
              n_words = stripe_rows >> 6
              zero_view = Arrow::StringView.new
              vi = 0
              row = 0
              w = 0
              while w < n_words
                word = v_words[w]
                if word == UInt64::MAX
                  64.times do
                    slen = lp[vi]
                    if slen <= Arrow::StringView::INLINE_MAX_LEN
                      vp[row] = Arrow::StringView.make_inline(dp + byte_pos, slen)
                    else
                      used_outline = true
                      vp[row] = Arrow::StringView.make_outline(dp + byte_pos, slen, 0, byte_pos)
                    end
                    byte_pos += slen
                    vi += 1
                    row += 1
                  end
                elsif word == 0_u64
                  Intrinsics.memset((vp + row).as(Void*), 0_u8, (64 * sizeof(Arrow::StringView)).to_u64, false)
                  row += 64
                else
                  64.times do
                    if (word & 1_u64) != 0_u64
                      slen = lp[vi]
                      if slen <= Arrow::StringView::INLINE_MAX_LEN
                        vp[row] = Arrow::StringView.make_inline(dp + byte_pos, slen)
                      else
                        used_outline = true
                        vp[row] = Arrow::StringView.make_outline(dp + byte_pos, slen, 0, byte_pos)
                      end
                      byte_pos += slen
                      vi += 1
                    else
                      vp[row] = zero_view
                    end
                    word >>= 1
                    row += 1
                  end
                end
                w += 1
              end
              if row < stripe_rows
                word = v_words[n_words]
                while row < stripe_rows
                  if (word & 1_u64) != 0_u64
                    slen = lp[vi]
                    if slen <= Arrow::StringView::INLINE_MAX_LEN
                      vp[row] = Arrow::StringView.make_inline(dp + byte_pos, slen)
                    else
                      used_outline = true
                      vp[row] = Arrow::StringView.make_outline(dp + byte_pos, slen, 0, byte_pos)
                    end
                    byte_pos += slen
                    vi += 1
                  else
                    vp[row] = zero_view
                  end
                  word >>= 1
                  row += 1
                end
              end
            end
          end

          data_bufs = if used_outline && (db = data_buf)
                        data_buf = nil
                        [db]
                      else
                        if db = data_buf
                          data_buf = nil
                          db.release
                        end
                        [] of Arrow::AlignedBuffer
                      end

          if is_utf8
            Arrow::Utf8ViewArray.new(views_buf, data_bufs, stripe_rows, validity)
          else
            Arrow::BinaryViewArray.new(views_buf, data_bufs, stripe_rows, validity)
          end
        rescue ex
          data_buf.try(&.release)
          views_buf.release
          raise ex
        end
      end

      # Word-wise in-place scatter from dense tail `val_ptr[stripe_rows - non_null ... stripe_rows]`
      # to sparse `val_ptr[0...stripe_rows]` guided by LSB-first `validity`.
      @[AlwaysInline]
      private def scatter_in_place(
        val_ptr : Pointer(T),
        stripe_rows : Int32,
        non_null : Int32,
        validity : Arrow::ValidityBitmap,
      ) : Nil forall T
        v_words = validity.buffer.as_ptr(UInt64)
        n_words = stripe_rows >> 6
        src = stripe_rows - non_null
        row = 0
        w = 0
        while w < n_words
          word = v_words[w]
          if word == UInt64::MAX
            if row != src
              Intrinsics.memmove((val_ptr + row).as(Void*), (val_ptr + src).as(Void*), (64 * sizeof(T)).to_u64, false)
            end
            src += 64
            row += 64
          elsif word == 0_u64
            Intrinsics.memset((val_ptr + row).as(Void*), 0_u8, (64 * sizeof(T)).to_u64, false)
            row += 64
          else
            64.times do
              if (word & 1_u64) != 0_u64
                val_ptr[row] = val_ptr[src]
                src += 1
              else
                val_ptr[row] = T.zero
              end
              word >>= 1
              row += 1
            end
          end
          w += 1
        end
        if row < stripe_rows
          word = v_words[n_words]
          while row < stripe_rows
            if (word & 1_u64) != 0_u64
              val_ptr[row] = val_ptr[src]
              src += 1
            else
              val_ptr[row] = T.zero
            end
            word >>= 1
            row += 1
          end
        end
      end

      @[AlwaysInline]
      private def scatter_from_src(
        val_ptr : Pointer(T),
        src_ptr : Pointer(T),
        stripe_rows : Int32,
        validity : Arrow::ValidityBitmap,
      ) : Nil forall T
        v_words = validity.buffer.as_ptr(UInt64)
        n_words = stripe_rows >> 6
        src = 0
        row = 0
        w = 0
        while w < n_words
          word = v_words[w]
          if word == UInt64::MAX
            Intrinsics.memcpy((val_ptr + row).as(Void*), (src_ptr + src).as(Void*), (64 * sizeof(T)).to_u64, false)
            src += 64
            row += 64
          elsif word == 0_u64
            Intrinsics.memset((val_ptr + row).as(Void*), 0_u8, (64 * sizeof(T)).to_u64, false)
            row += 64
          else
            64.times do
              if (word & 1_u64) != 0_u64
                val_ptr[row] = src_ptr[src]
                src += 1
              else
                val_ptr[row] = T.zero
              end
              word >>= 1
              row += 1
            end
          end
          w += 1
        end
        if row < stripe_rows
          word = v_words[n_words]
          while row < stripe_rows
            if (word & 1_u64) != 0_u64
              val_ptr[row] = src_ptr[src]
              src += 1
            else
              val_ptr[row] = T.zero
            end
            word >>= 1
            row += 1
          end
        end
      end

      # -----------------------------------------------------------------------
      # Row-Group Seeking Path (when row-group pruning skipped 1+ row groups).
      # Implements standard Apache ORC v1 RowIndexEntry.positions seeking,
      # including continuous BooleanRle streams with non-8-aligned bit offsets.
      # -----------------------------------------------------------------------

      private def decode_column_rgs(
        io : IO,
        comp : CompressionKind,
        col_id : UInt32,
        dt : Arrow::DataType,
        enc : ColumnEncoding,
        stream_locs : Hash({UInt32, StreamKind}, {Int64, Int32}),
        ri : RowIndex?,
        stripe_rows : Int32,
        stride : Int32,
        num_rgs : Int32,
        surviving_rgs : Array(Int32),
        total_out_rows : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        present_loc = stream_locs[{col_id, StreamKind::Present}]?
        data_loc = stream_locs[{col_id, StreamKind::Data}]?
        length_loc = stream_locs[{col_id, StreamKind::Length}]?
        dict_loc = stream_locs[{col_id, StreamKind::DictionaryData}]?
        sec_loc = stream_locs[{col_id, StreamKind::Secondary}]?

        has_present = !present_loc.nil?
        compressed = !comp.none?

        # Fallback: if RowIndex positions are missing, decode full stripe and slice surviving RGs
        unless ri && ri.entries.size == num_rgs && !ri.entries[0].positions.empty?
          full_col = decode_column_full(io, comp, col_id, dt, enc, stream_locs, nil, 0_i64, stripe_rows, pool)
          begin
            return slice_surviving_rgs(full_col, surviving_rgs, stride, stripe_rows, pool)
          ensure
            full_col.release
          end
        end

        ri_ref = ri.not_nil!

        # For DICTIONARY_V2, decode stripe-wide dictionary once
        dict_entries : Array(Bytes)? = nil
        if enc.kind.dictionary_v2? || enc.kind.dictionary?
          dict_entries = decode_dictionary(io, comp, enc, dict_loc, length_loc)
        end

        # Cache decompressed tail chunks when multiple RGs share a compression chunk
        stream_cache = Hash({StreamKind, Int32}, Bytes).new

        read_stream_at = ->(kind : StreamKind, loc : {Int64, Int32}?, pos : StreamPos, next_pos : StreamPos?) : Bytes {
          return Bytes.empty unless loc
          base_off, total_len = loc
          return Bytes.empty if total_len == 0 || pos.chunk_off >= total_len

          if pos.clean_boundary? && next_pos && next_pos.clean_boundary? && next_pos.chunk_off > pos.chunk_off
            slice_len = next_pos.chunk_off - pos.chunk_off
            comp_bytes = read_stream_bytes(io, base_off + pos.chunk_off.to_i64, slice_len)
            return CompressionChunkCodec.decompress_stream(comp_bytes, comp)
          end

          cache_key = {kind, pos.chunk_off}
          if cached = stream_cache[cache_key]?
            return cached
          end
          rem_len = total_len - pos.chunk_off
          comp_bytes = read_stream_bytes(io, base_off + pos.chunk_off.to_i64, rem_len)
          decompressed = CompressionChunkCodec.decompress_stream(comp_bytes, comp)
          stream_cache[cache_key] = decompressed
          decompressed
        }

        present_slots = has_present ? (compressed ? 4 : 3) : 0

        decode_present_rg = ->(rg : Int32, rg_len : Int32) : {Bytes?, Int32} {
          return {nil, rg_len} unless has_present
          p_pos = parse_boolean_pos(ri_ref.entries[rg].positions, 0, compressed)
          p_next = (rg + 1 < num_rgs) ? parse_boolean_pos(ri_ref.entries[rg + 1].positions, 0, compressed) : nil
          p_raw = read_stream_at.call(StreamKind::Present, present_loc, p_pos, p_next)
          packed = BooleanRle.decode_packed_bytes_at(p_raw, p_pos.decomp_off, p_pos.rle_off, p_pos.bit_off, rg_len)
          nn = count_msb_bits(packed, rg_len)
          {packed, nn}
        }

        case dt.kind
        when .boolean?
          builder = Arrow::BooleanArrayBuilder.new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              p_packed, non_null = decode_present_rg.call(rg, rg_len)
              d_packed = if non_null > 0
                           d_pos = parse_boolean_pos(ri_ref.entries[rg].positions, present_slots, compressed)
                           d_next = (rg + 1 < num_rgs) ? parse_boolean_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
                           d_raw = read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next)
                           BooleanRle.decode_packed_bytes_at(d_raw, d_pos.decomp_off, d_pos.rle_off, d_pos.bit_off, non_null)
                         else
                           Bytes.empty
                         end
              vi = 0
              rg_len.times do |k|
                if p_packed && !msb_bit?(p_packed, k)
                  builder.append_null
                else
                  builder.append(msb_bit?(d_packed, vi))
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
          builder = Arrow::PrimitiveArrayBuilder(Int8).new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              p_packed, non_null = decode_present_rg.call(rg, rg_len)
              raw = if non_null > 0
                      d_pos = parse_rle_pos(ri_ref.entries[rg].positions, present_slots, compressed)
                      d_next = (rg + 1 < num_rgs) ? parse_rle_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
                      d_raw = read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next)
                      out_bytes = Bytes.new(non_null)
                      ByteRle.decode_into(d_raw, d_pos.decomp_off, d_pos.rle_off, non_null, out_bytes.to_unsafe)
                      out_bytes
                    else
                      Bytes.empty
                    end
              vi = 0
              rg_len.times do |k|
                if p_packed && !msb_bit?(p_packed, k)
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
          decode_int_rgs(Int16, dt, enc, compressed, total_out_rows, surviving_rgs, stride, stripe_rows, num_rgs, ri_ref, present_slots, data_loc, decode_present_rg, read_stream_at, pool)
        when .int32?, .date32?
          decode_int_rgs(Int32, dt, enc, compressed, total_out_rows, surviving_rgs, stride, stripe_rows, num_rgs, ri_ref, present_slots, data_loc, decode_present_rg, read_stream_at, pool)
        when .int64?
          decode_int_rgs(Int64, dt, enc, compressed, total_out_rows, surviving_rgs, stride, stripe_rows, num_rgs, ri_ref, present_slots, data_loc, decode_present_rg, read_stream_at, pool)
        when .float32?
          builder = Arrow::PrimitiveArrayBuilder(Float32).new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              p_packed, non_null = decode_present_rg.call(rg, rg_len)
              d_pos = parse_byte_pos(ri_ref.entries[rg].positions, present_slots, compressed)
              d_next = (rg + 1 < num_rgs) ? parse_byte_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
              raw = non_null > 0 ? read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next) : Bytes.empty
              off = d_pos.decomp_off
              vi = 0
              rg_len.times do |k|
                if p_packed && !msb_bit?(p_packed, k)
                  builder.append_null
                else
                  builder.append(IO::ByteFormat::LittleEndian.decode(Float32, raw[off + vi * 4, 4]))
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
          builder = Arrow::PrimitiveArrayBuilder(Float64).new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              p_packed, non_null = decode_present_rg.call(rg, rg_len)
              d_pos = parse_byte_pos(ri_ref.entries[rg].positions, present_slots, compressed)
              d_next = (rg + 1 < num_rgs) ? parse_byte_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
              raw = non_null > 0 ? read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next) : Bytes.empty
              off = d_pos.decomp_off
              vi = 0
              rg_len.times do |k|
                if p_packed && !msb_bit?(p_packed, k)
                  builder.append_null
                else
                  builder.append(IO::ByteFormat::LittleEndian.decode(Float64, raw[off + vi * 8, 8]))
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
          unit = dt.time_unit || Arrow::TimeUnit::Nanosecond
          sec_slot = present_slots + (compressed ? 3 : 2)
          builder = Arrow::PrimitiveArrayBuilder(Int64).new(total_out_rows, pool: pool, data_type: dt)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              p_packed, non_null = decode_present_rg.call(rg, rg_len)
              secs = Slice(Int64).new(non_null)
              enc_nanos = Slice(Int64).new(non_null)
              if non_null > 0
                d_pos = parse_rle_pos(ri_ref.entries[rg].positions, present_slots, compressed)
                d_next = (rg + 1 < num_rgs) ? parse_rle_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
                d_raw = read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next)
                decode_ints_into(d_raw, d_pos.decomp_off, d_pos.rle_off, non_null, signed: true, enc: enc, dst: secs.to_unsafe)

                s_pos = parse_rle_pos(ri_ref.entries[rg].positions, sec_slot, compressed)
                s_next = (rg + 1 < num_rgs) ? parse_rle_pos(ri_ref.entries[rg + 1].positions, sec_slot, compressed) : nil
                s_raw = read_stream_at.call(StreamKind::Secondary, sec_loc, s_pos, s_next)
                decode_ints_into(s_raw, s_pos.decomp_off, s_pos.rle_off, non_null, signed: false, enc: enc, dst: enc_nanos.to_unsafe)
              end
              vi = 0
              rg_len.times do |k|
                if p_packed && !msb_bit?(p_packed, k)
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
          builder = Arrow::Utf8ViewArrayBuilder.new(total_out_rows, pool: pool)
          begin
            if dict = dict_entries
              surviving_rgs.each do |rg|
                rg_len = rg_row_count(rg, stride, stripe_rows)
                p_packed, non_null = decode_present_rg.call(rg, rg_len)
                indices = Slice(Int32).new(non_null)
                if non_null > 0
                  d_pos = parse_rle_pos(ri_ref.entries[rg].positions, present_slots, compressed)
                  d_next = (rg + 1 < num_rgs) ? parse_rle_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
                  d_raw = read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next)
                  decode_ints_into(d_raw, d_pos.decomp_off, d_pos.rle_off, non_null, signed: false, enc: enc, dst: indices.to_unsafe)
                end
                vi = 0
                rg_len.times do |k|
                  if p_packed && !msb_bit?(p_packed, k)
                    builder.append_null
                  else
                    builder.append_bytes(dict[indices[vi]])
                    vi += 1
                  end
                end
              end
            else
              len_slot = present_slots + (compressed ? 2 : 1)
              surviving_rgs.each do |rg|
                rg_len = rg_row_count(rg, stride, stripe_rows)
                p_packed, non_null = decode_present_rg.call(rg, rg_len)
                d_pos = parse_byte_pos(ri_ref.entries[rg].positions, present_slots, compressed)
                d_next = (rg + 1 < num_rgs) ? parse_byte_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
                raw_data = non_null > 0 ? read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next) : Bytes.empty
                lens = Slice(Int32).new(non_null)
                if non_null > 0
                  l_pos = parse_rle_pos(ri_ref.entries[rg].positions, len_slot, compressed)
                  l_next = (rg + 1 < num_rgs) ? parse_rle_pos(ri_ref.entries[rg + 1].positions, len_slot, compressed) : nil
                  l_raw = read_stream_at.call(StreamKind::Length, length_loc, l_pos, l_next)
                  decode_ints_into(l_raw, l_pos.decomp_off, l_pos.rle_off, non_null, signed: false, enc: enc, dst: lens.to_unsafe)
                end
                byte_pos = d_pos.decomp_off
                vi = 0
                rg_len.times do |k|
                  if p_packed && !msb_bit?(p_packed, k)
                    builder.append_null
                  else
                    slen = lens[vi]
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
          len_slot = present_slots + (compressed ? 2 : 1)
          builder = Arrow::BinaryViewArrayBuilder.new(total_out_rows, pool: pool)
          begin
            surviving_rgs.each do |rg|
              rg_len = rg_row_count(rg, stride, stripe_rows)
              p_packed, non_null = decode_present_rg.call(rg, rg_len)
              d_pos = parse_byte_pos(ri_ref.entries[rg].positions, present_slots, compressed)
              d_next = (rg + 1 < num_rgs) ? parse_byte_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
              raw_data = non_null > 0 ? read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next) : Bytes.empty
              lens = Slice(Int32).new(non_null)
              if non_null > 0
                l_pos = parse_rle_pos(ri_ref.entries[rg].positions, len_slot, compressed)
                l_next = (rg + 1 < num_rgs) ? parse_rle_pos(ri_ref.entries[rg + 1].positions, len_slot, compressed) : nil
                l_raw = read_stream_at.call(StreamKind::Length, length_loc, l_pos, l_next)
                decode_ints_into(l_raw, l_pos.decomp_off, l_pos.rle_off, non_null, signed: false, enc: enc, dst: lens.to_unsafe)
              end
              byte_pos = d_pos.decomp_off
              vi = 0
              rg_len.times do |k|
                if p_packed && !msb_bit?(p_packed, k)
                  builder.append_null
                else
                  slen = lens[vi]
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

      private def decode_int_rgs(
        type : T.class,
        dt : Arrow::DataType,
        enc : ColumnEncoding,
        compressed : Bool,
        total_out_rows : Int32,
        surviving_rgs : Array(Int32),
        stride : Int32,
        stripe_rows : Int32,
        num_rgs : Int32,
        ri_ref : RowIndex,
        present_slots : Int32,
        data_loc : {Int64, Int32}?,
        decode_present_rg : Proc(Int32, Int32, {Bytes?, Int32}),
        read_stream_at : Proc(StreamKind, {Int64, Int32}?, StreamPos, StreamPos?, Bytes),
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        builder = Arrow::PrimitiveArrayBuilder(T).new(total_out_rows, pool: pool, data_type: dt)
        begin
          surviving_rgs.each do |rg|
            rg_len = rg_row_count(rg, stride, stripe_rows)
            p_packed, non_null = decode_present_rg.call(rg, rg_len)
            vals = Slice(T).new(non_null)
            if non_null > 0
              d_pos = parse_rle_pos(ri_ref.entries[rg].positions, present_slots, compressed)
              d_next = (rg + 1 < num_rgs) ? parse_rle_pos(ri_ref.entries[rg + 1].positions, present_slots, compressed) : nil
              d_raw = read_stream_at.call(StreamKind::Data, data_loc, d_pos, d_next)
              decode_ints_into(d_raw, d_pos.decomp_off, d_pos.rle_off, non_null, signed: true, enc: enc, dst: vals.to_unsafe)
            end
            vi = 0
            rg_len.times do |k|
              if p_packed && !msb_bit?(p_packed, k)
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
      end

      private def slice_surviving_rgs(
        full_col : Arrow::ColumnArray,
        surviving_rgs : Array(Int32),
        stride : Int32,
        stripe_rows : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        slices = Array(Arrow::ColumnArray).new(surviving_rgs.size)
        begin
          surviving_rgs.each do |rg|
            rg_start = rg * stride
            rg_len = rg_row_count(rg, stride, stripe_rows)
            slices << full_col.slice(rg_start, rg_len)
          end
          return slices[0].retain if slices.size == 1
          # Concatenate multiple non-contiguous slices via RecordBatch concat
          tmp_schema = Arrow::Schema.new([Arrow::Field.new("c", full_col.data_type, nullable: true)])
          tmp_batches = slices.map { |s| Arrow::RecordBatch.new(tmp_schema, [s.retain], s.length, nil) }
          begin
            merged = Arrow::Kernels.concat_batches(tmp_batches, tmp_schema, pool)
            begin
              merged[0].retain
            ensure
              merged.release
            end
          ensure
            tmp_batches.each(&.release)
          end
        ensure
          slices.each(&.release)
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
        lens = Slice(Int32).new(dict_size)
        decode_ints_into(len_raw, 0, 0, dict_size, signed: false, enc: enc, dst: lens.to_unsafe)
        entries = Array(Bytes).new(dict_size)
        pos = 0
        dict_size.times do |i|
          sz = lens[i]
          entries << (sz > 0 ? dict_raw[pos, sz] : Bytes.empty)
          pos += sz
        end
        entries
      end

      @[AlwaysInline]
      private def decode_ints_into(
        raw : Bytes,
        start_pos : Int32,
        skip : Int32,
        count : Int32,
        signed : Bool,
        enc : ColumnEncoding,
        dst : Pointer(T),
      ) : Nil forall T
        return if count == 0
        case enc.kind
        when .direct?, .dictionary?
          IntegerRleV1.decode_into(raw, start_pos, skip, count, signed, dst)
        else
          IntegerRleV2.decode_into(raw, start_pos, skip, count, signed, dst)
        end
      end

      @[AlwaysInline]
      private def parse_boolean_pos(positions : Array(UInt64), idx : Int32, compressed : Bool) : StreamPos
        if compressed
          StreamPos.new(positions[idx].to_i32, positions[idx + 1].to_i32, positions[idx + 2].to_i32, positions[idx + 3].to_i32)
        else
          StreamPos.new(positions[idx].to_i32, 0, positions[idx + 1].to_i32, positions[idx + 2].to_i32)
        end
      end

      @[AlwaysInline]
      private def parse_rle_pos(positions : Array(UInt64), idx : Int32, compressed : Bool) : StreamPos
        if compressed
          StreamPos.new(positions[idx].to_i32, positions[idx + 1].to_i32, positions[idx + 2].to_i32, 0)
        else
          StreamPos.new(positions[idx].to_i32, 0, positions[idx + 1].to_i32, 0)
        end
      end

      @[AlwaysInline]
      private def parse_byte_pos(positions : Array(UInt64), idx : Int32, compressed : Bool) : StreamPos
        if compressed
          StreamPos.new(positions[idx].to_i32, positions[idx + 1].to_i32, 0, 0)
        else
          StreamPos.new(positions[idx].to_i32, 0, 0, 0)
        end
      end

      @[AlwaysInline]
      private def msb_bit?(packed : Bytes, idx : Int32) : Bool
        ((packed.to_unsafe[idx >> 3] >> (7 - (idx & 7))) & 1_u8) != 0_u8
      end

      private def count_msb_bits(packed : Bytes, count : Int32) : Int32
        return 0 if count == 0
        full_bytes = count >> 3
        p = packed.to_unsafe
        total = 0
        i = 0
        while i < full_bytes
          total += p[i].popcount.to_i32
          i += 1
        end
        rem = count & 7
        if rem != 0
          mask = (0xFF_u8 << (8 - rem)) & 0xFF_u8
          total += (p[full_bytes] & mask).popcount.to_i32
        end
        total
      end

      @[AlwaysInline]
      private def fetch_stream(io : IO, loc : {Int64, Int32}, stripe_buf : Bytes?, stripe_buf_base : Int64) : Bytes
        off, len = loc
        return Bytes.empty if len <= 0
        if sb = stripe_buf
          rel = (off - stripe_buf_base).to_i32
          if rel >= 0 && rel + len <= sb.size
            return sb[rel, len]
          end
        end
        read_stream_bytes(io, off, len)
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
      private def from_unix_nanos(unix_ns : Int64, unit : Arrow::TimeUnit) : Int64
        case unit
        when .second?      then unix_ns // 1_000_000_000_i64
        when .millisecond? then unix_ns // 1_000_000_i64
        when .microsecond? then unix_ns // 1_000_i64
        else                    unix_ns
        end
      end

      private def build_empty_batch(schema : Arrow::Schema, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        cols = Array(Arrow::ColumnArray).new(schema.size)
        begin
          schema.fields.each do |f|
            cols << case f.data_type.kind
            when .boolean?            then Arrow::BooleanArrayBuilder.new(0, pool: pool).finish.as(Arrow::ColumnArray)
            when .int8?               then Arrow::PrimitiveArrayBuilder(Int8).new(0, pool: pool).finish.as(Arrow::ColumnArray)
            when .int16?              then Arrow::PrimitiveArrayBuilder(Int16).new(0, pool: pool).finish.as(Arrow::ColumnArray)
            when .int32?, .date32?    then Arrow::PrimitiveArrayBuilder(Int32).new(0, pool: pool, data_type: f.data_type).finish.as(Arrow::ColumnArray)
            when .int64?, .timestamp? then Arrow::PrimitiveArrayBuilder(Int64).new(0, pool: pool, data_type: f.data_type).finish.as(Arrow::ColumnArray)
            when .float32?            then Arrow::PrimitiveArrayBuilder(Float32).new(0, pool: pool).finish.as(Arrow::ColumnArray)
            when .float64?            then Arrow::PrimitiveArrayBuilder(Float64).new(0, pool: pool).finish.as(Arrow::ColumnArray)
            when .utf8_view?          then Arrow::Utf8ViewArrayBuilder.new(0, pool: pool).finish.as(Arrow::ColumnArray)
            when .binary_view?        then Arrow::BinaryViewArrayBuilder.new(0, pool: pool).finish.as(Arrow::ColumnArray)
            else                           raise UnsupportedError.new("Unsupported ORC empty column type: #{f.data_type}")
            end
          end
          Arrow::RecordBatch.new(schema, cols, 0, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end
end
