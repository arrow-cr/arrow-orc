require "arrow-array"
require "arrow-file"
require "arrow-predicate"
require "arrow-select"
require "arrow-stats"
require "object-store"
require "./proto"
require "./compression"
require "./encryption"
require "./rle"
require "./pruning"
require "./stripe_decoder"
require "./writer"

module Arrow
  module ORC
    # Comparison operator alias re-exported from `Arrow::PredicateOp`.
    alias PredicateOp = Arrow::PredicateOp

    # Scalar predicate value alias re-exported from `Arrow::PredicateValue`.
    alias PredicateValue = Arrow::PredicateValue

    # Column filter predicate alias re-exported from `Arrow::Predicate`.
    alias ColumnPredicate = Arrow::Predicate

    # Reader pruning and I/O counters alias re-exported from `Arrow::Stats::ReadMetrics`.
    alias ReadMetrics = Arrow::Stats::ReadMetrics

    # Parsed ORC file header/footer metadata (read via tail seek without downloading data stripes).
    #
    # ```
    # meta = Arrow::ORC::Reader.read_file_meta(io)
    # meta.num_rows     # => total rows across all stripes
    # meta.stripe_count # => number of stripes
    # meta.schema       # => Arrow::Schema
    # ```
    class OrcFileMeta
      include Arrow::File::Metadata

      # Total size of the ORC file in bytes.
      getter file_size : Int64

      # Parsed uncompressed ORC `PostScript` trailer.
      getter postscript : PostScript

      # Parsed ORC `Footer` containing stripes, schema types, and file statistics.
      getter footer : Footer

      # Optional parsed `FileMetadata` containing per-stripe statistics for pruning.
      getter metadata : FileMetadata?

      # Reconstructed `Arrow::Schema` for the ORC file.
      getter schema : Arrow::Schema

      # Creates an `OrcFileMeta` container from parsed ORC tail sections.
      def initialize(
        @file_size : Int64,
        @postscript : PostScript,
        @footer : Footer,
        @metadata : FileMetadata?,
        @schema : Arrow::Schema,
        @encryption : FileEncryption? = nil,
        @masked : MaskedColumns = MaskedColumns::Read,
      )
        @column_ids = OrcSchemaMapper.column_ids(@footer)
      end

      # :nodoc:
      getter encryption : FileEncryption?

      # Returns the encrypted columns of the file.
      def encrypted_columns : Array(EncryptedColumn)
        @encryption.try(&.columns) || [] of EncryptedColumn
      end

      # Returns the encrypted columns that no key was given for. What is read of them are
      # not the values that were written, but the masked ones: nulls, unless the writer
      # chose another mask. Statistics and predicates also go by the masked values.
      def masked_columns : Array(EncryptedColumn)
        encrypted_columns.select(&.masked?)
      end

      # :nodoc:
      # Raises if any of the fields is masked and that was not accepted.
      def check_masked(fields : Array(Int32)?, predicates : Array(ColumnPredicate)) : Nil
        return unless @masked.refuse? && (encryption = @encryption)
        used = Set(Int32).new
        fields ? used.concat(fields) : used.concat(0...@schema.size)
        used.concat(StatisticsPruner.filter_column_indices(@schema, predicates))
        return unless field = used.find { |index| encryption.masked_field?(index) }
        column = masked_columns.find! { |masked| masked.field.nil? || masked.field == field }
        raise MaskedColumnError.new("ORC column #{column.name.inspect} is encrypted with the key #{column.key}, which is not available")
      end

      # ORC column id of each field of the schema.
      getter column_ids : Array(Int32)

      # :nodoc:
      # Largest decompressed size of a compression chunk.
      def block_size : Int32
        size = @postscript.compression_block_size
        0 < size < CompressionChunkCodec::MAX_BLOCK_SIZE ? size.to_i32 : CompressionChunkCodec::MAX_BLOCK_SIZE
      end

      # :nodoc:
      # Whether the values of a decimal type are stored as integers (`UNSTABLE-PRE-2.0`).
      def decimal64?(type : OrcType) : Bool
        @postscript.version == [1_u32, 9999_u32] && 0 < (type.precision || 0) <= 18
      end

      # Returns the number of stripes in the ORC file.
      def stripe_count : Int32
        @footer.stripes.size
      end

      # Returns the number of stripes (`Arrow::File::Metadata` row-group abstraction).
      def row_group_count : Int32
        @footer.stripes.size
      end

      # Returns the total number of rows recorded in the file footer.
      def num_rows : Int64
        @footer.number_of_rows.to_i64
      end

      # Returns the total number of rows (`Arrow::File::Metadata` interface).
      def row_count : Int64
        @footer.number_of_rows.to_i64
      end
    end

    # Pure-Crystal Apache ORC v0.12 binary columnar reader (aliased as `Arrow::ORC::Reader`)
    # with column projection, stripe & row-group statistics pruning, `ROW_INDEX`
    # seeking, and direct-to-`AlignedBuffer` decoding.
    #
    # ```
    # meta = Arrow::ORC::Reader.read_file_meta(io)
    # batches = Arrow::ORC::Reader.read_all(
    #   io,
    #   pool: pool,
    #   projection: [0, 1],
    #   predicates: [Arrow::Predicate.gte("id", 100_i64)],
    # )
    # begin
    #   batches.sum(&.row_count)
    # ensure
    #   batches.each(&.release)
    # end
    # ```
    module OrcReader
      extend self

      # Number of trailing bytes read in a single I/O operation when loading file metadata (16 KiB).
      TAIL_READ_SIZE = 16_384

      # Reads PostScript, Footer, and FileMetadata via a single tail read whenever possible.
      #
      # `keys` decrypts the encrypted columns that it has the keys of. The others are read
      # as `masked` says. Everything that is read with the result goes by that.
      def read_file_meta(
        io : IO,
        file_size : Int64? = nil,
        keys : KeyProvider? = nil,
        masked : MaskedColumns = MaskedColumns::Read,
      ) : OrcFileMeta
        guard_corrupt { decode_file_meta(io, file_size, keys, masked) }
      end

      # :nodoc:
      # Reports range, bounds, and EOF failures caused by corrupt lengths or
      # positions as `FormatError`.
      def guard_corrupt(& : -> T) : T forall T
        yield
      rescue ex : OverflowError | IndexError | IO::EOFError | ArgumentError
        raise FormatError.new("Corrupt ORC data: #{ex.message}", cause: ex)
      end

      private def decode_file_meta(io : IO, file_size : Int64?, keys : KeyProvider?, masked : MaskedColumns) : OrcFileMeta
        tail, tail_start, total_size = if fs = file_size
                                         raise FormatError.new("ORC file too small (#{fs} bytes)") if fs < 5_i64
                                         tlen = Math.min(fs, TAIL_READ_SIZE.to_i64).to_i32
                                         tstart = fs - tlen.to_i64
                                         {Arrow::File::IOUtils.read_range(io, tstart, tlen), tstart, fs}
                                       else
                                         Arrow::File::IOUtils.read_tail(io, TAIL_READ_SIZE)
                                       end
        raise FormatError.new("ORC file too small (#{total_size} bytes)") if total_size < 5_i64

        tail_len = tail.size
        ps_len = tail[tail_len - 1].to_i64
        raise FormatError.new("Invalid ORC PostScript length #{ps_len} for file size #{total_size}") if ps_len <= 0 || ps_len + 1_i64 > total_size

        ps_offset = total_size - 1_i64 - ps_len
        ps_bytes = if ps_offset >= tail_start
                     tail[(ps_offset - tail_start).to_i32, ps_len.to_i32]
                   else
                     Arrow::File::IOUtils.read_range(io, ps_offset, ps_len.to_i32)
                   end
        ps = PostScript.decode(ps_bytes)
        if ps.magic.empty? && Arrow::File::IOUtils.read_range(io, 0_i64, ORC_MAGIC.size) != ORC_MAGIC
          raise FormatError.new("Not an ORC file: missing \"ORC\" magic")
        end

        block_size = Math.min(ps.compression_block_size, CompressionChunkCodec::MAX_BLOCK_SIZE.to_u64).to_i32
        block_size = CompressionChunkCodec::MAX_BLOCK_SIZE if block_size == 0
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
                        Arrow::File::IOUtils.read_range(io, footer_offset, footer_len.to_i32)
                      end
        footer_raw = CompressionChunkCodec.decompress_metadata(footer_comp, ps.compression, block_size)
        footer = Footer.decode(footer_raw)

        file_meta : FileMetadata? = nil
        if meta_len > 0_i64
          meta_comp = if meta_offset >= tail_start
                        tail[(meta_offset - tail_start).to_i32, meta_len.to_i32]
                      else
                        Arrow::File::IOUtils.read_range(io, meta_offset, meta_len.to_i32)
                      end
          meta_raw = CompressionChunkCodec.decompress_metadata(meta_comp, ps.compression, block_size)
          file_meta = FileMetadata.decode(meta_raw)
        end

        rows = footer.stripes.sum(0_u64, &.number_of_rows)
        footer.number_of_rows = rows if footer.number_of_rows == 0
        unless rows == footer.number_of_rows
          raise FormatError.new("ORC stripe row counts do not add up to #{footer.number_of_rows}")
        end

        encryption = decrypt_statistics(io, ps, footer, file_meta, meta_offset, block_size, keys)
        schema = OrcSchemaMapper.to_arrow_schema(footer, encryption)
        OrcFileMeta.new(total_size, ps, footer, file_meta, schema, encryption, masked)
      end

      private def decrypt_statistics(io : IO, script : PostScript, footer : Footer, metadata : FileMetadata?, meta_offset : Int64, block_size : Int32, keys : KeyProvider?) : FileEncryption?
        return nil unless stored = footer.encryption
        encryption = FileEncryption.new(stored, footer, keys)
        length = script.stripe_statistics_length.to_i64
        start = meta_offset - length
        unpack = ->(bytes : Bytes) { CompressionChunkCodec.decompress_metadata(bytes, script.compression, block_size) }
        encryption.reveal_statistics(footer, metadata, unpack) do |offset, size|
          raise FormatError.new("Encrypted ORC statistics exceed their section") unless start >= 0 && offset + size <= length
          Arrow::File::IOUtils.read_range(io, start + offset, size.to_i32)
        end
        encryption
      end

      # Reads ORC file metadata directly from an `ObjectStore` at `path` using range reads.
      #
      # ```
      # meta = Arrow::ORC::Reader.read_file_meta(store, "employees.orc")
      # meta.num_rows
      # ```
      def read_file_meta(
        store : ::ObjectStore,
        path : String,
        keys : KeyProvider? = nil,
        masked : MaskedColumns = MaskedColumns::Read,
      ) : OrcFileMeta
        io = ObjectStore::RangeReadIO.new(store, path)
        begin
          read_file_meta(io, io.size, keys, masked)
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
        keys : KeyProvider? = nil,
        masked : MaskedColumns = MaskedColumns::Read,
      ) : Array(Arrow::RecordBatch)
        meta = read_file_meta(io, file_size, keys, masked)
        out_schema = projection ? meta.schema.project(projection) : meta.schema
        options = Arrow::File::ReadOptions.new(
          projection: projection,
          predicates: predicates,
          limit: fetch,
          pool: pool,
          metrics: metrics,
        )
        inner = OrcBatchStream.new(io, meta, out_schema, options)
        stream = Arrow::File::LimitedBatchStream.new(inner, limit: fetch, metrics: metrics)
        begin
          stream.collect_batches
        ensure
          stream.close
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
        schema = projection ? meta.schema.project(projection) : meta.schema
        options = Arrow::File::ReadOptions.new(projection: projection, predicates: predicates, pool: pool, metrics: metrics)
        guard_corrupt { decode_stripe(io, meta, stripe_idx, options, schema) }
      end

      private def decode_stripe(io : IO, meta : OrcFileMeta, stripe_idx : Int32, options : Arrow::File::ReadOptions, schema : Arrow::Schema) : Arrow::RecordBatch?
        reader = StripeReader.new(io, meta, stripe_idx, schema, options, split: false)
        begin
          reader.next_batch
        ensure
          reader.release
        end
      end
    end

    # :nodoc:
    # Reads the rows of one stripe that may satisfy the predicates.
    class StripeReader
      # Largest number of rows in one batch, and of compressed bytes read for it.
      private MAX_BATCH_ROWS  = 262_144
      private MAX_BATCH_BYTES = 32 * 1024 * 1024

      @decoder : StripeDecoder?
      @ranges : Array(StripeDecoder::GroupRange)

      # With `split`, large stripes are returned in several batches.
      def initialize(io : IO, @meta : OrcFileMeta, stripe_idx : Int32, @schema : Arrow::Schema, options : Arrow::File::ReadOptions, split : Bool)
        @meta.check_masked(options.projection, options.predicates)
        stripe = @meta.footer.stripes[stripe_idx]
        predicates = Arrow::Predicate.normalize_for_schema(options.predicates, @meta.schema)
        @fields = options.projection || (0...@meta.schema.size).to_a
        @pool = options.pool
        @ranges = [] of StripeDecoder::GroupRange
        @batch_groups = Int32::MAX
        @empty = stripe.number_of_rows == 0
        return if @empty

        decoder = StripeDecoder.new(io, @meta, stripe_idx, @pool, whole: predicates.empty? && options.projection.nil?)
        @decoder = decoder
        begin
          @ranges = surviving_groups(decoder, predicates, options.metrics)
          surviving = @ranges.sum { |range| range.last - range.first }
          options.metrics.try do |metrics|
            metrics.record_row_groups_pruned(decoder.row_groups - surviving) if surviving < decoder.row_groups
            if surviving == 0
              metrics.record_stripes_pruned
            else
              metrics.record_stripes_read
              metrics.record_row_groups_read(surviving)
            end
          end
          @batch_groups = batch_groups(decoder) if split
          decoder.keep_streams = surviving == decoder.row_groups
        rescue ex
          decoder.release
          raise ex
        end
      end

      # Returns the next batch, or `nil` if there are no rows left.
      def next_batch : Arrow::RecordBatch?
        if @empty
          @empty = false
          return Arrow::RecordBatch.empty(@schema, @pool)
        end
        return nil unless decoder = @decoder
        ranges = take_ranges
        return nil if ranges.empty?
        decoder.start_batch

        columns = Array(Arrow::ColumnArray).new(@fields.size)
        begin
          @fields.each_with_index do |field, i|
            columns << decoder.decode(@meta.column_ids[field], @schema[i].data_type, ranges)
          end
          Arrow::RecordBatch.new(@schema, columns, ranges.sum { |range| decoder.row_count(range) }, nil)
        rescue ex
          columns.each(&.release)
          raise ex
        end
      end

      def release : Nil
        @decoder.try(&.release)
        @decoder = nil
      end

      # Returns the row groups that may hold rows that satisfy the predicates.
      private def surviving_groups(decoder : StripeDecoder, predicates : Array(ColumnPredicate), metrics : ReadMetrics?) : Array(StripeDecoder::GroupRange)
        indexes = {} of Int32 => RowIndex
        StatisticsPruner.filter_column_indices(@meta.schema, predicates).each do |field|
          decoder.row_index(@meta.column_ids[field]).try { |index| indexes[field] = index }
        end
        # A corrupt file can claim billions of row groups. Only indexed ones can be excluded.
        indexed = Math.min(indexes.each_value.max_of?(&.entries.size) || 0, decoder.row_groups)
        groups = (0...indexed).reject do |group|
          stats = {} of Int32 => ColumnStatistics
          indexes.each do |field, index|
            index.entries[group]?.try(&.statistics).try { |entry| stats[field] = entry }
          end
          !stats.empty? && StatisticsPruner.can_prune_row_group?(stats, @meta.schema, predicates, @meta)
        end
        return to_ranges(groups, indexed, decoder.row_groups) if groups.empty? && indexed == decoder.row_groups
        return to_ranges(groups, indexed, decoder.row_groups) unless blooms = bloom_pruner(decoder, predicates)

        filtered = Math.min(blooms.row_groups, decoder.row_groups)
        (indexed...filtered).each { |group| groups << group }
        remaining = groups.reject { |group| blooms.can_prune?(predicates, group) }
        metrics.try(&.record_bloom_pruned(groups.size - remaining.size)) if remaining.size < groups.size
        to_ranges(remaining, Math.max(indexed, filtered), decoder.row_groups)
      end

      private def bloom_pruner(decoder : StripeDecoder, predicates : Array(ColumnPredicate)) : BloomPruner?
        columns = {} of String => BloomPruner::Column
        BloomPruner.columns(predicates).each do |name|
          next unless field = @meta.schema.index_of?(name)
          dt = @meta.schema[field].data_type
          id = @meta.column_ids[field]
          if filters = decoder.bloom_filters(id, dt)
            columns[name] = BloomPruner::Column.new(dt, filters, @meta.decimal64?(@meta.footer.types[id]))
          end
        end
        BloomPruner.new(columns) unless columns.empty?
      end

      # Joins consecutive `groups`, and all from `rest` to `count`.
      private def to_ranges(groups : Array(Int32), rest : Int32, count : Int32) : Array(StripeDecoder::GroupRange)
        ranges = [] of StripeDecoder::GroupRange
        groups.each do |group|
          if (last = ranges.last?) && last.last == group
            ranges[-1] = StripeDecoder::GroupRange.new(last.first, group + 1)
          else
            ranges << StripeDecoder::GroupRange.new(group, group + 1)
          end
        end
        return ranges if rest == count
        first = (before = ranges.last?) && before.last == rest ? ranges.pop.first : rest
        ranges << StripeDecoder::GroupRange.new(first, count)
      end

      private def batch_groups(decoder : StripeDecoder) : Int32
        stride = @meta.footer.row_index_stride
        return Int32::MAX if stride == 0
        by_rows = MAX_BATCH_ROWS // stride
        bytes = decoder.data_size(@fields.map { |field| @meta.column_ids[field] })
        by_bytes = MAX_BATCH_BYTES.to_i64 * decoder.row_groups // Math.max(bytes, 1_i64)
        Math.min(by_rows, by_bytes).clamp(1, Int32::MAX).to_i32
      end

      # Removes the row groups of the next batch from the remaining ones.
      private def take_ranges : Array(StripeDecoder::GroupRange)
        taken = [] of StripeDecoder::GroupRange
        room = @batch_groups
        while room > 0 && (range = @ranges.first?)
          size = range.last - range.first
          if size <= room
            taken << @ranges.shift
          else
            size = room
            taken << StripeDecoder::GroupRange.new(range.first, range.first + size)
            @ranges[0] = StripeDecoder::GroupRange.new(range.first + size, range.last)
          end
          room -= size
        end
        taken
      end
    end

    # Short alias for `OrcReader`.
    alias Reader = OrcReader

    # Pull-based `Arrow::BatchStream` reading an ORC file stripe by stripe
    # with stripe pruning, row-group pruning, and column projection. Wrap with
    # `Arrow::File::LimitedBatchStream` for limit, cooperative cancellation,
    # and row-count metrics.
    #
    # ```
    # meta = Arrow::ORC::Reader.read_file_meta(io)
    # opts = Arrow::File::ReadOptions.new(pool: pool)
    # stream = Arrow::ORC::OrcBatchStream.new(io, meta, meta.schema, opts)
    # begin
    #   while batch = stream.next_batch
    #     begin
    #       batch.row_count
    #     ensure
    #       batch.release
    #     end
    #   end
    # ensure
    #   stream.close
    # end
    # ```
    class OrcBatchStream
      include Arrow::BatchStream

      # Output `Arrow::Schema` (projected when `options.projection` is set).
      getter schema : Arrow::Schema

      @io : IO
      @meta : OrcFileMeta
      @options : Arrow::File::ReadOptions
      @stripe_idx : Int32 = 0
      @closed : Bool = false
      @failure : Exception?
      @stripe : StripeReader? = nil

      # Creates a new pull-based batch stream over `io` using pre-parsed `meta`,
      # projected output `schema`, and `options`.
      def initialize(
        @io : IO,
        @meta : OrcFileMeta,
        @schema : Arrow::Schema,
        @options : Arrow::File::ReadOptions,
      )
        @meta.check_masked(@options.projection, @options.predicates)
      end

      # Decodes and returns the next batch of rows that may match the predicates, or
      # `nil` when all stripes have been consumed or the stream is closed.
      #
      # A batch never spans stripes. Stripes of many rows or bytes are split at
      # row group boundaries. After an error, all further calls raise the same.
      def next_batch : Arrow::RecordBatch?
        # Going on after an error would leave out rows.
        @failure.try { |error| raise error }
        begin
          read_batch
        rescue ex
          @failure = ex
          close
          raise ex
        end
      end

      private def read_batch : Arrow::RecordBatch?
        OrcReader.guard_corrupt do
          while !@closed
            if reader = @stripe
              if batch = reader.next_batch
                return batch
              end
              @stripe = nil
              reader.release
            end
            break unless stripe_idx = next_stripe
            @stripe = StripeReader.new(@io, @meta, stripe_idx, @schema, @options, split: true)
          end
          close
          nil
        end
      end

      # Returns the index of the next stripe that its statistics do not exclude.
      private def next_stripe : Int32?
        predicates = @options.predicates
        while @stripe_idx < @meta.stripe_count
          stripe_idx = @stripe_idx
          @stripe_idx += 1
          return stripe_idx if predicates.empty?
          stats = @meta.metadata.try(&.stripe_stats[stripe_idx]?)
          pruned = if stats
                     StatisticsPruner.can_prune_stripe?(stats.col_stats, @meta.schema, predicates, @meta)
                   else
                     predicates.any?(&.kind.always_false?)
                   end
          return stripe_idx unless pruned
          @options.metrics.try(&.record_stripes_pruned)
        end
      end

      # Releases the stripe being read. Later calls of `#next_batch` return `nil`.
      def close : Nil
        @closed = true
        @stripe.try(&.release)
        @stripe = nil
      end
    end
  end
end
