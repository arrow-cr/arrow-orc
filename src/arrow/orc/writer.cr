require "arrow-array"
require "arrow-select"
require "object-store"
require "./proto"
require "./column_storage"
require "./compression"
require "./rle"
require "./schema_mapper"
require "./stripe_encoder"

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
      # Defaults to `CompressionKind::Zlib` for compactness (~500 ns/row). For
      # write-heavy workloads, `CompressionKind::Snappy`, `CompressionKind::Lz4`,
      # `CompressionKind::Zstd`, or `CompressionKind::None` (2–28 ns/row) are
      # substantially faster.
      getter compression : CompressionKind

      # Uncompressed byte size of each compression chunk.
      getter compression_block_size : Int32

      # Target maximum number of rows buffered per ORC stripe.
      getter stripe_rows : Int32

      # Target maximum size of a stripe before encoding. A stripe ends early if more rows would
      # make it larger, so wide rows are buffered in bounded memory. A single row may exceed it.
      getter stripe_bytes : Int64

      # Number of rows per row group recorded in `ROW_INDEX` streams.
      getter row_index_stride : Int32

      # Maximum distinct-values-to-rows ratio (`0.0..1.0`) for encoding string
      # columns with `DICTIONARY_V2`; set to `0.0` to always use `DIRECT_V2`.
      getter dictionary_key_size_threshold : Float64

      # Names of the top-level columns to write bloom filters for. Nested columns get
      # one for each column they contain.
      getter bloom_filter_columns : Array(String)

      # False positive probability of the bloom filters.
      getter bloom_filter_fpp : Float64

      # Creates writer options, raising `ArgumentError` if a value is out of range.
      def initialize(
        @compression : CompressionKind = CompressionKind::Zlib,
        @compression_block_size : Int32 = CompressionChunkCodec::DEFAULT_BLOCK_SIZE,
        @stripe_rows : Int32 = 100_000,
        @row_index_stride : Int32 = 10_000,
        @dictionary_key_size_threshold : Float64 = 0.8,
        @bloom_filter_columns : Array(String) = [] of String,
        @bloom_filter_fpp : Float64 = 0.01,
        @stripe_bytes : Int64 = 256_i64 << 20,
      )
        raise ArgumentError.new("bloom_filter_fpp must be between 0 and 1") unless 0 < @bloom_filter_fpp < 1
        raise ArgumentError.new("stripe_rows must be > 0") if @stripe_rows <= 0
        raise ArgumentError.new("stripe_bytes must be > 0") if @stripe_bytes <= 0
        raise ArgumentError.new("row_index_stride must be > 0") if @row_index_stride <= 0
        raise ArgumentError.new("compression_block_size must be > 0") if @compression_block_size <= 0
        if @compression_block_size > CompressionChunkCodec::MAX_BLOCK_SIZE
          raise ArgumentError.new("compression_block_size must be <= #{CompressionChunkCodec::MAX_BLOCK_SIZE}")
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
    #   writer.close
    # ensure
    #   writer.abort # frees what is buffered if something failed
    # end
    # ```
    class OrcWriter
      # Arrow schema of the ORC file being written.
      getter schema : Arrow::Schema

      # Active writer configuration options.
      getter options : WriterOptions

      # Total number of rows accepted via `#write_batch` so far.
      getter rows_written : Int64 = 0_i64

      # Returns `true` once `#close` has flushed the final stripe and written the file
      # trailer, or `#abort` gave up.
      getter? closed : Bool = false

      @io : IO
      @pool : Arrow::MemoryPool
      @orc_types : Array(OrcType)
      @stripes : Array(StripeInformation)
      @stripe_stats : Array(StripeStatistics)
      @file_stats : Array(ColumnStatistics)
      @buffered_batches : Array(Arrow::RecordBatch)
      @buffered_rows : Int32 = 0
      @buffered_bytes : Int64 = 0_i64
      @current_offset : UInt64 = 0_u64
      @bloom_columns : Set(Int32)
      @comp_scratch : CompressionScratch? = nil

      # Opens a new ORC writer targeting `io` with `schema`, `options`, and `pool`,
      # immediately writing the 3-byte `"ORC"` file header magic.
      def initialize(
        @io : IO,
        @schema : Arrow::Schema,
        @options : WriterOptions = WriterOptions.new,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        @stored_schema = ColumnStorage.schema(@schema)
        @orc_types = OrcSchemaMapper.to_orc_types(@stored_schema)
        @kernels_suffice = @stored_schema.same?(@schema) && @schema.fields.none? { |field| ColumnStorage.union?(field.data_type) }
        @stripes = [] of StripeInformation
        @stripe_stats = [] of StripeStatistics
        @file_stats = Array(ColumnStatistics).new(@orc_types.size) { ColumnStatistics.new }
        @buffered_batches = [] of Arrow::RecordBatch
        @bloom_columns = Set(Int32).new
        @bloom_columns = bloom_columns

        @io.write(ORC_MAGIC)
        @current_offset = ORC_MAGIC.size.to_u64
      end

      # Appends all active rows of `batch` to the ORC stream (compacting any
      # selection vector and flushing full stripes automatically). Returns rows written.
      # If that fails, other than for the schema, the writer is aborted, as the file would
      # lack rows.
      def write_batch(batch : Arrow::RecordBatch) : Int64
        raise FormatError.new("OrcWriter is already closed") if @closed
        n = batch.row_count
        return 0_i64 if n == 0

        check_schema(batch.schema)
        begin
          add(batch, n)
        rescue ex
          abort
          raise ex
        end
        @rows_written += n.to_i64
        n.to_i64
      end

      private def add(batch : Arrow::RecordBatch, n : Int32) : Nil
        # Materialize selection vector if filtered so stripe columns are dense
        dense = if !@kernels_suffice
                  ColumnStorage.store(batch, @stored_schema, @pool)
                elsif batch.filtered?
                  Arrow::Kernels.compact(batch, @pool)
                else
                  batch.retain
                end

        begin
          pos = 0
          while pos < n
            space = @options.stripe_rows - @buffered_rows
            take = Math.min(space, n - pos)
            size = byte_size(dense, pos, take)
            if size > (room = @options.stripe_bytes - @buffered_bytes)
              # The most rows that fit, or one if that is too much for any stripe.
              take = (1..take).bsearch { |rows| byte_size(dense, pos, rows) > room }.not_nil! - 1
              if take == 0
                if @buffered_rows > 0
                  flush_stripe
                  next
                end
                take = 1
              end
              size = byte_size(dense, pos, take)
            end
            slice = (pos == 0 && take == n) ? dense.retain : dense.slice(pos, take)
            @buffered_batches << slice
            @buffered_rows += take
            @buffered_bytes += size
            pos += take
            flush_stripe if @buffered_rows >= @options.stripe_rows || @buffered_bytes >= @options.stripe_bytes
          end
        ensure
          dense.release
        end
      end

      private def byte_size(batch : Arrow::RecordBatch, from : Int32, rows : Int32) : Int64
        dictionaries = @options.dictionary_key_size_threshold > 0
        batch.columns.sum(0_i64) { |column| ColumnStorage.byte_size(column, from...from + rows, dictionaries) }
      end

      # Values are encoded by the type of the file, whatever the batch calls them.
      private def check_schema(schema : Arrow::Schema) : Nil
        return if schema.same?(@schema)
        matches = schema.size == @schema.size && schema.fields.each_with_index.all? do |field, i|
          mine = @schema[i].data_type
          theirs = field.data_type
          mine.same_layout?(theirs) ||
            (mine.kind.timestamp? && theirs.kind.timestamp? && mine.time_unit == theirs.time_unit && !mine.timezone.nil? == !theirs.timezone.nil?)
        end
        raise TypeError.new("Batch with schema #{schema} does not fit the ORC file with #{@schema}") unless matches
      end

      # Flushes any buffered batches into a completed ORC stripe. If that fails, the writer
      # is aborted, as the file would lack their rows.
      def flush_stripe : Nil
        return if @buffered_rows == 0

        batches = @buffered_batches
        @buffered_batches = [] of Arrow::RecordBatch
        @buffered_rows = 0
        @buffered_bytes = 0_i64
        merged = nil
        begin
          merged = if batches.size == 1
                     batches[0].retain
                   elsif @kernels_suffice
                     Arrow::Kernels.concat_batches(batches, @schema, @pool)
                   else
                     ColumnStorage.concat_batches(batches, @stored_schema, @pool)
                   end
          write_stripe_batch(merged)
        rescue ex
          abort
          raise ex
        ensure
          merged.try(&.release)
          batches.each(&.release)
        end
      end

      # Flushes any remaining rows and writes the ORC `FileMetadata`, `Footer`,
      # `PostScript`, and 1-byte postscript length trailer. Does nothing after `#abort`.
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
          @schema.metadata.try &.each { |key, value| user_meta[key] = value.to_slice }
          if tu = OrcSchemaMapper.encode_time_units(@schema)
            user_meta[OrcSchemaMapper::TIME_UNIT_META_KEY] = tu
            user_meta[OrcSchemaMapper::TIMESTAMP_CONVENTION_META_KEY] = "orc".to_slice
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
            writer_version: CURRENT_WRITER_VERSION,
            magic: "ORC",
          )
          ps_bytes = ps.encode
          raise FormatError.new("ORC PostScript exceeds 255 bytes (#{ps_bytes.size})") if ps_bytes.size > 255
          @io.write(ps_bytes)

          # 4. Write 1-byte postscript length
          @io.write_byte(ps_bytes.size.to_u8)
        ensure
          abort
        end
      end

      # Frees everything that is buffered without finishing the file, which cannot be read
      # then. Does nothing after `#close`.
      def abort : Nil
        @closed = true
        @buffered_batches.each(&.release)
        @buffered_batches.clear
        @buffered_rows = 0
        @buffered_bytes = 0_i64
        if scratch = @comp_scratch
          @comp_scratch = nil
          scratch.release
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
          writer.close
        ensure
          writer.abort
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
            writer.close
          ensure
            writer.abort
          end
        end
        rows
      end

      private def write_stripe_batch(batch : Arrow::RecordBatch) : Nil
        encoder = StripeEncoder.new(@orc_types, @options, @bloom_columns, acquire_comp_scratch, @pool)
        begin
          encoder.encode(batch)
        rescue ex : OverflowError | IO::EOFError
          raise FormatError.new("A column of an ORC stripe takes more than 2 GiB; lower WriterOptions#stripe_rows or #stripe_bytes", cause: ex)
        end

        streams = [] of StreamInfo
        index_length = 0_u64
        data_length = 0_u64
        encoder.each_stream do |info, bytes|
          @io.write(bytes)
          if info.kind.row_index? || info.kind.bloom_filter_utf8?
            index_length += info.length
          else
            data_length += info.length
          end
          streams << info
        end
        footer = StripeFooter.new(streams: streams, columns: encoder.encodings, writer_timezone: "UTC")
        footer_bytes = CompressionChunkCodec.compress_stream(footer.encode, @options.compression, @options.compression_block_size)
        @io.write(footer_bytes)

        @stripes << StripeInformation.new(
          offset: @current_offset,
          index_length: index_length,
          data_length: data_length,
          footer_length: footer_bytes.size.to_u64,
          number_of_rows: batch.row_count.to_u64,
        )
        @stripe_stats << StripeStatistics.new(encoder.statistics)
        encoder.statistics.each_with_index { |stats, id| @file_stats[id].merge!(stats) }
        @current_offset += index_length + data_length + footer_bytes.size
      ensure
        encoder.try(&.release)
      end

      # Returns the ids of the leaf columns below the fields named in the options.
      private def bloom_columns : Set(Int32)
        ids = Set(Int32).new
        @options.bloom_filter_columns.each do |name|
          index = @schema.index_of?(name) || raise ArgumentError.new("Unknown bloom filter column #{name.inspect}")
          first = @orc_types[0].subtypes[index].to_i32
          last = @orc_types[0].subtypes[index + 1]?.try(&.to_i32) || @orc_types.size
          (first...last).each { |id| ids << id if bloom_filterable?(@orc_types[id].kind) }
        end
        ids
      end

      private def bloom_filterable?(kind : TypeKind) : Bool
        !(kind.boolean? || kind.struct? || kind.list? || kind.map? || kind.union?)
      end
    end

    # Short alias for `OrcWriter`.
    alias Writer = OrcWriter
  end
end
