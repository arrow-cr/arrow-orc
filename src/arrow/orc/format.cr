require "arrow-file"
require "./reader"
require "./writer"

module Arrow
  module ORC
    # `Arrow::File::Format` implementation for Apache ORC v0.12 files (`.orc`).
    #
    # ```
    # format = Arrow::ORC::Format.new(
    #   Arrow::ORC::WriterOptions.new(compression: Arrow::ORC::CompressionKind::Snappy),
    #   pool: pool,
    # )
    # io = IO::Memory.new
    # format.write_batches(io, schema, [batch])
    #
    # bytes = io.to_slice
    # meta = format.read_metadata(IO::Memory.new(bytes, writable: false))
    # batches = format.read_all(
    #   IO::Memory.new(bytes, writable: false),
    #   Arrow::File::ReadOptions.new(projection: [0], limit: 10_i64, pool: pool),
    # )
    # begin
    #   batches.sum(&.row_count)
    # ensure
    #   batches.each(&.release)
    # end
    # ```
    class Format
      include Arrow::File::Format

      # Default `WriterOptions` applied by `#write_batches` and `#write_stream`.
      getter writer_options : WriterOptions

      # `Arrow::MemoryPool` used for scratch and temporary buffers during writes.
      getter pool : Arrow::MemoryPool

      # Creates a new ORC format adapter with optional `writer_options` and `pool`.
      def initialize(
        @writer_options : WriterOptions = WriterOptions.new,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
      end

      # Returns the canonical format identifier (`"orc"`).
      def name : String
        "orc"
      end

      # Returns the file extensions associated with ORC files (`[".orc"]`).
      def file_extensions : Array(String)
        [".orc"]
      end

      # Reads and returns parsed ORC file metadata (`OrcFileMeta`) from `io`
      # without decoding stripe data.
      def read_metadata(io : IO) : OrcFileMeta
        OrcReader.read_file_meta(io)
      end

      # Opens a pull-based `Arrow::BatchStream` over an ORC file in `io`, applying
      # projection, predicate pruning, row limit, cancellation, and metrics from `options`.
      #
      # ```
      # stream = format.open_stream(
      #   IO::Memory.new(bytes, writable: false),
      #   Arrow::File::ReadOptions.new(projection: [0], limit: 100_i64, pool: pool),
      # )
      # begin
      #   stream.each_batch do |batch|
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
      def open_stream(io : IO, options : Arrow::File::ReadOptions) : Arrow::BatchStream
        options.cancellation.try(&.check!)

        meta = OrcReader.read_file_meta(io)
        if empty = preflight_stream(meta.schema, options)
          return empty
        end

        options.metrics.try(&.record_files_read)

        out_schema = if proj = options.projection
                       meta.schema.project(proj)
                     else
                       meta.schema
                     end
        inner = OrcBatchStream.new(io, meta, out_schema, options)
        Arrow::File::LimitedBatchStream.new(
          inner,
          limit: options.limit,
          cancellation: options.cancellation,
          metrics: options.metrics,
        )
      end

      # Writes all `batches` conforming to `schema` into `io` as an ORC file.
      def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
        writer = OrcWriter.new(io, schema, @writer_options, @pool)
        begin
          batches.each { |b| writer.write_batch(b) }
        ensure
          writer.close
        end
      end

      # Consumes every batch from `stream`, writes them to `io` as an ORC file,
      # releases each consumed batch, and returns the total number of rows written.
      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        writer = OrcWriter.new(io, stream.schema, @writer_options, @pool)
        total_rows = 0_i64
        begin
          stream.each_batch do |batch|
            begin
              total_rows += writer.write_batch(batch)
            ensure
              batch.release
            end
          end
          total_rows
        ensure
          writer.close
        end
      end
    end
  end
end
