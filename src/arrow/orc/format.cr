require "arrow-file"
require "./reader"
require "./writer"

module Arrow
  module ORC
    # Pull-based `Arrow::BatchStream` reading an ORC file one stripe at a time
    # with stripe pruning, row-group pruning, column projection, limit,
    # cancellation, and `Arrow::Stats::ReadMetrics` accounting.
    class OrcBatchStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema

      @io : IO
      @meta : OrcFileMeta
      @options : Arrow::File::ReadOptions
      @stripe_idx : Int32 = 0
      @emitted : Int64 = 0_i64
      @closed : Bool = false

      def initialize(
        @io : IO,
        @meta : OrcFileMeta,
        @schema : Arrow::Schema,
        @options : Arrow::File::ReadOptions,
      )
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed
        stripes = @meta.footer.stripes
        predicates = @options.predicates
        metrics = @options.metrics
        limit = @options.limit

        while @stripe_idx < stripes.size
          @options.cancellation.try(&.check!)
          if limit && @emitted >= limit
            close
            return nil
          end

          si = @stripe_idx
          @stripe_idx += 1

          if !predicates.empty?
            if (fm = @meta.metadata) && (ss = fm.stripe_stats[si]?)
              if StatisticsPruner.can_prune_stripe?(ss.col_stats, @meta.schema, predicates)
                metrics.try(&.record_stripes_pruned)
                next
              end
            elsif predicates.any?(&.kind.always_false?)
              metrics.try(&.record_stripes_pruned)
              next
            end
          end

          batch = OrcReader.read_stripe(
            @io,
            @meta,
            si,
            @options.projection,
            predicates,
            @options.pool,
            metrics,
          )
          next unless batch

          if limit
            rem = (limit - @emitted).to_i32
            if batch.row_count > rem
              sliced = batch.slice(0, rem)
              batch.release
              batch = sliced
            end
          end

          @emitted += batch.row_count.to_i64
          metrics.try(&.record_rows_read(batch.row_count))
          return batch
        end

        close
        nil
      end

      def close : Nil
        @closed = true
      end
    end

    # `Arrow::File::Format` implementation for Apache ORC v0.12 files (`.orc`).
    class Format
      include Arrow::File::Format

      getter writer_options : WriterOptions
      getter pool : Arrow::MemoryPool

      def initialize(
        @writer_options : WriterOptions = WriterOptions.new,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
      end

      def name : String
        "orc"
      end

      def file_extensions : Array(String)
        [".orc"]
      end

      def read_metadata(io : IO) : OrcFileMeta
        OrcReader.read_file_meta(io)
      end

      def open_stream(io : IO, options : Arrow::File::ReadOptions) : Arrow::BatchStream
        options.cancellation.try(&.check!)
        options.metrics.try(&.record_files_total)

        meta = OrcReader.read_file_meta(io)
        out_schema = if proj = options.projection
                       meta.schema.project(proj)
                     else
                       meta.schema
                     end

        if options.predicates.any?(&.kind.always_false?)
          options.metrics.try(&.record_files_pruned)
          return Arrow::EmptyBatchStream.new(out_schema)
        end

        options.metrics.try(&.record_files_read)

        if (lim = options.limit) && lim <= 0_i64
          return Arrow::EmptyBatchStream.new(out_schema)
        end

        OrcBatchStream.new(io, meta, out_schema, options)
      end

      def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
        writer = OrcWriter.new(io, schema, @writer_options, @pool)
        begin
          batches.each { |b| writer.write_batch(b) }
        ensure
          writer.close
        end
      end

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
