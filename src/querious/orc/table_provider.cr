require "querious-engine"
require "./reader"

module Querious
  module Orc
    # `Querious::TableProvider` reading an Apache ORC v0.12 file from any
    # `ObjectStore` with column projection pushdown, limit pushdown, and
    # stripe + row-group min/max/hasNull statistics pruning.
    class OrcTableProvider
      include TableProvider

      getter store : ::ObjectStore
      getter path : String
      getter file_meta : OrcFileMeta
      getter schema : Columnar::Schema

      def initialize(@store : ::ObjectStore, @path : String, file_meta : OrcFileMeta? = nil)
        @file_meta = file_meta || OrcReader.read_file_meta(@store, @path)
        @schema = @file_meta.schema
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def statistics : TableStatistics?
        TableStatistics.new(row_count: @file_meta.num_rows)
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if StatisticsPruner.prunable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        OrcScanExec.new(@store, @path, @file_meta, @schema, projection, filters, fetch)
      end
    end

    # Physical scan operator for `OrcTableProvider`.
    class OrcScanExec < ExecutionPlan
      getter store : ::ObjectStore
      getter path : String
      getter file_meta : OrcFileMeta
      getter full_schema : Columnar::Schema
      getter schema : Columnar::Schema
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?
      getter active_stripe_indices : Array(Int32)
      getter pruned_stripes : Int32
      getter partitions : Int32
      getter metrics : ReadMetrics

      def initialize(
        @store : ::ObjectStore,
        @path : String,
        @file_meta : OrcFileMeta,
        @full_schema : Columnar::Schema,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
        @partitions : Int32 = 1,
        active_stripe_indices : Array(Int32)? = nil,
        pruned_stripes : Int32? = nil,
      )
        raise ArgumentError.new("OrcScanExec partitions must be >= 1, got #{@partitions}") if @partitions < 1
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
        @metrics = ReadMetrics.new

        if precomputed = active_stripe_indices
          @active_stripe_indices = precomputed
          @pruned_stripes = pruned_stripes || 0
        else
          @active_stripe_indices = [] of Int32
          pruned = 0
          fm = @file_meta.metadata
          @file_meta.footer.stripes.each_index do |si|
            if !@filters.empty? && fm && (ss = fm.stripe_stats[si]?) &&
               StatisticsPruner.can_prune_stripe?(ss.col_stats, @full_schema, @filters)
              pruned += 1
            else
              @active_stripe_indices << si
            end
          end
          @pruned_stripes = pruned
        end
        @metrics.stripes_pruned = @pruned_stripes
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        if @partitions == 1 && @fetch.nil? && @active_stripe_indices.size > 1 && target_partitions > 1
          eff = Math.min(target_partitions, @active_stripe_indices.size)
          OrcScanExec.new(
            @store,
            @path,
            @file_meta,
            @full_schema,
            @projection,
            @filters,
            @fetch,
            partitions: eff,
            active_stripe_indices: @active_stripe_indices,
            pruned_stripes: @pruned_stripes,
          )
        else
          self
        end
      end

      def estimated_row_count : Int64?
        total = @active_stripe_indices.sum { |si| @file_meta.footer.stripes[si].number_of_rows.to_i64 }
        if f = @fetch
          Math.min(total, f)
        else
          total
        end
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("OrcScanExec partition #{partition} out of range 0...#{@partitions}")
        end

        part_stripes = if @partitions == 1
                         @active_stripe_indices
                       else
                         total = @active_stripe_indices.size
                         base = total // @partitions
                         rem = total % @partitions
                         start = partition * base + Math.min(partition, rem)
                         len = base + (partition < rem ? 1 : 0)
                         len > 0 ? @active_stripe_indices[start, len] : [] of Int32
                       end

        store = @store
        path = @path
        file_meta = @file_meta
        projection = @projection
        filters = @filters
        fetch = @fetch
        out_schema = @schema
        pool = context.memory_pool
        metrics = @metrics

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          emitted = 0_i64
          unless part_stripes.empty?
            io = ObjectStore::RangeReadIO.new(store, path, size: file_meta.file_size)
            begin
              part_stripes.each do |si|
                break if sender.cancelled?
                break if fetch && emitted >= fetch

                batch = OrcReader.read_stripe(io, file_meta, si, projection, filters, pool, metrics)
                next unless batch

                if fetch
                  rem = (fetch - emitted).to_i32
                  if batch.row_count > rem
                    sliced = batch.slice(0, rem)
                    batch.release
                    batch = sliced
                  end
                end

                begin
                  context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
                rescue ex
                  batch.release
                  raise ex
                end

                emitted += batch.row_count.to_i64
                break unless sender.send(batch)
              end
            ensure
              io.close
            end
          end
          sender.send(Watermark::MAX)
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["OrcScanExec: #{@path.inspect} stripes=#{@active_stripe_indices.size}/#{@file_meta.stripe_count}"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        parts << "pruned_stripes=#{@pruned_stripes}" if @pruned_stripes > 0
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end
  end
end
