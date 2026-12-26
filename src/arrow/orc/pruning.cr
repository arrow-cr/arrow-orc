require "arrow-predicate"
require "arrow-stats"
require "./bloom_filter"
require "./decimal_text"
require "./proto"

module Arrow
  module ORC
    # Evaluates `Arrow::Predicate`s (including `Compare`, `InList`, `IsNull`,
    # `IsNotNull`, `And`, `Or`, `Not`, `AlwaysFalse`) against ORC
    # `ColumnStatistics` via `Arrow::Stats::Pruner` to prune entire stripes and
    # individual row groups before reading data streams.
    #
    # ```
    # preds = [Arrow::Predicate.gte("id", 500_i64)]
    # pruned = Arrow::ORC::StatisticsPruner.can_prune_stripe?(
    #   stripe_stats.col_stats,
    #   meta.schema,
    #   preds,
    # )
    # ```
    module StatisticsPruner
      extend self

      # Synthetic row count (>= 2) allowing `ColumnStats` to represent all-null
      # (`null_count == 2`), mixed (`null_count == 1`), and non-null (`null_count == 0`)
      # uniformly across all columns in a single stripe or row group.
      private SYNTHETIC_ROW_COUNT = 2_i64

      # Returns `true` if `col_stats` (indexed by ORC column id, with the root struct
      # at index `0`) prove that no row in the stripe can satisfy all `predicates`.
      #
      # Files with nested columns need `meta` to find the ids of their columns.
      # `meta` also excludes statistics that the writer of the file got wrong.
      def can_prune_stripe?(
        col_stats : Array(ColumnStatistics),
        schema : Arrow::Schema,
        predicates : Array(ColumnPredicate),
        meta : OrcFileMeta? = nil,
      ) : Bool
        return false if predicates.empty?
        ids = meta.try(&.column_ids)
        columns = build_stats_map(schema, predicates, meta) do |col_idx|
          col_stats[ids ? ids[col_idx] : col_idx + 1]?
        end
        Arrow::Stats::Pruner.can_prune_all?(predicates, SYNTHETIC_ROW_COUNT, columns, schema: schema)
      end

      # Returns `true` if per-column row-group statistics `rg_stats` (keyed by
      # 0-based Arrow column index) prove that no row in the row group can satisfy
      # all `predicates`.
      def can_prune_row_group?(
        rg_stats : Hash(Int32, ColumnStatistics),
        schema : Arrow::Schema,
        predicates : Array(ColumnPredicate),
        meta : OrcFileMeta? = nil,
      ) : Bool
        return false if predicates.empty?
        columns = build_stats_map(schema, predicates, meta) { |col_idx| rg_stats[col_idx]? }
        Arrow::Stats::Pruner.can_prune_all?(predicates, SYNTHETIC_ROW_COUNT, columns, schema: schema)
      end

      # Returns the sorted, deduplicated 0-based column indices in `schema`
      # referenced by `predicates`.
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
        meta : OrcFileMeta?,
        &stats_for_col : Int32 -> ColumnStatistics?
      ) : Hash(String, Arrow::Stats::ColumnStats)
        col_names = Set(String).new
        predicates.each(&.collect_columns(col_names))
        columns = Hash(String, Arrow::Stats::ColumnStats).new(initial_capacity: col_names.size)
        col_names.each do |name|
          next unless idx = schema.index_of?(name)
          next unless stats = yield idx
          dt = schema[idx].data_type
          # A union is null where its value is, which its own statistics do not tell.
          next if dt.kind.union?
          columns[name] = to_column_stats(stats, dt, bounds: meta.nil? || trusted_bounds?(meta, dt))
        end
        columns
      end

      # Whether the bounds of a column can be relied on.
      private def trusted_bounds?(meta : OrcFileMeta, dt : Arrow::DataType) : Bool
        return true unless meta.footer.writer.nil? || meta.footer.writer == 0
        case dt.kind
        when .utf8_view?
          # HIVE-8732: string bounds were compared in the wrong order.
          meta.postscript.writer_version >= 1
        when .decimal128?
          # ORC-517: bounds of short decimals were wrong in ORC 1.5.0 to 1.5.5.
          meta.postscript.writer_version != 6 || dt.precision.not_nil! > 18
        else
          true
        end
      end

      private def to_column_stats(stats : ColumnStatistics, dt : Arrow::DataType, bounds : Bool) : Arrow::Stats::ColumnStats
        nv = stats.number_of_values
        if nv == 0_u64
          null_count = stats.has_null? ? SYNTHETIC_ROW_COUNT : 0_i64
          return Arrow::Stats::ColumnStats.new(null_count: null_count)
        end

        null_count = stats.has_null? ? 1_i64 : 0_i64
        min_v : Arrow::PredicateValue = nil
        max_v : Arrow::PredicateValue = nil
        nan_count = 0_i64
        return Arrow::Stats::ColumnStats.new(null_count: null_count) unless bounds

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
            # Writers disagree on how to round to milliseconds.
            lo_ms = lo.to_i128 - 1
            hi_ms = hi.to_i128 + 1
            case dt.time_unit || Arrow::TimeUnit::Nanosecond
            when .second?
              min_v = lo_ms // 1_000
              max_v = -(-hi_ms // 1_000)
            when .millisecond?
              min_v = lo_ms
              max_v = hi_ms
            when .microsecond?
              min_v = lo_ms * 1_000
              max_v = hi_ms * 1_000
            else
              min_v = lo_ms * 1_000_000
              max_v = hi_ms * 1_000_000
            end
          end
        when .float32?, .float64?
          if ds = stats.double_statistics
            # ORC has no NaN count; writers let NaN propagate into the sum.
            nan_count = 1_i64 if ds.sum.nil? || ds.sum.try(&.nan?)
            if (lo = ds.minimum) && (hi = ds.maximum)
              if lo.nan? || hi.nan?
                nan_count = 1_i64
              else
                min_v = lo
                max_v = hi
              end
            end
          end
        when .utf8_view?
          if ss = stats.string_statistics
            min_v = ss.lowest
            max_v = ss.highest
          end
        when .decimal128?
          if (ds = stats.decimal_statistics) && (lo = ds.minimum) && (hi = ds.maximum)
            scale = dt.scale.not_nil!.to_i32
            min_v = DecimalText.bound(lo, scale, up: false)
            max_v = DecimalText.bound(hi, scale, up: true)
          end
        when .boolean?
          if (bs = stats.bucket_statistics) && !bs.count.empty?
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

    # :nodoc:
    # Excludes row groups that contain none of the values a predicate asks for,
    # according to their bloom filters.
    struct BloomPruner
      # Bloom filters of a column, one per row group. `decimal_longs` tells whether
      # decimals were added as unscaled integers.
      record Column, data_type : Arrow::DataType, filters : Array(BloomFilter), decimal_longs : Bool

      def initialize(@columns : Hash(String, Column))
      end

      # Number of row groups that a filter tells something about.
      def row_groups : Int32
        @columns.each_value.max_of?(&.filters.size) || 0
      end

      # Returns the names of the columns whose bloom filters can decide `predicates`.
      def self.columns(predicates : Array(ColumnPredicate)) : Set(String)
        names = Set(String).new
        predicates.each { |predicate| collect(predicate, names) }
        names
      end

      private def self.collect(predicate : ColumnPredicate, names : Set(String)) : Nil
        if predicate.kind.and? || predicate.kind.or?
          predicate.left.try { |left| collect(left, names) }
          predicate.right.try { |right| collect(right, names) }
        elsif sought_values(predicate)
          names << predicate.column
        end
      end

      # The values one of which a row must have to satisfy `predicate`, if it is
      # an equality or membership test.
      protected def self.sought_values(predicate : ColumnPredicate) : Array(PredicateValue)?
        case predicate.kind
        when .compare? then [predicate.value] of PredicateValue if predicate.op.eq?
        when .in_list? then predicate.values unless predicate.negated?
        end
      end

      # Whether no row of `row_group` can satisfy all `predicates`.
      def can_prune?(predicates : Array(ColumnPredicate), row_group : Int32) : Bool
        predicates.any? { |predicate| excluded?(predicate, row_group) }
      end

      private def excluded?(predicate : ColumnPredicate, row_group : Int32) : Bool
        left = predicate.left
        right = predicate.right
        if predicate.kind.and?
          return (left ? excluded?(left, row_group) : false) || (right ? excluded?(right, row_group) : false)
        elsif predicate.kind.or?
          return left && right ? excluded?(left, row_group) && excluded?(right, row_group) : false
        end
        return false unless values = BloomPruner.sought_values(predicate)
        return false unless column = @columns[predicate.column]?
        return false unless filter = column.filters[row_group]?
        values.all? { |value| !value.nil? && absent?(filter, column, value) }
      end

      private def absent?(filter : BloomFilter, column : Column, value : PredicateValue) : Bool
        dt = column.data_type
        candidates = case dt.kind
                     when .int8?, .int16?, .int32?, .int64?, .date32? then integers(value)
                     when .float32?, .float64?                        then floats(value)
                     when .utf8_view?, .binary_view?                  then bytes(value)
                     when .timestamp?                                 then timestamps(value, dt)
                     when .decimal128?                                then decimals(value, dt, column.decimal_longs)
                     end
        !candidates.nil? && candidates.none? { |candidate| filter.includes?(candidate) }
      end

      private def integers(value : PredicateValue) : Array(Int64)?
        case value
        when Int
          [value.to_i64] if Int64::MIN <= value <= Int64::MAX
        when Float
          [value.to_i64] if value.abs < 2.0 ** 53 && value == value.trunc
        end
      end

      private def floats(value : PredicateValue) : Array(Float64)?
        wide = case value
               when Int128     then return nil
               when Int, Float then value.to_f64
               else                 return nil
               end
        return nil if wide.nan?
        return [0.0, -0.0] if wide == 0
        # The literal may stand for the nearest value of a FLOAT column.
        [wide, wide.to_f32!.to_f64]
      end

      private def bytes(value : PredicateValue) : Array(Bytes)?
        case value
        when String then [value.to_slice]
        when Bytes  then [value]
        end
      end

      # Writers disagree on how to round to milliseconds.
      private def timestamps(value : PredicateValue, dt : Arrow::DataType) : Array(Int64)?
        return nil unless value.is_a?(Int)
        wide = value.to_i128
        millis = case dt.time_unit || Arrow::TimeUnit::Nanosecond
                 when .second?      then wide * 1000
                 when .millisecond? then wide
                 when .microsecond? then wide // 1000
                 else                    wide // 1_000_000
                 end
        return nil unless Int64::MIN < millis < Int64::MAX
        [millis.to_i64 - 1, millis.to_i64, millis.to_i64 + 1]
      end

      # Decimal literals are unscaled, at the scale of the column.
      private def decimals(value : PredicateValue, dt : Arrow::DataType, longs : Bool) : Array(Int64 | Bytes)?
        return nil unless value.is_a?(Int128)
        candidates = [] of Int64 | Bytes
        if longs
          return nil unless Int64::MIN <= value <= Int64::MAX
          candidates << value.to_i64
        else
          scale = dt.scale.not_nil!.to_i32
          candidates << DecimalText.format(value, scale).to_slice
          candidates << Arrow::Decimal128Array.format_i128(value, scale).to_slice
        end
        candidates
      end
    end
  end
end
