require "querious-engine"
require "./proto"

module Querious
  module Orc
    # Evaluates pushed-down SQL predicates (`=`, `<`, `<=`, `>`, `>=`, `IS NULL`,
    # `IS NOT NULL`, `AND` conjuncts) against ORC `ColumnStatistics` to prune
    # entire stripes AND individual 10,000-row row groups before reading data streams.
    module StatisticsPruner
      extend self

      def prunable_filter?(expr : LogicalExpr) : Bool
        case expr
        when IsNullExpr
          expr.expr.is_a?(ColumnExpr)
        when BinaryExpr
          if expr.op.and?
            prunable_filter?(expr.left) || prunable_filter?(expr.right)
          else
            expr.op.comparison? && (
              (expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)) ||
                (expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr))
            )
          end
        else
          false
        end
      end

      # Returns `true` if the stripe (with `col_stats` indexed by ORC column ID,
      # where root struct is 0 and field `i` is `i + 1`) can be safely skipped.
      def can_prune_stripe?(
        col_stats : Array(ColumnStatistics),
        schema : Columnar::Schema,
        filters : Array(LogicalExpr),
      ) : Bool
        filters.any? { |f| filter_prunes_by_lookup?(schema, f) { |col_idx| col_stats[col_idx + 1]? } }
      end

      # Returns `true` if a row group (with `rg_stats` keyed by schema column index)
      # can be safely skipped.
      def can_prune_row_group?(
        rg_stats : Hash(Int32, ColumnStatistics),
        schema : Columnar::Schema,
        filters : Array(LogicalExpr),
      ) : Bool
        filters.any? { |f| filter_prunes_by_lookup?(schema, f) { |col_idx| rg_stats[col_idx]? } }
      end

      # Returns the set of schema column indices referenced by prunable predicates.
      def filter_column_indices(schema : Columnar::Schema, filters : Array(LogicalExpr)) : Array(Int32)
        indices = Set(Int32).new
        filters.each do |f|
          collect_filter_cols(f, schema, indices)
        end
        indices.to_a.sort!
      end

      private def collect_filter_cols(expr : LogicalExpr, schema : Columnar::Schema, out_set : Set(Int32)) : Nil
        case expr
        when IsNullExpr
          if (ce = expr.expr.as?(ColumnExpr)) && (idx = schema.index_of?(ce.name))
            out_set << idx
          end
        when BinaryExpr
          if expr.op.and?
            collect_filter_cols(expr.left, schema, out_set)
            collect_filter_cols(expr.right, schema, out_set)
          elsif expr.op.comparison?
            if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
              if idx = schema.index_of?(expr.left.as(ColumnExpr).name)
                out_set << idx
              end
            elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
              if idx = schema.index_of?(expr.right.as(ColumnExpr).name)
                out_set << idx
              end
            end
          end
        end
      end

      private def filter_prunes_by_lookup?(
        schema : Columnar::Schema,
        expr : LogicalExpr,
        &stats_for_col : Int32 -> ColumnStatistics?
      ) : Bool
        case expr
        when IsNullExpr
          col_expr = expr.expr.as?(ColumnExpr)
          return false unless col_expr
          col_idx = schema.index_of?(col_expr.name)
          return false unless col_idx
          stats = yield col_idx
          return false unless stats
          if expr.negated?
            # IS NOT NULL -> prune if there are ZERO non-null values
            stats.number_of_values == 0_u64
          else
            # IS NULL -> prune if has_null is false
            !stats.has_null?
          end
        when BinaryExpr
          if expr.op.and?
            return filter_prunes_by_lookup?(schema, expr.left, &stats_for_col) ||
              filter_prunes_by_lookup?(schema, expr.right, &stats_for_col)
          end
          return false unless expr.op.comparison?

          col_name : String? = nil
          lit : ScalarValue? = nil
          op = expr.op

          if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
            col_name = expr.left.as(ColumnExpr).name
            lit = expr.right.as(LiteralExpr).value
          elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
            col_name = expr.right.as(ColumnExpr).name
            lit = expr.left.as(LiteralExpr).value
            op = flip_op(op)
          else
            return false
          end

          return false if lit.nil? || lit.null?
          col_idx = schema.index_of?(col_name)
          return false unless col_idx
          stats = yield col_idx
          return false unless stats
          # If all values are null, any standard SQL comparison evaluates to NULL (never true)
          return true if stats.number_of_values == 0_u64

          dt = schema[col_idx].data_type
          eval_comparison_prune?(stats, dt, lit, op)
        else
          false
        end
      rescue CastError
        false
      end

      private def eval_comparison_prune?(
        stats : ColumnStatistics,
        dt : Columnar::DataType,
        lit : ScalarValue,
        op : BinaryOp,
      ) : Bool
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?
          is = stats.int_statistics
          return false unless is && is.minimum && is.maximum
          val = lit.cast_to(Columnar::DataType.int64).value.as(Int64)
          prune_range?(is.minimum.not_nil!, is.maximum.not_nil!, val, op)
        when .date32?
          ds = stats.date_statistics
          return false unless ds && ds.minimum && ds.maximum
          val = lit.cast_to(Columnar::DataType.int64).value.as(Int64)
          prune_range?(ds.minimum.not_nil!.to_i64, ds.maximum.not_nil!.to_i64, val, op)
        when .timestamp?
          ts = stats.timestamp_statistics
          return false unless ts && ts.minimum_utc && ts.maximum_utc
          # TimestampStatistics minimum_utc/maximum_utc are in milliseconds since Unix epoch
          lit_i64 = lit.cast_to(Columnar::DataType.int64).value.as(Int64)
          # Convert literal in column's TimeUnit to milliseconds (conservative floor/ceil)
          lit_ms = case dt.time_unit || Columnar::TimeUnit::Nanosecond
                   when .second?      then lit_i64 * 1_000_i64
                   when .millisecond? then lit_i64
                   when .microsecond? then lit_i64 // 1_000_i64
                   else                    lit_i64 // 1_000_000_i64
                   end
          # Add +/- 1ms safety margin for sub-millisecond truncation
          min_ms = ts.minimum_utc.not_nil! - 1_i64
          max_ms = ts.maximum_utc.not_nil! + 1_i64
          prune_range?(min_ms, max_ms, lit_ms, op)
        when .float32?, .float64?
          ds = stats.double_statistics
          return false unless ds && ds.minimum && ds.maximum
          min_v = ds.minimum.not_nil!
          max_v = ds.maximum.not_nil!
          return false if min_v.nan? || max_v.nan?
          val = lit.cast_to(Columnar::DataType.float64).value.as(Float64)
          return false if val.nan?
          prune_range?(min_v, max_v, val, op)
        when .utf8_view?
          ss = stats.string_statistics
          return false unless ss && ss.minimum && ss.maximum
          val = lit.value.as?(String)
          return false unless val
          prune_range?(ss.minimum.not_nil!, ss.maximum.not_nil!, val, op)
        when .boolean?
          bs = stats.bucket_statistics
          return false unless bs
          bval = lit.value.as?(Bool)
          return false if bval.nil?
          tc = bs.true_count
          nv = stats.number_of_values
          min_b = tc == nv ? 1 : 0
          max_b = tc > 0_u64 ? 1 : 0
          prune_range?(min_b, max_b, bval ? 1 : 0, op)
        else
          false
        end
      end

      private def flip_op(op : BinaryOp) : BinaryOp
        case op
        when .lt?  then BinaryOp::Gt
        when .lte? then BinaryOp::Gte
        when .gt?  then BinaryOp::Lt
        when .gte? then BinaryOp::Lte
        else            op
        end
      end

      private def prune_range?(min_v, max_v, val, op : BinaryOp) : Bool
        case op
        when .eq?  then val < min_v || val > max_v
        when .lt?  then min_v >= val
        when .lte? then min_v > val
        when .gt?  then max_v <= val
        when .gte? then max_v < val
        else            false
        end
      end
    end
  end
end
