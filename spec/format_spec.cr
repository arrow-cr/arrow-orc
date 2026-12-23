require "./spec_helper"

describe Arrow::ORC::Format do
  it "registers and resolves via Arrow::File::Registry and round-trips via Format with zero MemoryPool leaks" do
    registry = Arrow::File::Registry.new
    default_fmt = Arrow::ORC::Format.new
    registry.register(default_fmt)

    registry.for_name?("orc").should be(default_fmt)
    registry.for_name?("ORC").should be(default_fmt)
    registry.for_path?("s3://bucket/warehouse/part-000.orc").should be(default_fmt)
    registry.for_path?("part-000.ORC#frag").should be(default_fmt)
    registry.for_path?("part-000.avro").should be_nil
    default_fmt.name.should eq("orc")
    default_fmt.file_extensions.should eq([".orc"])

    schema = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
      Arrow::Field.new("dept", Arrow::DataType.utf8_view, nullable: true),
      Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
    ])

    [Arrow::ORC::CompressionKind::None, Arrow::ORC::CompressionKind::Zlib, Arrow::ORC::CompressionKind::Snappy].each do |comp|
      pool = Arrow::MemoryPool.new
      begin
        wopts = Arrow::ORC::WriterOptions.new(compression: comp, stripe_rows: 100, row_index_stride: 25)
        fmt : Arrow::File::Format = Arrow::ORC::Format.new(wopts, pool: pool)

        n = 300
        depts = ["eng", "sales", "ops"]
        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values((0...n).map(&.to_i64), pool: pool).as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_values((0...n).map { |i| depts[i // 100] }, pool: pool).as(Arrow::ColumnArray),
          Arrow::Float64Array.from_nullable((0...n).map { |i| i >= 100 && i < 200 ? nil : i * 2.0 }, pool: pool).as(Arrow::ColumnArray),
        ])

        io = IO::Memory.new
        begin
          fmt.write_batches(io, schema, [batch])
        ensure
          batch.release
        end
        bytes = io.to_slice

        # Verify read_metadata via Arrow::File::Metadata
        meta = fmt.read_metadata(IO::Memory.new(bytes, writable: false))
        meta.is_a?(Arrow::File::Metadata).should be_true
        meta.is_a?(Arrow::ORC::OrcFileMeta).should be_true
        meta.schema.column_names.should eq(["id", "dept", "score"])
        meta.row_count.should eq(n.to_i64)
        meta.row_group_count.should eq(3)

        # Verify open_stream + write_stream round-trip with projection and limit
        read_metrics = Arrow::Stats::ReadMetrics.new
        read_opts = Arrow::File::ReadOptions.new(
          projection: [0, 1],
          limit: 120_i64,
          pool: pool,
          metrics: read_metrics,
        )
        stream = fmt.open_stream(IO::Memory.new(bytes, writable: false), read_opts)
        stream.schema.column_names.should eq(["id", "dept"])

        out_io = IO::Memory.new
        written_rows = fmt.write_stream(out_io, stream)
        written_rows.should eq(120_i64)
        read_metrics.files_total.should eq(1_i64)
        read_metrics.files_read.should eq(1_i64)
        read_metrics.rows_read.should eq(120_i64)
        read_metrics.stripes_read.should eq(2_i64)

        out_meta = fmt.read_metadata(IO::Memory.new(out_io.to_slice, writable: false))
        out_meta.row_count.should eq(120_i64)
        out_meta.schema.column_names.should eq(["id", "dept"])

        # Verify unified Arrow::Predicate AST pruning (InList, And, Or, Not, AlwaysFalse, Neq, IsNull, IsNotNull)
        # 1. InList: id IN (5, 250) -> prunes stripe 1 (100..199) AND non-matching row groups in stripes 0 & 2!
        m_in = Arrow::Stats::ReadMetrics.new
        b_in = fmt.read_all(
          IO::Memory.new(bytes, writable: false),
          Arrow::File::ReadOptions.new(
            predicates: [Arrow::Predicate.in_list("id", [5_i64, 250_i64])],
            pool: pool,
            metrics: m_in,
          ),
        )
        begin
          m_in.stripes_pruned.should eq(1_i64)
          m_in.stripes_read.should eq(2_i64)
          m_in.row_groups_pruned.should eq(6_i64)
          m_in.row_groups_read.should eq(2_i64)
          b_in.sum(&.row_count).should eq(50)
        ensure
          b_in.each(&.release)
        end

        # 2. Compound Or + And: (dept = "eng" AND id < 25) OR (dept = "ops" AND id >= 275)
        pred_or = Arrow::Predicate.or(
          Arrow::Predicate.and(Arrow::Predicate.eq("dept", "eng"), Arrow::Predicate.lt("id", 25_i64)),
          Arrow::Predicate.and(Arrow::Predicate.eq("dept", "ops"), Arrow::Predicate.gte("id", 275_i64)),
        )
        m_or = Arrow::Stats::ReadMetrics.new
        b_or = fmt.read_all(
          IO::Memory.new(bytes, writable: false),
          Arrow::File::ReadOptions.new(predicates: [pred_or], pool: pool, metrics: m_or),
        )
        begin
          m_or.stripes_pruned.should eq(1_i64)
          m_or.stripes_read.should eq(2_i64)
          m_or.row_groups_pruned.should eq(6_i64)
          m_or.row_groups_read.should eq(2_i64)
          b_or.sum(&.row_count).should eq(50)
        ensure
          b_or.each(&.release)
        end

        # 3. Not: NOT (dept = "sales") AND NOT (score IS NULL) -> prunes stripe 1 (dept == "sales", score all null)
        pred_not = Arrow::Predicate.and(
          Arrow::Predicate.not(Arrow::Predicate.eq("dept", "sales")),
          Arrow::Predicate.not(Arrow::Predicate.is_null("score")),
        )
        m_not = Arrow::Stats::ReadMetrics.new
        b_not = fmt.read_all(
          IO::Memory.new(bytes, writable: false),
          Arrow::File::ReadOptions.new(predicates: [pred_not], pool: pool, metrics: m_not),
        )
        begin
          m_not.stripes_pruned.should eq(1_i64)
          m_not.stripes_read.should eq(2_i64)
        ensure
          b_not.each(&.release)
        end

        # 4. AlwaysFalse -> prunes whole file cleanly
        m_af = Arrow::Stats::ReadMetrics.new
        b_af = fmt.read_all(
          IO::Memory.new(bytes, writable: false),
          Arrow::File::ReadOptions.new(
            predicates: [Arrow::Predicate.always_false],
            pool: pool,
            metrics: m_af,
          ),
        )
        b_af.should be_empty
        m_af.files_pruned.should eq(1_i64)

        # 5. Cancellation token
        token = Arrow::CancellationToken.new
        token.cancel
        expect_raises(Arrow::CancelledError) do
          fmt.open_stream(
            IO::Memory.new(bytes, writable: false),
            Arrow::File::ReadOptions.new(pool: pool, cancellation: token),
          )
        end

        pool.used_bytes.should eq(0_i64)
        pool.live_allocations.should eq(0_i64)
      ensure
        pool.trim_cache
      end
    end
  end
end
