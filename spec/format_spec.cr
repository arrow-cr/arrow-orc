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

describe "Arrow::ORC::Format#write_stream" do
  it "closes the stream when it refuses the schema" do
    pool = Arrow::MemoryPool.new
    column = Arrow::Decimal128Array.from_values([1_i128], 38, -2, pool: pool)
    schema = Arrow::Schema.new([Arrow::Field.new("a", column.data_type, nullable: true)])
    batch = Arrow::RecordBatch.new(schema, [column] of Arrow::ColumnArray)
    stream = Arrow::ArrayBatchStream.from_retained(schema, [batch])
    batch.release
    expect_raises(Arrow::ORC::UnsupportedError) { Arrow::ORC::Format.new.write_stream(IO::Memory.new, stream) }
    pool.live_allocations.should eq 0
  end
end

# One of its reads fails, those after it work again.
private class FlakyIO < IO
  getter reads = 0

  def initialize(bytes : Bytes, @fail_at : Int32)
    @io = IO::Memory.new(bytes, writable: false)
  end

  def read(slice : Bytes) : Int32
    @reads += 1
    raise IO::Error.new("connection lost") if @reads == @fail_at
    @io.read(slice)
  end

  def write(slice : Bytes) : Nil
    raise IO::Error.new("read-only")
  end

  delegate seek, pos, size, to: @io
end

# Goes on after errors. Returns the number of rows, or `nil` if the stream did not end well.
private def rows_with_retries(stream : Arrow::BatchStream) : Int32?
  rows = 0
  5.times do
    while batch = stream.next_batch
      rows += batch.row_count
      batch.release
    end
    return rows
  rescue IO::Error | Arrow::Error
  end
  nil
ensure
  stream.close
end

# One of its writes fails after half of the bytes, those after it work again.
private class FlakySink < IO
  getter bytes = IO::Memory.new
  getter writes = 0

  def initialize(@fail_at : Int32)
  end

  def write(slice : Bytes) : Nil
    @writes += 1
    if @writes == @fail_at
      @bytes.write(slice[0, slice.size // 2])
      raise IO::Error.new("disk full")
    end
    @bytes.write(slice)
  end

  def read(slice : Bytes) : Int32
    raise IO::Error.new("write-only")
  end
end

describe "ORC files and failing IOs" do
  pool = Arrow::MemoryPool.new
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    Arrow::Field.new("name", Arrow::DataType.utf8_view),
  ])
  batches = ->(count : Int32) do
    Array.new(count) do |k|
      Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values(Array.new(40) { |i| (k * 40 + i).to_i64 }, pool: pool),
        Arrow::Utf8ViewArray.from_nullable(Array.new(40) { |i| i % 7 == 0 ? nil : "a longer name #{i}" }, pool: pool),
      ] of Arrow::ColumnArray)
    end
  end
  options = Arrow::ORC::WriterOptions.new(stripe_rows: 40)

  it "does not go on with later rows after a failed read" do
    source = batches.call(3)
    bytes = Arrow::ORC::OrcWriter.write_batches(source, schema, options, pool)
    source.each(&.release)
    format = Arrow::ORC::Format.new(pool: pool)
    flaky = FlakyIO.new(bytes, -1)
    rows_with_retries(format.open_stream(flaky)).should eq(120)
    flaky.reads.should be > 3
    (1..flaky.reads).each do |call|
      stream = begin
        format.open_stream(FlakyIO.new(bytes, call))
      rescue IO::Error | Arrow::Error
        next
      end
      rows_with_retries(stream).should be_nil
    end
    pool.live_allocations.should eq(0)
  end

  it "makes no readable file without some of the rows after a failed write" do
    source = batches.call(4)
    write = ->(sink : FlakySink, memory : Arrow::MemoryPool) do
      writer = Arrow::ORC::OrcWriter.new(sink, schema, options, memory)
      source.each do |batch|
        writer.write_batch(batch)
      rescue IO::Error | Arrow::Error
      end
      begin
        writer.close
      rescue IO::Error | Arrow::Error
      end
  rescue IO::Error
      # Not even the magic bytes were written.
    end
    rows = ->(sink : FlakySink) do
      found = Arrow::ORC::Reader.read_all(IO::Memory.new(sink.bytes.to_slice), pool: pool)
      found.sum(&.row_count).tap { found.each(&.release) }
    end
    whole = FlakySink.new(-1)
    write.call(whole, pool)
    rows.call(whole).should eq(160)
    (1..whole.writes).each do |call|
      sink = FlakySink.new(call)
      write.call(sink, pool)
      expect_raises(Arrow::Error) { rows.call(sink) }
    end

    # The third batch, of which only some rows are active, needs memory to be compacted.
    active = Arrow::SelectionVector.from_indices(Array.new(39, &.to_u32), pool)
    whole_batch = source[2]
    source[2] = whole_batch.with_selection(active, pool)
    whole_batch.release
    active.release
    small = Arrow::MemoryPool.new(limit_bytes: 300)
    sink = FlakySink.new(-1)
    write.call(sink, small)
    expect_raises(Arrow::Error) { rows.call(sink) }
    small.live_allocations.should eq(0)
    source.each(&.release)
    pool.live_allocations.should eq(0)
  end
end
