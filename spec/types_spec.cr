require "./spec_helper"
require "json"

private ORC_CODECS = {
  Arrow::ORC::CompressionKind::None, Arrow::ORC::CompressionKind::Zlib, Arrow::ORC::CompressionKind::Snappy,
  Arrow::ORC::CompressionKind::Lz4, Arrow::ORC::CompressionKind::Zstd, Arrow::ORC::CompressionKind::Lzo,
}

private def fixture(name : String) : Bytes
  File.read("#{__DIR__}/fixtures/#{name}").to_slice
end

private def read_orc(bytes : Bytes, **options, &)
  pool = Arrow::MemoryPool.new
  batches = Arrow::ORC::OrcReader.read_all(IO::Memory.new(bytes, writable: false), **options, pool: pool)
  begin
    yield batches
  ensure
    batches.each(&.release)
  end
  pool.live_allocations.should eq(0)
end

# Writes one batch of the columns returned by the block.
private def write_orc(fields : Array(Arrow::Field), options = Arrow::ORC::WriterOptions.new, & : Arrow::MemoryPool -> Array(Arrow::ColumnArray)) : Bytes
  pool = Arrow::MemoryPool.new
  schema = Arrow::Schema.new(fields)
  batch = Arrow::RecordBatch.new(schema, yield pool)
  begin
    Arrow::ORC::OrcWriter.write_batches([batch], schema, options, pool)
  ensure
    batch.release
    pool.live_allocations.should eq(0)
  end
end

private def field(name : String, type : Arrow::DataType, metadata : Hash(String, String)? = nil) : Arrow::Field
  Arrow::Field.new(name, type, nullable: true, metadata: metadata)
end

# Returns one batch and then fails.
private class FailingStream
  include Arrow::BatchStream

  getter schema : Arrow::Schema

  def initialize(@schema : Arrow::Schema, @batch : Arrow::RecordBatch?)
  end

  def next_batch : Arrow::RecordBatch?
    batch = @batch || raise IO::Error.new("gone")
    @batch = nil
    batch
  end
end

# Renders values like the JSON files in `fixtures`: bytes in hexadecimal, floats by
# their bits, decimals unscaled. Unions are arrays of their tag and one slot per type,
# except for a null of the first type.
private def render(json : JSON::Builder, col : Arrow::ColumnArray, i : Int32) : Nil
  if col.is_a?(Arrow::UnionArray)
    child, row = col.locate(i)
    return json.null if col.type_id(i) == 0 && child.null?(row)
    return json.array do
      json.number(col.type_id(i))
      col.children.each { |other| other.same?(child) ? render(json, child, row) : json.null }
    end
  end
  return json.null if col.null?(i)
  case col
  when Arrow::BooleanArray                          then json.bool(col.raw_value(i))
  when Arrow::Utf8ViewArray, Arrow::BinaryViewArray then json.string(col.raw_bytes(i).hexstring)
  when Arrow::Decimal128Array                       then json.string(col.raw_value(i))
  when Arrow::Float32Array                          then json.string("f#{col.raw_value(i).unsafe_as(UInt32).to_s(16)}")
  when Arrow::Float64Array                          then json.string("d#{col.raw_value(i).unsafe_as(UInt64).to_s(16)}")
  when Arrow::Int8Array, Arrow::Int16Array          then json.number(col.raw_value(i))
  when Arrow::Int32Array, Arrow::Int64Array         then json.number(col.raw_value(i))
  when Arrow::ListArray
    from, to = col.value_range(i)
    json.array { (from...to).each { |k| render(json, col.values, k) } }
  when Arrow::MapArray
    from, to = col.entry_range(i)
    json.array { (from...to).each { |k| json.array { {col.keys, col.values}.each { |child| render(json, child, k) } } } }
  when Arrow::StructArray
    json.array { col.children.each { |child| render(json, child, i) } }
  else
    raise "Unexpected column #{col.class}"
  end
end

private def rows(batches : Array(Arrow::RecordBatch)) : Array(String)
  batches.flat_map do |batch|
    Array(String).new(batch.row_count) do |i|
      JSON.build { |json| json.array { batch.columns.each { |col| render(json, col, i) } } }
    end
  end
end

# ORC Java strips the padding of CHAR values, which this reader and ORC C++ return.
private def without_padding(rows : Array(String)) : Array(String)
  rows.map(&.gsub(/((?:[0-9a-f]{2})*?)(?:20)+(?=")/, "\\1"))
end

# Empty slots of unions are read as nulls of their first type.
private def without_empty_unions(rows : Array(String)) : Array(String)
  rows.map(&.gsub(/\[0(,null)+\]/, "null"))
end

private def union_of(*types : Arrow::DataType) : Arrow::DataType
  Arrow::DataType.union(types.map_with_index { |type, i| field("_union_#{i}", type) }.to_a, Arrow::UnionMode::Dense)
end

private def random_column(rng : Random, type : Arrow::DataType, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
  null = -> { rng.rand(5) == 0 }
  validity = -> do
    Arrow::ValidityBitmap.from_bools(Array(Bool).new(length) { !null.call }, pool: pool)
  end
  offsets = -> do
    buffer = Arrow::AlignedBuffer.allocate((length + 1) * 4_i64, pool: pool)
    dst = buffer.as_ptr(Int32)
    dst[0] = 0
    length.times { |i| dst[i + 1] = dst[i] + rng.rand(4) }
    buffer
  end
  case type.kind
  when .int32? then Arrow::Int32Array.from_nullable(Array(Int32?).new(length) { null.call ? nil : rng.rand(1000) }, pool: pool)
  when .utf8_view?
    Arrow::Utf8ViewArray.from_nullable(Array(String?).new(length) { null.call ? nil : "é" * rng.rand(12) }, pool: pool)
  when .decimal128?
    values = Array(Int128?).new(length) { null.call ? nil : rng.rand(-10_i64**18..10_i64**18).to_i128 * rng.rand(1_i64..10_i64**18) }
    Arrow::Decimal128Array.from_nullable(values, type.precision.not_nil!, type.scale.not_nil!, pool: pool)
  when .list?
    buffer = offsets.call
    values = random_column(rng, type.list_element_type, buffer.as_ptr(Int32)[length], pool)
    Arrow::ListArray.new(buffer, values, length, validity.call, 0, type)
  when .map?
    buffer = offsets.call
    count = buffer.as_ptr(Int32)[length]
    keys = Arrow::Utf8ViewArray.from_values(Array(String).new(count) { |i| "k#{i}" }, pool: pool)
    values = random_column(rng, type.map_value_type, count, pool)
    entries = Arrow::StructArray.new([type.map_key_name, type.map_value_name], [keys, values] of Arrow::ColumnArray, count)
    Arrow::MapArray.new(buffer, entries, length, validity.call, 0, type)
  when .union?
    builder = Arrow::UnionArrayBuilder.new(type, pool: pool)
    ids = type.union_type_ids.not_nil!
    counts = ids.map { 0 }
    length.times do
      member = rng.rand(ids.size)
      builder.append(ids[member])
      counts[member] += 1
    end
    children = type.child_types.not_nil!.map_with_index do |child, i|
      random_column(rng, child, type.union_mode.try(&.sparse?) ? length : counts[i], pool)
    end
    builder.finish(children)
  else
    children = type.struct_fields.map { |(_, child)| random_column(rng, child, length, pool) }
    Arrow::StructArray.new(type.struct_fields.map(&.[0]), children, length, validity.call, type)
  end
end

describe "ORC types" do
  describe "files written by ORC Java" do
    # All types, in the timezone America/Los_Angeles: LZO with RLE v2, LZ4 with
    # integer decimals, and ZSTD with RLE v1.
    {"java_lzo.orc", "java_lz4_v2.orc", "java_v0_11.orc"}.each do |name|
      it "reads every type of #{name}" do
        read_orc(fixture(name)) do |batches|
          expected = without_empty_unions(File.read_lines("#{__DIR__}/fixtures/java_types.jsonl"))
          without_padding(rows(batches)).should eq(expected)
        end
      end
    end

    it "maps the types to Arrow and back" do
      schema = Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(fixture("java_lzo.orc"))).schema
      schema.field("d38").not_nil!.data_type.should eq(Arrow::DataType.decimal128(38, 20))
      schema.field("ts").not_nil!.data_type.should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond))
      schema.field("tsi").not_nil!.data_type.should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"))
      schema.field("c").not_nil!.metadata.should eq({"orc.type" => "char(6)"})
      schema.field("ls").not_nil!.metadata.should eq({"orc.type" => "array<char(3)>"})
      schema.field("u").not_nil!.data_type.child_names.should eq(["_union_0", "_union_1", "_union_2"])
      Arrow::ORC::OrcSchemaMapper.type_text(Arrow::ORC::OrcSchemaMapper.to_orc_types(schema), 0).should eq(
        "struct<b:boolean,i8:tinyint,i16:smallint,i32:int,i64:bigint,f:float,d:double,s:string,c:char(6)," \
        "v:varchar(8),bin:binary,date:date,ts:timestamp,tsi:timestamp with local time zone,d5:decimal(5,2)," \
        "d18:decimal(18,4),d19:decimal(19,0),d38:decimal(38,20),li:array<int>,ls:array<char(3)>," \
        "m:map<string,decimal(10,3)>,st:struct<x:int,y:array<struct<z:timestamp,w:string>>>," \
        "u:uniontype<int,string,array<int>>,lu:array<uniontype<double,decimal(12,2)>>>")
    end

    it "reads files whose rows are not structs" do
      read_orc(fixture("java_root_bigint.orc")) do |batches|
        batches[0].schema.column_names.should eq(["value"])
        batches[0][0].as(Arrow::Int64Array).to_a.should eq((1_i64..100_i64).to_a)
      end
      read_orc(fixture("java_root_timestamp.orc")) do |batches|
        batches[0][0].as(Arrow::Int64Array).to_a.first(3).should eq([2114380800000999000_i64, 1041379200000000222_i64, 915148800999999999_i64])
      end
    end

    it "reads files of Hive 0.11, which have no magic in the postscript" do
      read_orc(fixture("hive_no_magic.orc")) do |batches|
        batches.sum(&.row_count).should eq(5)
        batches[0].schema.field("_col1").not_nil!.data_type.should eq(Arrow::DataType.map(Arrow::DataType.int32, Arrow::DataType.utf8_view))
      end
    end
  end

  it "reads the masked values of encrypted columns" do
    bytes = fixture("java_encrypted.orc")
    Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes)).footer.encrypted?.should be_true
    read_orc(bytes) do |batches|
      expected = Array(String).new(20) { |i| %([#{i},null,null,"#{"plain#{i}".to_slice.hexstring}"]) }
      rows(batches).should eq(expected)
    end
    read_orc(bytes, predicates: [Arrow::Predicate.eq("last", "plain7")]) { |batches| batches.sum(&.row_count).should eq(20) }
    read_orc(bytes, predicates: [Arrow::Predicate.is_null("secret")]) { |batches| batches.sum(&.row_count).should eq(20) }
  end

  it "reads the timestamps before 1970 of Trino" do
    read_orc(fixture("trino_timestamps.orc")) do |batches|
      columns = (0..2).map { |i| batches[0][i].as(Arrow::Int64Array) }
      micros = [-435942088999863_i64, -435942088000000_i64, -1500000_i64, -86399999999_i64, 1500001_i64, -2000001_i64]
      columns[0].to_a.should eq(micros.map { |value| value * 1000 })
      columns[1].to_a.should eq(micros.zip([1, 999, 1, 0, 5, 0]).map { |value, nanos| value * 1000 + nanos })
      columns[2].to_a.should eq(columns[0].to_a)
    end
  end

  it "lets row groups without values start within the streams, as Trino demands" do
    data_type = Arrow::DataType
    columns = 12
    {Arrow::ORC::CompressionKind::Zlib, Arrow::ORC::CompressionKind::Snappy}.each do |codec|
      options = Arrow::ORC::WriterOptions.new(compression: codec, compression_block_size: 300, row_index_stride: 100)
      fields = Array.new(columns) do |i|
        field("c#{i}", {data_type.int64, data_type.utf8_view, data_type.boolean, data_type.timestamp(Arrow::TimeUnit::Nanosecond)}[i % 4])
      end
      bytes = write_orc(fields, options) do |pool|
        Array(Arrow::ColumnArray).new(columns) do |i|
          # Column by column, the values end at another row.
          values = ->(row : Int32) { row <= i * 40 }
          case i % 4
          when 0 then Arrow::Int64Array.from_nullable(Array(Int64?).new(500) { |row| row.to_i64 * 7919 if values.call(row) }, pool: pool)
          when 1 then Arrow::Utf8ViewArray.from_nullable(Array(String?).new(500) { |row| "value #{row}" if values.call(row) }, pool: pool)
          when 2 then Arrow::BooleanArray.from_nullable(Array(Bool?).new(500) { |row| row % 3 == 0 if values.call(row) }, pool: pool)
          else        Arrow::Int64Array.from_nullable(Array(Int64?).new(500) { |row| row.to_i64 * 1_234_567 if values.call(row) }, pool: pool, data_type: fields[i].data_type)
          end
        end
      end
      meta = Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes))
      stripe = meta.footer.stripes[0]
      decoder = Arrow::ORC::StripeDecoder.new(IO::Memory.new(bytes), meta, 0, Arrow::MemoryPool.new, whole: true)
      offset = stripe.offset
      indexes = {} of UInt32 => Arrow::ORC::RowIndex
      sizes = Hash(UInt32, Array(UInt64)).new { |hash, key| hash[key] = [] of UInt64 }
      decoder.footer.streams.each do |stream|
        stored = bytes[offset, stream.length]
        if stream.kind.row_index?
          indexes[stream.column] = Arrow::ORC::RowIndex.decode(Arrow::ORC::CompressionChunkCodec.decompress_metadata(stored, codec, 300))
        else
          sizes[stream.column] << stream.length
        end
        offset += stream.length
      end
      decoder.release
      sizes.each do |id, lengths|
        indexes[id].entries.each do |entry|
          # Present and boolean streams have four positions, others three or two.
          widths = case (id - 1) % 4
                   when 0 then [4, 3]
                   when 1 then [4, 2, 3]
                   when 2 then [4, 4]
                   else        [4, 3, 3]
                   end
          at = 0
          widths.zip(lengths) do |width, length|
            entry.positions[at].should be < length
            at += width
          end
        end
      end
    end
  end

  it "does not finish a file that lacks rows after a stripe failed" do
    pool = Arrow::MemoryPool.new
    schema = Arrow::Schema.new([field("v", Arrow::DataType.utf8_view, {"orc.type" => "varchar(3)"})])
    batches = [["ab"], ["long"], ["cd"]].map do |values|
      Arrow::RecordBatch.new(schema, [Arrow::Utf8ViewArray.from_values(values, pool: pool)] of Arrow::ColumnArray)
    end
    io = IO::Memory.new
    writer = Arrow::ORC::OrcWriter.new(io, schema, Arrow::ORC::WriterOptions.new(stripe_rows: 2), pool)
    writer.write_batch(batches[0])
    expect_raises(ArgumentError) { writer.write_batch(batches[1]) }
    writer.closed?.should be_true
    expect_raises(Arrow::ORC::FormatError, "closed") { writer.write_batch(batches[2]) }
    writer.close
    batches.each(&.release)
    expect_raises(Arrow::ORC::FormatError) { Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(io.to_slice)) }

    # The same goes if the source of the batches fails.
    io = IO::Memory.new
    batch = Arrow::RecordBatch.new(schema, [Arrow::Utf8ViewArray.from_values(["ab"], pool: pool)] of Arrow::ColumnArray)
    expect_raises(IO::Error, "gone") { Arrow::ORC::Format.new(pool: pool).write_stream(io, FailingStream.new(schema, batch)) }
    expect_raises(Arrow::ORC::FormatError) { Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(io.to_slice)) }
    pool.live_allocations.should eq(0)
  end

  it "ends a stripe before it takes more than stripe_bytes" do
    pool = Arrow::MemoryPool.new
    n = 60
    text = Array(String).new(n) { |i| (i % 26 + 97).chr.to_s * (i == 30 ? 5000 : 100) }
    strings = Arrow::Utf8ViewArray.from_values(text, pool: pool)
    offsets = Arrow::AlignedBuffer.allocate((n + 1) * 4_i64, pool: pool)
    (n + 1).times { |i| offsets.as_ptr(Int32)[i] = i }
    list = Arrow::ListArray.new(offsets, strings.retain, n)
    nested = Arrow::StructArray.new(["s"], [strings.retain] of Arrow::ColumnArray, n)
    keys = Arrow::Int32Array.from_values(Array(Int32).new(n, 0), pool: pool)
    repeated = Arrow::DictionaryArray.new(keys, Arrow::Utf8ViewArray.from_values(["r" * 900], pool: pool))
    # Rows of about 100 bytes, one of 5000, and strings that a stripe holds once.
    columns = [strings, list, nested, repeated] of Arrow::ColumnArray
    columns.each do |column|
      schema = Arrow::Schema.new([field("v", column.data_type)])
      batch = Arrow::RecordBatch.new(schema, [column] of Arrow::ColumnArray)
      options = Arrow::ORC::WriterOptions.new(compression: Arrow::ORC::CompressionKind::None, stripe_bytes: 2000_i64)
      bytes = Arrow::ORC::Writer.write_batches([batch], schema, options, pool)
      stripes = Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes)).footer.stripes
      if column.same?(repeated)
        stripes.size.should eq(1)
      else
        stripes.select { |stripe| stripe.data_length > 2100 }.map(&.number_of_rows).should eq([1])
        stripes.size.should be < 8
      end
      read_orc(bytes) do |batches|
        expected = text.map { |value| value.to_slice.hexstring.to_json }
        expected = expected.map { |value| "[#{value}]" } if column.same?(list) || column.same?(nested)
        expected = Array(String).new(n, ("r" * 900).to_slice.hexstring.to_json) if column.same?(repeated)
        rows(batches).should eq(expected.map { |value| "[#{value}]" })
      end
      batch.release
    end
    pool.live_allocations.should eq(0)
    expect_raises(ArgumentError, "stripe_bytes") { Arrow::ORC::WriterOptions.new(stripe_bytes: 0_i64) }
  end

  it "ignores the bloom filters of bytes of ORC C++, which hold other values" do
    bytes = fixture("cpp_byte_bloom.orc")
    40.times do |i|
      {"byte", "int"}.each do |name|
        read_orc(bytes, predicates: [Arrow::Predicate.eq(name, (i * 7 % 100).to_i64)]) { |batches| batches.sum(&.row_count).should eq(40) }
      end
    end
    read_orc(bytes, predicates: [Arrow::Predicate.eq("int", 1_i64)]) { |batches| batches.sum(&.row_count).should eq(0) }
  end

  it "reads integer decimals written by ORC C++" do
    read_orc(fixture("cpp_decimal64.orc")) do |batches|
      decimals = batches[0][1].as(Arrow::Decimal128Array)
      decimals.data_type.should eq(Arrow::DataType.decimal128(10, 2))
      Array(Int128).new(10) { |i| decimals.raw_value(i) }.should eq(Array(Int128).new(10) { |i| 16416_i128 << i })
    end
  end

  it "round-trips the types of ORC Java with every codec, statistics, and bloom filters" do
    pool = Arrow::MemoryPool.new
    batches = Arrow::ORC::OrcReader.read_all(IO::Memory.new(fixture("java_lzo.orc")), pool: pool)
    begin
      ORC_CODECS.each do |codec|
        options = Arrow::ORC::WriterOptions.new(
          compression: codec, compression_block_size: 300, stripe_rows: 10, row_index_stride: 3,
          bloom_filter_columns: batches[0].schema.column_names)
        bytes = Arrow::ORC::OrcWriter.write_batches(batches, batches[0].schema, options, pool)
        read_orc(bytes) do |copy|
          copy.size.should eq(3)
          copy[0].schema.should eq(batches[0].schema)
          copy[0].schema.fields.map(&.metadata).should eq(batches[0].schema.fields.map(&.metadata))
          rows(copy).should eq(rows(batches))
        end
      end
    ensure
      batches.each(&.release)
    end
    pool.live_allocations.should eq(0)
  end

  it "round-trips nested columns across row groups, slices, and stripes" do
    rng = Random.new(5)
    item = Arrow::DataType.struct_type([{"n", Arrow::DataType.int32}, {"d", Arrow::DataType.decimal128(38, 9)}])
    types = [
      Arrow::DataType.list(Arrow::DataType.list(Arrow::DataType.utf8_view)),
      Arrow::DataType.map(Arrow::DataType.utf8_view, Arrow::DataType.list(item)),
      Arrow::DataType.struct_type([{"a", item}, {"b", Arrow::DataType.map(Arrow::DataType.utf8_view, Arrow::DataType.int32)}]),
      union_of(Arrow::DataType.int32, Arrow::DataType.list(Arrow::DataType.utf8_view)),
      Arrow::DataType.map(Arrow::DataType.utf8_view, Arrow::DataType.struct_type([{"u", union_of(item, union_of(Arrow::DataType.int32))}])),
    ]
    pool = Arrow::MemoryPool.new
    schema = Arrow::Schema.new(types.map_with_index { |type, i| field("c#{i}", type) })
    batch = Arrow::RecordBatch.new(schema, types.map { |type| random_column(rng, type, 500, pool) })
    slice = batch.slice(37, 401)
    ORC_CODECS.each do |codec|
      options = Arrow::ORC::WriterOptions.new(compression: codec, compression_block_size: 200, stripe_rows: 150, row_index_stride: 20)
      bytes = Arrow::ORC::OrcWriter.write_batches([slice], schema, options, pool)
      read_orc(bytes) { |copy| rows(copy).should eq(rows([slice])) }
      # Reading some row groups must agree with reading all.
      meta = Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes))
      decoder = Arrow::ORC::StripeDecoder.new(IO::Memory.new(bytes), meta, 1, pool, whole: false)
      types.each_with_index do |type, i|
        [{0, 1}, {1, 3}, {4, 8}].each do |(from, to)|
          part = decoder.decode(meta.column_ids[i], type, [Arrow::ORC::StripeDecoder::GroupRange.new(from, to)])
          expected = slice[i].slice(150 + from * 20, Math.min(to * 20, 150) - from * 20)
          part.length.should eq(expected.length)
          part.length.times { |row| JSON.build { |j| render(j, part, row) }.should eq(JSON.build { |j| render(j, expected, row) }) }
          part.release
          expected.release
        end
      end
      decoder.release
    end
    slice.release
    batch.release
    pool.live_allocations.should eq(0)
  end

  describe "decimals" do
    it "round-trips the full range and writes text statistics" do
      largest = Int128.new("99999999999999999999999999999999999999")
      values = [largest, -largest, 0_i128, 1_i128, -1_i128, Int64::MAX.to_i128, Int64::MIN.to_i128, nil]
      bytes = write_orc([field("d", Arrow::DataType.decimal128(38, 5))]) do |pool|
        [Arrow::Decimal128Array.from_nullable(values, 38, 5, pool: pool).as(Arrow::ColumnArray)]
      end
      read_orc(bytes) do |batches|
        col = batches[0][0].as(Arrow::Decimal128Array)
        Array(Int128?).new(col.length) { |i| col.null?(i) ? nil : col.raw_value(i) }.should eq(values)
      end
      stats = Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes)).footer.statistics[1].decimal_statistics.not_nil!
      stats.minimum.should eq("-999999999999999999999999999999999.99999")
      stats.maximum.should eq("999999999999999999999999999999999.99999")
      stats.sum.should eq("-0.00001")
    end

    it "prunes row groups by their bounds" do
      bytes = write_orc([field("d", Arrow::DataType.decimal128(10, 2))], Arrow::ORC::WriterOptions.new(row_index_stride: 100)) do |pool|
        [Arrow::Decimal128Array.from_values(Array(Int128).new(1000, &.to_i128), 10, 2, pool: pool).as(Arrow::ColumnArray)]
      end
      metrics = Arrow::ORC::ReadMetrics.new
      read_orc(bytes, predicates: [Arrow::Predicate.gte("d", 850_i128)], metrics: metrics) do |batches|
        batches.sum(&.row_count).should eq(200)
      end
      metrics.row_groups_pruned.should eq(8)
    end
  end

  describe "char and varchar" do
    it "pads char values and keeps the types" do
      fields = [
        field("c", Arrow::DataType.utf8_view, {"orc.type" => "char(4)"}),
        field("v", Arrow::DataType.utf8_view, {"orc.type" => "varchar(3)"}),
      ]
      bytes = write_orc(fields) do |pool|
        Array(Arrow::ColumnArray).new(2) { Arrow::Utf8ViewArray.from_nullable(["é日", nil, "abc"], pool: pool).as(Arrow::ColumnArray) }
      end
      read_orc(bytes) do |batches|
        batches[0][0].as(Arrow::Utf8ViewArray).to_a.should eq(["é日  ", nil, "abc "])
        batches[0][1].as(Arrow::Utf8ViewArray).to_a.should eq(["é日", nil, "abc"])
        batches[0].schema.fields.map(&.metadata).should eq(fields.map(&.metadata))
      end
    end

    it "rejects values that are too long and types that do not fit" do
      expect_raises(ArgumentError, /varchar\(2\)/) do
        write_orc([field("v", Arrow::DataType.utf8_view, {"orc.type" => "varchar(2)"})]) do |pool|
          [Arrow::Utf8ViewArray.from_values(["abc"], pool: pool).as(Arrow::ColumnArray)]
        end
      end
      schema = Arrow::Schema.new([field("v", Arrow::DataType.int32, {"orc.type" => "varchar(2)"})])
      expect_raises(Arrow::ORC::UnsupportedError, /orc.type/) { Arrow::ORC::OrcSchemaMapper.to_orc_types(schema) }
    end
  end

  describe "bloom filters" do
    it "skip row groups that cannot hold the sought value" do
      n = 1000
      fields = [
        field("i", Arrow::DataType.int64), field("s", Arrow::DataType.utf8_view), field("f", Arrow::DataType.float64),
        field("d", Arrow::DataType.decimal128(20, 2)), field("t", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)),
      ]
      # Spread out, so that bounds do not exclude any row group.
      ids = Array(Int64).new(n) { |i| (i * 7919 % n).to_i64 * 2 }
      options = Arrow::ORC::WriterOptions.new(row_index_stride: 100, bloom_filter_columns: fields.map(&.name))
      bytes = write_orc(fields, options) do |pool|
        [
          Arrow::Int64Array.from_values(ids, pool: pool),
          Arrow::Utf8ViewArray.from_values(ids.map { |id| "%05d" % id }, pool: pool),
          Arrow::Float64Array.from_values(ids.map(&./(4)), pool: pool),
          Arrow::Decimal128Array.from_values(ids.map(&.to_i128), 20, 2, pool: pool),
          Arrow::Int64Array.from_values(ids.map(&.*(1_000_000)), pool: pool, data_type: fields[4].data_type),
        ] of Arrow::ColumnArray
      end
      {
        Arrow::Predicate.eq("i", 500_i64) => true, Arrow::Predicate.eq("i", 501_i64) => false,
        Arrow::Predicate.eq("s", "00500") => true, Arrow::Predicate.eq("s", "00501") => false,
        Arrow::Predicate.eq("f", 125.0) => true, Arrow::Predicate.eq("f", 125.25) => false,
        Arrow::Predicate.eq("d", 500_i128) => true,
        Arrow::Predicate.eq("d", 501_i128) => false,
      }.each do |predicate, present|
        metrics = Arrow::ORC::ReadMetrics.new
        read_orc(bytes, predicates: [predicate], metrics: metrics) do |batches|
          found = batches.sum { |batch| batch[0].as(Arrow::Int64Array).to_a.count(500_i64) }
          found.should eq(present ? 1 : 0)
          # At 1%, more than one false positive in ten filters is all but impossible.
          batches.sum(&.row_count).should be <= (present ? 300 : 200)
        end
        metrics.row_groups_pruned.should be >= (present ? 7 : 8)
      end
    end

    it "are not written unless asked for" do
      bytes = write_orc([field("i", Arrow::DataType.int32)]) do |pool|
        [Arrow::Int32Array.from_values([1, 2], pool: pool).as(Arrow::ColumnArray)]
      end
      meta = Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes))
      decoder = Arrow::ORC::StripeDecoder.new(IO::Memory.new(bytes), meta, 0, Arrow::MemoryPool.new, whole: true)
      decoder.footer.streams.any?(&.kind.bloom_filter_utf8?).should be_false
      decoder.release
      expect_raises(ArgumentError, /nope/) do
        write_orc([field("i", Arrow::DataType.int32)], Arrow::ORC::WriterOptions.new(bloom_filter_columns: ["nope"])) do |pool|
          [Arrow::Int32Array.from_values([1], pool: pool).as(Arrow::ColumnArray)]
        end
      end
    end
  end

  it "compares timestamps of any size with the statistics" do
    {Arrow::TimeUnit::Second => 1_i64 << 60, Arrow::TimeUnit::Millisecond => Int64::MAX, Arrow::TimeUnit::Nanosecond => Int64::MAX}.each do |unit, largest|
      type = Arrow::DataType.timestamp(unit)
      bytes = write_orc([field("t", type)]) do |pool|
        [Arrow::Int64Array.from_values([-largest - 1, largest], pool: pool, data_type: type).as(Arrow::ColumnArray)]
      end
      {largest => 2, 0_i64 => 2, -largest - 1 => 2}.each do |value, rows|
        read_orc(bytes, predicates: [Arrow::Predicate.eq("t", value)]) do |batches|
          batches.sum(&.row_count).should eq(rows)
          batches[0][0].as(Arrow::Int64Array).to_a.should eq([-largest - 1, largest])
        end
      end
    end
  end

  it "bounds long strings in statistics without pruning matches" do
    write = ->(values : Array(String)) do
      write_orc([field("s", Arrow::DataType.utf8_view)]) do |pool|
        [Arrow::Utf8ViewArray.from_values(values, pool: pool).as(Arrow::ColumnArray)]
      end
    end
    long = ["b" * 3000, "b" * 2999 + "é", "\u{10FFFF}" * 700]
    bytes = write.call(long)
    bytes.size.should be < 3000
    long.each do |value|
      read_orc(bytes, predicates: [Arrow::Predicate.eq("s", value)]) { |batches| batches.sum(&.row_count).should eq(3) }
    end
    bytes = write.call(long[0, 2])
    {"b" * 1023 => 0, "b" * 3000 => 2, "c" => 0}.each do |value, rows|
      read_orc(bytes, predicates: [Arrow::Predicate.eq("s", value)]) { |batches| batches.sum(&.row_count).should eq(rows) }
    end
  end

  it "writes dictionary and constant columns as their values" do
    type = Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.utf8_view)
    bytes = write_orc([field("d", type)]) do |pool|
      keys = Arrow::Int32Array.from_nullable([1, nil, 0, 1], pool: pool)
      [Arrow::DictionaryArray.new(keys, Arrow::Utf8ViewArray.from_values(["x", "y"], pool: pool)).as(Arrow::ColumnArray)]
    end
    read_orc(bytes) { |batches| batches[0][0].as(Arrow::Utf8ViewArray).to_a.should eq(["y", nil, "x", "y"]) }
  end

  it "reads a row group that begins at the end of one long run and ends in the next" do
    # Written by ORC Java: 100 values per row group in runs of 512, in chunks of 1 KiB.
    values = Array(Int64?).new(12_000) { |i| i % 10 == 0 ? i.to_i64 &* i &* 0x9E3779B97F4A7C15_u64.to_i64! : nil }
    (0...12_000).step(1000) do |row|
      read_orc(fixture("java_sparse_runs.orc"), predicates: [Arrow::Predicate.eq("id", row)]) do |batches|
        batches.flat_map(&.[1].as(Arrow::Int64Array).to_a).should eq(values[row, 1000])
      end
    end
  end

  it "splits stripes of many rows into several batches" do
    n = 600_000
    options = Arrow::ORC::WriterOptions.new(compression: Arrow::ORC::CompressionKind::Zstd, stripe_rows: n)
    bytes = write_orc([field("i", Arrow::DataType.int64), field("s", Arrow::DataType.utf8_view)], options) do |pool|
      [
        Arrow::Int64Array.from_values(Array(Int64).new(n) { |i| (i * 31 % 1009).to_i64 }, pool: pool),
        Arrow::Utf8ViewArray.from_values(Array(String).new(n) { |i| "v#{i % 17}" }, pool: pool),
      ] of Arrow::ColumnArray
    end
    Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes)).stripe_count.should eq(1)
    read_orc(bytes) do |batches|
      batches.size.should be > 1
      batches.each { |batch| batch.row_count.should be <= 262_144 }
      at = 0
      batches.each do |batch|
        ints = batch[0].as(Arrow::Int64Array)
        strings = batch[1].as(Arrow::Utf8ViewArray)
        batch.row_count.times do |i|
          ints.raw_value(i).should eq(at * 31 % 1009) unless ints.raw_value(i) == at * 31 % 1009
          strings[i].should eq("v#{at % 17}") if at % 97 == 0
          at += 1
        end
      end
      at.should eq(n)
    end
  end

  it "reads the LZO codes whose meaning depends on the literals before them" do
    # `lzo1x_decompress_safe` agrees with all of these.
    unpack = ->(packed : Bytes, size : Int32) do
      output = Bytes.new(size)
      output[0, Arrow::ORC::LzoBlock.decompress(packed, output.to_unsafe, size)]
    end
    pack = ->(literals : Bytes, codes : Bytes) do
      io = IO::Memory.new
      zeros, rest = (literals.size - 19).divmod(255)
      io.write_byte(0)
      zeros.times { io.write_byte(0) }
      io.write_byte(rest.to_u8 + 1)
      io.write(literals)
      io.write(codes)
      io.write(Bytes[0x11, 0, 0])
      io.to_slice
    end
    # After one literal, two bytes from close by.
    unpack.call(Bytes[0x15, 97, 98, 99, 100, 0x4d, 0, 88, 4, 0, 0x11, 0, 0], 100).should eq("abcdabcXcX".to_slice)
    # After four or more, three bytes from more than 2 KiB back.
    literals = Bytes.new(2060) { |i| ((i * i) >> 3).to_u8! }
    unpack.call(pack.call(literals, Bytes[4, 0]), 3000).should eq(literals + literals[10, 3])
    # The code of the end marker with a distance is a match.
    literals = Bytes.new(16_400) { |i| ((i * i) >> 3).to_u8! }
    unpack.call(pack.call(literals, Bytes[0x11, 4, 0]), 20_000).should eq(literals + literals[15, 3])
    expect_raises(Arrow::ORC::FormatError) { unpack.call(Bytes[0x10, 0, 0, 0x11, 0, 0], 100) }
  end

  it "compresses blocks of any shape with LZO" do
    rng = Random.new(8)
    {0, 1, 3, 4, 19, 238, 273, 5000, 70_000, 200_000}.each do |size|
      {1, 2, 40, 256}.each do |symbols|
        raw = Bytes.new(size)
        i = 0
        while i < size
          # Literal runs and matches near and far, up to and beyond the 48 KiB window.
          length = Math.min(rng.rand(1..300), size - i)
          from = rng.rand(3) > 0 && i > 0 ? rng.rand(i) : -1
          length.times { |k| raw[i + k] = from < 0 ? rng.rand(symbols).to_u8 : raw[from + k] }
          i += length
        end
        packed = Arrow::ORC::CompressionChunkCodec.compress_stream(raw, Arrow::ORC::CompressionKind::Lzo)
        packed.size.should be <= raw.size + 3
        Arrow::ORC::CompressionChunkCodec.decompress_stream(packed, Arrow::ORC::CompressionKind::Lzo).should eq(raw)
      end
    end
  end

  it "rejects corrupt and truncated blocks of every codec" do
    rng = Random.new(3)
    raw = Bytes.new(5000) { |i| rng.rand(8) == 0 ? rng.rand(256).to_u8 : (i % 50).to_u8 }
    ORC_CODECS.each do |codec|
      next if codec.none?
      packed = Arrow::ORC::CompressionChunkCodec.compress_stream(raw, codec, 1000)
      Arrow::ORC::CompressionChunkCodec.decompress_stream(packed, codec, 1000).should eq(raw)
      expect_raises(Arrow::ORC::FormatError) { Arrow::ORC::CompressionChunkCodec.decompress_stream(packed[0...-1], codec, 1000) }
      expect_raises(Arrow::ORC::FormatError) { Arrow::ORC::CompressionChunkCodec.decompress_stream(packed, codec, 999) }
    end
  end

  it "reports corruption of any type as an Arrow error without leaking" do
    pool = Arrow::MemoryPool.new
    rng = Random.new(17)
    {"java_lzo.orc", "java_lz4_v2.orc", "java_v0_11.orc", "cpp_decimal64.orc", "hive_no_magic.orc"}.each do |name|
      original = fixture(name)
      300.times do |i|
        bytes = original.dup
        bytes = bytes[0, rng.rand(1..bytes.size)] if i % 10 == 0
        3.times { bytes[rng.rand(bytes.size)] = rng.rand(256).to_u8 }
        begin
          Arrow::ORC::OrcReader.read_all(IO::Memory.new(bytes, writable: false), pool: pool).each(&.release)
        rescue Arrow::Error
        end
      end
    end
    pool.live_allocations.should eq(0)
    pool.peak_bytes.should be < 64 * 1024 * 1024
  end

  describe "Arrow types without an ORC equivalent" do
    it "are written as the closest one" do
      bytes = nil
      fields = [
        field("half", Arrow::DataType.float16), field("millis", Arrow::DataType.date64), field("fixed", Arrow::DataType.fixed_size_binary(2)),
        field("d32", Arrow::DataType.decimal32(5, 2)), field("d64", Arrow::DataType.decimal64(18, 0)), field("d256", Arrow::DataType.decimal256(38, 3)),
        field("small", Arrow::DataType.decimal64(2, 4)),
        field("pairs", Arrow::DataType.fixed_size_list(Arrow::DataType.decimal32(3, 1), 2)),
        field("views", Arrow::DataType.list_view(Arrow::DataType.int32)),
        field("runs", Arrow::DataType.run_end_encoded(Arrow::DataType.decimal64(4, 1))),
        field("dict", Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.fixed_size_binary(13))),
      ]
      selected = [3_u32, 0_u32, 1_u32]
      {nil, selected}.each do |rows|
        pool = Arrow::MemoryPool.new
        views = Arrow::ListViewArrayBuilder.new(pool: pool)
        {% for view in [[1, 2], [0, 3], nil, [2, 1]] %}
          {% if view %} views.append_view({{ view[0] }}, {{ view[1] }}) {% else %} views.append_null {% end %}
        {% end %}
        pairs = Arrow::FixedSizeListArrayBuilder.new(2, pool: pool)
        {true, false, true, true}.each { |valid| valid ? pairs.append_list : pairs.append_null }
        runs = Arrow::RunEndEncodedArrayBuilder.new(pool: pool)
        {1, 2, 1}.each { |count| runs.append_run(count) }
        digits = Arrow::Int256.pow10(37)
        columns = [
          Arrow::Float16Array.from_nullable([1.5, nil, -0.25, 65504.0].map { |value| value.try { |v| Arrow::Float16.new(v) } }, pool: pool),
          Arrow::Int64Array.from_nullable([0_i64, 86_400_000_i64, nil, -86_400_000_i64], pool: pool, data_type: fields[1].data_type),
          Arrow::FixedSizeBinaryArray.from_nullable(["ab".to_slice, nil, "cd".to_slice, "ef".to_slice], 2, pool: pool),
          Arrow::Int32Array.from_nullable([12345, -1, nil, 0], pool: pool, data_type: fields[3].data_type),
          Arrow::Int64Array.from_nullable([999_999_999_999_999_999_i64, nil, -7_i64, 1_i64], pool: pool, data_type: fields[4].data_type),
          Arrow::Int256Array.from_nullable([digits, -digits, nil, Arrow::Int256.new(5)], pool: pool, data_type: fields[5].data_type),
          Arrow::Int64Array.from_nullable([99_i64, nil, -1_i64, 0_i64], pool: pool, data_type: fields[6].data_type),
          pairs.finish(Arrow::Int32Array.from_values([1, 2, 3, 4, 5, 6, 7, 8], pool: pool, data_type: Arrow::DataType.decimal32(3, 1))),
          views.finish(Arrow::Int32Array.from_values([10, 20, 30], pool: pool)),
          runs.finish(Arrow::Int64Array.from_nullable([15_i64, nil, 25_i64], pool: pool, data_type: Arrow::DataType.decimal64(4, 1))),
          Arrow::DictionaryArray.new(Arrow::Int32Array.from_nullable([1, 0, nil, 1], pool: pool),
            Arrow::FixedSizeBinaryArray.from_values(["thirteen chrs".to_slice, "other content".to_slice], 13, pool: pool)),
        ] of Arrow::ColumnArray
        schema = Arrow::Schema.new(fields)
        batch = Arrow::RecordBatch.new(schema, columns, selection: rows.try { |list| Arrow::SelectionVector.from_indices(list, pool: pool) })
        # Twice, so that batches have to be joined.
        options = Arrow::ORC::WriterOptions.new(stripe_rows: 5, row_index_stride: 2, bloom_filter_columns: fields.map(&.name))
        bytes = Arrow::ORC::OrcWriter.write_batches([batch, batch], schema, options, pool)
        batch.release
        pool.live_allocations.should eq(0)

        read_orc(bytes) do |copy|
          copy[0].schema.fields.map(&.data_type.to_s).should eq([
            "Float32", "Date32", "BinaryView", "Decimal128(5, 2)", "Decimal128(18, 0)", "Decimal128(38, 3)", "Decimal128(4, 4)",
            "List<Decimal128(3, 1)>", "List<Int32>", "Decimal128(4, 1)", "BinaryView",
          ])
          expected = [
            %(["f3fc00000",0,"6162","12345","999999999999999999","#{digits}","99",["1","2"],[20,30],"15","6f7468657220636f6e74656e74"]),
            %([null,1,null,"-1",null,"-#{digits}",null,null,[10,20,30],null,"746869727465656e2063687273"]),
            %(["fbe800000",null,"6364",null,"-7",null,"-1",["5","6"],null,null,null]),
            %(["f477fe000",-1,"6566","0","1","5","0",["7","8"],[30],"25","6f7468657220636f6e74656e74"]),
          ]
          expected = rows.map { |row| expected[row] } if rows
          rows(copy).should eq(expected * 2)
        end
      end
      metrics = Arrow::ORC::ReadMetrics.new
      read_orc(bytes.not_nil!, predicates: [Arrow::Predicate.gte("d32", 12345_i128)], metrics: metrics, &.size)
      metrics.row_groups_pruned.should be > 0
    end

    it "are refused if there is none" do
      {
        Arrow::DataType.decimal256(39, 0), Arrow::DataType.decimal256(20, 39), Arrow::DataType.decimal64(5, -1), Arrow::DataType.uint32,
        Arrow::DataType.time64(Arrow::TimeUnit::Microsecond), Arrow::DataType.duration(Arrow::TimeUnit::Second), Arrow::DataType.null,
        Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano), Arrow::DataType.union([] of Arrow::Field),
        Arrow::DataType.list(Arrow::DataType.run_end_encoded(Arrow::DataType.uint8)),
      }.each do |type|
        expect_raises(Arrow::ORC::UnsupportedError) { Arrow::ORC::OrcWriter.new(IO::Memory.new, Arrow::Schema.new([field("x", type)])) }
      end
      expect_raises(ArgumentError, /more than 38 digits/) do
        type = Arrow::DataType.decimal256(38, 0)
        write_orc([field("x", type)]) { |pool| [Arrow::Int256Array.from_values([Arrow::Int256.pow10(39)], pool: pool, data_type: type).as(Arrow::ColumnArray)] }
      end
    end

    it "are not taken for the type of the file" do
      pool = Arrow::MemoryPool.new
      type = Arrow::DataType.decimal64(5, 2)
      batch = Arrow::RecordBatch.new(Arrow::Schema.new([field("x", type)]), [Arrow::Int64Array.from_values([1_i64], pool: pool, data_type: type).as(Arrow::ColumnArray)])
      expect_raises(Arrow::TypeError, /does not fit/) do
        Arrow::ORC::OrcWriter.write_batches([batch], Arrow::Schema.new([field("x", Arrow::DataType.int64)]), pool: pool)
      end
      batch.release
    end
  end

  it "releases everything when the memory limit is reached" do
    item = union_of(Arrow::DataType.int32, Arrow::DataType.list(Arrow::DataType.utf8_view))
    types = [item, Arrow::DataType.list(Arrow::DataType.struct_type([{"u", item}])), Arrow::DataType.map(Arrow::DataType.utf8_view, item)]
    schema = Arrow::Schema.new(types.map_with_index { |type, i| field("c#{i}", type) })
    source = Arrow::MemoryPool.new
    batches = Array(Arrow::RecordBatch).new(2) do |seed|
      batch = Arrow::RecordBatch.new(schema, types.map { |type| random_column(Random.new(seed), type, 60, source) })
      next batch if seed == 0
      selection = Arrow::SelectionVector.from_indices((5_u32..40_u32).to_a, pool: source)
      batch.with_selection(selection).tap { {batch, selection}.each(&.release) }
    end
    options = Arrow::ORC::WriterOptions.new(stripe_rows: 50, row_index_stride: 7)
    bytes = nil
    failures = 0
    (0..60).each do |i|
      pool = Arrow::MemoryPool.new(limit_bytes: 1_i64 + i * i * 32)
      begin
        bytes = Arrow::ORC::OrcWriter.write_batches(batches, schema, options, pool)
      rescue Arrow::MemoryLimitError
        failures += 1
      end
      pool.live_allocations.should eq(0)
    end
    failures.should be > 5
    whole = bytes || raise "nothing written"
    (0..60).each do |i|
      pool = Arrow::MemoryPool.new(limit_bytes: 1_i64 + i * i * 32)
      begin
        Arrow::ORC::OrcReader.read_all(IO::Memory.new(whole), pool: pool).each(&.release)
      rescue Arrow::MemoryLimitError
      end
      pool.live_allocations.should eq(0)
    end
    batches.each(&.release)
    source.live_allocations.should eq(0)
  end

  describe "unions" do
    it "of any mode, with nulls and type ids, are written and read" do
      members = [field("i", Arrow::DataType.int32), field("s", Arrow::DataType.utf8_view), field("h", Arrow::DataType.float16)]
      {Arrow::UnionMode::Sparse, Arrow::UnionMode::Dense}.each do |mode|
        type = Arrow::DataType.union(members, mode, [5_i8, 0_i8, 9_i8])
        fields = [field("u", type), field("d", Arrow::DataType.dictionary(Arrow::DataType.int32, type))]
        bytes = write_orc(fields, Arrow::ORC::WriterOptions.new(row_index_stride: 2)) do |pool|
          make = -> do
            builder = Arrow::UnionArrayBuilder.new(type, pool: pool)
            {5, 0, 5, 9, 0}.each { |id| builder.append(id) }
            sparse = mode.sparse?
            builder.finish([
              Arrow::Int32Array.from_nullable(sparse ? [1, 0, nil, 0, 0] : [1, nil], pool: pool),
              Arrow::Utf8ViewArray.from_nullable(sparse ? ["", "x", "", "", nil] : ["x", nil], pool: pool),
              Arrow::Float16Array.from_values((sparse ? [0, 0, 0, 1.5, 0] : [1.5]).map { |value| Arrow::Float16.new(value) }, pool: pool),
            ] of Arrow::ColumnArray)
          end
          keys = Arrow::Int32Array.from_nullable([4, 3, nil, 1, 0], pool: pool)
          [make.call, Arrow::DictionaryArray.new(keys, make.call)] of Arrow::ColumnArray
        end
        read_orc(bytes) do |batches|
          batches[0].schema[0].data_type.should eq(union_of(Arrow::DataType.int32, Arrow::DataType.utf8_view, Arrow::DataType.float32))
          rows(batches).should eq([
            %([[0,1,null,null],[1,null,null,null]]), %([[1,null,"78",null],[2,null,null,"f3fc00000"]]), %([null,null]),
            %([[2,null,null,"f3fc00000"],[1,null,"78",null]]), %([[1,null,null,null],[0,1,null,null]]),
          ])
        end
        # Only the members know about the nulls, which must not mislead the reader.
        {Arrow::Predicate.is_null("u"), Arrow::Predicate.is_not_null("u")}.each do |predicate|
          read_orc(bytes, predicates: [predicate]) { |batches| batches.sum(&.row_count).should eq(5) }
        end
      end
    end

    it "with an unknown tag are rejected" do
      bytes = write_orc([field("u", union_of(Arrow::DataType.int32))], Arrow::ORC::WriterOptions.new(compression: Arrow::ORC::CompressionKind::None)) do |pool|
        [random_column(Random.new(1), union_of(Arrow::DataType.int32), 3, pool)]
      end
      meta = Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes))
      stripe = meta.footer.stripes[0]
      # The tags, a run of three zeros, are the first data stream.
      at = (stripe.offset + stripe.index_length).to_i32
      bytes[at, 2].should eq(Bytes[0, 0])
      bytes[at + 1] = 1
      expect_raises(Arrow::ORC::FormatError, "ORC union tag 1") { read_orc(bytes) { } }
    end
  end
end
