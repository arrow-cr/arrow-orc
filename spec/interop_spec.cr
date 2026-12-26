require "./spec_helper"
require "base64"

# Files written by pyarrow (ORC C++), base64 encoded.
module OrcFixtures
  # `v`: i * 7 % 100 with (1 << 30) + i outliers where i % 64 == 5, 512 rows, zlib.
  PATCHED_BASE =
    "T1JDEwAACgcSBQiABFAAPQAAChwKAwAAABIVCIAEEg4IABCKh4CACBj4n4OAQFAA9AEA6/0vcYKBQaYwuDHUsOCfya1pH1klfC6J" \
    "ct+27dSbOofhqKBBrdG1voeeC+M+CDKflvVYO3mG4PPQnT0Gl9ouaibc/RI5MTeRQ2fiFM7rppV8odLiBzkVYj6F9tx1nGi39QLj" \
    "cVGL3mBx/se+K/MFAlvOKgbs3Xxj0svIAzyBwozBuhnvRGaJvmcUsNl4peumZaNcafSMw7wauULTeO+7zvS7JtB0UtJhbnH4hKeB" \
    "G2sEJrGeV404e0VSMDsW5NyOqyQ6tzEQ7Nwpb0l07sRMsHPZL5PoXEZ/sHOFX5Pq3HTk0CXOuQwiDQwMjAxQghHEAhNMcIIZxGIG" \
    "AE4AAONi42ATYJDg4QLRjBKKXOwcjED6L6MQCweDAAOQZBJgkGJ29w0BAEEAAAoeCgUIgARQAAoVCIAEEg4IABCKh4CACBj4n4OA" \
    "QFAAqgAA42AWuMIkxcPBLKAr8ZdRQUujgUWJj4NHiJFRirFMgUGDwYBBiYODBcIyaGCxYuVoYAlgsBIFUkJ8HAwCXe0NDRwSP+Y3" \
    "NzgEMDhM8PNgTGI10gNCAAhYEAEYgIAEIgIADCgjMAaC9AMDT1JDFw=="

  # `t`: `TIMESTAMPS` as a timezone-naive timestamp[ns], uncompressed.
  TIMESTAMP =
    "T1JDCgYSBAgLUAAKKwoEAAAAABIjCAtKHRjD1JG/xFIg9qGr/vliKMWQ8////////wEw1vAbUAB4AgFSUUYVAKlLvv8AqUkcARup" \
    "SRv/dgEAAAAAIV7GAH4K/////ve7TiAAAAAAAAAAAP/////////f/////////9///////4XuCP/////////4AAAAAAAAAAAAAAAA" \
    "AAAADwAAAAAAAAAfAAAAAAAAAD8AAAAAOt5oqAoGCAYQABgICgYIBhABGC0KBggBEAEYIAoGCAUQARhaEgQIABAAEgQIAhAAGgNH" \
    "TVQKKwoECAtQAAojCAtKHRjD1JG/xFIg9qGr/vliKMWQ8////////wEw1vAbUAAIAxDgARoKCAMQNRh6IDEoCyIOCAwSAQEaAXQg" \
    "ACgAMAAiCAgJIAAoADAAMAs6BAgLUAA6IwgLSh0Yw9SRv8RSIPahq/75YijFkPP///////8BMNbwG1AAQJBOSAFiBTIuMi4yCGQQ" \
    "ABiAgAQiAgAMKC0wBoL0AwNPUkMX"

  # `t`: `TIMESTAMPS` as timestamp[ns, tz=UTC] (ORC TIMESTAMP_INSTANT), uncompressed.
  TIMESTAMP_INSTANT =
    "T1JDCgYSBAgLUAAKKwoEAAAAABIjCAtKHRjD1JG/xFIg9qGr/vliKMWQ8////////wEw1vAbUAB4AgFSUUYVAKlLvv8AqUkcARup" \
    "SRv/dgEAAAAAIV7GAH4K/////ve7TiAAAAAAAAAAAP/////////f/////////9///////4XuCP/////////4AAAAAAAAAAAAAAAA" \
    "AAAADwAAAAAAAAAfAAAAAAAAAD8AAAAAOt5oqAoGCAYQABgICgYIBhABGC0KBggBEAEYIAoGCAUQARhaEgQIABAAEgQIAhAAGgNH" \
    "TVQKKwoECAtQAAojCAtKHRjD1JG/xFIg9qGr/vliKMWQ8////////wEw1vAbUAAIAxDgARoKCAMQNRh6IDEoCyIOCAwSAQEaAXQg" \
    "ACgAMAAiCAgSIAAoADAAMAs6BAgLUAA6IwgLSh0Yw9SRv8RSIPahq/75YijFkPP///////8BMNbwG1AAQJBOSAFiBTIuMi4yCGQQ" \
    "ABiAgAQiAgAMKC0wBoL0AwNPUkMX"

  # `id`: 0...2500 and `s`: "k\#{id % 50}" with bloom filters on both columns, row index stride 1000.
  BLOOM_FILTER =
    "T1JDJAAA42IXYuV4wR7AwIXC+MIcwAAAKAAA49rLyMEotYORYYgCrlH3D2jMAQCSAADjEudiZmBgEBLgeMEuxMnBIHCOX+LGH5sA" \
    "Bi4pLhYGlhfMQkIgGW6OC/wC8+QlbrRuZ4TK8V0AyX1hBsotkBdoU5eYs6wTKAcAgQQACr0BCAEauAHP6A8AweALUFrhUNWMrJOA" \
    "VkU2b/P74LI+o0YxPzfET4NpkCtBmQyzxne3T8xOjjfwMLalezKLgNVvLL06ZHIV0TqMCqxdK9asFfG+1ZXuhlEbgapSCNUrbbjq" \
    "Y+T5ATHJ0EEHjaVbQnmg3UYnFB1K40vt9rQcG1KcWjM/awbL0QOFyIuW3U04w/ImA4ffS2+x+mbDfzUIAgwjL3UYSv8cjdgJkgKG" \
    "Hc6jawVDNhTtDeqegKAOdo/yCr0BCAEauAFkgodBHWtkOiFA/nQek9mK/yyhXF9zF8Gi+xnwzNRjHo78Ys3VDOl2DTBqtR0ACcYc" \
    "kZ1EU5hVJbIlTHWiKfibzgocfsN40wqYyMPb8I5jYWN3odrdF86B1PUXGaDNP8lBMj6p7BnHi3j+aLLhWFVBaE+eNnNCAVlxwVzT" \
    "DYAABSMZmgP65emX4dIbBaRGxKwIpYrjqyxTmEdXo85P+/ExrPTTZ3kQDmii5wtTOs/LPu52TQ9w1LHOCr0BCAEauAEELEBIYUJJ" \
    "wEQAEQCImkHRYA5klDgEAyZFBqRqYkhgiggOSRZBpwDBDLgAGI0MTNAAUC0gKYgUcRQCEMAEJwAqEWLJAAkEoKCBgSECIUyAYKBF" \
    "CgAAZJARQUERIwFwkiJRelIAAikyAhAk7kAwIcqBi2ICgkYFAQRJNCEgQHhThwbWsYM2xkSsAE1AgoomAgRAAIUAggiyEZaECMAC" \
    "GoCSaDggEmGiieZagIDFAICGQ5RERI5gGABYeAAA45LmYmUAASEhjhfsStxcTNkGQkzZlhIPtAMYuGS42Bg+iDKUaGCVleViZ3ig" \
    "zfCGEST9hRlJ8wfRAAYALAAAO/ifgeng/wYOECEAIiSYDh5uUGACABoAAGNnOqDOzMA+ShIRAgAeAQDtmckNACEMA1sisblqmv7/" \
    "Sxn78BeJQwgSe8ygaISZLDaHS73BopoSZWpSi9rUoS496DenadGmJ73oTR/6ooEKvSWFjCZaaKODLh64cOO3o/HEC2988CVnyb3k" \
    "veQfpb6k7qYfpTdGM0RLRWNGe8eTxB/FN8ZPhzOEv4RLhdeFHYaphjWHwSebSGbz0/zoA5AAAB3KMQ6AMAxD0bhUIcoUVUKEXoaR" \
    "BTZOxpW4GC7T07fsahqSi6sZXakG8vSZjXzrP5TcKThstLCDB9AHrZqEtDFLjqJ9Oq77A14AAOPS42LlOCIcwMAlCKSEuDgYBNrU" \
    "Jc6s+MsEFBICCilxczFlGwgxZVtKbMgNYAAA2AAA42AWaOCQ4uVgFvjFKrGbUcFb44iwkjAHjxATI5MUU2aKFGOxAoMGgwGDEgcH" \
    "C5zFDmEZHBG2YuU4IhzAYCUIpIS4OBgE2tQlzqz4ywQUEgIKKXFzMWUbCDFlW0psyA1gcHjB7sGYxGqkB4QACG8QARiAgAQiAgAM" \
    "KDIwBoL0AwNPUkMX"

  # `c`: `LEGACY_TIMESTAMPS` as written by arrow-orc 1.0.0, which floored negative seconds.
  LEGACY =
    "T1JDNgAA45LiYmMAAyEBDg4vLonjVybuPxKk8I0xgAEAMwAA4AeZjMWSFZiOlsgKqL8AAEAAAAAQAAgAAEoAAKtgZ9qY/k6BgYGB" \
    "WQ1IsGwDE8w7jfo4GO9c8/8B5AKB1b2MFQBCAADjYuNgE2CUkONi42AE0jJAmhVIawgxcTAAMZMUc2iIMwA1AAAKGAoECAhQAAoQ" \
    "CAhKChjH1JG/xFIg9gFQAKsAAAgDEIYBGgoIAxAeGEQgJCgIIggIDBIBARoBYyICCAkqFwoQYXJyb3cudGltZV91bml0cxIDMDoz" \
    "MAg6BAgIUAA6EAgISgoYx9SRv8RSIPYBUABAkE4IWBABGICAECICAAwoHTAGgvQDA09SQxc="

  LEGACY_TIMESTAMPS = [
    -1_417_942_283_554_210_876_i64, -86_400_000_000_000_i64, -1_500_000_000_i64, -500_000_000_i64,
    -999_999_i64, -1_i64, 0_i64, 123_456_789_i64,
  ]

  TIMESTAMPS = [
    -1_417_942_283_554_210_876_i64, -86_400_000_000_000_i64, -1_500_000_000_i64, -500_000_000_i64,
    -999_999_i64, -1_i64, 0_i64, 100_000_000_i64, 300_000_000_i64,
    1_420_070_400_700_000_000_i64, 1_700_000_000_123_456_789_i64,
  ]
end

private def with_batches(bytes : Bytes, **options, &)
  pool = Arrow::MemoryPool.new
  batches = Arrow::ORC::OrcReader.read_all(IO::Memory.new(bytes, writable: false), **options, pool: pool)
  begin
    yield batches
  ensure
    batches.each(&.release)
  end
  pool.live_allocations.should eq(0)
end

private def write_column(type : Arrow::DataType, options = Arrow::ORC::WriterOptions.new, & : Arrow::MemoryPool -> Arrow::ColumnArray) : Bytes
  pool = Arrow::MemoryPool.new
  schema = Arrow::Schema.new([Arrow::Field.new("c", type)])
  batch = Arrow::RecordBatch.new(schema, [yield pool])
  begin
    Arrow::ORC::OrcWriter.write_batches([batch], schema, options, pool)
  ensure
    batch.release
  end
end

private def int64_values(batches) : Array(Int64?)
  batches.flat_map { |b| b[0].as(Arrow::Int64Array).to_a }
end

# Rewrites the footer of an uncompressed ORC file.
private def edit_footer(bytes : Bytes, & : Arrow::ORC::Footer -> Arrow::ORC::Footer) : Bytes
  ps_len = bytes[-1].to_i
  ps = Arrow::ORC::PostScript.decode(bytes[bytes.size - 1 - ps_len, ps_len])
  footer_at = bytes.size - 1 - ps_len - ps.footer_length.to_i
  footer = Arrow::ORC::Footer.decode(bytes[footer_at, ps.footer_length.to_i])
  footer = yield footer
  encoded = footer.encode
  ps.footer_length = encoded.size.to_u64
  tail = ps.encode
  io = IO::Memory.new
  io.write(bytes[0, footer_at])
  io.write(encoded)
  io.write(tail)
  io.write_byte(tail.size.to_u8)
  io.to_slice
end

describe "ORC interoperability" do
  it "reads PATCHED_BASE runs whose patch entry width needs rounding" do
    with_batches(Base64.decode(OrcFixtures::PATCHED_BASE)) do |batches|
      expected = Array(Int64?).new(512) { |i| i % 64 == 5 ? (1_i64 << 30) + i : (i * 7 % 100).to_i64 }
      int64_values(batches).should eq(expected)
    end
  end

  it "writes PATCHED_BASE patch entries at the closest fixed bit width" do
    codec = Arrow::ORC::IntegerRleV2
    values = Array(Int64).new(600) { |i| i % 64 == 5 ? (1_i64 << 30) + i : (i * i * 31 % 100).to_i64 }
    encoded = codec.encode_bytes(values, signed: true)
    (encoded[0] >> 6).should eq(2)
    width = Arrow::ORC::IntegerRleV2::FB_TO_BW[(encoded[0] >> 1) & 0x1f]
    length = ((encoded[0] & 1).to_i << 8 | encoded[1]) + 1
    base_bytes = (encoded[2] >> 5).to_i + 1
    patch_width = Arrow::ORC::IntegerRleV2::FB_TO_BW[encoded[2] & 0x1f]
    gap_width = (encoded[3] >> 5).to_i + 1
    patch_count = (encoded[3] & 0x1f).to_i
    entry_width = codec.closest_fixed_bits(gap_width + patch_width)[1]
    entry_width.should_not eq(gap_width + patch_width)
    run_bytes = 4 + base_bytes + (length * width + 7) // 8 + (patch_count * entry_width + 7) // 8
    # The next run must start exactly where the ORC specification puts it.
    codec.decode(encoded[run_bytes..], values.size - length, signed: true).should eq(values[length..])
  end

  it "reads timestamps before 1970 and fractions with seven or more trailing zeros" do
    with_batches(Base64.decode(OrcFixtures::TIMESTAMP)) do |batches|
      batches[0].schema[0].data_type.timezone.should be_nil
      int64_values(batches).should eq(OrcFixtures::TIMESTAMPS)
    end
  end

  it "reads TIMESTAMP_INSTANT as a UTC timestamp" do
    with_batches(Base64.decode(OrcFixtures::TIMESTAMP_INSTANT)) do |batches|
      batches[0].schema[0].data_type.timezone.should eq("UTC")
      int64_values(batches).should eq(OrcFixtures::TIMESTAMPS)
    end
  end

  it "resolves TIMESTAMP values to the wall clock of the writer timezone" do
    bytes = Base64.decode(OrcFixtures::TIMESTAMP)
    at = (0..bytes.size - 3).find! { |i| bytes[i, 3] == "GMT".to_slice }
    "EST".to_slice.copy_to(bytes + at)
    with_batches(bytes) do |batches|
      int64_values(batches).should eq(OrcFixtures::TIMESTAMPS)
    end
    "???".to_slice.copy_to(bytes + at)
    expect_raises(Arrow::ORC::Error, /timezone/i) do
      with_batches(bytes) { }
    end
  end

  it "reads years that nanoseconds do not reach in microseconds" do
    bytes = File.read("#{__DIR__}/fixtures/java_far_timestamps.orc").to_slice
    micro, nano = Arrow::TimeUnit::Microsecond, Arrow::TimeUnit::Nanosecond
    batches = Arrow::ORC::OrcReader.read_all(IO::Memory.new(bytes))
    batch = batches[0]
    batch.schema.fields.map(&.data_type).should eq([
      Arrow::DataType.timestamp(micro), Arrow::DataType.timestamp(micro, "UTC"),
      Arrow::DataType.list(Arrow::DataType.timestamp(micro)), Arrow::DataType.timestamp(nano),
    ])
    last = Time.utc(9999, 12, 31, 23, 59, 59).to_unix * 1_000_000 + 999_999
    first = Time.utc(1, 1, 1).to_unix * 1_000_000
    2.times { |i| batch[i].as(Arrow::Int64Array).to_a.should eq([last, first, 0]) }
    batch[2].as(Arrow::ListArray).values.as(Arrow::Int64Array).to_a.should eq([last - 999_999, first, 0])
    batch[3].as(Arrow::Int64Array).to_a.should eq([5, 1_000_000_005, 2_000_000_005])
    batches.each(&.release)
  end

  it "needs the writer timezone only for wall clock timestamps" do
    bytes = Base64.decode(OrcFixtures::TIMESTAMP_INSTANT)
    at = (0..bytes.size - 3).find! { |i| bytes[i, 3] == "GMT".to_slice }
    "???".to_slice.copy_to(bytes + at)
    with_batches(bytes) { |batches| int64_values(batches).should eq(OrcFixtures::TIMESTAMPS) }
  end

  it "reads pre-1970 timestamps written by arrow-orc 1.0.0" do
    with_batches(Base64.decode(OrcFixtures::LEGACY)) do |batches|
      batches[0].schema[0].data_type.timezone.should eq("UTC")
      int64_values(batches).should eq(OrcFixtures::LEGACY_TIMESTAMPS)
    end
  end

  it "stores pre-1970 timestamps the way other ORC readers expect" do
    codec = Arrow::ORC::TimestampCodec
    epoch = Arrow::ORC::TimestampCodec::ORC_EPOCH_SECONDS
    ns = Arrow::TimeUnit::Nanosecond
    # Readers subtract a second from negative seconds with more than 999_999 nanos.
    codec.split_timestamp(-1_500_000_000_i64, ns).should eq({-1_i64 - epoch, 500_000_000})
    codec.split_timestamp(-1_i64, ns).should eq({0_i64 - epoch, -1})
    codec.split_timestamp(-86_400_000_000_000_i64, ns).should eq({-86_400_i64 - epoch, 0})
    codec.decode_nanos(codec.encode_nanos(-1)).should eq(-1)
    codec.decode_nanos(codec.encode_nanos(300_000_000)).should eq(300_000_000)
  end

  it "round-trips extreme timestamps in every unit" do
    {
      Arrow::TimeUnit::Second      => [-62_135_596_800_i64, -1_i64, 0_i64, 253_402_300_799_i64],
      Arrow::TimeUnit::Millisecond => [-62_135_596_800_000_i64, -1_i64, -1001_i64, 253_402_300_799_999_i64],
      Arrow::TimeUnit::Microsecond => [-62_135_596_800_000_000_i64, -1_i64, -1001_i64, 253_402_300_799_999_999_i64],
      Arrow::TimeUnit::Nanosecond  => [Int64::MIN, -1_000_000_001_i64, -1_i64, Int64::MAX],
    }.each do |unit, values|
      {nil, "UTC"}.each do |zone|
        type = Arrow::DataType.timestamp(unit, zone)
        bytes = write_column(type) { |pool| Arrow::Int64Array.from_values(values, pool: pool, data_type: type).as(Arrow::ColumnArray) }
        with_batches(bytes) do |batches|
          batches[0].schema[0].data_type.should eq(type)
          int64_values(batches).should eq(values)
        end
      end
    end
  end

  it "reads and prunes files that contain bloom filters" do
    bytes = Base64.decode(OrcFixtures::BLOOM_FILTER)
    with_batches(bytes) { |batches| int64_values(batches).should eq((0_i64...2500_i64).to_a) }
    metrics = Arrow::ORC::ReadMetrics.new
    with_batches(bytes, predicates: [Arrow::Predicate.gte("id", 2100_i64)], metrics: metrics) do |batches|
      int64_values(batches).should eq((2000_i64...2500_i64).to_a)
    end
    metrics.row_groups_pruned.should eq(2)
  end

  it "keeps NaN rows when pruning" do
    values = [1.0, 2.0, Float64::NAN, 3.0]
    bytes = write_column(Arrow::DataType.float64) { |pool| Arrow::Float64Array.from_values(values, pool: pool).as(Arrow::ColumnArray) }
    with_batches(bytes, predicates: [Arrow::Predicate.gt("c", 10.0)]) do |batches|
      batches.sum(&.row_count).should eq(4)
    end
  end

  it "omits an integer sum that does not fit in 64 bits" do
    values = [Int64::MAX, Int64::MAX, 1_i64]
    bytes = write_column(Arrow::DataType.int64) { |pool| Arrow::Int64Array.from_values(values, pool: pool).as(Arrow::ColumnArray) }
    meta = Arrow::ORC::OrcReader.read_file_meta(IO::Memory.new(bytes, writable: false))
    stats = meta.footer.statistics[1].int_statistics.not_nil!
    stats.maximum.should eq(Int64::MAX)
    stats.sum.should be_nil
  end

  it "rejects compression block sizes that do not fit the chunk header" do
    expect_raises(ArgumentError, /compression_block_size/) do
      write_column(Arrow::DataType.int64, Arrow::ORC::WriterOptions.new(compression_block_size: 8_388_608)) do |pool|
        Arrow::Int64Array.from_values([1_i64], pool: pool).as(Arrow::ColumnArray)
      end
    end
  end

  it "raises FormatError when row counts disagree with the data" do
    options = Arrow::ORC::WriterOptions.new(compression: Arrow::ORC::CompressionKind::None)
    bytes = write_column(Arrow::DataType.int64, options) { |pool| Arrow::Int64Array.from_values((0_i64...20_i64).to_a, pool: pool).as(Arrow::ColumnArray) }
    # More rows than the streams hold, consistently declared in both places.
    corrupt = edit_footer(bytes) do |footer|
      stripe = footer.stripes[0]
      stripe.number_of_rows = 5_000_u64
      footer.stripes[0] = stripe
      footer.number_of_rows = 5_000_u64
      footer
    end
    expect_raises(Arrow::ORC::FormatError) { with_batches(corrupt) { } }

    # A row count that disagrees with the stripes.
    corrupt = edit_footer(bytes) do |footer|
      footer.number_of_rows = 21_u64
      footer
    end
    expect_raises(Arrow::ORC::FormatError) { with_batches(corrupt) { } }
  end

  it "raises FormatError for dictionary indices outside the dictionary" do
    options = Arrow::ORC::WriterOptions.new(compression: Arrow::ORC::CompressionKind::None)
    words = Array(String).new(60) { |i| {"aaaa", "bbbb", "aaaa", "cccc"}[i % 4] }
    bytes = write_column(Arrow::DataType.utf8_view, options) do |pool|
      Arrow::Utf8ViewArray.from_values(words, pool: pool).as(Arrow::ColumnArray)
    end
    with_batches(bytes) { |batches| batches[0][0].as(Arrow::Utf8ViewArray).to_a.should eq(words) }
    # Two-bit indices 0 1 0 2 0 1 0 2 ...; 0xff turns the first four into 3.
    at = (0..bytes.size - 3).find! { |i| bytes[i, 3] == Bytes[0x12, 0x12, 0x12] }
    bytes[at] = 0xff_u8
    expect_raises(Arrow::ORC::FormatError) { with_batches(bytes) { } }
  end

  it "reports every truncation and byte corruption as an Arrow error without leaking" do
    pool = Arrow::MemoryPool.new
    rng = Random.new(7)
    {OrcFixtures::PATCHED_BASE, OrcFixtures::TIMESTAMP, OrcFixtures::BLOOM_FILTER}.each do |fixture|
      original = Base64.decode(fixture)
      400.times do |i|
        bytes = original.dup
        bytes = bytes[0, rng.rand(bytes.size)] if i % 4 == 0
        3.times { bytes[rng.rand(bytes.size)] = rng.rand(256).to_u8 } unless bytes.empty?
        begin
          Arrow::ORC::OrcReader.read_all(IO::Memory.new(bytes, writable: false), pool: pool).each(&.release)
        rescue Arrow::Error
        end
      end
    end
    pool.live_allocations.should eq(0)
  end
end
