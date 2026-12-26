require "./spec_helper"

private alias ORC = Arrow::ORC

# Puts a file of one stripe together from its raw streams.
private def craft(
  types : Array(ORC::OrcType),
  rows : UInt64,
  streams : Array({ORC::StreamKind, UInt32, Bytes}),
  metadata = {} of String => Bytes,
  stride = 0_u32,
) : Bytes
  codec = ORC::CompressionKind::Zlib
  io = IO::Memory.new
  io << "ORC"
  pack = ->(bytes : Bytes) { ORC::CompressionChunkCodec.compress_stream(bytes, codec) }
  infos = streams.map do |(kind, column, bytes)|
    packed = pack.call(bytes)
    io.write(packed)
    ORC::StreamInfo.new(kind, column, packed.size.to_u64)
  end
  data_length = io.size - 3
  encodings = types.map { ORC::ColumnEncoding.new(ORC::ColumnEncodingKind::DirectV2) }
  stripe_footer = pack.call(ORC::StripeFooter.new(streams: infos, columns: encodings, writer_timezone: "UTC").encode)
  io.write(stripe_footer)
  stripe = ORC::StripeInformation.new(offset: 3_u64, index_length: 0_u64, data_length: data_length.to_u64,
    footer_length: stripe_footer.size.to_u64, number_of_rows: rows)
  footer = pack.call(ORC::Footer.new(header_length: 3_u64, content_length: (io.size - 3).to_u64, stripes: [stripe], types: types,
    metadata: metadata, number_of_rows: rows, statistics: [] of ORC::ColumnStatistics, row_index_stride: stride).encode)
  io.write(footer)
  tail = ORC::PostScript.new(footer_length: footer.size.to_u64, compression: codec, compression_block_size: 262_144_u64,
    version: [0_u32, 12_u32], metadata_length: 0_u64, writer_version: 6_u32, magic: "ORC").encode
  io.write(tail)
  io.write_byte(tail.size.to_u8)
  io.to_slice
end

private def column(kind : ORC::TypeKind, children = [] of ORC::TypeKind) : Array(ORC::OrcType)
  subtypes = Array(UInt32).new(children.size) { |i| i.to_u32 + 2 }
  [
    ORC::OrcType.new(ORC::TypeKind::Struct, subtypes: [1_u32], field_names: ["x"]),
    ORC::OrcType.new(kind, subtypes: subtypes),
  ] + children.map { |child| ORC::OrcType.new(child) }
end

private def lengths(*values : Int64) : Bytes
  ORC::IntegerRleV2.encode_bytes(values.to_a, signed: false)
end

private def zeros(count : Int32) : Bytes
  io = IO::Memory.new
  (count // 512).times { ORC::IntegerRleV2.encode_delta_fixed(0_i64, 0_i64, 512, signed: true, io: io) }
  io.to_slice
end

describe "hostile ORC files" do
  it "cannot make lists of equal values fill the memory" do
    read = ->(count : Int32) do
      bytes = craft(column(ORC::TypeKind::List, [ORC::TypeKind::Long]), 1_u64, [
        {ORC::StreamKind::Length, 1_u32, lengths(count.to_i64)},
        {ORC::StreamKind::Data, 2_u32, zeros(count)},
      ])
      bytes.size.should be < 20_000
      pool = Arrow::MemoryPool.new
      begin
        ORC::OrcReader.read_all(IO::Memory.new(bytes), pool: pool).each do |batch|
          batch[0].as(Arrow::ListArray).values.length.should eq(count)
          batch.release
        end
      ensure
        pool.live_allocations.should eq(0)
        pool.peak_bytes.should be < 64_000_000
      end
    end
    read.call(512 * 2000)
    expect_raises(ORC::FormatError, "bytes in one batch") { read.call(512 * 300_000) }
  end

  it "cannot make streams longer than their values" do
    bytes = craft(column(ORC::TypeKind::String), 1_u64, [
      {ORC::StreamKind::Length, 1_u32, lengths(5_i64)},
      {ORC::StreamKind::Data, 1_u32, ("hello" + "\0" * 40_000_000).to_slice},
    ])
    # Damage to a chunk that is not needed goes unnoticed.
    bytes[20_000] ^= 0xff
    ORC::OrcReader.read_all(IO::Memory.new(bytes)).each do |batch|
      batch[0].as(Arrow::Utf8ViewArray).to_a.should eq(["hello"])
      batch.release
    end
  end

  it "cannot claim row groups without number" do
    bytes = craft(column(ORC::TypeKind::Struct), 2_000_000_000_u64, [] of {ORC::StreamKind, UInt32, Bytes}, stride: 1_u32)
    {[] of Arrow::Predicate, [Arrow::Predicate.is_not_null("x")]}.each do |predicates|
      before = GC.stats.total_bytes
      rows = 0_i64
      ORC::OrcReader.read_all(IO::Memory.new(bytes), predicates: predicates).each do |batch|
        rows += batch.row_count
        batch.release
      end
      rows.should eq(2_000_000_000)
      (GC.stats.total_bytes - before).should be < 100_000_000
    end
  end

  it "cannot make the footer much larger than the file" do
    bytes = craft(column(ORC::TypeKind::Int), 0_u64, [] of {ORC::StreamKind, UInt32, Bytes}, {"note" => Bytes.new(65 * 1024 * 1024)})
    bytes.size.should be < 400_000
    expect_raises(ORC::FormatError, "ORC metadata of") { ORC::OrcReader.read_file_meta(IO::Memory.new(bytes)) }
  end

  it "need a stream for the values they claim" do
    bytes = craft(column(ORC::TypeKind::Long), 2_000_000_000_u64, [{ORC::StreamKind::Data, 1_u32, zeros(512)}])
    pool = Arrow::MemoryPool.new
    expect_raises(ORC::FormatError) { ORC::OrcReader.read_all(IO::Memory.new(bytes), pool: pool) }
    pool.peak_bytes.should be < 1_000_000
  end
end
