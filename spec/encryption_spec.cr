require "./spec_helper"

private ENCRYPTED = File.read("#{__DIR__}/fixtures/java_encrypted_keys.orc").to_slice
private PII       = "0123456789abcdef".to_slice
private TOP       = "0123456789abcdefghijklmnopqrstuv".to_slice
private BOTH      = {"pii" => PII, "top" => TOP}

# What ORC Java wrote: name is encrypted with "pii", card.number with "top".
private NAMES   = Array(String?).new(2400) { |i| i % 7 == 0 ? nil : "name#{i // 100}" }
private NUMBERS = Array(String?).new(2400) { |i| "4000-#{i % 40}" }

private def keyring(keys) : Arrow::ORC::Keyring
  Arrow::ORC::Keyring.new(keys)
end

private def io(bytes : Bytes = ENCRYPTED) : IO
  IO::Memory.new(bytes, writable: false)
end

private def strings(column : Arrow::ColumnArray) : Array(String?)
  view = column.as(Arrow::Utf8ViewArray)
  Array(String?).new(view.length) { |i| view.null?(i) ? nil : String.new(view.raw_bytes(i)) }
end

private def read(bytes : Bytes = ENCRYPTED, **options, &)
  pool = Arrow::MemoryPool.new
  batches = Arrow::ORC::OrcReader.read_all(io(bytes), **options, pool: pool)
  begin
    yield batches
  ensure
    batches.each(&.release)
    pool.live_allocations.should eq(0)
  end
end

private def names_and_numbers(batches) : {Array(String?), Array(String?)}
  {batches.flat_map { |batch| strings(batch[1]) }, batches.flat_map { |batch| strings(batch[2].as(Arrow::StructArray).children[0]) }}
end

# A provider that is asked for local keys, like a key management service.
private class CountingProvider < Arrow::ORC::KeyProvider
  getter asked = [] of {String, UInt32, Int32}

  def initialize(@ring : Arrow::ORC::Keyring)
  end

  def local_key(key : Arrow::ORC::EncryptionKey, encrypted : Bytes) : Bytes?
    @asked << {key.name, key.version, encrypted.size}
    @ring.local_key(key, encrypted)
  end
end

describe "ORC column encryption" do
  it "decrypts the columns of ORC Java with the keys that are given" do
    read(keys: keyring(BOTH)) do |batches|
      names, numbers = names_and_numbers(batches)
      names.should eq(NAMES)
      numbers.should eq(NUMBERS)
      batches[0].schema.fields.none? { |field| field.metadata.try(&.has_key?("orc.masked")) }.should be_true
    end
    read(keys: keyring({"top" => TOP})) do |batches|
      names, numbers = names_and_numbers(batches)
      names.compact.should be_empty
      numbers.should eq(NUMBERS)
    end
  end

  it "tells which columns are encrypted and which are masked" do
    meta = Arrow::ORC::OrcReader.read_file_meta(io)
    meta.encrypted_columns.map { |column| {column.id, column.field, column.path, column.name, column.key.to_s, column.mask.try(&.name)} }.should eq([
      {2, 1, ["name"], "name", "pii@0", "nullify"},
      {4, 2, ["card", "number"], "card.number", "top@7", "sha256"},
    ])
    meta.masked_columns.size.should eq(2)
    meta.schema.fields.map { |field| field.metadata.try(&.["orc.masked"]?) }.should eq([nil, "true", "true", nil])

    meta = Arrow::ORC::OrcReader.read_file_meta(io, keys: keyring({"pii" => PII}))
    meta.encrypted_columns.map(&.masked?).should eq([false, true])
    meta.masked_columns.map(&.name).should eq(["card.number"])
    meta.schema.fields.map { |field| field.metadata.try(&.["orc.masked"]?) }.should eq([nil, nil, "true", nil])
  end

  it "refuses to read or filter by masked columns if asked to" do
    refuse = Arrow::ORC::MaskedColumns::Refuse
    expect_raises(Arrow::ORC::MaskedColumnError, %("name" is encrypted with the key pii@0)) { read(masked: refuse) { } }
    expect_raises(Arrow::ORC::MaskedColumnError, %("card.number")) { read(masked: refuse, keys: keyring({"pii" => PII})) { } }
    expect_raises(Arrow::ORC::MaskedColumnError, %("name")) do
      read(masked: refuse, projection: [0], predicates: [Arrow::Predicate.eq("name", "x")]) { }
    end
    read(masked: refuse, projection: [0, 3], &.sum(&.row_count).should(eq(2400)))
    read(masked: refuse, projection: [1], keys: keyring({"pii" => PII}), &.flat_map { |batch| strings(batch[0]) }.should(eq(NAMES)))
    read(masked: refuse, keys: keyring(BOTH), &.sum(&.row_count).should(eq(2400)))

    format = Arrow::ORC::Format.new(masked: refuse)
    expect_raises(Arrow::ORC::MaskedColumnError) { format.open_stream(io, Arrow::File::ReadOptions.new) }
    # Every way to read a stripe of the metadata goes by it.
    meta = Arrow::ORC::OrcReader.read_file_meta(io, masked: refuse)
    expect_raises(Arrow::ORC::MaskedColumnError) { Arrow::ORC::StripeReader.new(io, meta, 0, meta.schema, Arrow::File::ReadOptions.new, split: false) }
  end

  it "prunes by the statistics of the real values" do
    keys = keyring(BOTH)
    metrics = Arrow::ORC::ReadMetrics.new
    read(keys: keys, predicates: [Arrow::Predicate.eq("name", "name3")], metrics: metrics) do |batches|
      batches.sum(&.row_count).should eq(1000)
      batches.sum { |batch| strings(batch[1]).count("name3") }.should eq(NAMES.count("name3"))
    end
    metrics.stripes_pruned.should eq(1)

    meta = Arrow::ORC::OrcReader.read_file_meta(io, keys: keys)
    meta.footer.statistics[2].string_statistics.not_nil!.maximum.should eq("name9")
    meta.footer.statistics[4].string_statistics.not_nil!.minimum.should eq("4000-0")
    meta.metadata.not_nil!.stripe_stats.map(&.col_stats[2].string_statistics.not_nil!.minimum).should eq(["name0", "name12"])
  end

  it "takes the keys for files in an object store" do
    store = ObjectStore::MemoryObjectStore.new
    store.put("keys.orc", ENCRYPTED)
    meta = Arrow::ORC::OrcReader.read_file_meta(store, "keys.orc", keys: keyring(BOTH), masked: Arrow::ORC::MaskedColumns::Refuse)
    meta.masked_columns.should be_empty
    meta.encrypted_columns.size.should eq(2)
  end

  it "reports keys that do not fit" do
    wrong = PII.map { |byte| byte ^ 1 }
    expect_raises(Arrow::ORC::EncryptionKeyError, "pii@0 does not decrypt this file") { read(keys: keyring({"pii" => wrong})) { } }
    expect_raises(Arrow::ORC::EncryptionKeyError, "needs a key of 32 bytes, not 16") { read(keys: keyring({"top" => PII})) { } }
    expect_raises(ArgumentError, "has 5 bytes") { keyring({"pii" => "short".to_slice}) }
  end

  it "looks up versions of keys and keeps them out of its text" do
    ring = Arrow::ORC::Keyring.new.add("top", PII + PII).add("top", TOP, version: 7_u32)
    read(keys: ring) { |batches| names_and_numbers(batches)[1].should eq(NUMBERS) }
    other = Arrow::ORC::Keyring.new.add("top", TOP, version: 6_u32)
    Arrow::ORC::OrcReader.read_file_meta(io, keys: other).masked_columns.size.should eq(2)
    ring.inspect.should eq(%(#<Arrow::ORC::Keyring ["top"]>))
    "#{ring}".should eq(ring.inspect)
  end

  it "asks a key provider once for each local key" do
    provider = CountingProvider.new(keyring({"pii" => PII}))
    read(keys: provider) { |batches| names_and_numbers(batches)[0].should eq(NAMES) }
    provider.asked.should eq(provider.asked.uniq)
    provider.asked.count { |name, _, _| name == "top" }.should eq(1)
  end

  it "has no encrypted columns in other files, and does not write the mark of masked ones" do
    read do |batches|
      pool = Arrow::MemoryPool.new
      bytes = Arrow::ORC::OrcWriter.write_batches(batches, batches[0].schema, Arrow::ORC::WriterOptions.new, pool)
      meta = Arrow::ORC::OrcReader.read_file_meta(io(bytes), keys: keyring(BOTH), masked: Arrow::ORC::MaskedColumns::Refuse)
      meta.encrypted_columns.should be_empty
      meta.schema.fields.none? { |field| field.metadata.try(&.has_key?("orc.masked")) }.should be_true
      meta.schema.should eq(Arrow::ORC::OrcReader.read_file_meta(io(bytes)).schema)
    end
  end

  it "raises Arrow errors for damaged files" do
    random = Random.new(11)
    400.times do
      bytes = ENCRYPTED.dup
      (1 + random.rand(3)).times do
        # Mostly the tail, which has the encryption metadata.
        at = random.rand(4) == 0 ? random.rand(bytes.size) : bytes.size - 1 - random.rand(1800)
        bytes[at] = random.next_bool ? random.rand(256).to_u8 : bytes[at] ^ (1_u8 << random.rand(8))
      end
      bytes = bytes[0, random.rand(bytes.size)] if random.rand(10) == 0
      begin
        read(bytes, keys: keyring(BOTH)) { }
      rescue Arrow::Error
      end
    end
  end
end
