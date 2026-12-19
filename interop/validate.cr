require "file_utils"
require "json"
require "../src/querious-orc"

# Self-contained external interoperability validation for querious-orc:
#   - Crystal OrcWriter -> Rust orc-rust 0.9 (none, zlib, snappy, multistripe) cell-by-cell
#   - Rust orc-rust 0.9 -> Crystal OrcReader (none, zlib, snappy, multistripe) cell-by-cell
#
# Run from shards/querious-orc:
#   crystal run -Dexecution_context interop/validate.cr

INTEROP_RS_DIR      = File.expand_path("rs", __DIR__)
INTEROP_RS_MANIFEST = File.join(INTEROP_RS_DIR, "Cargo.toml")
INTEROP_RS_BIN      = File.join(INTEROP_RS_DIR, "target", "release", "orc_interop_rs")

def run_cmd(cmd : String, args : Array(String), chdir : String? = nil) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(cmd, args, output: out_io, error: err_io, chdir: chdir)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

def rust_validator_stale? : Bool
  return true unless File.exists?(INTEROP_RS_BIN)
  bin_mtime = File.info(INTEROP_RS_BIN).modification_time
  [INTEROP_RS_MANIFEST, File.join(INTEROP_RS_DIR, "src", "main.rs")].any? do |src|
    File.exists?(src) && File.info(src).modification_time > bin_mtime
  end
end

def ensure_rust_validator! : String
  if rust_validator_stale?
    puts "  · Building Rust validator (#{INTEROP_RS_MANIFEST})..."
    STDOUT.flush
    cargo = Process.find_executable("cargo") || raise "cargo not found in PATH"
    code, out_s, err_s = run_cmd(cargo, ["build", "--release", "--manifest-path", INTEROP_RS_MANIFEST])
    unless code == 0
      raise "cargo build failed (exit=#{code}):\n#{err_s}\n#{out_s}"
    end
  end
  INTEROP_RS_BIN
end

def json_semantic_eq(actual : JSON::Any, expected : JSON::Any) : Bool
  a = actual.raw
  b = expected.raw
  case {a, b}
  when {Nil, Nil}
    true
  when {Bool, Bool}
    a == b
  when {String, String}
    a == b
  when {Int64, Int64}
    a == b
  when {Float64, Float64}
    return true if a == b
    diff = (a - b).abs
    scale = Math.max(Math.max(a.abs, b.abs), 1.0)
    diff <= 1e-12 * scale
  when {Int64, Float64}
    af = a.to_f64
    diff = (af - b).abs
    scale = Math.max(Math.max(af.abs, b.abs), 1.0)
    diff <= 1e-12 * scale
  when {Float64, Int64}
    bf = b.to_f64
    diff = (a - bf).abs
    scale = Math.max(Math.max(a.abs, bf.abs), 1.0)
    diff <= 1e-12 * scale
  when {Array(JSON::Any), Array(JSON::Any)}
    return false unless a.size == b.size
    a.each_with_index do |av, idx|
      return false unless json_semantic_eq(av, b[idx])
    end
    true
  when {Hash(String, JSON::Any), Hash(String, JSON::Any)}
    return false unless a.size == b.size
    a.each do |k, av|
      bv = b[k]?
      return false unless bv
      return false unless json_semantic_eq(av, bv)
    end
    true
  else
    false
  end
end

def orc_cell_to_json(col : Querious::Columnar::ColumnArray, row : Int32) : JSON::Any
  return JSON::Any.new(nil) if col.null?(row)
  case col
  when Querious::Columnar::BooleanArray then JSON::Any.new(col.raw_value(row))
  when Querious::Columnar::Int8Array    then JSON::Any.new(col.raw_value(row).to_i64)
  when Querious::Columnar::Int16Array   then JSON::Any.new(col.raw_value(row).to_i64)
  when Querious::Columnar::Int32Array   then JSON::Any.new(col.raw_value(row).to_i64)
  when Querious::Columnar::Int64Array   then JSON::Any.new(col.raw_value(row))
  when Querious::Columnar::Float32Array then JSON::Any.new(col.raw_value(row).to_f64)
  when Querious::Columnar::Float64Array then JSON::Any.new(col.raw_value(row))
  when Querious::Columnar::Utf8ViewArray
    JSON::Any.new(String.new(col.raw_bytes(row)))
  when Querious::Columnar::BinaryViewArray
    JSON::Any.new(col.raw_bytes(row).hexstring)
  else
    JSON::Any.new(col.to_s)
  end
end

puts "========================================================================"
puts "[querious-orc] External Interop Validation (orc-rust 0.9 bidirectional)"
puts "========================================================================"
STDOUT.flush

t0 = Time.instant
work_dir = File.tempname("querious_orc_interop")
Dir.mkdir_p(work_dir)
errors = [] of String

begin
  rust_bin = ensure_rust_validator!

  orc_crystal_dir = File.join(work_dir, "orc_crystal")
  orc_rust_dir = File.join(work_dir, "orc_rust")
  Dir.mkdir_p(orc_crystal_dir)
  Dir.mkdir_p(orc_rust_dir)

  pool = Querious::Columnar::MemoryPool.new
  orc_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("category", Querious::Columnar::DataType.int32, nullable: true),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: true),
    Querious::Columnar::Field.new("label", Querious::Columnar::DataType.utf8_view, nullable: true),
  ])

  row_count = 350
  ids = Array(Int64).new(row_count) { |i| i == 0 ? 0_i64 : (i == 1 ? -12345_i64 : i.to_i64 * 3_i64) }
  cats = Array(Int32?).new(row_count) { |i| i % 7 == 0 ? nil : (i % 16) }
  amts = Array(Float64?).new(row_count) { |i| i % 5 == 0 ? nil : ((i % 1000).to_f64 * 0.5 + 1.25) }
  acts = Array(Bool?).new(row_count) { |i| i % 11 == 0 ? nil : i.even? }
  lbls = Array(String?).new(row_count) { |i| i % 9 == 0 ? nil : sprintf("region_%02d_item_%05d", i % 8, i) }

  expected_crystal_rows = Array(JSON::Any).new(row_count) do |i|
    JSON::Any.new({
      "id"       => JSON::Any.new(ids[i]),
      "category" => cats[i] ? JSON::Any.new(cats[i].not_nil!.to_i64) : JSON::Any.new(nil),
      "amount"   => amts[i] ? JSON::Any.new(amts[i].not_nil!) : JSON::Any.new(nil),
      "active"   => acts[i].nil? ? JSON::Any.new(nil) : JSON::Any.new(acts[i].not_nil!),
      "label"    => lbls[i] ? JSON::Any.new(lbls[i].not_nil!) : JSON::Any.new(nil),
    })
  end
  expected_json_str = expected_crystal_rows.to_json

  batch = Querious::Columnar::RecordBatch.new(orc_schema, [
    Querious::Columnar::Int64Array.from_values(ids, pool: pool),
    Querious::Columnar::Int32Array.from_nullable(cats, pool: pool),
    Querious::Columnar::Float64Array.from_nullable(amts, pool: pool),
    Querious::Columnar::BooleanArray.from_nullable(acts, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_nullable(lbls, pool: pool),
  ] of Querious::Columnar::ColumnArray)

  begin
    [
      {"crystal_none", Querious::Orc::WriterOptions.new(compression: Querious::Orc::CompressionKind::None, stripe_rows: 1000)},
      {"crystal_zlib", Querious::Orc::WriterOptions.new(compression: Querious::Orc::CompressionKind::Zlib, stripe_rows: 1000)},
      {"crystal_snappy", Querious::Orc::WriterOptions.new(compression: Querious::Orc::CompressionKind::Snappy, stripe_rows: 1000)},
      {"crystal_multistripe", Querious::Orc::WriterOptions.new(compression: Querious::Orc::CompressionKind::Zlib, stripe_rows: 100, row_index_stride: 50)},
    ].each do |stem, opts|
      bytes = Querious::Orc::OrcWriter.write_batches([batch], orc_schema, options: opts, pool: pool)
      File.write(File.join(orc_crystal_dir, "#{stem}.orc"), bytes)
      File.write(File.join(orc_crystal_dir, "#{stem}.expected.json"), expected_json_str)
    end
  ensure
    batch.release
  end
  puts "  · Crystal wrote 4 ORC files (none, zlib, snappy, multistripe 350 rows / 4 stripes)"

  # Direction 1: Crystal -> Rust orc-rust 0.9
  code, out_s, err_s = run_cmd(rust_bin, [orc_crystal_dir, orc_rust_dir])
  if code == 0
    rust_rep = JSON.parse(out_s)
    verified_n = rust_rep["crystal_verified"].as_i
    if verified_n == 4
      puts "  · Crystal -> Rust orc-rust 0.9 PASS (verified #{verified_n}/4 Crystal ORC files cell-by-cell)"
    else
      errors << "Crystal -> Rust orc-rust verified #{verified_n}/4 files"
    end
  else
    err_summary = err_s.strip.empty? ? "exit=#{code}" : err_s.strip
    errors << "Crystal -> Rust orc-rust failed: #{err_summary}"
  end

  # Direction 2: Rust orc-rust 0.9 -> Crystal OrcReader
  rust_exp_path = File.join(orc_rust_dir, "rust_expected.json")
  if File.exists?(rust_exp_path)
    rust_expected = JSON.parse(File.read(rust_exp_path)).as_a
    ["rust_none.orc", "rust_zlib.orc", "rust_snappy.orc", "rust_multistripe.orc"].each do |fname|
      fpath = File.join(orc_rust_dir, fname)
      File.open(fpath, "rb") do |f|
        batches = Querious::Orc::OrcReader.read_all(f, pool: pool)
        begin
          decoded = [] of JSON::Any
          batches.each do |b|
            b.row_count.times do |r|
              obj = Hash(String, JSON::Any).new
              b.schema.fields.each_with_index do |fld, ci|
                obj[fld.name] = orc_cell_to_json(b[ci], r)
              end
              decoded << JSON::Any.new(obj)
            end
          end

          if decoded.size != rust_expected.size
            errors << "Rust -> Crystal #{fname}: row count mismatch (expected #{rust_expected.size}, got #{decoded.size})"
          else
            mismatch : String? = nil
            decoded.each_with_index do |act, idx|
              unless json_semantic_eq(act, rust_expected[idx])
                mismatch = "Rust -> Crystal #{fname}: row #{idx} mismatch (expected=#{rust_expected[idx]}, actual=#{act})"
                break
              end
            end
            if m = mismatch
              errors << m
            else
              puts "  · Rust -> Crystal #{fname} PASS (#{decoded.size} rows verified cell-by-cell)"
            end
          end
        ensure
          batches.each(&.release)
        end
      end
    end
  else
    errors << "rust_expected.json was not generated by orc_interop_rs"
  end
ensure
  FileUtils.rm_rf(work_dir)
end

elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
if errors.empty?
  puts "=> PASS (#{elapsed_ms}ms)"
  exit(0)
else
  puts "=> FAIL (#{elapsed_ms}ms)"
  errors.each { |e| puts "   ERROR: #{e}" }
  exit(1)
end
