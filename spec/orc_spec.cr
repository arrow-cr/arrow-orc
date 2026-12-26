require "./spec_helper"

alias ORC = Arrow::ORC
alias C = Arrow

describe Arrow::ORC do
  describe "Protobuf metadata & compression chunks" do
    it "round-trips PostScript, Footer, StripeFooter, ColumnStatistics, and RowIndex" do
      ps = ORC::PostScript.new(
        footer_length: 128_u64,
        compression: ORC::CompressionKind::Snappy,
        compression_block_size: 65_536_u64,
        version: [0_u32, 12_u32],
        metadata_length: 64_u64,
        writer_version: 6_u32,
        magic: "ORC",
      )
      ps2 = ORC::PostScript.decode(ps.encode)
      ps2.footer_length.should eq(128_u64)
      ps2.compression.should eq(ORC::CompressionKind::Snappy)
      ps2.compression_block_size.should eq(65_536_u64)
      ps2.version.should eq([0_u32, 12_u32])
      ps2.metadata_length.should eq(64_u64)
      ps2.magic.should eq("ORC")

      ri = ORC::RowIndex.new([
        ORC::RowIndexEntry.new(
          [0_u64, 16_u64],
          ORC::ColumnStatistics.new(
            number_of_values: 100_u64,
            int_statistics: ORC::IntegerStatistics.new(-50_i64, 999_i64, 12345_i64),
            has_null: true,
          ),
        ),
      ])
      ri2 = ORC::RowIndex.decode(ri.encode)
      ri2.entries.size.should eq(1)
      ri2.entries[0].positions.should eq([0_u64, 16_u64])
      st = ri2.entries[0].statistics.not_nil!
      st.number_of_values.should eq(100_u64)
      st.has_null?.should be_true
      st.int_statistics.not_nil!.minimum.should eq(-50_i64)
      st.int_statistics.not_nil!.maximum.should eq(999_i64)

      # Verify proto2 zero/empty scalar fields survive encode/decode round-trips
      zero_cs = ORC::ColumnStatistics.new(
        number_of_values: 0_u64,
        int_statistics: ORC::IntegerStatistics.new(0_i64, 0_i64, 0_i64),
        double_statistics: ORC::DoubleStatistics.new(0.0, 0.0, 0.0),
        string_statistics: ORC::StringStatistics.new("", "", 0_i64),
        date_statistics: ORC::DateStatistics.new(0, 0),
        has_null: false,
      )
      zero_cs2 = ORC::ColumnStatistics.decode(zero_cs.encode)
      zero_cs2.int_statistics.not_nil!.minimum.should eq(0_i64)
      zero_cs2.int_statistics.not_nil!.maximum.should eq(0_i64)
      zero_cs2.double_statistics.not_nil!.minimum.should eq(0.0)
      zero_cs2.string_statistics.not_nil!.minimum.should eq("")
      zero_cs2.date_statistics.not_nil!.minimum.should eq(0)

      # Verify Reader/Writer aliases match OrcReader/OrcWriter
      ORC::Reader.should eq(ORC::OrcReader)
      ORC::Writer.should eq(ORC::OrcWriter)
    end

    it "round-trips NONE, ZLIB, and SNAPPY compression chunks across multi-block payloads" do
      payload = ("arrow-orc-compression-test-0123456789-" * 200).to_slice
      [ORC::CompressionKind::None, ORC::CompressionKind::Zlib, ORC::CompressionKind::Snappy].each do |kind|
        comp = ORC::CompressionChunkCodec.compress_stream(payload, kind, block_size: 1024)
        unless kind.none?
          comp.size.should be < payload.size
        end
        ORC::CompressionChunkCodec.decompress_stream(comp, kind).should eq(payload)
      end

      # Tiny incompressible payload triggers is_original=1 chunk header
      tiny = Bytes[1, 2]
      comp_tiny = ORC::CompressionChunkCodec.compress_stream(tiny, ORC::CompressionKind::Zlib)
      (comp_tiny[0] & 1_u8).should eq(1_u8)
      ORC::CompressionChunkCodec.decompress_stream(comp_tiny, ORC::CompressionKind::Zlib).should eq(tiny)
    end
  end

  describe "RLE encoders & decoders" do
    it "round-trips ByteRle, BooleanRle, and IntegerRleV1" do
      raw = Bytes[7, 7, 7, 7, 7, 1, 2, 3, 9, 9, 9, 42]
      ORC::ByteRle.decode(ORC::ByteRle.encode(raw), raw.size).should eq(raw)

      bools = Array(Bool).new(137) { |i| (i % 3 == 0) || (i > 60 && i < 100) }
      bio = IO::Memory.new
      ORC::BooleanRle.encode(bools, bools.size, bio)
      ORC::BooleanRle.decode(bio.to_slice, bools.size).should eq(bools)

      v1_vals = [10_i64, 15_i64, 20_i64, 25_i64, 30_i64, -100_i64, 500_i64, 7_i64, 7_i64, 7_i64, 7_i64]
      v1_io = IO::Memory.new
      ORC::IntegerRleV1.encode(v1_vals, signed: true, io: v1_io)
      ORC::IntegerRleV1.decode(v1_io.to_slice, v1_vals.size, signed: true).should eq(v1_vals)
    end

    it "round-trips all 4 IntegerRleV2 sub-encodings (SHORT_REPEAT, DIRECT, PATCHED_BASE, DELTA)" do
      # 1. SHORT_REPEAT (sub-encoding 0b00)
      sr_io = IO::Memory.new
      ORC::IntegerRleV2.encode_short_repeat(-12345_i64, 7, signed: true, io: sr_io)
      sr_bytes = sr_io.to_slice
      ((sr_bytes[0] >> 6) & 0x03_u8).should eq(0_u8)
      ORC::IntegerRleV2.decode(sr_bytes, 7, signed: true).should eq(Array(Int64).new(7, -12345_i64))

      # 2. DIRECT (sub-encoding 0b01)
      dir_vals = [-500_i64, 17_i64, -999_999_i64, 42_i64, 0_i64, 1_000_000_000_i64, -1_i64]
      dir_io = IO::Memory.new
      ORC::IntegerRleV2.encode_direct(dir_vals, 0, dir_vals.size, signed: true, io: dir_io)
      dir_bytes = dir_io.to_slice
      ((dir_bytes[0] >> 6) & 0x03_u8).should eq(1_u8)
      ORC::IntegerRleV2.decode(dir_bytes, dir_vals.size, signed: true).should eq(dir_vals)

      # 3. PATCHED_BASE (sub-encoding 0b10) with negative base & big outliers
      pb_vals = Array(Int64).new(64) { |i| -100_i64 + (i % 8).to_i64 }
      pb_vals[5] = 500_000_i64
      pb_vals[40] = 9_999_999_i64
      pb_io = IO::Memory.new
      ok = ORC::IntegerRleV2.try_encode_patched_base(pb_vals, 0, pb_vals.size, signed: true, io: pb_io)
      ok.should be_true
      pb_bytes = pb_io.to_slice
      ((pb_bytes[0] >> 6) & 0x03_u8).should eq(2_u8)
      ORC::IntegerRleV2.decode(pb_bytes, pb_vals.size, signed: true).should eq(pb_vals)

      # 4a. DELTA constant (sub-encoding 0b11, fb == 0)
      df_io = IO::Memory.new
      ORC::IntegerRleV2.encode_delta_fixed(1000_i64, -5_i64, 25, signed: true, io: df_io)
      df_bytes = df_io.to_slice
      ((df_bytes[0] >> 6) & 0x03_u8).should eq(3_u8)
      ((df_bytes[0] >> 1) & 0x1F_u8).should eq(0_u8)
      ORC::IntegerRleV2.decode(df_bytes, 25, signed: true).should eq(Array(Int64).new(25) { |i| 1000_i64 - 5_i64 * i })

      # 4b. DELTA varying monotonic increasing & decreasing
      inc_vals = [10_i64, 12_i64, 15_i64, 16_i64, 20_i64, 21_i64, 30_i64]
      inc_io = IO::Memory.new
      ORC::IntegerRleV2.encode_delta(inc_vals, 0, inc_vals.size, signed: true, io: inc_io)
      ((inc_io.to_slice[0] >> 6) & 0x03_u8).should eq(3_u8)
      ORC::IntegerRleV2.decode(inc_io.to_slice, inc_vals.size, signed: true).should eq(inc_vals)

      dec_vals = [100_i64, 98_i64, 95_i64, 94_i64, 80_i64, 79_i64, 50_i64]
      dec_io = IO::Memory.new
      ORC::IntegerRleV2.encode_delta(dec_vals, 0, dec_vals.size, signed: true, io: dec_io)
      ORC::IntegerRleV2.decode(dec_io.to_slice, dec_vals.size, signed: true).should eq(dec_vals)

      # Automatic mixed encoder round-trip
      mixed = Array(Int64).new(1200) do |i|
        if i < 6
          42_i64
        elsif i < 50
          100_i64 + i.to_i64 * 3_i64
        elsif i < 150
          (i % 20 == 0) ? 1_000_000_000_i64 : (i % 7).to_i64
        else
          (i.odd? ? -1_i64 : 1_i64) * (i.to_i64 * 7919_i64)
        end
      end
      enc_mixed = ORC::IntegerRleV2.encode_bytes(mixed, signed: true)
      ORC::IntegerRleV2.decode(enc_mixed, mixed.size, signed: true).should eq(mixed)
    end

    it "round-trips RLEv2 runs that fall by the most that fits" do
      falling = [5_i64, 0_i64, Int64::MIN, Int64::MIN, Int64::MIN]
      encoded = ORC::IntegerRleV2.encode_bytes(falling, signed: true)
      ORC::IntegerRleV2.decode(encoded, falling.size, signed: true).should eq(falling)
      rising = [-3_i64, 0_i64, Int64::MAX, Int64::MAX]
      encoded = ORC::IntegerRleV2.encode_bytes(rising, signed: true)
      ORC::IntegerRleV2.decode(encoded, rising.size, signed: true).should eq(rising)
    end

    it "decodes RLEv2 from any value inside any kind of run" do
      rle = ORC::IntegerRleV2
      io = IO::Memory.new
      values = Array(Int64).new
      rle.encode_short_repeat(-7_i64, 5, signed: true, io: io)
      values.concat(Array.new(5, -7_i64))
      direct = Array(Int64).new(100) { |i| (i &* 7919 % 301).to_i64 - 150 }
      rle.encode_direct(direct, 0, direct.size, signed: true, io: io)
      values.concat(direct)
      patched = Array(Int64).new(200) { |i| i == 90 ? 1_000_000_i64 : (i % 50).to_i64 }
      rle.try_encode_patched_base(patched, 0, patched.size, signed: true, io: io).should be_true
      values.concat(patched)
      rle.encode_delta_fixed(1000_i64, -5_i64, 25, signed: true, io: io)
      values.concat(Array.new(25) { |i| 1000_i64 - 5 * i })
      delta = Array(Int64).new(150) { |i| (i * i).to_i64 }
      rle.encode_delta(delta, 0, delta.size, signed: true, io: io)
      values.concat(delta)
      bytes = io.to_slice

      {0, 1, 4, 5, 6, 104, 105, 195, 304, 305, 329, 330, 331, 332, 479}.each do |skip|
        {1, 2, 30, values.size - skip}.each do |count|
          next if skip + count > values.size
          # One guard value on each side shows that nothing is written outside the target.
          wide = Array(Int64).new(count + 2, 99_i64)
          rle.decode_into(bytes, 0, skip, count, true, wide.to_unsafe + 1)
          wide.should eq([99_i64] + values[skip, count] + [99_i64])
          narrow = Array(Int32).new(count + 2, 99)
          rle.decode_into(bytes, 0, skip, count, true, narrow.to_unsafe + 1)
          narrow.should eq([99] + values[skip, count].map(&.to_i32) + [99])
        end
      end

      target = Array(Int64).new(values.size, 0_i64)
      {0, 1, 2, bytes.size - 1}.each do |size|
        expect_raises(ORC::FormatError) { rle.decode_into(bytes[0, size], 0, 3, values.size - 3, true, target.to_unsafe) }
      end
      expect_raises(ORC::FormatError) { rle.decode_into(bytes, 0, 481, 1, true, target.to_unsafe) }
    end
  end

  describe "Full column types, DICTIONARY_V2 strings, compression, and zero leaks" do
    [ORC::CompressionKind::None, ORC::CompressionKind::Zlib, ORC::CompressionKind::Snappy].each do |comp|
      it "round-trips all column types with nulls using #{comp} compression and zero MemoryPool leaks" do
        pool = C::MemoryPool.new
        begin
          schema = C::Schema.new([
            C::Field.new("i32", C::DataType.int32, nullable: true),
            C::Field.new("i64", C::DataType.int64, nullable: true),
            C::Field.new("f32", C::DataType.float32, nullable: true),
            C::Field.new("f64", C::DataType.float64, nullable: true),
            C::Field.new("flag", C::DataType.boolean, nullable: true),
            C::Field.new("dict_str", C::DataType.utf8_view, nullable: true),
            C::Field.new("uniq_str", C::DataType.utf8_view, nullable: true),
            C::Field.new("bin", C::DataType.binary_view, nullable: true),
            C::Field.new("ts", C::DataType.timestamp(C::TimeUnit::Nanosecond, "UTC"), nullable: true),
            C::Field.new("dt", C::DataType.date32, nullable: true),
          ])

          n = 250
          dict_pool = ["alpha", "beta", "gamma", "delta"]
          batch = C::RecordBatch.new(schema, [
            C::Int32Array.from_nullable((0...n).map { |i| i % 7 == 0 ? nil : (i - 100) }, pool: pool).as(C::ColumnArray),
            C::Int64Array.from_nullable((0...n).map { |i| i % 11 == 0 ? nil : (i.to_i64 * 100_000_i64 - 500_000_i64) }, pool: pool).as(C::ColumnArray),
            C::Float32Array.from_nullable((0...n).map { |i| i % 9 == 0 ? nil : i.to_f32 * 0.5_f32 }, pool: pool).as(C::ColumnArray),
            C::Float64Array.from_nullable((0...n).map { |i| i % 13 == 0 ? nil : i.to_f64 * -1.25 }, pool: pool).as(C::ColumnArray),
            C::BooleanArray.from_nullable((0...n).map { |i| i % 5 == 0 ? nil : (i % 2 == 0) }, pool: pool).as(C::ColumnArray),
            C::Utf8ViewArray.from_nullable((0...n).map { |i| i % 6 == 0 ? nil : dict_pool[i % dict_pool.size] }, pool: pool).as(C::ColumnArray),
            C::Utf8ViewArray.from_nullable((0...n).map { |i| i % 8 == 0 ? nil : "unique-row-string-#{i}" }, pool: pool).as(C::ColumnArray),
            C::BinaryViewArray.from_nullable((0...n).map { |i| i % 10 == 0 ? nil : Bytes[(i & 0xFF).to_u8, ((i + 7) & 0xFF).to_u8, 0xFE_u8] }, pool: pool).as(C::ColumnArray),
            C::Int64Array.from_nullable((0...n).map { |i| i % 12 == 0 ? nil : (1_700_000_000_000_000_000_i64 + i.to_i64 * 123_456_789_i64) }, pool: pool, data_type: schema[8].data_type).as(C::ColumnArray),
            C::Int32Array.from_nullable((0...n).map { |i| i % 14 == 0 ? nil : (19_500 + i) }, pool: pool, data_type: C::DataType.date32).as(C::ColumnArray),
          ])

          opts = ORC::WriterOptions.new(compression: comp, stripe_rows: 100, row_index_stride: 40)
          orc_bytes = begin
            ORC::OrcWriter.write_batches([batch], schema, opts, pool)
          ensure
            batch.release
          end

          # Verify trailing magic & multi-stripe layout
          orc_bytes[0, 3].should eq(ORC::ORC_MAGIC)
          io = IO::Memory.new(orc_bytes, writable: false)
          meta = ORC::OrcReader.read_file_meta(io, orc_bytes.size.to_i64)
          meta.stripe_count.should eq(3)
          meta.num_rows.should eq(n.to_i64)

          # Verify dict_str used DICTIONARY_V2 while uniq_str used DIRECT_V2
          s0 = meta.footer.stripes[0]
          io.seek(s0.offset.to_i64 + s0.index_length.to_i64 + s0.data_length.to_i64, IO::Seek::Set)
          sf_buf = Bytes.new(s0.footer_length.to_i32)
          io.read_fully(sf_buf)
          sf = ORC::StripeFooter.decode(ORC::CompressionChunkCodec.decompress_stream(sf_buf, comp))
          sf.columns[6].kind.should eq(ORC::ColumnEncodingKind::DictionaryV2)
          sf.columns[6].dictionary_size.should eq(4_u32)
          sf.columns[7].kind.should eq(ORC::ColumnEncodingKind::DirectV2)

          # Full read & verify exact values across all stripes
          batches = ORC::OrcReader.read_all(io, pool: pool, file_size: orc_bytes.size.to_i64)
          begin
            batches.sum(&.row_count).should eq(n)
            row_idx = 0
            batches.each do |rb|
              rb.row_count.times do |r|
                rb[0].as(C::Int32Array)[r].should eq(row_idx % 7 == 0 ? nil : (row_idx - 100))
                rb[1].as(C::Int64Array)[r].should eq(row_idx % 11 == 0 ? nil : (row_idx.to_i64 * 100_000_i64 - 500_000_i64))
                rb[2].as(C::Float32Array)[r].should eq(row_idx % 9 == 0 ? nil : row_idx.to_f32 * 0.5_f32)
                rb[3].as(C::Float64Array)[r].should eq(row_idx % 13 == 0 ? nil : row_idx.to_f64 * -1.25)
                rb[4].as(C::BooleanArray)[r].should eq(row_idx % 5 == 0 ? nil : (row_idx % 2 == 0))
                rb[5].as(C::Utf8ViewArray)[r].should eq(row_idx % 6 == 0 ? nil : dict_pool[row_idx % dict_pool.size])
                rb[6].as(C::Utf8ViewArray)[r].should eq(row_idx % 8 == 0 ? nil : "unique-row-string-#{row_idx}")
                rb[7].as(C::BinaryViewArray)[r].should eq(row_idx % 10 == 0 ? nil : Bytes[(row_idx & 0xFF).to_u8, ((row_idx + 7) & 0xFF).to_u8, 0xFE_u8])
                rb[8].as(C::Int64Array)[r].should eq(row_idx % 12 == 0 ? nil : (1_700_000_000_000_000_000_i64 + row_idx.to_i64 * 123_456_789_i64))
                rb[9].as(C::Int32Array)[r].should eq(row_idx % 14 == 0 ? nil : (19_500 + row_idx))
                row_idx += 1
              end
            end
          ensure
            batches.each(&.release)
          end

          pool.used_bytes.should eq(0_i64)
          pool.live_allocations.should eq(0_i64)
        ensure
          pool.trim_cache
        end
      end
    end

    it "encodes continuous PRESENT and Boolean DATA streams across non-8-aligned row-group boundaries (stripe_rows: 100, row_index_stride: 50)" do
      [ORC::CompressionKind::None, ORC::CompressionKind::Zlib, ORC::CompressionKind::Snappy].each do |comp|
        pool = C::MemoryPool.new
        begin
          schema = C::Schema.new([
            C::Field.new("id", C::DataType.int64, nullable: false),
            C::Field.new("category", C::DataType.int32, nullable: true),
            C::Field.new("amount", C::DataType.float64, nullable: true),
            C::Field.new("active", C::DataType.boolean, nullable: true),
            C::Field.new("label", C::DataType.utf8_view, nullable: true),
          ])

          n = 350
          batch = C::RecordBatch.new(schema, [
            C::Int64Array.from_values((0...n).map(&.to_i64), pool: pool).as(C::ColumnArray),
            C::Int32Array.from_nullable((0...n).map { |i| i % 7 == 0 ? nil : (i % 16) }, pool: pool).as(C::ColumnArray),
            C::Float64Array.from_nullable((0...n).map { |i| i % 5 == 0 ? nil : ((i % 1000).to_f64 * 0.5 + 1.25) }, pool: pool).as(C::ColumnArray),
            C::BooleanArray.from_nullable((0...n).map { |i| i % 11 == 0 ? nil : i.even? }, pool: pool).as(C::ColumnArray),
            C::Utf8ViewArray.from_nullable((0...n).map { |i| i % 9 == 0 ? nil : sprintf("region_%02d_item_%05d", i % 8, i) }, pool: pool).as(C::ColumnArray),
          ])

          opts = ORC::WriterOptions.new(compression: comp, stripe_rows: 100, row_index_stride: 50)
          orc_bytes = begin
            ORC::OrcWriter.write_batches([batch], schema, opts, pool)
          ensure
            batch.release
          end

          io = IO::Memory.new(orc_bytes, writable: false)

          # 1. Verify full sequential decode across every stripe and RG boundary (especially rows 49, 50, 51!)
          full_batches = ORC::OrcReader.read_all(io, pool: pool, file_size: orc_bytes.size.to_i64)
          begin
            full_batches.sum(&.row_count).should eq(n)
            row_idx = 0
            full_batches.each do |rb|
              rb.row_count.times do |r|
                rb[0].as(C::Int64Array)[r].should eq(row_idx.to_i64)
                rb[1].as(C::Int32Array)[r].should eq(row_idx % 7 == 0 ? nil : (row_idx % 16))
                rb[2].as(C::Float64Array)[r].should eq(row_idx % 5 == 0 ? nil : ((row_idx % 1000).to_f64 * 0.5 + 1.25))
                rb[3].as(C::BooleanArray)[r].should eq(row_idx % 11 == 0 ? nil : row_idx.even?)
                rb[4].as(C::Utf8ViewArray)[r].should eq(row_idx % 9 == 0 ? nil : sprintf("region_%02d_item_%05d", row_idx % 8, row_idx))
                row_idx += 1
              end
            end
          ensure
            full_batches.each(&.release)
          end

          # 2. Verify row-group pruning seeking directly into RG 1 (row 50, bit_offset = 2!)
          # id >= 55 && id < 100 -> keeps ONLY stripe 0, prunes RG 0 (0..49), reads ONLY RG 1 (50..99)!
          m = ORC::ReadMetrics.new
          predicates = [
            ORC::ColumnPredicate.gte("id", 55_i64),
            ORC::ColumnPredicate.lt("id", 100_i64),
          ]
          pruned_batches = ORC::OrcReader.read_all(io, pool: pool, predicates: predicates, metrics: m, file_size: orc_bytes.size.to_i64)
          begin
            m.stripes_read.should eq(1)
            m.stripes_pruned.should eq(3)
            m.row_groups_pruned.should eq(1)
            m.row_groups_read.should eq(1)
            pruned_batches.size.should eq(1)
            rb = pruned_batches[0]
            rb.row_count.should eq(50)
            50.times do |r|
              row_idx = 50 + r
              rb[0].as(C::Int64Array)[r].should eq(row_idx.to_i64)
              rb[1].as(C::Int32Array)[r].should eq(row_idx % 7 == 0 ? nil : (row_idx % 16))
              rb[2].as(C::Float64Array)[r].should eq(row_idx % 5 == 0 ? nil : ((row_idx % 1000).to_f64 * 0.5 + 1.25))
              rb[3].as(C::BooleanArray)[r].should eq(row_idx % 11 == 0 ? nil : row_idx.even?)
              rb[4].as(C::Utf8ViewArray)[r].should eq(row_idx % 9 == 0 ? nil : sprintf("region_%02d_item_%05d", row_idx % 8, row_idx))
            end
          ensure
            pruned_batches.each(&.release)
          end

          pool.used_bytes.should eq(0_i64)
          pool.live_allocations.should eq(0_i64)
        ensure
          pool.trim_cache
        end
      end
    end
  end

  describe "Stripe & Row-Group pruning, projection pushdown, and ObjectStore I/O" do
    it "prunes stripes and row groups on comparison, IS NULL, and IS NOT NULL predicates" do
      pool = C::MemoryPool.new
      begin
        schema = C::Schema.new([
          C::Field.new("id", C::DataType.int64, nullable: true),
          C::Field.new("opt", C::DataType.int32, nullable: true),
          C::Field.new("label", C::DataType.utf8_view, nullable: true),
        ])

        # 5 stripes x 100 rows each = 500 rows; row_index_stride = 25 -> 4 row groups per stripe
        # Stripe 0: id 0..99,   opt all non-null
        # Stripe 1: id 100..199, opt all null
        # Stripe 2: id 200..299, opt mixed
        # Stripe 3: id 300..399, opt all non-null
        # Stripe 4: id 400..499, opt all non-null
        n = 500
        batch = C::RecordBatch.new(schema, [
          C::Int64Array.from_values((0...n).map(&.to_i64), pool: pool).as(C::ColumnArray),
          C::Int32Array.from_nullable((0...n).map do |i|
            if i >= 100 && i < 200
              nil
            elsif i >= 200 && i < 300
              i.even? ? nil : i
            else
              i
            end
          end, pool: pool).as(C::ColumnArray),
          C::Utf8ViewArray.from_values((0...n).map { |i| "row-#{i.to_s.rjust(4, '0')}" }, pool: pool).as(C::ColumnArray),
        ])

        opts = ORC::WriterOptions.new(compression: ORC::CompressionKind::Snappy, stripe_rows: 100, row_index_stride: 25)
        orc_bytes = begin
          ORC::OrcWriter.write_batches([batch], schema, opts, pool)
        ensure
          batch.release
        end

        io = IO::Memory.new(orc_bytes, writable: false)

        # 1. Stripe + row-group pruning: id >= 460 -> prunes 4 stripes AND 2 of 4 row groups in stripe 4!
        m1 = ORC::ReadMetrics.new
        f1 = [ORC::ColumnPredicate.gte("id", 460_i64)]
        b1 = ORC::OrcReader.read_all(io, pool: pool, projection: [0, 2], predicates: f1, metrics: m1, file_size: orc_bytes.size.to_i64)
        begin
          m1.stripes_pruned.should eq(4)
          m1.stripes_read.should eq(1)
          m1.row_groups_pruned.should eq(2) # RG 0 (400..424) and RG 1 (425..449) pruned!
          m1.row_groups_read.should eq(2)   # RG 2 (450..474) and RG 3 (475..499) read!
          b1.sum(&.row_count).should eq(50)
          b1[0].schema.column_names.should eq(["id", "label"])
          b1[0][0].as(C::Int64Array)[0].should eq(450_i64)
        ensure
          b1.each(&.release)
        end

        # 2. IS NULL pruning: stripes 0, 3, 4 have has_null=false -> 3 stripes pruned!
        m2 = ORC::ReadMetrics.new
        f2 = [ORC::ColumnPredicate.is_null("opt")]
        b2 = ORC::OrcReader.read_all(io, pool: pool, predicates: f2, metrics: m2, file_size: orc_bytes.size.to_i64)
        begin
          m2.stripes_pruned.should eq(3)
          m2.stripes_read.should eq(2)
        ensure
          b2.each(&.release)
        end

        # 3. IS NOT NULL pruning: stripe 1 has number_of_values=0 -> 1 stripe pruned!
        m3 = ORC::ReadMetrics.new
        f3 = [ORC::ColumnPredicate.is_not_null("opt")]
        b3 = ORC::OrcReader.read_all(io, pool: pool, predicates: f3, metrics: m3, file_size: orc_bytes.size.to_i64)
        begin
          m3.stripes_pruned.should eq(1)
          m3.stripes_read.should eq(4)
        ensure
          b3.each(&.release)
        end

        pool.used_bytes.should eq(0_i64)
        pool.live_allocations.should eq(0_i64)
      ensure
        pool.trim_cache
      end
    end

    it "writes and reads ORC files via ObjectStore with RangeReadIO, stripe pruning, and zero leaks" do
      pool = C::MemoryPool.new
      begin
        store = ObjectStore::MemoryObjectStore.new
        schema = C::Schema.new([
          C::Field.new("id", C::DataType.int64, nullable: true),
          C::Field.new("dept", C::DataType.utf8_view, nullable: true),
          C::Field.new("salary", C::DataType.float64, nullable: true),
        ])

        n = 400
        depts = ["eng", "sales", "ops", "design"]
        batch = C::RecordBatch.new(schema, [
          C::Int64Array.from_values((0...n).map(&.to_i64), pool: pool).as(C::ColumnArray),
          C::Utf8ViewArray.from_values((0...n).map { |i| depts[i % depts.size] }, pool: pool).as(C::ColumnArray),
          C::Float64Array.from_values((0...n).map { |i| 50_000.0 + (i * 100).to_f64 }, pool: pool).as(C::ColumnArray),
        ])

        begin
          opts = ORC::WriterOptions.new(compression: ORC::CompressionKind::Zlib, stripe_rows: 100, row_index_stride: 25)
          written = ORC::OrcWriter.write_to_store(store, "employees.orc", [batch], schema, opts, pool)
          written.should eq(400_i64)
        ensure
          batch.release
        end

        meta = ORC::OrcReader.read_file_meta(store, "employees.orc")
        meta.stripe_count.should eq(4)
        meta.num_rows.should eq(400_i64)

        m = ORC::ReadMetrics.new
        io = ObjectStore::RangeReadIO.new(store, "employees.orc", size: meta.file_size)
        begin
          res = ORC::OrcReader.read_all(
            io,
            pool: pool,
            projection: [0, 1, 2],
            predicates: [ORC::ColumnPredicate.gte("id", 300_i64)],
            metrics: m,
            file_size: meta.file_size,
          )
          begin
            m.stripes_pruned.should eq(3)
            m.stripes_read.should eq(1)
            res.sum(&.row_count).should eq(100)
            res[0][0].as(C::Int64Array)[0].should eq(300_i64)
            res[0][0].as(C::Int64Array)[99].should eq(399_i64)
          ensure
            res.each(&.release)
          end
        ensure
          io.close
        end

        pool.used_bytes.should eq(0_i64)
        pool.live_allocations.should eq(0_i64)
      ensure
        pool.trim_cache
      end
    end
  end
end
