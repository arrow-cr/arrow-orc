# arrow-orc

Pure-Crystal Apache ORC v0.12 columnar file reader and writer for Crystal Arrow (`Arrow::ORC`), implementing the uniform `Arrow::File::Format` interface with Protobuf metadata, RLE v1/v2, dictionary string encoding, and stripe/row-group statistics pruning.

## Features

- **Uniform `Arrow::File::Format` integration:** `Arrow::ORC::Format` registers with `Arrow::File::Registry` (`.orc`), exposes file metadata via `Arrow::ORC::OrcFileMeta` (`Arrow::File::Metadata`), and streams stripes lazily via `Arrow::ORC::OrcBatchStream` with projection pushdown, predicate pruning, row limits, cancellation, and `Arrow::Stats::ReadMetrics`.
- **ORC v0.12 Protobuf metadata:** `PostScript`, `Footer`, `FileMetadata`, `StripeFooter`, `StripeInformation`, `ColumnStatistics`, `RowIndex`, and `OrcType` encoded/decoded via `Qard/protobuf.cr`.
- **Compression chunk streams:** `Arrow::ORC::CompressionChunkCodec` supports `NONE`, `ZLIB` (raw RFC 1951 deflate via Crystal stdlib `Compress::Deflate`), and `SNAPPY` (pure-Crystal `compress-cr/snappy`).
- **RLE v1/v2 & temporal codecs:** `ByteRle`, `BooleanRle` (MSB-first with LUT bit-reversal directly into Arrow validity bitmaps), `IntegerRleV1`, `IntegerRleV2` (`SHORT_REPEAT`, `DIRECT`, `PATCHED_BASE`, `DELTA`), and `TimestampCodec`.
- **Multi-stripe writer & pruning reader:** `Arrow::ORC::OrcWriter` (aliased as `Arrow::ORC::Writer`) with `WriterOptions`, automatic `DICTIONARY_V2`/`DIRECT_V2` string encoding, `ROW_INDEX` statistics, and `ObjectStore` output; `Arrow::ORC::OrcReader` (aliased as `Arrow::ORC::Reader`) with `StatisticsPruner`, `ColumnPredicate` (aliasing `Arrow::Predicate`), `ROW_INDEX` seeking, and direct-to-`AlignedBuffer` decoding.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-orc:
    github: arrow-cr/arrow-orc
    version: ~> 1.0.0
```

## Quick Example

```crystal
require "arrow-orc"

pool = Arrow::MemoryPool.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
  Arrow::Field.new("dept", Arrow::DataType.utf8_view, nullable: true),
  Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
])

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
  Arrow::Utf8ViewArray.from_values(["eng", "sales", "ops"], pool: pool),
  Arrow::Float64Array.from_nullable([91.5, nil, 84.0], pool: pool),
] of Arrow::ColumnArray)

opts = Arrow::ORC::WriterOptions.new(
  compression: Arrow::ORC::CompressionKind::Snappy,
  stripe_rows: 100_000,
  row_index_stride: 10_000,
)

bytes = begin
  Arrow::ORC::Writer.write_batches([batch], schema, opts, pool)
ensure
  batch.release
end

# Read with projection pushdown and predicate pruning
predicates = [Arrow::Predicate.eq("dept", "ops")]
batches = Arrow::ORC::Reader.read_all(
  IO::Memory.new(bytes, writable: false),
  pool: pool,
  projection: [0, 1],
  predicates: predicates,
)
begin
  batches.each do |rb|
    puts "Read #{rb.row_count} rows, columns: #{rb.schema.column_names}"
  end
ensure
  batches.each(&.release)
end

# Or use the uniform Arrow::File::Format interface
format = Arrow::ORC::Format.new(opts, pool: pool)
meta = format.read_metadata(IO::Memory.new(bytes, writable: false))
puts "Total rows: #{meta.row_count}, stripes: #{meta.stripe_count}"
```

## Testing

```bash
crystal spec
```

## License

MIT
