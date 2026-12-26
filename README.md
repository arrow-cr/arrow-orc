# arrow-orc

Apache ORC v0.12 columnar file reader and writer for Crystal Arrow (`Arrow::ORC`), implementing the uniform `Arrow::File::Format` interface with Protobuf metadata, RLE v1/v2, dictionary string encoding, nested types, bloom filters, and stripe/row-group pruning.

## Features

- **Uniform `Arrow::File::Format` integration:** `Arrow::ORC::Format` registers with `Arrow::File::Registry` (`.orc`), exposes file metadata via `Arrow::ORC::OrcFileMeta` (`Arrow::File::Metadata`), and streams stripes lazily via `Arrow::ORC::OrcBatchStream` with projection pushdown, predicate pruning, row limits, cancellation, and `Arrow::Stats::ReadMetrics`.
- **ORC v0.12 Protobuf metadata:** `PostScript`, `Footer`, `FileMetadata`, `StripeFooter`, `StripeInformation`, `ColumnStatistics`, `RowIndex`, and `OrcType` encoded/decoded via `Qard/protobuf.cr`.
- **Compression:** `NONE`, `ZLIB`, `SNAPPY`, `LZO`, `LZ4` and `ZSTD` for reading and writing. `SNAPPY`, `LZ4` and `LZO` are implemented in Crystal; `ZLIB` uses the libz of Crystal's standard library and `ZSTD` needs libzstd. The writer defaults to `ZLIB` for compactness (~500 ns/row); pass `CompressionKind::Snappy`, `CompressionKind::Lz4`, `CompressionKind::Zstd`, or `CompressionKind::None` (2–28 ns/row) in `WriterOptions` for higher write throughput.
- **RLE v1/v2 & temporal codecs:** `ByteRle`, `BooleanRle` (MSB-first with LUT bit-reversal directly into Arrow validity bitmaps), `IntegerRleV1`, `IntegerRleV2` (`SHORT_REPEAT`, `DIRECT`, `PATCHED_BASE`, `DELTA`), and `TimestampCodec`.
- **Bounded memory:** `OrcBatchStream` and `OrcReader.read_all` split large stripes into batches of at most 262,144 rows (row groups permitting), so the memory for decoded data does not grow with the stripe size. `OrcReader.read_stripe` returns a whole stripe.
- **Pruning:** `Arrow::ORC::StatisticsPruner` skips stripes and row groups by their statistics, and bloom filters skip row groups for `eq` and `in` predicates. Set `WriterOptions#bloom_filter_columns` to write them. Filters of ORC versions known to write wrong ones are ignored.
- **Multi-stripe writer & pruning reader:** `Arrow::ORC::OrcWriter` (aliased as `Arrow::ORC::Writer`) with `WriterOptions`, automatic `DICTIONARY_V2`/`DIRECT_V2` string encoding, `ROW_INDEX` statistics, and `ObjectStore` output; `Arrow::ORC::OrcReader` (aliased as `Arrow::ORC::Reader`) with `StatisticsPruner`, `ColumnPredicate` (aliasing `Arrow::Predicate`), `ROW_INDEX` seeking, and direct-to-`AlignedBuffer` decoding.

## Types

| ORC | Arrow |
|-----|-------|
| `boolean`, `tinyint`, `smallint`, `int`, `bigint` | `Boolean`, `Int8`, `Int16`, `Int32`, `Int64` |
| `float`, `double`, `date` | `Float32`, `Float64`, `Date32` |
| `string`, `binary` | `Utf8View`, `BinaryView` |
| `char(n)`, `varchar(n)` | `Utf8View`, with the ORC type in the field metadata `orc.type` |
| `decimal(p,s)` | `Decimal128(p,s)` |
| `timestamp` | `Timestamp` without a timezone |
| `timestamp with local time zone` | `Timestamp` in `UTC` |
| `array`, `map`, `struct` | `List`, `Map`, `Struct` |
| `uniontype` | dense `Union` with the members `_union_0`, `_union_1`, … |
| rows that are not a struct (read only) | a single column named `value` |

- To write `char(n)` or `varchar(n)`, set the field metadata `orc.type` to the ORC type of the column, for example `varchar(10)` or `array<char(3)>`. Reading sets it, so such columns keep their type when they are copied. `char` values are padded with spaces, also when reading; values that are too long raise `ArgumentError`.
- Decimals of Hive 0.11 without a declared precision are read as `Decimal128(38,18)`.
- These Arrow types are written as the closest type that ORC has, and read as that type: `Float16` as `float`, `Date64` as `date`, `FixedSizeBinary` as `binary`, `Decimal32`, `Decimal64`, and `Decimal256` of up to 38 digits as `decimal`, `FixedSizeList` and `ListView` as `array`, and `Dictionary` and `RunEndEncoded` as their values.
- Other Arrow types without an ORC equivalent raise `Arrow::ORC::UnsupportedError`: unsigned integers, `Time32`, `Time64`, `Duration`, `Interval`, `Null`, and decimals with a negative scale or more than 38 digits. Cast such columns first.
- ORC stores neither the names nor the type ids of union members, so they are numbered when reading. An empty slot of a union column, which Arrow unions cannot express, is read as a null of the first member.
- Encrypted columns are read with the keys you give (see [Encrypted columns](#encrypted-columns)), and never written.
- Other field and schema metadata is stored as ORC type attributes and user metadata.

### Timestamps

Timestamps are read in the unit they were written with by this library, and otherwise in nanoseconds, which Arrow has from 1677 to 2262 only. A column whose statistics tell that it has values outside of these years, such as 9999-12-31, is read in microseconds.

`timestamp` values of other writers are returned as the wall clock of the writer's timezone. The rules of the timezones are built in (`Arrow::ORC::WriterTimezone`), old names such as `EST` or `US/Pacific` included, so reading needs no timezone data on the system. Values before 1970 follow the encoding used by the Java and C++ ORC libraries. arrow-orc 1.0.0 used a different one:

- Files written by 1.0.0 are recognised from their footer and read correctly.
- 1.0.0 cannot open newer files with timezone-aware columns, and returns timezone-naive timestamps more than a second before 1970 one second late if they have a fraction of a second. Read such files with a newer version.

Trino encodes `timestamp` values before 1970 with a fraction below one millisecond in another way than the ORC libraries. Those of its files are read as they were written, but Trino returns such values of files of all other writers, including this one, one second early.

### Encrypted columns

ORC stores an encrypted column twice: encrypted, and with masked values for readers without the key. The masked values are nulls, unless the writer of the file chose another mask, such as hashes.

```crystal
keys = Arrow::ORC::Keyring.new({"pii" => master_key}) # 16 or 32 bytes
batches = Arrow::ORC::Reader.read_all(io, keys: keys, masked: Arrow::ORC::MaskedColumns::Refuse)
```

- `Reader.read_all`, `Reader.read_file_meta` and `Format.new` take `keys` and `masked`. Everything that is read with the metadata goes by them, also statistics and predicates.
- **Without the key, masked values are returned by default**, as all ORC readers do. The Arrow fields that contain such columns then have the metadata `orc.masked` = `true`, and `OrcFileMeta#masked_columns` lists them. With `MaskedColumns::Refuse`, reading or filtering by them raises `MaskedColumnError` instead.
- `OrcFileMeta#encrypted_columns` lists all encrypted columns with their keys and masks.
- `Keyring` decrypts local keys like the Hadoop key provider and the `InMemoryKeystore` of ORC Java. Subclass `KeyProvider` to use a key management service.
- A wrong key raises `EncryptionKeyError`. ORC does not authenticate encrypted data, so changes to it are not detected.
- Encrypted files are not written. When columns are copied to another ORC file, their values are written as they were read.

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
  stripe_bytes: 256_i64 << 20, # wide rows end a stripe early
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
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
