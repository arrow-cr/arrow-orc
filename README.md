# querious-orc

Pure-Crystal Apache ORC v0.12 binary columnar reader and writer for Querious.

## Features

- **Spec-compliant ORC v0.12 Protobuf format:** Self-contained protobuf wire codec for `PostScript` (with trailing `"ORC"` magic + postscript length byte), `Footer`, `FileMetadata` (`StripeStatistics`), `StripeInformation`, `StripeFooter`, `ColumnStatistics`, and per-row-group `RowIndex`.
- **Compression chunks:** `NONE`, `ZLIB` (3-byte ORC chunk header + raw RFC 1951 deflate), and pure-Crystal `SNAPPY` (3-byte ORC chunk header + Snappy block).
- **Column encodings:** `BooleanRle` (bit-packed + Byte RLE for `PRESENT` null bitmaps & `BOOLEAN` columns), `ByteRle`, `IntegerRleV1`, `IntegerRleV2` (`SHORT_REPEAT`, `DIRECT`, `PATCHED_BASE`, `DELTA`), IEEE-754 `Float32`/`Float64`, `Timestamp` (seconds + trailing-zero-encoded nanos), and automatic `DIRECT_V2` / `DICTIONARY_V2` strings.
- **Stripe & Row-Group Pruning + Column Projection:** Uses `ObjectStore::RangeReadIO` to seek directly to footers and projected streams, pruning entire stripes and individual row groups on `=`, `<`, `<=`, `>`, `>=`, `IS NULL`, and `IS NOT NULL` predicates.
- **Zero-leak `MemoryPool` & SQL integration:** `OrcTableProvider` integrates directly with `Querious::Session` (`Session#register_orc` and `Session#write_orc`).

## Installation

```yaml
dependencies:
  querious-orc:
    github: querious-cr/orc
    branch: main
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
