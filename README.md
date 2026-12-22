# arrow-orc

Pure-Crystal Apache ORC v0.12 reader and writer for Apache Arrow (`Arrow::ORC`):

- `Arrow::ORC::PostScript`, `Footer`, `StripeFooter`, `ColumnStatistics`, `RowIndex`: Pure-Crystal ORC Protobuf wire codec
- `Arrow::ORC::CompressionChunkCodec` & `SnappyCodec`: NONE, ZLIB, and pure-Crystal SNAPPY chunk streams
- `Arrow::ORC::ByteRle`, `BooleanRle`, `IntegerRleV1`, `IntegerRleV2`, `TimestampCodec`: Full RLE v1 and v2 (SHORT_REPEAT, DIRECT, PATCHED_BASE, DELTA) codecs
- `Arrow::ORC::OrcWriter` & `WriterOptions`: Multi-stripe writer with automatic `DICTIONARY_V2` / `DIRECT_V2` string encoding, `ROW_INDEX` statistics, and `ObjectStore` output
- `Arrow::ORC::OrcReader`, `ColumnPredicate`, `StatisticsPruner`: Projection pushdown, stripe & row-group statistics pruning, `ROW_INDEX` seeking, and off-GC `Arrow::RecordBatch` decoding
