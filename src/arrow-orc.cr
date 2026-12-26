require "arrow-array"
require "arrow-file"
require "arrow-predicate"
require "arrow-select"
require "arrow-stats"
require "object-store"
require "protobuf"
require "snappy"
require "zstd"

require "./arrow/orc/proto"
require "./arrow/orc/compression"
require "./arrow/orc/encryption"
require "./arrow/orc/rle"
require "./arrow/orc/writer"
require "./arrow/orc/reader"
require "./arrow/orc/format"

# Apache Arrow for Crystal namespace.
module Arrow
  # Apache ORC v0.12 columnar file reader, writer, Protobuf
  # metadata codec, and `Arrow::File::Format` implementation for Crystal Arrow.
  #
  # ```
  # require "arrow-orc"
  #
  # pool = Arrow::MemoryPool.new
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
  #   Arrow::Field.new("dept", Arrow::DataType.utf8_view, nullable: true),
  # ])
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  #   Arrow::Utf8ViewArray.from_values(["eng", "ops"], pool: pool),
  # ] of Arrow::ColumnArray)
  #
  # bytes = begin
  #   Arrow::ORC::Writer.write_batches([batch], schema, pool: pool)
  # ensure
  #   batch.release
  # end
  #
  # batches = Arrow::ORC::Reader.read_all(IO::Memory.new(bytes, writable: false), pool: pool)
  # begin
  #   batches.sum(&.row_count) # => 2
  # ensure
  #   batches.each(&.release)
  # end
  # ```
  module ORC
    # Semantic version of the `arrow-orc` shard.
    VERSION = "1.0.2"
  end
end
