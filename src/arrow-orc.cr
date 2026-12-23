require "arrow-array"
require "arrow-file"
require "arrow-predicate"
require "arrow-select"
require "arrow-stats"
require "object-store"
require "protobuf"
require "snappy"

require "./arrow/orc/proto"
require "./arrow/orc/compression"
require "./arrow/orc/rle"
require "./arrow/orc/writer"
require "./arrow/orc/reader"
require "./arrow/orc/format"

module Arrow
  module ORC
    VERSION = "0.1.0"
  end
end
