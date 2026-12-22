require "arrow-array"
require "arrow-select"
require "object-store"

require "./arrow/orc/proto"
require "./arrow/orc/compression"
require "./arrow/orc/rle"
require "./arrow/orc/writer"
require "./arrow/orc/reader"

module Arrow
  module ORC
    VERSION = "0.1.0"
  end
end
