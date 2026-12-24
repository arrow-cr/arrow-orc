require "protobuf"

module Arrow
  module ORC
    # Base exception for all Apache ORC errors raised by `Arrow::ORC`.
    class Error < Arrow::Error
    end

    # Raised when an ORC file, Protobuf message, or RLE/compressed stream is malformed.
    class FormatError < Error
    end

    # Raised when an ORC feature, column type, or compression codec is not supported.
    class UnsupportedError < Error
    end

    # 3-byte leading Apache ORC file header magic (`"ORC"`).
    ORC_MAGIC = Bytes['O'.ord.to_u8, 'R'.ord.to_u8, 'C'.ord.to_u8]

    # ORC compression codecs (`orc_proto.proto` `enum CompressionKind`).
    #
    # `None`, `Zlib`, and `Snappy` are implemented by `CompressionChunkCodec`.
    enum CompressionKind : UInt32
      None   = 0
      Zlib   = 1
      Snappy = 2
      Lzo    = 3
      Lz4    = 4
      Zstd   = 5
    end

    # ORC column type kinds (`orc_proto.proto` `enum Type.Kind`).
    enum TypeKind : UInt32
      Boolean   =  0
      Byte      =  1
      Short     =  2
      Int       =  3
      Long      =  4
      Float     =  5
      Double    =  6
      String    =  7
      Binary    =  8
      Timestamp =  9
      List      = 10
      Map       = 11
      Struct    = 12
      Union     = 13
      Decimal   = 14
      Date      = 15
      Varchar   = 16
      Char      = 17
    end

    # ORC stripe stream kinds (`orc_proto.proto` `enum Stream.Kind`).
    enum StreamKind : UInt32
      Present         = 0
      Data            = 1
      Length          = 2
      DictionaryData  = 3
      DictionaryCount = 4
      Secondary       = 5
      RowIndex        = 6
    end

    # ORC column encoding kinds (`orc_proto.proto` `enum ColumnEncoding.Kind`).
    enum ColumnEncodingKind : UInt32
      Direct       = 0
      Dictionary   = 1
      DirectV2     = 2
      DictionaryV2 = 3
    end

    # ORC v0.12 integer column statistics (`orc_proto.proto` `message IntegerStatistics`),
    # encoded/decoded via `Protobuf::SliceReader` and `Protobuf::FastWriter`.
    #
    # ```
    # stats = Arrow::ORC::IntegerStatistics.new(minimum: -50_i64, maximum: 999_i64, sum: 12_345_i64)
    # restored = Arrow::ORC::IntegerStatistics.decode(stats.encode)
    # restored.maximum # => 999_i64
    # ```
    struct IntegerStatistics
      # Minimum signed integer value observed, or `nil` if unset.
      property minimum : Int64?

      # Maximum signed integer value observed, or `nil` if unset.
      property maximum : Int64?

      # Sum of integer values, or `nil` if unset or overflowed.
      property sum : Int64?

      # Creates integer column statistics with optional `minimum`, `maximum`, and `sum`.
      def initialize(@minimum : Int64? = nil, @maximum : Int64? = nil, @sum : Int64? = nil)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if v = @minimum
          w.write_sint64_field(1, v, emit_default: true)
        end
        if v = @maximum
          w.write_sint64_field(2, v, emit_default: true)
        end
        if v = @sum
          w.write_sint64_field(3, v, emit_default: true)
        end
      end

      # Serializes this `IntegerStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : IntegerStatistics
        min_v : Int64? = nil
        max_v : Int64? = nil
        sum_v : Int64? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then min_v = r.read_sint64
          when 2 then max_v = r.read_sint64
          when 3 then sum_v = r.read_sint64
          else        r.skip_field(wt, fn)
          end
        end
        new(min_v, max_v, sum_v)
      end

      # Decodes an `IntegerStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : IntegerStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC floating-point column statistics (`orc_proto.proto` `message DoubleStatistics`).
    struct DoubleStatistics
      # Minimum floating-point value observed, or `nil` if unset.
      property minimum : Float64?

      # Maximum floating-point value observed, or `nil` if unset.
      property maximum : Float64?

      # Sum of floating-point values, or `nil` if unset.
      property sum : Float64?

      # Creates floating-point column statistics with optional `minimum`, `maximum`, and `sum`.
      def initialize(@minimum : Float64? = nil, @maximum : Float64? = nil, @sum : Float64? = nil)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if v = @minimum
          w.write_double_field(1, v, emit_default: true)
        end
        if v = @maximum
          w.write_double_field(2, v, emit_default: true)
        end
        if v = @sum
          w.write_double_field(3, v, emit_default: true)
        end
      end

      # Serializes this `DoubleStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : DoubleStatistics
        min_v : Float64? = nil
        max_v : Float64? = nil
        sum_v : Float64? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then min_v = r.read_double
          when 2 then max_v = r.read_double
          when 3 then sum_v = r.read_double
          else        r.skip_field(wt, fn)
          end
        end
        new(min_v, max_v, sum_v)
      end

      # Decodes a `DoubleStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : DoubleStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC string column statistics (`orc_proto.proto` `message StringStatistics`).
    struct StringStatistics
      # Lexicographically smallest UTF-8 string observed, or `nil` if unset.
      property minimum : String?

      # Lexicographically largest UTF-8 string observed, or `nil` if unset.
      property maximum : String?

      # Total byte length across all non-null string values, or `nil` if unset.
      property sum : Int64?

      # Creates string column statistics with optional `minimum`, `maximum`, and total byte `sum`.
      def initialize(@minimum : String? = nil, @maximum : String? = nil, @sum : Int64? = nil)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if v = @minimum
          w.write_string_field(1, v, emit_empty: true)
        end
        if v = @maximum
          w.write_string_field(2, v, emit_empty: true)
        end
        if v = @sum
          w.write_sint64_field(3, v, emit_default: true)
        end
      end

      # Serializes this `StringStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : StringStatistics
        min_v : String? = nil
        max_v : String? = nil
        sum_v : Int64? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then min_v = r.read_string
          when 2 then max_v = r.read_string
          when 3 then sum_v = r.read_sint64
          else        r.skip_field(wt, fn)
          end
        end
        new(min_v, max_v, sum_v)
      end

      # Decodes a `StringStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : StringStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC boolean column statistics (`orc_proto.proto` `message BucketStatistics`).
    struct BucketStatistics
      # Bucket counts; for boolean columns, `count[0]` stores the number of `true` values.
      property count : Array(UInt64)

      # Creates boolean bucket statistics with optional bucket `count`s.
      def initialize(@count : Array(UInt64) = [] of UInt64)
      end

      # Returns the number of `true` boolean values (`count[0]`, or `0_u64` when empty).
      def true_count : UInt64
        @count.first? || 0_u64
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_packed_uint64_field(1, @count)
      end

      # Serializes this `BucketStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : BucketStatistics
        counts = [] of UInt64
        r.each_field do |fn, wt|
          if fn == 1
            r.read_packed_uint64s(wt, into: counts)
          else
            r.skip_field(wt, fn)
          end
        end
        new(counts)
      end

      # Decodes a `BucketStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : BucketStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC date column statistics (`orc_proto.proto` `message DateStatistics`).
    struct DateStatistics
      # Minimum date as days since Unix epoch (`1970-01-01`), or `nil` if unset.
      property minimum : Int32?

      # Maximum date as days since Unix epoch (`1970-01-01`), or `nil` if unset.
      property maximum : Int32?

      # Creates date column statistics with optional epoch-day `minimum` and `maximum`.
      def initialize(@minimum : Int32? = nil, @maximum : Int32? = nil)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if v = @minimum
          w.write_sint32_field(1, v, emit_default: true)
        end
        if v = @maximum
          w.write_sint32_field(2, v, emit_default: true)
        end
      end

      # Serializes this `DateStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : DateStatistics
        min_v : Int32? = nil
        max_v : Int32? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then min_v = r.read_sint32
          when 2 then max_v = r.read_sint32
          else        r.skip_field(wt, fn)
          end
        end
        new(min_v, max_v)
      end

      # Decodes a `DateStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : DateStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC binary column statistics (`orc_proto.proto` `message BinaryStatistics`).
    struct BinaryStatistics
      # Total byte length across all non-null binary values, or `nil` if unset.
      property sum : Int64?

      # Creates binary column statistics with an optional total byte `sum`.
      def initialize(@sum : Int64? = nil)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if v = @sum
          w.write_sint64_field(1, v, emit_default: true)
        end
      end

      # Serializes this `BinaryStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : BinaryStatistics
        sum_v : Int64? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then sum_v = r.read_sint64
          else        r.skip_field(wt, fn)
          end
        end
        new(sum_v)
      end

      # Decodes a `BinaryStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : BinaryStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC timestamp column statistics (`orc_proto.proto` `message TimestampStatistics`).
    struct TimestampStatistics
      # Minimum UTC timestamp in milliseconds since Unix epoch, or `nil` if unset.
      property minimum_utc : Int64?

      # Maximum UTC timestamp in milliseconds since Unix epoch, or `nil` if unset.
      property maximum_utc : Int64?

      # Optional sub-millisecond nanosecond component of the minimum timestamp.
      property minimum_nanos : Int32?

      # Optional sub-millisecond nanosecond component of the maximum timestamp.
      property maximum_nanos : Int32?

      # Creates timestamp column statistics with optional UTC millisecond bounds and nanos.
      def initialize(
        @minimum_utc : Int64? = nil,
        @maximum_utc : Int64? = nil,
        @minimum_nanos : Int32? = nil,
        @maximum_nanos : Int32? = nil,
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if v = @minimum_utc
          w.write_sint64_field(3, v, emit_default: true)
        end
        if v = @maximum_utc
          w.write_sint64_field(4, v, emit_default: true)
        end
        if v = @minimum_nanos
          w.write_uint32_field(5, v.to_u32, emit_default: true)
        end
        if v = @maximum_nanos
          w.write_uint32_field(6, v.to_u32, emit_default: true)
        end
      end

      # Serializes this `TimestampStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : TimestampStatistics
        min_utc : Int64? = nil
        max_utc : Int64? = nil
        min_ns : Int32? = nil
        max_ns : Int32? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then min_utc ||= r.read_sint64
          when 2 then max_utc ||= r.read_sint64
          when 3 then min_utc = r.read_sint64
          when 4 then max_utc = r.read_sint64
          when 5 then min_ns = r.read_uint32.to_i32
          when 6 then max_ns = r.read_uint32.to_i32
          else        r.skip_field(wt, fn)
          end
        end
        new(min_utc, max_utc, min_ns, max_ns)
      end

      # Decodes a `TimestampStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : TimestampStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-column statistics container (`orc_proto.proto` `message ColumnStatistics`)
    # shared across file footers, stripe statistics, and row-index entries.
    #
    # ```
    # cs = Arrow::ORC::ColumnStatistics.new(
    #   number_of_values: 100_u64,
    #   int_statistics: Arrow::ORC::IntegerStatistics.new(-50_i64, 999_i64, 12_345_i64),
    #   has_null: true,
    # )
    # restored = Arrow::ORC::ColumnStatistics.decode(cs.encode)
    # restored.number_of_values # => 100_u64
    # ```
    class ColumnStatistics
      # Number of non-null values in the covered scope.
      property number_of_values : UInt64

      # Optional integer statistics (for `Byte`, `Short`, `Int`, `Long` columns).
      property int_statistics : IntegerStatistics?

      # Optional floating-point statistics (for `Float`, `Double` columns).
      property double_statistics : DoubleStatistics?

      # Optional string statistics (for `String`, `Varchar`, `Char` columns).
      property string_statistics : StringStatistics?

      # Optional boolean bucket statistics (for `Boolean` columns).
      property bucket_statistics : BucketStatistics?

      # Optional date statistics (for `Date` columns).
      property date_statistics : DateStatistics?

      # Optional binary statistics (for `Binary` columns).
      property binary_statistics : BinaryStatistics?

      # Optional timestamp statistics (for `Timestamp` columns).
      property timestamp_statistics : TimestampStatistics?

      # Whether at least one null value occurred in the covered scope.
      property? has_null : Bool

      # Creates a `ColumnStatistics` container with the given count, typed stats, and null flag.
      def initialize(
        @number_of_values : UInt64 = 0_u64,
        @int_statistics : IntegerStatistics? = nil,
        @double_statistics : DoubleStatistics? = nil,
        @string_statistics : StringStatistics? = nil,
        @bucket_statistics : BucketStatistics? = nil,
        @date_statistics : DateStatistics? = nil,
        @binary_statistics : BinaryStatistics? = nil,
        @timestamp_statistics : TimestampStatistics? = nil,
        @has_null : Bool = false,
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint64_field(1, @number_of_values, emit_default: true)
        if s = @int_statistics
          w.write_message(2) { |sw| s.encode_to(sw) }
        end
        if s = @double_statistics
          w.write_message(3) { |sw| s.encode_to(sw) }
        end
        if s = @string_statistics
          w.write_message(4) { |sw| s.encode_to(sw) }
        end
        if s = @bucket_statistics
          w.write_message(5) { |sw| s.encode_to(sw) }
        end
        if s = @date_statistics
          w.write_message(7) { |sw| s.encode_to(sw) }
        end
        if s = @binary_statistics
          w.write_message(8) { |sw| s.encode_to(sw) }
        end
        if s = @timestamp_statistics
          w.write_message(9) { |sw| s.encode_to(sw) }
        end
        w.write_bool_field(10, @has_null, emit_default: true)
      end

      # Serializes this `ColumnStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : ColumnStatistics
        cs = new
        r.each_field do |fn, wt|
          case fn
          when  1 then cs.number_of_values = r.read_uint64
          when  2 then cs.int_statistics = IntegerStatistics.decode(r.read_sub_reader)
          when  3 then cs.double_statistics = DoubleStatistics.decode(r.read_sub_reader)
          when  4 then cs.string_statistics = StringStatistics.decode(r.read_sub_reader)
          when  5 then cs.bucket_statistics = BucketStatistics.decode(r.read_sub_reader)
          when  7 then cs.date_statistics = DateStatistics.decode(r.read_sub_reader)
          when  8 then cs.binary_statistics = BinaryStatistics.decode(r.read_sub_reader)
          when  9 then cs.timestamp_statistics = TimestampStatistics.decode(r.read_sub_reader)
          when 10 then cs.has_null = r.read_bool
          else         r.skip_field(wt, fn)
          end
        end
        cs
      end

      # Decodes a `ColumnStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : ColumnStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end

      # Merges `other` into `self` in place, updating value counts, null flag,
      # and min/max/sum aggregates across all populated typed statistics.
      def merge!(other : ColumnStatistics) : Nil
        @number_of_values += other.number_of_values
        @has_null ||= other.has_null?
        if oi = other.int_statistics
          if ci = @int_statistics
            min_v = merge_min(ci.minimum, oi.minimum)
            max_v = merge_max(ci.maximum, oi.maximum)
            sum_v = (ci.sum && oi.sum) ? (ci.sum.not_nil! &+ oi.sum.not_nil!) : nil
            @int_statistics = IntegerStatistics.new(min_v, max_v, sum_v)
          else
            @int_statistics = oi
          end
        end
        if od = other.double_statistics
          if cd = @double_statistics
            @double_statistics = DoubleStatistics.new(
              merge_min(cd.minimum, od.minimum),
              merge_max(cd.maximum, od.maximum),
              (cd.sum && od.sum) ? (cd.sum.not_nil! + od.sum.not_nil!) : nil,
            )
          else
            @double_statistics = od
          end
        end
        if os = other.string_statistics
          if cs = @string_statistics
            @string_statistics = StringStatistics.new(
              merge_min(cs.minimum, os.minimum),
              merge_max(cs.maximum, os.maximum),
              (cs.sum && os.sum) ? (cs.sum.not_nil! &+ os.sum.not_nil!) : nil,
            )
          else
            @string_statistics = os
          end
        end
        if ob = other.bucket_statistics
          if cb = @bucket_statistics
            @bucket_statistics = BucketStatistics.new([cb.true_count + ob.true_count])
          else
            @bucket_statistics = ob
          end
        end
        if od = other.date_statistics
          if cd = @date_statistics
            @date_statistics = DateStatistics.new(
              merge_min(cd.minimum, od.minimum),
              merge_max(cd.maximum, od.maximum),
            )
          else
            @date_statistics = od
          end
        end
        if ob = other.binary_statistics
          if cb = @binary_statistics
            @binary_statistics = BinaryStatistics.new((cb.sum && ob.sum) ? (cb.sum.not_nil! &+ ob.sum.not_nil!) : nil)
          else
            @binary_statistics = ob
          end
        end
        if ot = other.timestamp_statistics
          if ct = @timestamp_statistics
            @timestamp_statistics = TimestampStatistics.new(
              merge_min(ct.minimum_utc, ot.minimum_utc),
              merge_max(ct.maximum_utc, ot.maximum_utc),
            )
          else
            @timestamp_statistics = ot
          end
        end
      end

      private def merge_min(a, b)
        return b if a.nil?
        return a if b.nil?
        a < b ? a : b
      end

      private def merge_max(a, b)
        return b if a.nil?
        return a if b.nil?
        a > b ? a : b
      end
    end

    # Single row-group entry inside a `RowIndex` (`orc_proto.proto` `message RowIndexEntry`),
    # storing stream seek positions and per-row-group `ColumnStatistics`.
    struct RowIndexEntry
      # Packed ORC v1 stream seek positions for this row group.
      property positions : Array(UInt64)

      # Optional column statistics summarizing the rows in this row group.
      property statistics : ColumnStatistics?

      # Creates a `RowIndexEntry` with stream seek `positions` and optional `statistics`.
      def initialize(@positions : Array(UInt64) = [] of UInt64, @statistics : ColumnStatistics? = nil)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_packed_uint64_field(1, @positions)
        if s = @statistics
          w.write_message(2) { |sw| s.encode_to(sw) }
        end
      end

      # Serializes this `RowIndexEntry` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : RowIndexEntry
        positions = [] of UInt64
        stats : ColumnStatistics? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then r.read_packed_uint64s(wt, into: positions)
          when 2 then stats = ColumnStatistics.decode(r.read_sub_reader)
          else        r.skip_field(wt, fn)
          end
        end
        new(positions, stats)
      end

      # Decodes a `RowIndexEntry` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : RowIndexEntry
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-column stripe row-group index (`orc_proto.proto` `message RowIndex`).
    #
    # ```
    # ri = Arrow::ORC::RowIndex.new([
    #   Arrow::ORC::RowIndexEntry.new([0_u64, 0_u64], Arrow::ORC::ColumnStatistics.new(number_of_values: 100_u64)),
    # ])
    # restored = Arrow::ORC::RowIndex.decode(ri.encode)
    # restored.entries.size # => 1
    # ```
    struct RowIndex
      # Ordered row-group index entries for a single column within a stripe.
      property entries : Array(RowIndexEntry)

      # Creates a `RowIndex` containing the given row-group `entries`.
      def initialize(@entries : Array(RowIndexEntry) = [] of RowIndexEntry)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        @entries.each do |e|
          w.write_message(1) { |sw| e.encode_to(sw) }
        end
      end

      # Serializes this `RowIndex` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : RowIndex
        entries = [] of RowIndexEntry
        r.each_field do |fn, wt|
          case fn
          when 1 then entries << RowIndexEntry.decode(r.read_sub_reader)
          else        r.skip_field(wt, fn)
          end
        end
        new(entries)
      end

      # Decodes a `RowIndex` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : RowIndex
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Metadata entry describing a single stream inside a stripe (`orc_proto.proto` `message Stream`).
    struct StreamInfo
      # Logical stream kind (`Present`, `Data`, `Length`, `DictionaryData`, `Secondary`, `RowIndex`, etc.).
      property kind : StreamKind

      # 1-based ORC column identifier owning this stream (`0` for the root struct).
      property column : UInt32

      # Byte length of the stream on disk (compressed when compression is enabled).
      property length : UInt64

      # Creates a `StreamInfo` descriptor for `column`, `kind`, and `length` in bytes.
      def initialize(@kind : StreamKind, @column : UInt32, @length : UInt64)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint32_field(1, @kind.value, emit_default: true)
        w.write_uint32_field(2, @column, emit_default: true)
        w.write_uint64_field(3, @length, emit_default: true)
      end

      # Serializes this `StreamInfo` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : StreamInfo
        kind = StreamKind::Present
        col = 0_u32
        len = 0_u64
        r.each_field do |fn, wt|
          case fn
          when 1 then kind = StreamKind.from_value(r.read_uint32)
          when 2 then col = r.read_uint32
          when 3 then len = r.read_uint64
          else        r.skip_field(wt, fn)
          end
        end
        new(kind, col, len)
      end

      # Decodes a `StreamInfo` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : StreamInfo
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-column encoding descriptor in a `StripeFooter` (`orc_proto.proto` `message ColumnEncoding`).
    struct ColumnEncoding
      # Column encoding strategy (`Direct`, `Dictionary`, `DirectV2`, or `DictionaryV2`).
      property kind : ColumnEncodingKind

      # Number of distinct entries in the column's dictionary when dictionary-encoded (`0` otherwise).
      property dictionary_size : UInt32

      # Creates a `ColumnEncoding` descriptor with `kind` and optional `dictionary_size`.
      def initialize(@kind : ColumnEncodingKind = ColumnEncodingKind::DirectV2, @dictionary_size : UInt32 = 0_u32)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint32_field(1, @kind.value, emit_default: true)
        w.write_uint32_field(2, @dictionary_size) if @dictionary_size > 0_u32
      end

      # Serializes this `ColumnEncoding` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : ColumnEncoding
        kind = ColumnEncodingKind::Direct
        dict_size = 0_u32
        r.each_field do |fn, wt|
          case fn
          when 1 then kind = ColumnEncodingKind.from_value(r.read_uint32)
          when 2 then dict_size = r.read_uint32
          else        r.skip_field(wt, fn)
          end
        end
        new(kind, dict_size)
      end

      # Decodes a `ColumnEncoding` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : ColumnEncoding
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-stripe metadata footer (`orc_proto.proto` `message StripeFooter`) listing
    # streams, column encodings, and writer timezone.
    #
    # ```
    # sf = Arrow::ORC::StripeFooter.new(
    #   streams: [Arrow::ORC::StreamInfo.new(Arrow::ORC::StreamKind::Data, 1_u32, 64_u64)],
    #   columns: [
    #     Arrow::ORC::ColumnEncoding.new(Arrow::ORC::ColumnEncodingKind::Direct),
    #     Arrow::ORC::ColumnEncoding.new(Arrow::ORC::ColumnEncodingKind::DirectV2),
    #   ],
    #   writer_timezone: "UTC",
    # )
    # Arrow::ORC::StripeFooter.decode(sf.encode).columns[1].kind # => Arrow::ORC::ColumnEncodingKind::DirectV2
    # ```
    struct StripeFooter
      # Ordered stream descriptors (index streams followed by data streams) in the stripe.
      property streams : Array(StreamInfo)

      # Per-column encoding descriptors indexed by ORC column ID (`0` = root struct).
      property columns : Array(ColumnEncoding)

      # Optional IANA timezone name used by the writer when encoding timestamps.
      property writer_timezone : String?

      # Creates a `StripeFooter` with `streams`, `columns`, and `writer_timezone`.
      def initialize(
        @streams : Array(StreamInfo) = [] of StreamInfo,
        @columns : Array(ColumnEncoding) = [] of ColumnEncoding,
        @writer_timezone : String? = "UTC",
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        @streams.each { |s| w.write_message(1) { |sw| s.encode_to(sw) } }
        @columns.each { |c| w.write_message(2) { |sw| c.encode_to(sw) } }
        if tz = @writer_timezone
          w.write_string_field(3, tz, emit_empty: true)
        end
      end

      # Serializes this `StripeFooter` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : StripeFooter
        streams = [] of StreamInfo
        columns = [] of ColumnEncoding
        tz : String? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then streams << StreamInfo.decode(r.read_sub_reader)
          when 2 then columns << ColumnEncoding.decode(r.read_sub_reader)
          when 3 then tz = r.read_string
          else        r.skip_field(wt, fn)
          end
        end
        new(streams, columns, tz)
      end

      # Decodes a `StripeFooter` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : StripeFooter
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # File-footer locator for a single stripe (`orc_proto.proto` `message StripeInformation`).
    struct StripeInformation
      # Byte offset from the start of the ORC file where this stripe begins.
      property offset : UInt64

      # Total byte length of the stripe's index (`ROW_INDEX`) streams.
      property index_length : UInt64

      # Total byte length of the stripe's data streams.
      property data_length : UInt64

      # Byte length of the stripe's `StripeFooter` (compressed when compression is enabled).
      property footer_length : UInt64

      # Number of rows stored in this stripe.
      property number_of_rows : UInt64

      # Creates a `StripeInformation` entry locating a stripe in an ORC file.
      def initialize(
        @offset : UInt64 = 0_u64,
        @index_length : UInt64 = 0_u64,
        @data_length : UInt64 = 0_u64,
        @footer_length : UInt64 = 0_u64,
        @number_of_rows : UInt64 = 0_u64,
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint64_field(1, @offset, emit_default: true)
        w.write_uint64_field(2, @index_length, emit_default: true)
        w.write_uint64_field(3, @data_length, emit_default: true)
        w.write_uint64_field(4, @footer_length, emit_default: true)
        w.write_uint64_field(5, @number_of_rows, emit_default: true)
      end

      # Serializes this `StripeInformation` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : StripeInformation
        offset = 0_u64
        index_len = 0_u64
        data_len = 0_u64
        footer_len = 0_u64
        rows = 0_u64
        r.each_field do |fn, wt|
          case fn
          when 1 then offset = r.read_uint64
          when 2 then index_len = r.read_uint64
          when 3 then data_len = r.read_uint64
          when 4 then footer_len = r.read_uint64
          when 5 then rows = r.read_uint64
          else        r.skip_field(wt, fn)
          end
        end
        new(offset, index_len, data_len, footer_len, rows)
      end

      # Decodes a `StripeInformation` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : StripeInformation
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Node in the ORC schema type tree (`orc_proto.proto` `message Type`).
    struct OrcType
      # ORC logical type kind (`Struct`, `Long`, `String`, etc.).
      property kind : TypeKind

      # Child column IDs for nested types (`Struct`, `List`, `Map`, `Union`).
      property subtypes : Array(UInt32)

      # Field names corresponding to `subtypes` for `Struct` types.
      property field_names : Array(String)

      # Optional maximum length for `Char` and `Varchar` types.
      property maximum_length : UInt32?

      # Optional decimal precision for `Decimal` types.
      property precision : UInt32?

      # Optional decimal scale for `Decimal` types.
      property scale : UInt32?

      # Creates an `OrcType` schema node with the given `kind` and optional attributes.
      def initialize(
        @kind : TypeKind,
        @subtypes : Array(UInt32) = [] of UInt32,
        @field_names : Array(String) = [] of String,
        @maximum_length : UInt32? = nil,
        @precision : UInt32? = nil,
        @scale : UInt32? = nil,
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint32_field(1, @kind.value, emit_default: true)
        w.write_packed_uint32_field(2, @subtypes)
        @field_names.each { |n| w.write_string_field(3, n, emit_empty: true) }
        if v = @maximum_length
          w.write_uint32_field(4, v, emit_default: true)
        end
        if v = @precision
          w.write_uint32_field(5, v, emit_default: true)
        end
        if v = @scale
          w.write_uint32_field(6, v, emit_default: true)
        end
      end

      # Serializes this `OrcType` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : OrcType
        kind = TypeKind::Struct
        subtypes = [] of UInt32
        field_names = [] of String
        max_len : UInt32? = nil
        prec : UInt32? = nil
        sc : UInt32? = nil
        r.each_field do |fn, wt|
          case fn
          when 1 then kind = TypeKind.from_value(r.read_uint32)
          when 2 then r.read_packed_uint32s(wt, into: subtypes)
          when 3 then field_names << r.read_string
          when 4 then max_len = r.read_uint32
          when 5 then prec = r.read_uint32
          when 6 then sc = r.read_uint32
          else        r.skip_field(wt, fn)
          end
        end
        new(kind, subtypes, field_names, max_len, prec, sc)
      end

      # Decodes an `OrcType` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : OrcType
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-stripe column statistics table (`orc_proto.proto` `message StripeStatistics`).
    struct StripeStatistics
      # Per-column statistics indexed by ORC column ID (`0` = root struct).
      property col_stats : Array(ColumnStatistics)

      # Creates a `StripeStatistics` container holding `col_stats`.
      def initialize(@col_stats : Array(ColumnStatistics) = [] of ColumnStatistics)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        @col_stats.each { |cs| w.write_message(1) { |sw| cs.encode_to(sw) } }
      end

      # Serializes this `StripeStatistics` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : StripeStatistics
        stats = [] of ColumnStatistics
        r.each_field do |fn, wt|
          case fn
          when 1 then stats << ColumnStatistics.decode(r.read_sub_reader)
          else        r.skip_field(wt, fn)
          end
        end
        new(stats)
      end

      # Decodes a `StripeStatistics` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : StripeStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # File-level stripe statistics section (`orc_proto.proto` `message Metadata`).
    struct FileMetadata
      # Ordered `StripeStatistics` entries matching `Footer#stripes`.
      property stripe_stats : Array(StripeStatistics)

      # Creates a `FileMetadata` container holding per-stripe `stripe_stats`.
      def initialize(@stripe_stats : Array(StripeStatistics) = [] of StripeStatistics)
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        @stripe_stats.each { |ss| w.write_message(1) { |sw| ss.encode_to(sw) } }
      end

      # Serializes this `FileMetadata` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : FileMetadata
        stats = [] of StripeStatistics
        r.each_field do |fn, wt|
          case fn
          when 1 then stats << StripeStatistics.decode(r.read_sub_reader)
          else        r.skip_field(wt, fn)
          end
        end
        new(stats)
      end

      # Decodes a `FileMetadata` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : FileMetadata
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Top-level ORC file footer (`orc_proto.proto` `message Footer`) holding
    # stripe locations, schema types, user metadata, row count, and file-level statistics.
    #
    # ```
    # footer = Arrow::ORC::Footer.new(
    #   number_of_rows: 1_000_u64,
    #   row_index_stride: 10_000_u32,
    # )
    # restored = Arrow::ORC::Footer.decode(footer.encode)
    # restored.number_of_rows # => 1_000_u64
    # ```
    struct Footer
      # Length of the leading file header magic in bytes (`3` for `"ORC"`).
      property header_length : UInt64

      # Total byte length of the stripe body section following the file header.
      property content_length : UInt64

      # Ordered list of `StripeInformation` descriptors for every stripe in the file.
      property stripes : Array(StripeInformation)

      # Flattened ORC schema type tree (index `0` is the root `STRUCT`).
      property types : Array(OrcType)

      # Key-value user metadata entries embedded in the file footer.
      property metadata : Hash(String, Bytes)

      # Total number of rows across all stripes in the file.
      property number_of_rows : UInt64

      # File-wide per-column statistics indexed by ORC column ID.
      property statistics : Array(ColumnStatistics)

      # Number of rows per row-index group (`0` if row indexes are omitted).
      property row_index_stride : UInt32

      # Creates a `Footer` message with the specified layout, schema, metadata, and statistics.
      def initialize(
        @header_length : UInt64 = 3_u64,
        @content_length : UInt64 = 0_u64,
        @stripes : Array(StripeInformation) = [] of StripeInformation,
        @types : Array(OrcType) = [] of OrcType,
        @metadata : Hash(String, Bytes) = {} of String => Bytes,
        @number_of_rows : UInt64 = 0_u64,
        @statistics : Array(ColumnStatistics) = [] of ColumnStatistics,
        @row_index_stride : UInt32 = 10_000_u32,
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint64_field(1, @header_length, emit_default: true)
        w.write_uint64_field(2, @content_length, emit_default: true)
        @stripes.each { |s| w.write_message(3) { |sw| s.encode_to(sw) } }
        @types.each { |t| w.write_message(4) { |sw| t.encode_to(sw) } }
        @metadata.each do |k, v|
          w.write_message(5) do |sw|
            sw.write_string_field(1, k, emit_empty: true)
            sw.write_bytes_field(2, v, emit_empty: true)
          end
        end
        w.write_uint64_field(6, @number_of_rows, emit_default: true)
        @statistics.each { |cs| w.write_message(7) { |sw| cs.encode_to(sw) } }
        w.write_uint32_field(8, @row_index_stride, emit_default: true)
      end

      # Serializes this `Footer` message to Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : Footer
        header_len = 3_u64
        content_len = 0_u64
        stripes = [] of StripeInformation
        types = [] of OrcType
        meta = {} of String => Bytes
        rows = 0_u64
        stats = [] of ColumnStatistics
        stride = 10_000_u32
        r.each_field do |fn, wt|
          case fn
          when 1 then header_len = r.read_uint64
          when 2 then content_len = r.read_uint64
          when 3 then stripes << StripeInformation.decode(r.read_sub_reader)
          when 4 then types << OrcType.decode(r.read_sub_reader)
          when 5
            sub = r.read_sub_reader
            k = ""
            v = Bytes.empty
            sub.each_field do |sfn, swt|
              case sfn
              when 1 then k = sub.read_string
              when 2 then v = sub.read_bytes
              else        sub.skip_field(swt, sfn)
              end
            end
            meta[k] = v
          when 6 then rows = r.read_uint64
          when 7 then stats << ColumnStatistics.decode(r.read_sub_reader)
          when 8 then stride = r.read_uint32
          else        r.skip_field(wt, fn)
          end
        end
        new(header_len, content_len, stripes, types, meta, rows, stats, stride)
      end

      # Decodes a `Footer` message from Protobuf wire `bytes`.
      def self.decode(bytes : Bytes) : Footer
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Uncompressed ORC file tail postscript (`orc_proto.proto` `message PostScript`)
    # locating the compressed `Footer` and `FileMetadata` sections.
    #
    # ```
    # ps = Arrow::ORC::PostScript.new(
    #   footer_length: 128_u64,
    #   compression: Arrow::ORC::CompressionKind::Snappy,
    #   metadata_length: 64_u64,
    # )
    # restored = Arrow::ORC::PostScript.decode(ps.encode)
    # restored.compression # => Arrow::ORC::CompressionKind::Snappy
    # ```
    struct PostScript
      # Byte length of the serialized (and possibly compressed) `Footer`.
      property footer_length : UInt64

      # Compression codec used for streams, stripe footers, `FileMetadata`, and `Footer`.
      property compression : CompressionKind

      # Uncompressed compression chunk size in bytes.
      property compression_block_size : UInt64

      # ORC format version pair (e.g. `[0_u32, 12_u32]` for v0.12).
      property version : Array(UInt32)

      # Byte length of the serialized (and possibly compressed) `FileMetadata` section.
      property metadata_length : UInt64

      # ORC writer implementation version identifier.
      property writer_version : UInt32

      # Trailing magic string (must be `"ORC"`).
      property magic : String

      # Creates a `PostScript` trailer message.
      def initialize(
        @footer_length : UInt64 = 0_u64,
        @compression : CompressionKind = CompressionKind::Zlib,
        @compression_block_size : UInt64 = 262_144_u64,
        @version : Array(UInt32) = [0_u32, 12_u32],
        @metadata_length : UInt64 = 0_u64,
        @writer_version : UInt32 = 6_u32,
        @magic : String = "ORC",
      )
      end

      # :nodoc:
      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint64_field(1, @footer_length, emit_default: true)
        w.write_uint32_field(2, @compression.value, emit_default: true)
        w.write_uint64_field(3, @compression_block_size, emit_default: true)
        w.write_packed_uint32_field(4, @version)
        w.write_uint64_field(5, @metadata_length) if @metadata_length > 0_u64
        w.write_uint32_field(6, @writer_version, emit_default: true)
        w.write_string_field(8000, @magic, emit_empty: true)
      end

      # Serializes this `PostScript` message to uncompressed Protobuf wire bytes.
      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

      # :nodoc:
      def self.decode(r : Protobuf::SliceReader) : PostScript
        footer_len = 0_u64
        comp = CompressionKind::None
        block_size = 262_144_u64
        version = [] of UInt32
        meta_len = 0_u64
        writer_ver = 0_u32
        magic = ""
        r.each_field do |fn, wt|
          case fn
          when    1 then footer_len = r.read_uint64
          when    2 then comp = CompressionKind.from_value(r.read_uint32)
          when    3 then block_size = r.read_uint64
          when    4 then r.read_packed_uint32s(wt, into: version)
          when    5 then meta_len = r.read_uint64
          when    6 then writer_ver = r.read_uint32
          when 8000 then magic = r.read_string
          else           r.skip_field(wt, fn)
          end
        end
        unless magic == "ORC"
          raise FormatError.new("Invalid ORC PostScript magic: expected \"ORC\", got #{magic.inspect}")
        end
        new(footer_len, comp, block_size, version, meta_len, writer_ver, magic)
      end

      # Decodes a `PostScript` message from Protobuf wire `bytes`, raising `FormatError`
      # if the magic is not `"ORC"` or the payload is malformed.
      def self.decode(bytes : Bytes) : PostScript
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end
  end
end
