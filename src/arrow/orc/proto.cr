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
    struct IntegerStatistics
      property minimum : Int64?
      property maximum : Int64?
      property sum : Int64?

      def initialize(@minimum : Int64? = nil, @maximum : Int64? = nil, @sum : Int64? = nil)
      end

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

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : IntegerStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC floating-point column statistics (`orc_proto.proto` `message DoubleStatistics`).
    struct DoubleStatistics
      property minimum : Float64?
      property maximum : Float64?
      property sum : Float64?

      def initialize(@minimum : Float64? = nil, @maximum : Float64? = nil, @sum : Float64? = nil)
      end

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

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : DoubleStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC string column statistics (`orc_proto.proto` `message StringStatistics`).
    struct StringStatistics
      property minimum : String?
      property maximum : String?
      property sum : Int64?

      def initialize(@minimum : String? = nil, @maximum : String? = nil, @sum : Int64? = nil)
      end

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

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : StringStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC boolean column statistics (`orc_proto.proto` `message BucketStatistics`).
    struct BucketStatistics
      property count : Array(UInt64)

      def initialize(@count : Array(UInt64) = [] of UInt64)
      end

      def true_count : UInt64
        @count.first? || 0_u64
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_packed_uint64_field(1, @count)
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : BucketStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC date column statistics (`orc_proto.proto` `message DateStatistics`).
    struct DateStatistics
      property minimum : Int32?
      property maximum : Int32?

      def initialize(@minimum : Int32? = nil, @maximum : Int32? = nil)
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if v = @minimum
          w.write_sint32_field(1, v, emit_default: true)
        end
        if v = @maximum
          w.write_sint32_field(2, v, emit_default: true)
        end
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : DateStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC binary column statistics (`orc_proto.proto` `message BinaryStatistics`).
    struct BinaryStatistics
      property sum : Int64?

      def initialize(@sum : Int64? = nil)
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        if v = @sum
          w.write_sint64_field(1, v, emit_default: true)
        end
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : BinaryStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # ORC timestamp column statistics (`orc_proto.proto` `message TimestampStatistics`).
    struct TimestampStatistics
      property minimum_utc : Int64?
      property maximum_utc : Int64?
      property minimum_nanos : Int32?
      property maximum_nanos : Int32?

      def initialize(
        @minimum_utc : Int64? = nil,
        @maximum_utc : Int64? = nil,
        @minimum_nanos : Int32? = nil,
        @maximum_nanos : Int32? = nil,
      )
      end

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

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : TimestampStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-column statistics container (`orc_proto.proto` `message ColumnStatistics`)
    # shared across file footers, stripe statistics, and row-index entries.
    class ColumnStatistics
      property number_of_values : UInt64
      property int_statistics : IntegerStatistics?
      property double_statistics : DoubleStatistics?
      property string_statistics : StringStatistics?
      property bucket_statistics : BucketStatistics?
      property date_statistics : DateStatistics?
      property binary_statistics : BinaryStatistics?
      property timestamp_statistics : TimestampStatistics?
      property? has_null : Bool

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

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : ColumnStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end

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
      property positions : Array(UInt64)
      property statistics : ColumnStatistics?

      def initialize(@positions : Array(UInt64) = [] of UInt64, @statistics : ColumnStatistics? = nil)
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_packed_uint64_field(1, @positions)
        if s = @statistics
          w.write_message(2) { |sw| s.encode_to(sw) }
        end
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : RowIndexEntry
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-column stripe row-group index (`orc_proto.proto` `message RowIndex`).
    struct RowIndex
      property entries : Array(RowIndexEntry)

      def initialize(@entries : Array(RowIndexEntry) = [] of RowIndexEntry)
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        @entries.each do |e|
          w.write_message(1) { |sw| e.encode_to(sw) }
        end
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : RowIndex
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Metadata entry describing a single stream inside a stripe (`orc_proto.proto` `message Stream`).
    struct StreamInfo
      property kind : StreamKind
      property column : UInt32
      property length : UInt64

      def initialize(@kind : StreamKind, @column : UInt32, @length : UInt64)
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint32_field(1, @kind.value, emit_default: true)
        w.write_uint32_field(2, @column, emit_default: true)
        w.write_uint64_field(3, @length, emit_default: true)
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : StreamInfo
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-column encoding descriptor in a `StripeFooter` (`orc_proto.proto` `message ColumnEncoding`).
    struct ColumnEncoding
      property kind : ColumnEncodingKind
      property dictionary_size : UInt32

      def initialize(@kind : ColumnEncodingKind = ColumnEncodingKind::DirectV2, @dictionary_size : UInt32 = 0_u32)
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint32_field(1, @kind.value, emit_default: true)
        w.write_uint32_field(2, @dictionary_size) if @dictionary_size > 0_u32
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : ColumnEncoding
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-stripe metadata footer (`orc_proto.proto` `message StripeFooter`) listing
    # streams, column encodings, and writer timezone.
    struct StripeFooter
      property streams : Array(StreamInfo)
      property columns : Array(ColumnEncoding)
      property writer_timezone : String?

      def initialize(
        @streams : Array(StreamInfo) = [] of StreamInfo,
        @columns : Array(ColumnEncoding) = [] of ColumnEncoding,
        @writer_timezone : String? = "UTC",
      )
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        @streams.each { |s| w.write_message(1) { |sw| s.encode_to(sw) } }
        @columns.each { |c| w.write_message(2) { |sw| c.encode_to(sw) } }
        if tz = @writer_timezone
          w.write_string_field(3, tz, emit_empty: true)
        end
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : StripeFooter
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # File-footer locator for a single stripe (`orc_proto.proto` `message StripeInformation`).
    struct StripeInformation
      property offset : UInt64
      property index_length : UInt64
      property data_length : UInt64
      property footer_length : UInt64
      property number_of_rows : UInt64

      def initialize(
        @offset : UInt64 = 0_u64,
        @index_length : UInt64 = 0_u64,
        @data_length : UInt64 = 0_u64,
        @footer_length : UInt64 = 0_u64,
        @number_of_rows : UInt64 = 0_u64,
      )
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint64_field(1, @offset, emit_default: true)
        w.write_uint64_field(2, @index_length, emit_default: true)
        w.write_uint64_field(3, @data_length, emit_default: true)
        w.write_uint64_field(4, @footer_length, emit_default: true)
        w.write_uint64_field(5, @number_of_rows, emit_default: true)
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : StripeInformation
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Node in the ORC schema type tree (`orc_proto.proto` `message Type`).
    struct OrcType
      property kind : TypeKind
      property subtypes : Array(UInt32)
      property field_names : Array(String)
      property maximum_length : UInt32?
      property precision : UInt32?
      property scale : UInt32?

      def initialize(
        @kind : TypeKind,
        @subtypes : Array(UInt32) = [] of UInt32,
        @field_names : Array(String) = [] of String,
        @maximum_length : UInt32? = nil,
        @precision : UInt32? = nil,
        @scale : UInt32? = nil,
      )
      end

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

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : OrcType
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Per-stripe column statistics table (`orc_proto.proto` `message StripeStatistics`).
    struct StripeStatistics
      property col_stats : Array(ColumnStatistics)

      def initialize(@col_stats : Array(ColumnStatistics) = [] of ColumnStatistics)
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        @col_stats.each { |cs| w.write_message(1) { |sw| cs.encode_to(sw) } }
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : StripeStatistics
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # File-level stripe statistics section (`orc_proto.proto` `message Metadata`).
    struct FileMetadata
      property stripe_stats : Array(StripeStatistics)

      def initialize(@stripe_stats : Array(StripeStatistics) = [] of StripeStatistics)
      end

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        @stripe_stats.each { |ss| w.write_message(1) { |sw| ss.encode_to(sw) } }
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : FileMetadata
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Top-level ORC file footer (`orc_proto.proto` `message Footer`) holding
    # stripe locations, schema types, user metadata, row count, and file-level statistics.
    struct Footer
      property header_length : UInt64
      property content_length : UInt64
      property stripes : Array(StripeInformation)
      property types : Array(OrcType)
      property metadata : Hash(String, Bytes)
      property number_of_rows : UInt64
      property statistics : Array(ColumnStatistics)
      property row_index_stride : UInt32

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

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : Footer
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end

    # Uncompressed ORC file tail postscript (`orc_proto.proto` `message PostScript`)
    # locating the compressed `Footer` and `FileMetadata` sections.
    struct PostScript
      property footer_length : UInt64
      property compression : CompressionKind
      property compression_block_size : UInt64
      property version : Array(UInt32)
      property metadata_length : UInt64
      property writer_version : UInt32
      property magic : String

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

      def encode_to(w : Protobuf::FastWriterRef) : Nil
        w.write_uint64_field(1, @footer_length, emit_default: true)
        w.write_uint32_field(2, @compression.value, emit_default: true)
        w.write_uint64_field(3, @compression_block_size, emit_default: true)
        w.write_packed_uint32_field(4, @version)
        w.write_uint64_field(5, @metadata_length) if @metadata_length > 0_u64
        w.write_uint32_field(6, @writer_version, emit_default: true)
        w.write_string_field(8000, @magic, emit_empty: true)
      end

      def encode : Bytes
        Protobuf.encode_fast { |w| encode_to(w) }
      end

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

      def self.decode(bytes : Bytes) : PostScript
        decode(Protobuf::SliceReader.new(bytes))
      rescue ex : Protobuf::Error
        raise FormatError.new(ex.message)
      end
    end
  end
end
