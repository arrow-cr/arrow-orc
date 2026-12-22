module Arrow
  module ORC
    class Error < Arrow::Error
    end

    class FormatError < Error
    end

    class UnsupportedError < Error
    end

    ORC_MAGIC = Bytes['O'.ord.to_u8, 'R'.ord.to_u8, 'C'.ord.to_u8]

    enum CompressionKind : UInt32
      None   = 0
      Zlib   = 1
      Snappy = 2
      Lzo    = 3
      Lz4    = 4
      Zstd   = 5
    end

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

    enum StreamKind : UInt32
      Present         = 0
      Data            = 1
      Length          = 2
      DictionaryData  = 3
      DictionaryCount = 4
      Secondary       = 5
      RowIndex        = 6
    end

    enum ColumnEncodingKind : UInt32
      Direct       = 0
      Dictionary   = 1
      DirectV2     = 2
      DictionaryV2 = 3
    end

    # Lightweight self-contained Protobuf wire format encoder/decoder (wire types 0, 1, 2, 5).
    module ProtoWire
      extend self

      WIRE_VARINT  = 0_u32
      WIRE_FIXED64 = 1_u32
      WIRE_LEN     = 2_u32
      WIRE_FIXED32 = 5_u32

      @[AlwaysInline]
      def write_varint(io : IO, v : UInt64) : Nil
        n = v
        while n >= 0x80_u64
          io.write_byte(((n & 0x7F_u64) | 0x80_u64).to_u8)
          n >>= 7
        end
        io.write_byte(n.to_u8)
      end

      @[AlwaysInline]
      def write_sint64(io : IO, v : Int64) : Nil
        u = ((v.to_u64! << 1) ^ (v >> 63).to_u64!)
        write_varint(io, u)
      end

      @[AlwaysInline]
      def write_sint32(io : IO, v : Int32) : Nil
        u = ((v.to_u32! << 1) ^ (v >> 31).to_u32!).to_u64
        write_varint(io, u)
      end

      @[AlwaysInline]
      def write_tag(io : IO, field_num : UInt32, wire_type : UInt32) : Nil
        write_varint(io, ((field_num << 3) | wire_type).to_u64)
      end

      def write_uint64_field(io : IO, field_num : UInt32, v : UInt64) : Nil
        write_tag(io, field_num, WIRE_VARINT)
        write_varint(io, v)
      end

      def write_uint32_field(io : IO, field_num : UInt32, v : UInt32) : Nil
        write_tag(io, field_num, WIRE_VARINT)
        write_varint(io, v.to_u64)
      end

      def write_sint64_field(io : IO, field_num : UInt32, v : Int64) : Nil
        write_tag(io, field_num, WIRE_VARINT)
        write_sint64(io, v)
      end

      def write_sint32_field(io : IO, field_num : UInt32, v : Int32) : Nil
        write_tag(io, field_num, WIRE_VARINT)
        write_sint32(io, v)
      end

      def write_bool_field(io : IO, field_num : UInt32, v : Bool) : Nil
        write_tag(io, field_num, WIRE_VARINT)
        io.write_byte(v ? 1_u8 : 0_u8)
      end

      def write_double_field(io : IO, field_num : UInt32, v : Float64) : Nil
        write_tag(io, field_num, WIRE_FIXED64)
        io.write_bytes(v, IO::ByteFormat::LittleEndian)
      end

      def write_bytes_field(io : IO, field_num : UInt32, data : Bytes) : Nil
        write_tag(io, field_num, WIRE_LEN)
        write_varint(io, data.size.to_u64)
        io.write(data) unless data.empty?
      end

      def write_string_field(io : IO, field_num : UInt32, str : String) : Nil
        write_bytes_field(io, field_num, str.to_slice)
      end

      def write_packed_uint32_field(io : IO, field_num : UInt32, vals : Array(UInt32)) : Nil
        return if vals.empty?
        sub = IO::Memory.new(vals.size * 2)
        vals.each { |v| write_varint(sub, v.to_u64) }
        write_bytes_field(io, field_num, sub.to_slice)
      end

      def write_packed_uint64_field(io : IO, field_num : UInt32, vals : Array(UInt64)) : Nil
        return if vals.empty?
        sub = IO::Memory.new(vals.size * 2)
        vals.each { |v| write_varint(sub, v) }
        write_bytes_field(io, field_num, sub.to_slice)
      end

      struct Reader
        @data : Bytes
        @pos : Int32 = 0

        def initialize(@data : Bytes)
        end

        def eof? : Bool
          @pos >= @data.size
        end

        def read_varint : UInt64
          res = 0_u64
          shift = 0
          loop do
            raise FormatError.new("Unexpected EOF reading protobuf varint") if @pos >= @data.size
            b = @data[@pos]
            @pos += 1
            res |= ((b & 0x7F_u8).to_u64 << shift)
            return res if (b & 0x80_u8) == 0_u8
            shift += 7
            raise FormatError.new("Protobuf varint overflow") if shift >= 64
          end
        end

        def read_sint64 : Int64
          u = read_varint
          ((u >> 1).to_i64!) ^ -((u & 1_u64).to_i64!)
        end

        def read_sint32 : Int32
          u = read_varint.to_u32
          ((u >> 1).to_i32!) ^ -((u & 1_u32).to_i32!)
        end

        def read_double : Float64
          raise FormatError.new("Unexpected EOF reading protobuf fixed64") if @pos + 8 > @data.size
          v = IO::ByteFormat::LittleEndian.decode(Float64, @data[@pos, 8])
          @pos += 8
          v
        end

        def read_bytes : Bytes
          len = read_varint.to_i32
          raise FormatError.new("Unexpected EOF reading protobuf bytes (#{len})") if len < 0 || @pos + len > @data.size
          slice = @data[@pos, len]
          @pos += len
          slice
        end

        def read_string : String
          String.new(read_bytes)
        end

        def read_tag : {UInt32, UInt32}
          tag = read_varint
          {(tag >> 3).to_u32, (tag & 0x07_u64).to_u32}
        end

        def skip_field(wire_type : UInt32) : Nil
          case wire_type
          when WIRE_VARINT
            read_varint
          when WIRE_FIXED64
            raise FormatError.new("Unexpected EOF skipping fixed64") if @pos + 8 > @data.size
            @pos += 8
          when WIRE_LEN
            len = read_varint.to_i32
            raise FormatError.new("Unexpected EOF skipping len-delimited") if len < 0 || @pos + len > @data.size
            @pos += len
          when WIRE_FIXED32
            raise FormatError.new("Unexpected EOF skipping fixed32") if @pos + 4 > @data.size
            @pos += 4
          else
            raise FormatError.new("Unsupported protobuf wire type #{wire_type}")
          end
        end
      end
    end

    # --- ORC v0.12 Protobuf Messages ---

    struct IntegerStatistics
      property minimum : Int64?
      property maximum : Int64?
      property sum : Int64?

      def initialize(@minimum : Int64? = nil, @maximum : Int64? = nil, @sum : Int64? = nil)
      end

      def encode : Bytes
        io = IO::Memory.new(24)
        ProtoWire.write_sint64_field(io, 1_u32, @minimum.not_nil!) unless @minimum.nil?
        ProtoWire.write_sint64_field(io, 2_u32, @maximum.not_nil!) unless @maximum.nil?
        ProtoWire.write_sint64_field(io, 3_u32, @sum.not_nil!) unless @sum.nil?
        io.to_slice
      end

      def self.decode(bytes : Bytes) : IntegerStatistics
        r = ProtoWire::Reader.new(bytes)
        min_v : Int64? = nil
        max_v : Int64? = nil
        sum_v : Int64? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then min_v = r.read_sint64
          when 2_u32 then max_v = r.read_sint64
          when 3_u32 then sum_v = r.read_sint64
          else            r.skip_field(wt)
          end
        end
        new(min_v, max_v, sum_v)
      end
    end

    struct DoubleStatistics
      property minimum : Float64?
      property maximum : Float64?
      property sum : Float64?

      def initialize(@minimum : Float64? = nil, @maximum : Float64? = nil, @sum : Float64? = nil)
      end

      def encode : Bytes
        io = IO::Memory.new(32)
        ProtoWire.write_double_field(io, 1_u32, @minimum.not_nil!) unless @minimum.nil?
        ProtoWire.write_double_field(io, 2_u32, @maximum.not_nil!) unless @maximum.nil?
        ProtoWire.write_double_field(io, 3_u32, @sum.not_nil!) unless @sum.nil?
        io.to_slice
      end

      def self.decode(bytes : Bytes) : DoubleStatistics
        r = ProtoWire::Reader.new(bytes)
        min_v : Float64? = nil
        max_v : Float64? = nil
        sum_v : Float64? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then min_v = r.read_double
          when 2_u32 then max_v = r.read_double
          when 3_u32 then sum_v = r.read_double
          else            r.skip_field(wt)
          end
        end
        new(min_v, max_v, sum_v)
      end
    end

    struct StringStatistics
      property minimum : String?
      property maximum : String?
      property sum : Int64?

      def initialize(@minimum : String? = nil, @maximum : String? = nil, @sum : Int64? = nil)
      end

      def encode : Bytes
        io = IO::Memory.new(32)
        ProtoWire.write_string_field(io, 1_u32, @minimum.not_nil!) unless @minimum.nil?
        ProtoWire.write_string_field(io, 2_u32, @maximum.not_nil!) unless @maximum.nil?
        ProtoWire.write_sint64_field(io, 3_u32, @sum.not_nil!) unless @sum.nil?
        io.to_slice
      end

      def self.decode(bytes : Bytes) : StringStatistics
        r = ProtoWire::Reader.new(bytes)
        min_v : String? = nil
        max_v : String? = nil
        sum_v : Int64? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then min_v = r.read_string
          when 2_u32 then max_v = r.read_string
          when 3_u32 then sum_v = r.read_sint64
          else            r.skip_field(wt)
          end
        end
        new(min_v, max_v, sum_v)
      end
    end

    struct BucketStatistics
      property count : Array(UInt64)

      def initialize(@count : Array(UInt64) = [] of UInt64)
      end

      def true_count : UInt64
        @count.first? || 0_u64
      end

      def encode : Bytes
        io = IO::Memory.new(16)
        ProtoWire.write_packed_uint64_field(io, 1_u32, @count)
        io.to_slice
      end

      def self.decode(bytes : Bytes) : BucketStatistics
        r = ProtoWire::Reader.new(bytes)
        counts = [] of UInt64
        until r.eof?
          fn, wt = r.read_tag
          if fn == 1_u32
            if wt == ProtoWire::WIRE_LEN
              sub = ProtoWire::Reader.new(r.read_bytes)
              until sub.eof?
                counts << sub.read_varint
              end
            else
              counts << r.read_varint
            end
          else
            r.skip_field(wt)
          end
        end
        new(counts)
      end
    end

    struct DateStatistics
      property minimum : Int32?
      property maximum : Int32?

      def initialize(@minimum : Int32? = nil, @maximum : Int32? = nil)
      end

      def encode : Bytes
        io = IO::Memory.new(16)
        ProtoWire.write_sint32_field(io, 1_u32, @minimum.not_nil!) unless @minimum.nil?
        ProtoWire.write_sint32_field(io, 2_u32, @maximum.not_nil!) unless @maximum.nil?
        io.to_slice
      end

      def self.decode(bytes : Bytes) : DateStatistics
        r = ProtoWire::Reader.new(bytes)
        min_v : Int32? = nil
        max_v : Int32? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then min_v = r.read_sint32
          when 2_u32 then max_v = r.read_sint32
          else            r.skip_field(wt)
          end
        end
        new(min_v, max_v)
      end
    end

    struct BinaryStatistics
      property sum : Int64?

      def initialize(@sum : Int64? = nil)
      end

      def encode : Bytes
        io = IO::Memory.new(12)
        ProtoWire.write_sint64_field(io, 1_u32, @sum.not_nil!) unless @sum.nil?
        io.to_slice
      end

      def self.decode(bytes : Bytes) : BinaryStatistics
        r = ProtoWire::Reader.new(bytes)
        sum_v : Int64? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then sum_v = r.read_sint64
          else            r.skip_field(wt)
          end
        end
        new(sum_v)
      end
    end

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

      def encode : Bytes
        io = IO::Memory.new(32)
        ProtoWire.write_sint64_field(io, 3_u32, @minimum_utc.not_nil!) unless @minimum_utc.nil?
        ProtoWire.write_sint64_field(io, 4_u32, @maximum_utc.not_nil!) unless @maximum_utc.nil?
        ProtoWire.write_uint32_field(io, 5_u32, @minimum_nanos.not_nil!.to_u32) unless @minimum_nanos.nil?
        ProtoWire.write_uint32_field(io, 6_u32, @maximum_nanos.not_nil!.to_u32) unless @maximum_nanos.nil?
        io.to_slice
      end

      def self.decode(bytes : Bytes) : TimestampStatistics
        r = ProtoWire::Reader.new(bytes)
        min_utc : Int64? = nil
        max_utc : Int64? = nil
        min_ns : Int32? = nil
        max_ns : Int32? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then min_utc ||= r.read_sint64
          when 2_u32 then max_utc ||= r.read_sint64
          when 3_u32 then min_utc = r.read_sint64
          when 4_u32 then max_utc = r.read_sint64
          when 5_u32 then min_ns = r.read_varint.to_i32
          when 6_u32 then max_ns = r.read_varint.to_i32
          else            r.skip_field(wt)
          end
        end
        new(min_utc, max_utc, min_ns, max_ns)
      end
    end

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

      def encode : Bytes
        io = IO::Memory.new(48)
        ProtoWire.write_uint64_field(io, 1_u32, @number_of_values)
        if s = @int_statistics
          ProtoWire.write_bytes_field(io, 2_u32, s.encode)
        end
        if s = @double_statistics
          ProtoWire.write_bytes_field(io, 3_u32, s.encode)
        end
        if s = @string_statistics
          ProtoWire.write_bytes_field(io, 4_u32, s.encode)
        end
        if s = @bucket_statistics
          ProtoWire.write_bytes_field(io, 5_u32, s.encode)
        end
        if s = @date_statistics
          ProtoWire.write_bytes_field(io, 7_u32, s.encode)
        end
        if s = @binary_statistics
          ProtoWire.write_bytes_field(io, 8_u32, s.encode)
        end
        if s = @timestamp_statistics
          ProtoWire.write_bytes_field(io, 9_u32, s.encode)
        end
        ProtoWire.write_bool_field(io, 10_u32, @has_null)
        io.to_slice
      end

      def self.decode(bytes : Bytes) : ColumnStatistics
        r = ProtoWire::Reader.new(bytes)
        cs = new
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when  1_u32 then cs.number_of_values = r.read_varint
          when  2_u32 then cs.int_statistics = IntegerStatistics.decode(r.read_bytes)
          when  3_u32 then cs.double_statistics = DoubleStatistics.decode(r.read_bytes)
          when  4_u32 then cs.string_statistics = StringStatistics.decode(r.read_bytes)
          when  5_u32 then cs.bucket_statistics = BucketStatistics.decode(r.read_bytes)
          when  7_u32 then cs.date_statistics = DateStatistics.decode(r.read_bytes)
          when  8_u32 then cs.binary_statistics = BinaryStatistics.decode(r.read_bytes)
          when  9_u32 then cs.timestamp_statistics = TimestampStatistics.decode(r.read_bytes)
          when 10_u32 then cs.has_null = r.read_varint != 0_u64
          else             r.skip_field(wt)
          end
        end
        cs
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

    struct RowIndexEntry
      property positions : Array(UInt64)
      property statistics : ColumnStatistics?

      def initialize(@positions : Array(UInt64) = [] of UInt64, @statistics : ColumnStatistics? = nil)
      end

      def encode : Bytes
        io = IO::Memory.new(32)
        ProtoWire.write_packed_uint64_field(io, 1_u32, @positions)
        if s = @statistics
          ProtoWire.write_bytes_field(io, 2_u32, s.encode)
        end
        io.to_slice
      end

      def self.decode(bytes : Bytes) : RowIndexEntry
        r = ProtoWire::Reader.new(bytes)
        positions = [] of UInt64
        stats : ColumnStatistics? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32
            if wt == ProtoWire::WIRE_LEN
              sub = ProtoWire::Reader.new(r.read_bytes)
              until sub.eof?
                positions << sub.read_varint
              end
            else
              positions << r.read_varint
            end
          when 2_u32
            stats = ColumnStatistics.decode(r.read_bytes)
          else
            r.skip_field(wt)
          end
        end
        new(positions, stats)
      end
    end

    struct RowIndex
      property entries : Array(RowIndexEntry)

      def initialize(@entries : Array(RowIndexEntry) = [] of RowIndexEntry)
      end

      def encode : Bytes
        io = IO::Memory.new(64)
        @entries.each do |e|
          ProtoWire.write_bytes_field(io, 1_u32, e.encode)
        end
        io.to_slice
      end

      def self.decode(bytes : Bytes) : RowIndex
        r = ProtoWire::Reader.new(bytes)
        entries = [] of RowIndexEntry
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then entries << RowIndexEntry.decode(r.read_bytes)
          else            r.skip_field(wt)
          end
        end
        new(entries)
      end
    end

    struct StreamInfo
      property kind : StreamKind
      property column : UInt32
      property length : UInt64

      def initialize(@kind : StreamKind, @column : UInt32, @length : UInt64)
      end

      def encode : Bytes
        io = IO::Memory.new(16)
        ProtoWire.write_uint32_field(io, 1_u32, @kind.value)
        ProtoWire.write_uint32_field(io, 2_u32, @column)
        ProtoWire.write_uint64_field(io, 3_u32, @length)
        io.to_slice
      end

      def self.decode(bytes : Bytes) : StreamInfo
        r = ProtoWire::Reader.new(bytes)
        kind = StreamKind::Present
        col = 0_u32
        len = 0_u64
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then kind = StreamKind.from_value(r.read_varint.to_u32)
          when 2_u32 then col = r.read_varint.to_u32
          when 3_u32 then len = r.read_varint
          else            r.skip_field(wt)
          end
        end
        new(kind, col, len)
      end
    end

    struct ColumnEncoding
      property kind : ColumnEncodingKind
      property dictionary_size : UInt32

      def initialize(@kind : ColumnEncodingKind = ColumnEncodingKind::DirectV2, @dictionary_size : UInt32 = 0_u32)
      end

      def encode : Bytes
        io = IO::Memory.new(12)
        ProtoWire.write_uint32_field(io, 1_u32, @kind.value)
        ProtoWire.write_uint32_field(io, 2_u32, @dictionary_size) if @dictionary_size > 0_u32
        io.to_slice
      end

      def self.decode(bytes : Bytes) : ColumnEncoding
        r = ProtoWire::Reader.new(bytes)
        kind = ColumnEncodingKind::Direct
        dict_size = 0_u32
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then kind = ColumnEncodingKind.from_value(r.read_varint.to_u32)
          when 2_u32 then dict_size = r.read_varint.to_u32
          else            r.skip_field(wt)
          end
        end
        new(kind, dict_size)
      end
    end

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

      def encode : Bytes
        io = IO::Memory.new(128)
        @streams.each { |s| ProtoWire.write_bytes_field(io, 1_u32, s.encode) }
        @columns.each { |c| ProtoWire.write_bytes_field(io, 2_u32, c.encode) }
        if tz = @writer_timezone
          ProtoWire.write_string_field(io, 3_u32, tz)
        end
        io.to_slice
      end

      def self.decode(bytes : Bytes) : StripeFooter
        r = ProtoWire::Reader.new(bytes)
        streams = [] of StreamInfo
        columns = [] of ColumnEncoding
        tz : String? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then streams << StreamInfo.decode(r.read_bytes)
          when 2_u32 then columns << ColumnEncoding.decode(r.read_bytes)
          when 3_u32 then tz = r.read_string
          else            r.skip_field(wt)
          end
        end
        new(streams, columns, tz)
      end
    end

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

      def encode : Bytes
        io = IO::Memory.new(32)
        ProtoWire.write_uint64_field(io, 1_u32, @offset)
        ProtoWire.write_uint64_field(io, 2_u32, @index_length)
        ProtoWire.write_uint64_field(io, 3_u32, @data_length)
        ProtoWire.write_uint64_field(io, 4_u32, @footer_length)
        ProtoWire.write_uint64_field(io, 5_u32, @number_of_rows)
        io.to_slice
      end

      def self.decode(bytes : Bytes) : StripeInformation
        r = ProtoWire::Reader.new(bytes)
        offset = 0_u64
        index_len = 0_u64
        data_len = 0_u64
        footer_len = 0_u64
        rows = 0_u64
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then offset = r.read_varint
          when 2_u32 then index_len = r.read_varint
          when 3_u32 then data_len = r.read_varint
          when 4_u32 then footer_len = r.read_varint
          when 5_u32 then rows = r.read_varint
          else            r.skip_field(wt)
          end
        end
        new(offset, index_len, data_len, footer_len, rows)
      end
    end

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

      def encode : Bytes
        io = IO::Memory.new(32)
        ProtoWire.write_uint32_field(io, 1_u32, @kind.value)
        ProtoWire.write_packed_uint32_field(io, 2_u32, @subtypes)
        @field_names.each { |n| ProtoWire.write_string_field(io, 3_u32, n) }
        ProtoWire.write_uint32_field(io, 4_u32, @maximum_length.not_nil!) unless @maximum_length.nil?
        ProtoWire.write_uint32_field(io, 5_u32, @precision.not_nil!) unless @precision.nil?
        ProtoWire.write_uint32_field(io, 6_u32, @scale.not_nil!) unless @scale.nil?
        io.to_slice
      end

      def self.decode(bytes : Bytes) : OrcType
        r = ProtoWire::Reader.new(bytes)
        kind = TypeKind::Struct
        subtypes = [] of UInt32
        field_names = [] of String
        max_len : UInt32? = nil
        prec : UInt32? = nil
        sc : UInt32? = nil
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then kind = TypeKind.from_value(r.read_varint.to_u32)
          when 2_u32
            if wt == ProtoWire::WIRE_LEN
              sub = ProtoWire::Reader.new(r.read_bytes)
              until sub.eof?
                subtypes << sub.read_varint.to_u32
              end
            else
              subtypes << r.read_varint.to_u32
            end
          when 3_u32 then field_names << r.read_string
          when 4_u32 then max_len = r.read_varint.to_u32
          when 5_u32 then prec = r.read_varint.to_u32
          when 6_u32 then sc = r.read_varint.to_u32
          else            r.skip_field(wt)
          end
        end
        new(kind, subtypes, field_names, max_len, prec, sc)
      end
    end

    struct StripeStatistics
      property col_stats : Array(ColumnStatistics)

      def initialize(@col_stats : Array(ColumnStatistics) = [] of ColumnStatistics)
      end

      def encode : Bytes
        io = IO::Memory.new(128)
        @col_stats.each { |cs| ProtoWire.write_bytes_field(io, 1_u32, cs.encode) }
        io.to_slice
      end

      def self.decode(bytes : Bytes) : StripeStatistics
        r = ProtoWire::Reader.new(bytes)
        stats = [] of ColumnStatistics
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then stats << ColumnStatistics.decode(r.read_bytes)
          else            r.skip_field(wt)
          end
        end
        new(stats)
      end
    end

    struct FileMetadata
      property stripe_stats : Array(StripeStatistics)

      def initialize(@stripe_stats : Array(StripeStatistics) = [] of StripeStatistics)
      end

      def encode : Bytes
        io = IO::Memory.new(128)
        @stripe_stats.each { |ss| ProtoWire.write_bytes_field(io, 1_u32, ss.encode) }
        io.to_slice
      end

      def self.decode(bytes : Bytes) : FileMetadata
        r = ProtoWire::Reader.new(bytes)
        stats = [] of StripeStatistics
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then stats << StripeStatistics.decode(r.read_bytes)
          else            r.skip_field(wt)
          end
        end
        new(stats)
      end
    end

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

      def encode : Bytes
        io = IO::Memory.new(256)
        ProtoWire.write_uint64_field(io, 1_u32, @header_length)
        ProtoWire.write_uint64_field(io, 2_u32, @content_length)
        @stripes.each { |s| ProtoWire.write_bytes_field(io, 3_u32, s.encode) }
        @types.each { |t| ProtoWire.write_bytes_field(io, 4_u32, t.encode) }
        @metadata.each do |k, v|
          item = IO::Memory.new(k.bytesize + v.size + 8)
          ProtoWire.write_string_field(item, 1_u32, k)
          ProtoWire.write_bytes_field(item, 2_u32, v)
          ProtoWire.write_bytes_field(io, 5_u32, item.to_slice)
        end
        ProtoWire.write_uint64_field(io, 6_u32, @number_of_rows)
        @statistics.each { |cs| ProtoWire.write_bytes_field(io, 7_u32, cs.encode) }
        ProtoWire.write_uint32_field(io, 8_u32, @row_index_stride)
        io.to_slice
      end

      def self.decode(bytes : Bytes) : Footer
        r = ProtoWire::Reader.new(bytes)
        header_len = 3_u64
        content_len = 0_u64
        stripes = [] of StripeInformation
        types = [] of OrcType
        meta = {} of String => Bytes
        rows = 0_u64
        stats = [] of ColumnStatistics
        stride = 10_000_u32
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then header_len = r.read_varint
          when 2_u32 then content_len = r.read_varint
          when 3_u32 then stripes << StripeInformation.decode(r.read_bytes)
          when 4_u32 then types << OrcType.decode(r.read_bytes)
          when 5_u32
            sub = ProtoWire::Reader.new(r.read_bytes)
            k = ""
            v = Bytes.empty
            until sub.eof?
              sfn, swt = sub.read_tag
              case sfn
              when 1_u32 then k = sub.read_string
              when 2_u32 then v = sub.read_bytes.dup
              else            sub.skip_field(swt)
              end
            end
            meta[k] = v
          when 6_u32 then rows = r.read_varint
          when 7_u32 then stats << ColumnStatistics.decode(r.read_bytes)
          when 8_u32 then stride = r.read_varint.to_u32
          else            r.skip_field(wt)
          end
        end
        new(header_len, content_len, stripes, types, meta, rows, stats, stride)
      end
    end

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

      def encode : Bytes
        io = IO::Memory.new(64)
        ProtoWire.write_uint64_field(io, 1_u32, @footer_length)
        ProtoWire.write_uint32_field(io, 2_u32, @compression.value)
        ProtoWire.write_uint64_field(io, 3_u32, @compression_block_size)
        ProtoWire.write_packed_uint32_field(io, 4_u32, @version)
        ProtoWire.write_uint64_field(io, 5_u32, @metadata_length) if @metadata_length > 0_u64
        ProtoWire.write_uint32_field(io, 6_u32, @writer_version)
        ProtoWire.write_string_field(io, 8000_u32, @magic)
        io.to_slice
      end

      def self.decode(bytes : Bytes) : PostScript
        r = ProtoWire::Reader.new(bytes)
        footer_len = 0_u64
        comp = CompressionKind::None
        block_size = 262_144_u64
        version = [] of UInt32
        meta_len = 0_u64
        writer_ver = 0_u32
        magic = ""
        until r.eof?
          fn, wt = r.read_tag
          case fn
          when 1_u32 then footer_len = r.read_varint
          when 2_u32 then comp = CompressionKind.from_value(r.read_varint.to_u32)
          when 3_u32 then block_size = r.read_varint
          when 4_u32
            if wt == ProtoWire::WIRE_LEN
              sub = ProtoWire::Reader.new(r.read_bytes)
              until sub.eof?
                version << sub.read_varint.to_u32
              end
            else
              version << r.read_varint.to_u32
            end
          when    5_u32 then meta_len = r.read_varint
          when    6_u32 then writer_ver = r.read_varint.to_u32
          when 8000_u32 then magic = r.read_string
          else               r.skip_field(wt)
          end
        end
        unless magic == "ORC"
          raise FormatError.new("Invalid ORC PostScript magic: expected \"ORC\", got #{magic.inspect}")
        end
        new(footer_len, comp, block_size, version, meta_len, writer_ver, magic)
      end
    end
  end
end
