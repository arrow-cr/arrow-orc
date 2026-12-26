require "arrow-array"
require "./decimal_text"
require "./proto"

module Arrow
  module ORC
    # :nodoc:
    # Zigzag base-128 varints of up to 128 bits, as used for decimal values.
    module DecimalCodec
      extend self

      MAX_VARINT_SIZE = 19

      # Writes `value` to `dst` and returns the number of bytes written.
      @[AlwaysInline]
      def write_varint(dst : Pointer(UInt8), value : Int128) : Int32
        low = value.to_i64!
        if low.to_i128 == value
          bits = ((low << 1) ^ (low >> 63)).to_u64!
          size = 0
          while bits >= 0x80
            dst[size] = bits.to_u8! | 0x80_u8
            bits >>= 7
            size &+= 1
          end
          dst[size] = bits.to_u8!
          return size &+ 1
        end
        write_wide(dst, value)
      end

      private def write_wide(dst : Pointer(UInt8), value : Int128) : Int32
        bits = ((value << 1) ^ (value >> 127)).to_u128!
        size = 0
        while bits >= 0x80
          dst[size] = bits.to_u8! | 0x80_u8
          bits >>= 7
          size += 1
        end
        dst[size] = bits.to_u8!
        size + 1
      end

      # Reads `count` values starting at byte `pos` of `src`.
      def decode_into(src : Bytes, pos : Int32, count : Int32, dst : Pointer(Int128)) : Nil
        raise FormatError.new("ORC decimal position #{pos} is out of range") unless 0 <= pos <= src.size
        ptr = src.to_unsafe
        size = src.size
        count.times do |i|
          bits = 0_u64
          shift = 0
          while true
            raise FormatError.new("Truncated ORC decimal stream (#{i} of #{count} values)") if pos >= size
            byte = ptr[pos]
            pos &+= 1
            bits |= (byte & 0x7f).to_u64 << shift
            shift &+= 7
            if byte < 0x80
              dst[i] = ((bits >> 1).to_i64! ^ (0_i64 &- (bits & 1).to_i64!)).to_i128
              break
            elsif shift == 63
              dst[i], pos = read_wide(src, pos, bits)
              break
            end
          end
        end
      end

      # Continues a varint whose first 9 bytes held `low`.
      private def read_wide(src : Bytes, pos : Int32, low : UInt64) : {Int128, Int32}
        bits = low.to_u128
        shift = 63
        while true
          byte = src[pos]? || raise FormatError.new("Truncated ORC decimal stream")
          pos += 1
          raise FormatError.new("ORC decimal value exceeds 128 bits") if shift == 126 && byte > 3
          bits |= (byte & 0x7f).to_u128 << shift
          shift += 7
          break if byte < 0x80
        end
        {(bits >> 1).to_i128! ^ -(bits & 1).to_i128!, pos}
      end

      # Converts `value` from `scale` to `target`, rounding half away from zero
      # like Hive.
      def rescale(value : Int128, scale : Int64, target : Int32) : Int128
        return value if scale == target || value == 0
        if scale < target
          raise FormatError.new("Invalid ORC decimal scale #{scale}") if scale < 0
          return DecimalText.rescale(value, scale.to_i32, target) || raise FormatError.new("ORC decimal value does not fit scale #{target}")
        end
        drop = scale - target
        return 0_i128 if drop > 38
        divisor = DecimalText.pow10(drop.to_i32)
        quotient = value.tdiv(divisor)
        rest = value.remainder(divisor).abs
        return quotient if rest < divisor - rest
        value < 0 ? quotient - 1 : quotient + 1
      end
    end
  end
end
