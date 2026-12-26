module Arrow
  module ORC
    # Exact arithmetic on the decimal strings stored in `DecimalStatistics`.
    module DecimalText
      extend self

      private MAX_DIGITS = 38

      # Parses `text` into `{unscaled, scale}`, or returns `nil` if it is not a
      # plain decimal of at most 38 digits.
      def parse(text : String) : {Int128, Int32}?
        value = 0_i128
        scale = 0
        digits = 0
        seen_point = seen_digit = false
        bytes = text.to_slice
        negative = bytes.first? === '-'.ord
        bytes += 1 if negative || bytes.first? === '+'.ord
        bytes.each do |byte|
          if byte === '.'.ord && !seen_point
            seen_point = true
          elsif 0x30 <= byte <= 0x39
            seen_digit = true
            digits += 1 if digits > 0 || byte != 0x30
            return nil if digits > MAX_DIGITS
            value = value * 10 + (byte - 0x30)
            scale += 1 if seen_point
          else
            return nil
          end
        end
        return nil unless seen_digit && scale <= MAX_DIGITS
        {negative ? -value : value, scale}
      end

      # Orders two decimal strings, or returns `nil` if one of them is unreadable.
      def compare(a : String, b : String) : Int32?
        return nil unless (x = parse(a)) && (y = parse(b))
        order(x[0], x[1], y[0], y[1])
      end

      # Adds two decimal strings, or returns `nil` if the sum has over 38 digits.
      def add(a : String, b : String) : String?
        return nil unless (x = parse(a)) && (y = parse(b))
        scale = Math.max(x[1], y[1])
        return nil unless (u = rescale(x[0], x[1], scale)) && (v = rescale(y[0], y[1], scale))
        sum = u &+ v
        return nil if sum.abs >= pow10(MAX_DIGITS)
        format(sum, scale)
      end

      # Formats `unscaled` without trailing fractional zeros, like Hive decimals.
      def format(unscaled : Int128, scale : Int32) : String
        while scale > 0 && unscaled.remainder(10) == 0
          unscaled = unscaled.tdiv(10)
          scale -= 1
        end
        Arrow::Decimal128Array.format_i128(unscaled, scale)
      end

      # Converts a bound to `scale`, rounding down or (`up`) up when inexact.
      # Returns `nil` if the result does not fit.
      def bound(text : String, scale : Int32, up : Bool) : Int128?
        return nil unless parsed = parse(text)
        value, from = parsed
        return rescale(value, from, scale) if from <= scale
        divisor = pow10(Math.min(from - scale, MAX_DIGITS))
        quotient = value // divisor
        up && value % divisor != 0 ? quotient + 1 : quotient
      end

      # Returns `value` converted from scale `from` to the larger scale `to`, or
      # `nil` if it has more than 38 digits.
      def rescale(value : Int128, from : Int32, to : Int32) : Int128?
        return value if from == to || value == 0
        shift = to - from
        return nil if shift > MAX_DIGITS
        factor = pow10(shift)
        return nil if value.abs > pow10(MAX_DIGITS) // factor
        value * factor
      end

      # :nodoc:
      def pow10(exponent : Int32) : Int128
        Arrow::Decimal128Array::POW10_U128[exponent].to_i128
      end

      private def order(a : Int128, a_scale : Int32, b : Int128, b_scale : Int32) : Int32
        scale = Math.min(a_scale, b_scale)
        a_div = pow10(a_scale - scale)
        b_div = pow10(b_scale - scale)
        whole = (a // a_div) <=> (b // b_div)
        return whole unless whole == 0
        # Only one side has remaining fractional digits.
        (a % a_div) <=> (b % b_div)
      end
    end
  end
end
