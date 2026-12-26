require "arrow-array"
require "./proto"

module Arrow
  module ORC
    # Byte RLE encoder & decoder per Apache ORC specification:
    # - Control byte `c : Int8 >= 0`: repeat the following single byte `c + 3` times (`3..130`).
    # - Control byte `c : Int8 < 0`: `-c` literal bytes follow (`1..128`).
    #
    # ```
    # raw = Bytes[7, 7, 7, 7, 1, 2, 3]
    # encoded = Arrow::ORC::ByteRle.encode(raw)
    # Arrow::ORC::ByteRle.decode(encoded, raw.size) == raw # => true
    # ```
    module ByteRle
      extend self

      # Minimum run length encoded as a repeat run (`3`).
      MIN_REPEAT = 3

      # Maximum run length encoded as a single repeat run (`130`).
      MAX_REPEAT = 130

      # Maximum number of uncompressed literal bytes in a single literal run (`128`).
      MAX_LITERAL = 128

      # Tracks each encoded ByteRle run's raw stream offset and uncompressed byte range.
      struct RunPos
        # Byte offset of the run's control byte in the RLE-encoded stream.
        getter raw_offset : Int32

        # Starting byte index of this run in the uncompressed output.
        getter out_start : Int32

        # Number of uncompressed bytes produced by this run.
        getter out_len : Int32

        # Creates a `RunPos` describing an encoded run at `raw_offset` covering
        # `out_len` uncompressed bytes starting at `out_start`.
        def initialize(@raw_offset : Int32, @out_start : Int32, @out_len : Int32)
        end
      end

      # Encodes `bytes` using ORC Byte RLE and writes the encoded stream to `io`.
      def encode(bytes : Bytes, io : IO) : Nil
        n = bytes.size
        return if n == 0

        lit = Bytes.new(MAX_LITERAL)
        lit_len = 0
        i = 0

        while i < n
          val = bytes[i]
          run = 1
          while i + run < n && bytes[i + run] == val && run < MAX_REPEAT
            run += 1
          end

          if run >= MIN_REPEAT
            if lit_len > 0
              io.write_byte((-lit_len).to_i8.to_u8!)
              io.write(lit[0, lit_len])
              lit_len = 0
            end
            io.write_byte((run - MIN_REPEAT).to_u8)
            io.write_byte(val)
            i += run
          else
            run.times do
              lit[lit_len] = val
              lit_len += 1
              if lit_len == MAX_LITERAL
                io.write_byte((-lit_len).to_i8.to_u8!)
                io.write(lit[0, lit_len])
                lit_len = 0
              end
            end
            i += run
          end
        end

        if lit_len > 0
          io.write_byte((-lit_len).to_i8.to_u8!)
          io.write(lit[0, lit_len])
        end
      end

      # Encodes `bytes` into `io` while returning exact `RunPos` metadata for
      # constructing spec-compliant ORC `RowIndexEntry.positions`.
      def encode_tracked(bytes : Bytes, io : IO::Memory) : Array(RunPos)
        runs = [] of RunPos
        n = bytes.size
        return runs if n == 0

        lit = Bytes.new(MAX_LITERAL)
        lit_len = 0
        lit_out_start = 0
        i = 0

        while i < n
          val = bytes[i]
          run = 1
          while i + run < n && bytes[i + run] == val && run < MAX_REPEAT
            run += 1
          end

          if run >= MIN_REPEAT
            if lit_len > 0
              runs << RunPos.new(io.size, lit_out_start, lit_len)
              io.write_byte((-lit_len).to_i8.to_u8!)
              io.write(lit[0, lit_len])
              lit_len = 0
            end
            runs << RunPos.new(io.size, i, run)
            io.write_byte((run - MIN_REPEAT).to_u8)
            io.write_byte(val)
            i += run
          else
            run.times do |k|
              lit_out_start = i + k if lit_len == 0
              lit[lit_len] = val
              lit_len += 1
              if lit_len == MAX_LITERAL
                runs << RunPos.new(io.size, lit_out_start, lit_len)
                io.write_byte((-lit_len).to_i8.to_u8!)
                io.write(lit[0, lit_len])
                lit_len = 0
              end
            end
            i += run
          end
        end

        if lit_len > 0
          runs << RunPos.new(io.size, lit_out_start, lit_len)
          io.write_byte((-lit_len).to_i8.to_u8!)
          io.write(lit[0, lit_len])
        end

        runs
      end

      # Encodes `bytes` using ORC Byte RLE and returns the resulting byte slice.
      def encode(bytes : Bytes) : Bytes
        io = IO::Memory.new(bytes.size + 8)
        encode(bytes, io)
        io.to_slice
      end

      # Decodes `count` uncompressed bytes from the ORC Byte RLE stream `src`.
      #
      # Raises `FormatError` if `src` ends before `count` bytes are decoded.
      def decode(src : Bytes, count : Int32) : Bytes
        return Bytes.empty if count == 0
        dst = Bytes.new(count)
        decode_into(src, 0, 0, count, dst.to_unsafe)
        dst
      end

      # Decodes `count` bytes starting from `src[start_pos...]`, discarding the first
      # `skip_bytes` decoded bytes and writing directly into `dst`.
      def decode_into(
        src : Bytes,
        start_pos : Int32,
        skip_bytes : Int32,
        count : Int32,
        dst : Pointer(UInt8),
      ) : Nil
        return if count == 0
        s = src.to_unsafe + start_pos
        s_end = src.to_unsafe + src.size
        skip = skip_bytes
        out_pos = 0

        while out_pos < count
          raise FormatError.new("Unexpected EOF decoding ORC ByteRle (#{out_pos}/#{count})") if s >= s_end
          ctrl = s.value.to_i8!
          s += 1
          if ctrl >= 0
            run_len = ctrl.to_i32 + MIN_REPEAT
            raise FormatError.new("Unexpected EOF reading ByteRle repeat value") if s >= s_end
            val = s.value
            s += 1
            if skip > 0
              if skip >= run_len
                skip -= run_len
                next
              end
              run_len -= skip
              skip = 0
            end
            take = Math.min(run_len, count - out_pos)
            Intrinsics.memset((dst + out_pos).as(Void*), val, take.to_u64, false)
            out_pos += take
          else
            lit_len = -ctrl.to_i32
            raise FormatError.new("Unexpected EOF reading ByteRle literals (#{lit_len})") if s + lit_len > s_end
            src_ptr = s
            s += lit_len
            if skip > 0
              if skip >= lit_len
                skip -= lit_len
                next
              end
              src_ptr += skip
              lit_len -= skip
              skip = 0
            end
            take = Math.min(lit_len, count - out_pos)
            Intrinsics.memcpy((dst + out_pos).as(Void*), src_ptr.as(Void*), take.to_u64, false)
            out_pos += take
          end
        end
      end
    end

    # Boolean RLE encoder & decoder per Apache ORC specification:
    # Packs 8 booleans per byte MSB-first (bit 7 = index 0, bit 0 = index 7),
    # then encodes the packed bytes using `ByteRle`.
    #
    # ```
    # bools = [true, false, true, true, false]
    # io = IO::Memory.new
    # Arrow::ORC::BooleanRle.encode(bools, bools.size, io)
    # Arrow::ORC::BooleanRle.decode(io.to_slice, bools.size) # => [true, false, true, true, false]
    # ```
    module BooleanRle
      extend self

      # Lookup table reversing bit order within a byte (ORC MSB-first <-> Arrow LSB-first).
      BIT_REVERSE_TABLE = StaticArray(UInt8, 256).new do |i|
        b = i.to_u8
        r = 0_u8
        8.times do |bit|
          r |= (1_u8 << (7 - bit)) if ((b >> bit) & 1_u8) != 0_u8
        end
        r
      end

      # Encodes `count` boolean values from `bools` MSB-first via `ByteRle` into `io`.
      def encode(bools : Enumerable(Bool), count : Int32, io : IO) : Nil
        return if count == 0
        num_bytes = (count + 7) // 8
        packed = Bytes.new(num_bytes, 0_u8)
        idx = 0
        bools.each do |b|
          if b
            packed[idx >> 3] |= (0x80_u8 >> (idx & 7))
          end
          idx += 1
        end
        ByteRle.encode(packed, io)
      end

      # Encodes `count` booleans yielded by the block for indices `0...count` into `io`.
      def encode_from_proc(count : Int32, io : IO, & : Int32 -> Bool) : Nil
        return if count == 0
        num_bytes = (count + 7) // 8
        packed = Bytes.new(num_bytes, 0_u8)
        count.times do |i|
          if yield i
            packed[i >> 3] |= (0x80_u8 >> (i & 7))
          end
        end
        ByteRle.encode(packed, io)
      end

      # Decodes `count` boolean values from an ORC Boolean RLE stream `src`.
      def decode(src : Bytes, count : Int32) : Array(Bool)
        return [] of Bool if count == 0
        num_bytes = (count + 7) // 8
        packed = ByteRle.decode(src, num_bytes)
        Array(Bool).new(count) do |i|
          ((packed[i >> 3] >> (7 - (i & 7))) & 1_u8) != 0_u8
        end
      end

      # Decodes packed MSB-first bits directly into a `Bytes` array of `ceil(count/8)` bytes.
      def decode_packed_bytes(src : Bytes, count : Int32) : Bytes
        return Bytes.empty if count == 0
        ByteRle.decode(src, (count + 7) // 8)
      end

      # Decodes `count` bits starting at `(start_pos, rle_skip, bit_skip)` into a
      # bit-aligned MSB-first `Bytes` slice of `ceil(count / 8)` bytes.
      def decode_packed_bytes_at(
        src : Bytes,
        start_pos : Int32,
        rle_skip : Int32,
        bit_skip : Int32,
        count : Int32,
      ) : Bytes
        return Bytes.empty if count == 0
        out_bytes = (count + 7) >> 3
        if bit_skip == 0
          dst = Bytes.new(out_bytes)
          ByteRle.decode_into(src, start_pos, rle_skip, out_bytes, dst.to_unsafe)
          return dst
        end

        raw_bytes = (bit_skip + count + 7) >> 3
        tmp = Bytes.new(raw_bytes)
        ByteRle.decode_into(src, start_pos, rle_skip, raw_bytes, tmp.to_unsafe)
        dst = Bytes.new(out_bytes)
        tp = tmp.to_unsafe
        dp = dst.to_unsafe
        rshift = 8 - bit_skip
        i = 0
        while i < out_bytes
          hi = tp[i] << bit_skip
          lo = (i + 1 < raw_bytes) ? (tp[i + 1] >> rshift) : 0_u8
          dp[i] = hi | lo
          i += 1
        end
        dst
      end

      # Decodes `count` bits from an ORC `BooleanRle` stream directly into an Arrow
      # LSB-first `Arrow::ValidityBitmap` allocated from `pool`, returning
      # `{bitmap, valid_count}` using a 256-entry bit-reversal LUT and hardware popcount.
      def decode_to_validity_bitmap(
        src : Bytes,
        start_pos : Int32,
        rle_skip : Int32,
        bit_skip : Int32,
        count : Int32,
        pool : Arrow::MemoryPool,
      ) : {Arrow::ValidityBitmap, Int32}
        words = Arrow::ValidityBitmap.words_for_bits(count)
        buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: pool, zero: true)
        begin
          if count == 0
            return {Arrow::ValidityBitmap.new(buf, 0, 0, 0), 0}
          end

          num_bytes = (count + 7) >> 3
          ptr = buf.data_ptr
          rev = BIT_REVERSE_TABLE.to_unsafe

          if bit_skip == 0
            ByteRle.decode_into(src, start_pos, rle_skip, num_bytes, ptr)
            i = 0
            while i < num_bytes
              ptr[i] = rev[ptr[i]]
              i += 1
            end
          else
            raw_bytes = (bit_skip + count + 7) >> 3
            tmp = Bytes.new(raw_bytes)
            ByteRle.decode_into(src, start_pos, rle_skip, raw_bytes, tmp.to_unsafe)
            tp = tmp.to_unsafe
            rshift = 8 - bit_skip
            i = 0
            while i < num_bytes
              hi = tp[i] << bit_skip
              lo = (i + 1 < raw_bytes) ? (tp[i + 1] >> rshift) : 0_u8
              ptr[i] = rev[hi | lo]
              i += 1
            end
          end

          # Mask trailing unused bits in the last byte so popcount is exact
          rem = count & 7
          if rem != 0
            ptr[num_bytes - 1] &= ((1_u8 << rem) - 1_u8)
          end

          wptr = buf.as_ptr(UInt64)
          valid_count = 0
          w = 0
          while w < words
            valid_count += wptr[w].popcount.to_i32
            w += 1
          end

          {Arrow::ValidityBitmap.new(buf, 0, count, count - valid_count), valid_count}
        rescue ex
          buf.release
          raise ex
        end
      end
    end

    # Integer RLE v1 encoder & decoder per Apache ORC specification.
    #
    # ```
    # vals = [10_i64, 15_i64, 20_i64, 25_i64, -100_i64]
    # io = IO::Memory.new
    # Arrow::ORC::IntegerRleV1.encode(vals, signed: true, io: io)
    # Arrow::ORC::IntegerRleV1.decode(io.to_slice, vals.size, signed: true) == vals # => true
    # ```
    module IntegerRleV1
      extend self

      # Minimum sequence length encoded as a delta run (`3`).
      MIN_REPEAT = 3

      # Maximum sequence length encoded as a single delta run (`130`).
      MAX_REPEAT = 130

      # Maximum number of varint literals in a single literal run (`128`).
      MAX_LITERAL = 128

      # Encodes `values` into `io` using ORC Integer RLE v1 (`signed: true` applies zigzag encoding).
      def encode(values : Slice(Int64) | Array(Int64), signed : Bool, io : IO) : Nil
        n = values.size
        return if n == 0
        i = 0
        lits = Array(Int64).new(MAX_LITERAL)

        while i < n
          if i + 2 < n
            d = values[i + 1] &- values[i]
            if d >= -128_i64 && d <= 127_i64 && (values[i + 2] &- values[i + 1]) == d
              run = 3
              while i + run < n && run < MAX_REPEAT && (values[i + run] &- values[i + run - 1]) == d
                run += 1
              end
              flush_literals(lits, signed, io)
              io.write_byte((run - MIN_REPEAT).to_u8)
              io.write_byte(d.to_i8.to_u8!)
              write_int(io, values[i], signed)
              i += run
              next
            end
          end

          lits << values[i]
          flush_literals(lits, signed, io) if lits.size == MAX_LITERAL
          i += 1
        end
        flush_literals(lits, signed, io)
      end

      # Decodes `count` integers from an ORC Integer RLE v1 stream `src`.
      def decode(src : Bytes, count : Int32, signed : Bool) : Array(Int64)
        return [] of Int64 if count == 0
        buf = Slice(Int64).new(count)
        decode_into(src, 0, 0, count, signed, buf.to_unsafe)
        Array(Int64).new(count) { |i| buf.to_unsafe[i] }
      end

      # Decodes `count` integers from `src[start_pos...]`, discarding `skip` leading values
      # and writing directly into `dst : Pointer(T)`.
      def decode_into(
        src : Bytes,
        start_pos : Int32,
        skip : Int32,
        count : Int32,
        signed : Bool,
        dst : Pointer(T),
      ) : Nil forall T
        return if count == 0
        pos = start_pos
        n = src.size
        rem_skip = skip
        out_idx = 0

        while out_idx < count
          raise FormatError.new("Unexpected EOF decoding ORC IntegerRleV1") if pos >= n
          ctrl = src[pos].to_i8!
          pos += 1
          if ctrl >= 0
            run_len = ctrl.to_i32 + MIN_REPEAT
            raise FormatError.new("Unexpected EOF reading RLEv1 delta") if pos >= n
            delta = src[pos].to_i8!.to_i64
            pos += 1
            base, pos = read_int(src, pos, signed)
            start_k = 0
            if rem_skip > 0
              if rem_skip >= run_len
                rem_skip -= run_len
                next
              end
              start_k = rem_skip
              rem_skip = 0
            end
            take = Math.min(run_len - start_k, count - out_idx)
            k = 0
            while k < take
              v = base &+ delta &* (start_k + k).to_i64
              {% if T == Int16 %}
                dst[out_idx + k] = v.to_i16!
              {% elsif T == Int32 %}
                dst[out_idx + k] = v.to_i32!
              {% else %}
                dst[out_idx + k] = v
              {% end %}
              k += 1
            end
            out_idx += take
          else
            lit_len = -ctrl.to_i32
            lit_len.times do
              v, pos = read_int(src, pos, signed)
              if rem_skip > 0
                rem_skip -= 1
              elsif out_idx < count
                {% if T == Int16 %}
                  dst[out_idx] = v.to_i16!
                {% elsif T == Int32 %}
                  dst[out_idx] = v.to_i32!
                {% else %}
                  dst[out_idx] = v
                {% end %}
                out_idx += 1
              end
            end
          end
        end
      end

      private def flush_literals(lits : Array(Int64), signed : Bool, io : IO) : Nil
        return if lits.empty?
        io.write_byte((-lits.size).to_i8.to_u8!)
        lits.each { |v| write_int(io, v, signed) }
        lits.clear
      end

      # :nodoc:
      @[AlwaysInline]
      protected def write_varint(io : IO, v : UInt64) : Nil
        n = v
        while n >= 0x80_u64
          io.write_byte(((n & 0x7F_u64) | 0x80_u64).to_u8)
          n >>= 7
        end
        io.write_byte(n.to_u8)
      end

      @[AlwaysInline]
      private def write_int(io : IO, v : Int64, signed : Bool) : Nil
        u = signed ? Protobuf.encode_zigzag64(v) : v.to_u64!
        write_varint(io, u)
      end

      private def read_int(src : Bytes, pos : Int32, signed : Bool) : {Int64, Int32}
        u = 0_u64
        shift = 0
        i = pos
        loop do
          raise FormatError.new("Unexpected EOF reading RLEv1 varint") if i >= src.size
          b = src[i]
          i += 1
          u |= ((b & 0x7F_u8).to_u64 << shift)
          break if (b & 0x80_u8) == 0_u8
          shift += 7
          raise FormatError.new("RLEv1 varint overflow") if shift >= 64
        end
        v = signed ? (((u >> 1).to_i64!) ^ -((u & 1_u64).to_i64!)) : u.to_i64!
        {v, i}
      end
    end

    # Integer RLE v2 encoder & decoder per Apache ORC v0.12 specification.
    # Supports all 4 sub-encodings:
    # - `SHORT_REPEAT` (`0b00`)
    # - `DIRECT` (`0b01`)
    # - `PATCHED_BASE` (`0b10`)
    # - `DELTA` (`0b11`)
    #
    # ```
    # vals = [100_i64, 103_i64, 106_i64, 109_i64, -50_i64, 42_i64]
    # encoded = Arrow::ORC::IntegerRleV2.encode_bytes(vals, signed: true)
    # Arrow::ORC::IntegerRleV2.decode(encoded, vals.size, signed: true) == vals # => true
    # ```
    module IntegerRleV2
      extend self

      # ORC Integer RLE v2 sub-encoding header tags (top 2 bits of first byte).
      enum SubEncoding : UInt8
        ShortRepeat = 0
        Direct      = 1
        PatchedBase = 2
        Delta       = 3
      end

      # Maximum number of integers encoded in a single RLE v2 run (`512`).
      MAX_SCOPE = 512

      # ORC RLEv2 5-bit encoded width -> actual bit width table (32 entries).
      FB_TO_BW = StaticArray(Int32, 32).new do |i|
        if i < 24
          i + 1
        else
          case i
          when 24 then 26
          when 25 then 28
          when 26 then 30
          when 27 then 32
          when 28 then 40
          when 29 then 48
          when 30 then 56
          else         64
          end
        end
      end

      # Zigzag-encodes a signed 64-bit integer into an unsigned 64-bit value.
      @[AlwaysInline]
      def zigzag_encode(v : Int64) : UInt64
        (v.to_u64! << 1) ^ (v >> 63).to_u64!
      end

      # Decodes a zigzag-encoded unsigned 64-bit integer back to `Int64`.
      @[AlwaysInline]
      def zigzag_decode(u : UInt64) : Int64
        ((u >> 1).to_i64!) ^ -((u & 1_u64).to_i64!)
      end

      # Returns `{fb_code, aligned_bit_width}` for a raw bit requirement `bits` (0..64).
      def closest_fixed_bits(bits : Int32) : {Int32, Int32}
        return {0, 1} if bits <= 1
        return {bits - 1, bits} if bits <= 24
        return {24, 26} if bits <= 26
        return {25, 28} if bits <= 28
        return {26, 30} if bits <= 30
        return {27, 32} if bits <= 32
        return {28, 40} if bits <= 40
        return {29, 48} if bits <= 48
        return {30, 56} if bits <= 56
        {31, 64}
      end

      # Returns the minimum number of bits required to represent unsigned integer `u` (`0` for `0_u64`).
      @[AlwaysInline]
      def bits_required(u : UInt64) : Int32
        return 0 if u == 0_u64
        64 - u.leading_zeros_count.to_i32
      end

      # Automatically encodes `values` using optimal ORC RLEv2 sub-encodings
      # (`SHORT_REPEAT`, `DELTA`, `PATCHED_BASE`, `DIRECT`).
      def encode(values : Slice(Int64) | Array(Int64), signed : Bool, io : IO) : Nil
        n = values.size
        return if n == 0
        i = 0

        while i < n
          rem = Math.min(MAX_SCOPE, n - i)

          # 1. Check for identical-value runs
          run = 1
          while run < rem && values[i + run] == values[i]
            run += 1
          end
          if run >= 3
            if run <= 10
              encode_short_repeat(values[i], run, signed, io)
            else
              encode_delta_fixed(values[i], 0_i64, run, signed, io)
            end
            i += run
            next
          end

          # 2. Check for constant-delta arithmetic sequence (>= 3 elements)
          if rem >= 3
            d0 = values[i + 1] &- values[i]
            if check_no_signed_overflow?(values[i], values[i + 1], d0)
              drun = 2
              while drun < rem
                dn = values[i + drun] &- values[i + drun - 1]
                break unless dn == d0 && check_no_signed_overflow?(values[i + drun - 1], values[i + drun], dn)
                drun += 1
              end
              if drun >= 3
                encode_delta_fixed(values[i], d0, drun, signed, io)
                i += drun
                next
              end
            end
          end

          # 3. Analyze a chunk of up to `rem` values for monotonic DELTA, PATCHED_BASE, or DIRECT
          chunk_len = rem
          # Check if monotonic (all non-decreasing or all non-increasing without overflow)
          if chunk_len >= 3 && can_encode_monotonic_delta?(values, i, chunk_len)
            encode_delta(values, i, chunk_len, signed, io)
            i += chunk_len
            next
          end

          # Check if PATCHED_BASE saves bits (95th percentile vs 100th percentile)
          if chunk_len >= 16 && try_encode_patched_base(values, i, chunk_len, signed, io)
            i += chunk_len
            next
          end

          # Fallback: DIRECT
          encode_direct(values, i, chunk_len, signed, io)
          i += chunk_len
        end
      end

      # Encodes `values` with `#encode` and returns the encoded byte slice.
      def encode_bytes(values : Slice(Int64) | Array(Int64), signed : Bool) : Bytes
        io = IO::Memory.new(values.size * 2 + 16)
        encode(values, signed, io)
        io.to_slice
      end

      # --- Explicit sub-encoding writers ---

      # Writes a `SHORT_REPEAT` run of `value` repeated `count` times (`3..10`) to `io`.
      def encode_short_repeat(value : Int64, count : Int32, signed : Bool, io : IO) : Nil
        raise FormatError.new("SHORT_REPEAT count must be in 3..10, got #{count}") unless count >= 3 && count <= 10
        u = signed ? zigzag_encode(value) : value.to_u64!
        bits = Math.max(1, bits_required(u))
        width = (bits + 7) // 8
        width = Math.max(1, Math.min(8, width))
        header = ((width - 1) << 3) | (count - 3)
        io.write_byte(header.to_u8)
        (width - 1).downto(0) do |shift_byte|
          io.write_byte(((u >> (shift_byte * 8)) & 0xFF_u64).to_u8)
        end
      end

      # Writes a bit-packed `DIRECT` run of `length` values (`1..512`) starting at `values[offset]` to `io`.
      def encode_direct(values : Slice(Int64) | Array(Int64), offset : Int32, length : Int32, signed : Bool, io : IO) : Nil
        raise FormatError.new("DIRECT length must be in 1..512, got #{length}") unless length >= 1 && length <= MAX_SCOPE
        max_bits = 0
        length.times do |k|
          v = values[offset + k]
          u = signed ? zigzag_encode(v) : v.to_u64!
          b = bits_required(u)
          max_bits = b if b > max_bits
        end
        fb, bw = closest_fixed_bits(max_bits)
        len_m1 = length - 1
        b0 = (0x40_u8) | ((fb & 0x1F) << 1).to_u8 | ((len_m1 >> 8) & 0x01).to_u8
        b1 = (len_m1 & 0xFF).to_u8
        io.write_byte(b0)
        io.write_byte(b1)

        pack_bits(io, bw, length) do |k|
          v = values[offset + k]
          signed ? zigzag_encode(v) : v.to_u64!
        end
      end

      # Writes a constant-stride `DELTA` run (`fb = 0`, `bit_width = 0`) of `length` values (`1..512`)
      # starting at `base` and stepping by `delta_base` to `io`.
      def encode_delta_fixed(base : Int64, delta_base : Int64, length : Int32, signed : Bool, io : IO) : Nil
        raise FormatError.new("DELTA length must be in 1..512, got #{length}") unless length >= 1 && length <= MAX_SCOPE
        len_m1 = length - 1
        # fb = 0 signals constant delta (bit_width = 0)
        b0 = (0xC0_u8) | ((len_m1 >> 8) & 0x01).to_u8
        b1 = (len_m1 & 0xFF).to_u8
        io.write_byte(b0)
        io.write_byte(b1)
        IntegerRleV1.write_varint(io, signed ? zigzag_encode(base) : base.to_u64!)
        IntegerRleV1.write_varint(io, zigzag_encode(delta_base))
      end

      # Writes a monotonic `DELTA` run of `length` values (`2..512`) starting at `values[offset]` to `io`.
      def encode_delta(values : Slice(Int64) | Array(Int64), offset : Int32, length : Int32, signed : Bool, io : IO) : Nil
        raise FormatError.new("DELTA length must be in 2..512, got #{length}") unless length >= 2 && length <= MAX_SCOPE
        base = values[offset]
        delta_base = values[offset + 1] &- base
        if length == 2
          encode_delta_fixed(base, delta_base, 2, signed, io)
          return
        end

        deltas = Array(UInt64).new(length - 2)
        all_same = true
        max_bits = 0
        (2...length).each do |k|
          diff = values[offset + k] &- values[offset + k - 1]
          all_same = false if diff != delta_base
          mag = delta_base < 0 ? 0_u64 &- diff.to_u64! : diff.to_u64!
          deltas << mag
          b = bits_required(mag)
          max_bits = b if b > max_bits
        end

        if all_same
          encode_delta_fixed(base, delta_base, length, signed, io)
          return
        end

        # In ORC DELTA, fb=0 means bw=0 (constant delta), so promote 1-bit deltas to 2-bit (fb=1).
        fb, bw = closest_fixed_bits(Math.max(2, max_bits))
        len_m1 = length - 1
        b0 = (0xC0_u8) | ((fb & 0x1F) << 1).to_u8 | ((len_m1 >> 8) & 0x01).to_u8
        b1 = (len_m1 & 0xFF).to_u8
        io.write_byte(b0)
        io.write_byte(b1)
        IntegerRleV1.write_varint(io, signed ? zigzag_encode(base) : base.to_u64!)
        IntegerRleV1.write_varint(io, zigzag_encode(delta_base))
        pack_bits(io, bw, deltas.size) { |k| deltas[k] }
      end

      # Explicit PATCHED_BASE encoder (returns `true` if encoded, `false` if not suitable).
      def try_encode_patched_base(
        values : Slice(Int64) | Array(Int64),
        offset : Int32,
        length : Int32,
        signed : Bool,
        io : IO,
        force : Bool = false,
      ) : Bool
        return false if length < 3 || length > MAX_SCOPE
        min_v = values[offset]
        max_v = values[offset]
        length.times do |k|
          v = values[offset + k]
          min_v = v if v < min_v
          max_v = v if v > max_v
        end

        # Ensure min_v fits in signed magnitude (cannot represent Int64::MIN in 63-bit magnitude)
        return false if min_v == Int64::MIN
        # Check span fits in UInt64 safely
        span = (max_v.to_i128 - min_v.to_i128)
        return false if span < 0 || span > Int64::MAX.to_i128
        # Early exit: if max value needs <= 4 bits (span < 16), p100 - bw can never be >= 4 since bw >= 1
        return false if !force && span < 16_i128

        # Compute bit lengths of (v - min_v)
        bit_hist = StaticArray(Int32, 65).new(0)
        length.times do |k|
          diff = (values[offset + k] - min_v).to_u64!
          bit_hist[bits_required(diff)] += 1
        end

        # Find 95th percentile bit width (and 100th percentile)
        p100 = 0
        64.downto(0) do |b|
          if bit_hist[b] > 0
            p100 = b
            break
          end
        end

        target = ((length * 95) // 100)
        acc = 0
        p95 = p100
        0.upto(64) do |b|
          acc += bit_hist[b]
          if acc >= target
            p95 = b
            break
          end
        end

        fb, bw = closest_fixed_bits(Math.max(1, p95))
        return false if !force && (p100 - bw) < 4

        # Collect patches for values exceeding `bw` bits
        mask = bw >= 64 ? UInt64::MAX : ((1_u64 << bw) - 1_u64)
        patch_indices = [] of Int32
        patch_vals = [] of UInt64
        max_patch_bits = 0
        length.times do |k|
          diff = (values[offset + k] - min_v).to_u64!
          if diff > mask
            patch_indices << k
            pv = diff >> bw
            patch_vals << pv
            pb = bits_required(pv)
            max_patch_bits = pb if pb > max_patch_bits
          end
        end

        return false if patch_indices.empty? && !force
        return false if patch_indices.size > 31 # pll fits in 5 bits (0..31)

        # Compute gaps (split gaps > 255 with zero patches if needed)
        gaps = [] of Int32
        pvals = [] of UInt64
        prev_idx = 0
        patch_indices.each_with_index do |pidx, j|
          gap = pidx - prev_idx
          while gap > 255
            gaps << 255
            pvals << 0_u64
            gap -= 255
          end
          gaps << gap
          pvals << patch_vals[j]
          prev_idx = pidx
        end
        return false if gaps.size > 31

        max_gap = gaps.max? || 0
        pgw = Math.max(1, bits_required(max_gap.to_u64))
        return false if pgw > 8

        pw_fb, pw = closest_fixed_bits(Math.max(1, max_patch_bits))
        return false if pgw + pw > 64

        # Base value sign-magnitude byte width (1..8 bytes, MSB is sign bit)
        base_mag = min_v < 0 ? (-min_v).to_u64 : min_v.to_u64
        # Need 1 extra bit for sign!
        base_bits = bits_required(base_mag) + 1
        base_bw = Math.max(1, (base_bits + 7) // 8)
        return false if base_bw > 8

        len_m1 = length - 1
        b0 = 0x80_u8 | ((fb & 0x1F) << 1).to_u8 | ((len_m1 >> 8) & 0x01).to_u8
        b1 = (len_m1 & 0xFF).to_u8
        b2 = (((base_bw - 1) & 0x07) << 5).to_u8 | (pw_fb & 0x1F).to_u8
        b3 = (((pgw - 1) & 0x07) << 5).to_u8 | (gaps.size & 0x1F).to_u8

        io.write_byte(b0)
        io.write_byte(b1)
        io.write_byte(b2)
        io.write_byte(b3)

        # Write base in big-endian sign-magnitude
        base_bytes = StaticArray(UInt8, 8).new(0_u8)
        (0...base_bw).each do |k|
          base_bytes[base_bw - 1 - k] = ((base_mag >> (k * 8)) & 0xFF_u64).to_u8
        end
        if min_v < 0
          base_bytes[0] |= 0x80_u8
        end
        base_bw.times { |k| io.write_byte(base_bytes[k]) }

        # Write bit-packed base-reduced lower `bw` bits
        pack_bits(io, bw, length) do |k|
          ((values[offset + k] - min_v).to_u64!) & mask
        end

        # Write bit-packed patches (`pgw + pw` bits per patch)
        unless gaps.empty?
          _, patch_entry_width = closest_fixed_bits(pgw + pw)
          pack_bits(io, patch_entry_width, gaps.size) do |k|
            (gaps[k].to_u64 << pw) | pvals[k]
          end
        end

        true
      end

      # --- Fast Pointer-Based Decoders (all 4 sub-encodings) ---

      # Decodes `count` integers from an ORC Integer RLE v2 stream `src` across all
      # four sub-encodings (`SHORT_REPEAT`, `DIRECT`, `PATCHED_BASE`, `DELTA`).
      def decode(src : Bytes, count : Int32, signed : Bool) : Array(Int64)
        return [] of Int64 if count == 0
        buf = Slice(Int64).new(count)
        decode_into(src, 0, 0, count, signed, buf.to_unsafe)
        Array(Int64).new(count) { |i| buf.to_unsafe[i] }
      end

      # Decodes `count` integers from `src[start_pos...]`, discarding `skip` leading values
      # and writing directly into `dst : Pointer(T)` (`Int16`, `Int32`, or `Int64`).
      def decode_into(
        src : Bytes,
        start_pos : Int32,
        skip : Int32,
        count : Int32,
        signed : Bool,
        dst : Pointer(T),
      ) : Nil forall T
        return if count == 0
        raise FormatError.new("Invalid RLEv2 run position #{skip}") if skip < 0 || skip > MAX_SCOPE
        s = src.to_unsafe + start_pos
        s_end = src.to_unsafe + src.size
        # A batch may start inside a run. Only the runs up to that value go through a
        # temporary; the rest is decoded in place.
        while skip > 0
          run_len = run_length(s, s_end)
          run = uninitialized StaticArray(T, MAX_SCOPE)
          s = decode_into_noskip(s, s_end, run_len, signed, run.to_unsafe)
          if skip >= run_len
            skip -= run_len
            next
          end
          take = Math.min(run_len - skip, count)
          Intrinsics.memcpy(dst.as(Void*), (run.to_unsafe + skip).as(Void*), (take * sizeof(T)).to_u64, false)
          dst += take
          count -= take
          skip = 0
        end
        decode_into_noskip(s, s_end, count, signed, dst)
      end

      # Number of values in the run whose header is at `s`.
      private def run_length(s : Pointer(UInt8), s_end : Pointer(UInt8)) : Int32
        raise FormatError.new("Unexpected EOF decoding ORC RLEv2") if s >= s_end
        b0 = s.value
        return (b0 & 0x07_u8).to_i32 + 3 if b0 < 0x40_u8
        raise FormatError.new("Truncated RLEv2 run header") if s + 1 >= s_end
        (((b0 & 0x01_u8).to_i32 << 8) | s[1].to_i32) + 1
      end

      # Returns the position after the last run read, which is only meaningful when `count`
      # ends at the end of a run.
      private def decode_into_noskip(
        s : Pointer(UInt8),
        s_end : Pointer(UInt8),
        count : Int32,
        signed : Bool,
        dst : Pointer(T),
      ) : Pointer(UInt8) forall T
        out_idx = 0
        fb_tbl = FB_TO_BW.to_unsafe

        while out_idx < count
          raise FormatError.new("Unexpected EOF decoding ORC RLEv2 (#{out_idx}/#{count})") if s >= s_end
          b0 = s.value
          s += 1
          enc_code = (b0 >> 6) & 0x03_u8
          rem = count - out_idx

          if enc_code == 1_u8
            # DIRECT (most common for categorical / random ints / dictionary indices)
            raise FormatError.new("Truncated RLEv2 DIRECT header") if s >= s_end
            b1 = s.value
            s += 1
            fb = ((b0 >> 1) & 0x1F_u8).to_i32
            bw = fb_tbl[fb]
            run_len = (((b0 & 0x01_u8).to_i32 << 8) | b1.to_i32) + 1
            take = Math.min(run_len, rem)
            s = unpack_direct_into(s, s_end, bw, run_len, take, signed, dst + out_idx)
            out_idx += take
          elsif enc_code == 3_u8
            # DELTA (most common for monotonic IDs, timestamps, constant lengths)
            raise FormatError.new("Truncated RLEv2 DELTA header") if s >= s_end
            b1 = s.value
            s += 1
            fb = ((b0 >> 1) & 0x1F_u8).to_i32
            bw = fb == 0 ? 0 : fb_tbl[fb]
            run_len = (((b0 & 0x01_u8).to_i32 << 8) | b1.to_i32) + 1

            base_u, s = read_uvarint_ptr(s, s_end)
            base = signed ? zigzag_decode(base_u) : base_u.to_i64!
            db_u, s = read_uvarint_ptr(s, s_end)
            delta_base = zigzag_decode(db_u)

            if bw == 0
              take = Math.min(run_len, rem)
              out_p = dst + out_idx
              if delta_base == 0_i64
                cv = cast_int(base, T)
                k = 0
                while k < take
                  out_p[k] = cv
                  k += 1
                end
              else
                v = base
                k = 0
                while k < take
                  out_p[k] = cast_int(v, T)
                  v = v &+ delta_base
                  k += 1
                end
              end
              out_idx += take
            else
              dst[out_idx] = cast_int(base, T)
              out_idx += 1
              cur = base &+ delta_base
              if run_len >= 2 && out_idx < count
                dst[out_idx] = cast_int(cur, T)
                out_idx += 1
              end
              if run_len > 2
                delta_cnt = run_len - 2
                take_d = Math.min(delta_cnt, count - out_idx)
                neg_dir = delta_base < 0_i64
                s = unpack_delta_into(s, s_end, bw, delta_cnt, take_d, cur, neg_dir, dst + out_idx)
                out_idx += take_d
              end
            end
          elsif enc_code == 0_u8
            # SHORT_REPEAT
            width = ((b0 >> 3) & 0x07_u8).to_i32 + 1
            repeat_cnt = (b0 & 0x07_u8).to_i32 + 3
            raise FormatError.new("Truncated RLEv2 SHORT_REPEAT") if s + width > s_end
            u = 0_u64
            k = 0
            while k < width
              u = (u << 8) | s[k].to_u64
              k += 1
            end
            s += width
            val = cast_int(signed ? zigzag_decode(u) : u.to_i64!, T)
            take = Math.min(repeat_cnt, rem)
            out_p = dst + out_idx
            k = 0
            while k < take
              out_p[k] = val
              k += 1
            end
            out_idx += take
          else
            # PATCHED_BASE
            raise FormatError.new("Truncated RLEv2 PATCHED_BASE header") if s + 3 > s_end
            b1 = s[0]
            b2 = s[1]
            b3 = s[2]
            s += 3

            fb = ((b0 >> 1) & 0x1F_u8).to_i32
            bw = fb_tbl[fb]
            run_len = (((b0 & 0x01_u8).to_i32 << 8) | b1.to_i32) + 1
            base_bw = ((b2 >> 5) & 0x07_u8).to_i32 + 1
            pw_fb = (b2 & 0x1F_u8).to_i32
            pw = fb_tbl[pw_fb]
            pgw = ((b3 >> 5) & 0x07_u8).to_i32 + 1
            pll = (b3 & 0x1F_u8).to_i32

            raise FormatError.new("Truncated RLEv2 PATCHED_BASE base") if s + base_bw > s_end
            first = s[0]
            is_neg = (first & 0x80_u8) != 0_u8
            base_u = (first & 0x7F_u8).to_u64
            k = 1
            while k < base_bw
              base_u = (base_u << 8) | s[k].to_u64
              k += 1
            end
            s += base_bw
            base = is_neg ? -(base_u.to_i64) : base_u.to_i64

            unpacked = StaticArray(UInt64, 512).new(0_u64)
            s = unpack_u64_into(s, s_end, bw, run_len, unpacked.to_unsafe)

            if pll > 0
              raise FormatError.new("Invalid RLEv2 PATCHED_BASE patch width (#{pgw} + #{pw} > 64)") if pgw + pw > 64
              patches = StaticArray(UInt64, 32).new(0_u64)
              # Patch entries are packed at the closest fixed bit width, not at pgw + pw.
              _, patch_entry_width = closest_fixed_bits(pgw + pw)
              s = unpack_u64_into(s, s_end, patch_entry_width, pll, patches.to_unsafe)
              patch_idx = 0
              patch_mask = pw >= 64 ? UInt64::MAX : ((1_u64 << pw) - 1_u64)
              k = 0
              while k < pll
                entry = patches.to_unsafe[k]
                gap = (entry >> pw).to_i32
                pval = entry & patch_mask
                patch_idx += gap
                if patch_idx < run_len
                  unpacked.to_unsafe[patch_idx] |= (pval << bw)
                end
                k += 1
              end
            end

            take = Math.min(run_len, rem)
            out_p = dst + out_idx
            up = unpacked.to_unsafe
            k = 0
            while k < take
              out_p[k] = cast_int(base &+ up[k].to_i64!, T)
              k += 1
            end
            out_idx += take
          end
        end
        s
      end

      @[AlwaysInline]
      private def cast_int(v : Int64, type : T.class) : T forall T
        {% if T == Int16 %}
          v.to_i16!
        {% elsif T == Int32 %}
          v.to_i32!
        {% else %}
          v
        {% end %}
      end

      @[AlwaysInline]
      private def unpack_direct_into(
        s : Pointer(UInt8),
        s_end : Pointer(UInt8),
        bw : Int32,
        run_len : Int32,
        take : Int32,
        signed : Bool,
        dst : Pointer(T),
      ) : Pointer(UInt8) forall T
        total_bytes = ((run_len.to_i64 * bw.to_i64 + 7_i64) >> 3).to_i32
        raise FormatError.new("Truncated RLEv2 bit-packed payload (need #{total_bytes} bytes)") if s + total_bytes > s_end
        s_next = s + total_bytes

        case bw
        when 4
          pairs = take >> 1
          if signed
            k = 0
            oi = 0
            while k < pairs
              b = s[k]
              u0 = (b >> 4).to_u64
              u1 = (b & 0x0F_u8).to_u64
              dst[oi] = cast_int(zigzag_decode(u0), T)
              dst[oi + 1] = cast_int(zigzag_decode(u1), T)
              k += 1
              oi += 2
            end
            if (take & 1) != 0
              u0 = (s[pairs] >> 4).to_u64
              dst[oi] = cast_int(zigzag_decode(u0), T)
            end
          else
            k = 0
            oi = 0
            while k < pairs
              b = s[k]
              dst[oi] = cast_int((b >> 4).to_i64, T)
              dst[oi + 1] = cast_int((b & 0x0F_u8).to_i64, T)
              k += 1
              oi += 2
            end
            if (take & 1) != 0
              dst[oi] = cast_int((s[pairs] >> 4).to_i64, T)
            end
          end
        when 8
          if signed
            k = 0
            while k < take
              dst[k] = cast_int(zigzag_decode(s[k].to_u64), T)
              k += 1
            end
          else
            k = 0
            while k < take
              dst[k] = cast_int(s[k].to_i64, T)
              k += 1
            end
          end
        when 16
          if signed
            k = 0
            p = s
            while k < take
              u = (p[0].to_u64 << 8) | p[1].to_u64
              dst[k] = cast_int(zigzag_decode(u), T)
              p += 2
              k += 1
            end
          else
            k = 0
            p = s
            while k < take
              u = (p[0].to_u64 << 8) | p[1].to_u64
              dst[k] = cast_int(u.to_i64!, T)
              p += 2
              k += 1
            end
          end
        when 32
          if signed
            k = 0
            p = s
            while k < take
              u = (p[0].to_u64 << 24) | (p[1].to_u64 << 16) | (p[2].to_u64 << 8) | p[3].to_u64
              dst[k] = cast_int(zigzag_decode(u), T)
              p += 4
              k += 1
            end
          else
            k = 0
            p = s
            while k < take
              u = (p[0].to_u64 << 24) | (p[1].to_u64 << 16) | (p[2].to_u64 << 8) | p[3].to_u64
              dst[k] = cast_int(u.to_i64!, T)
              p += 4
              k += 1
            end
          end
        when 64
          k = 0
          p = s
          while k < take
            u = (p[0].to_u64 << 56) | (p[1].to_u64 << 48) | (p[2].to_u64 << 40) | (p[3].to_u64 << 32) |
                (p[4].to_u64 << 24) | (p[5].to_u64 << 16) | (p[6].to_u64 << 8) | p[7].to_u64
            dst[k] = cast_int(signed ? zigzag_decode(u) : u.to_i64!, T)
            p += 8
            k += 1
          end
        else
          # General bit-width (1..56): 64-bit MSB bit accumulator
          mask = (1_u64 << bw) - 1_u64
          acc = 0_u64
          bits = 0
          p = s
          if signed
            k = 0
            while k < take
              while bits < bw
                acc = (acc << 8) | p.value.to_u64
                p += 1
                bits += 8
              end
              bits -= bw
              u = (acc >> bits) & mask
              dst[k] = cast_int(zigzag_decode(u), T)
              k += 1
            end
          else
            k = 0
            while k < take
              while bits < bw
                acc = (acc << 8) | p.value.to_u64
                p += 1
                bits += 8
              end
              bits -= bw
              u = (acc >> bits) & mask
              dst[k] = cast_int(u.to_i64!, T)
              k += 1
            end
          end
        end

        s_next
      end

      @[AlwaysInline]
      private def unpack_delta_into(
        s : Pointer(UInt8),
        s_end : Pointer(UInt8),
        bw : Int32,
        delta_cnt : Int32,
        take : Int32,
        cur : Int64,
        neg_dir : Bool,
        dst : Pointer(T),
      ) : Pointer(UInt8) forall T
        total_bytes = ((delta_cnt.to_i64 * bw.to_i64 + 7_i64) >> 3).to_i32
        raise FormatError.new("Truncated RLEv2 DELTA bit-packed payload (need #{total_bytes} bytes)") if s + total_bytes > s_end
        s_next = s + total_bytes
        c = cur

        if bw == 64
          p = s
          k = 0
          while k < take
            d = (p[0].to_u64 << 56) | (p[1].to_u64 << 48) | (p[2].to_u64 << 40) | (p[3].to_u64 << 32) |
                (p[4].to_u64 << 24) | (p[5].to_u64 << 16) | (p[6].to_u64 << 8) | p[7].to_u64
            c = neg_dir ? (c &- d.to_i64!) : (c &+ d.to_i64!)
            dst[k] = cast_int(c, T)
            p += 8
            k += 1
          end
          return s_next
        end

        mask = (1_u64 << bw) - 1_u64
        acc = 0_u64
        bits = 0
        p = s
        if neg_dir
          k = 0
          while k < take
            while bits < bw
              acc = (acc << 8) | p.value.to_u64
              p += 1
              bits += 8
            end
            bits -= bw
            d = (acc >> bits) & mask
            c = c &- d.to_i64!
            dst[k] = cast_int(c, T)
            k += 1
          end
        else
          k = 0
          while k < take
            while bits < bw
              acc = (acc << 8) | p.value.to_u64
              p += 1
              bits += 8
            end
            bits -= bw
            d = (acc >> bits) & mask
            c = c &+ d.to_i64!
            dst[k] = cast_int(c, T)
            k += 1
          end
        end

        s_next
      end

      @[AlwaysInline]
      private def unpack_u64_into(
        s : Pointer(UInt8),
        s_end : Pointer(UInt8),
        bw : Int32,
        count : Int32,
        dst : Pointer(UInt64),
      ) : Pointer(UInt8)
        return s if count == 0
        total_bytes = ((count.to_i64 * bw.to_i64 + 7_i64) >> 3).to_i32
        raise FormatError.new("Truncated RLEv2 bit-packed payload (need #{total_bytes} bytes)") if s + total_bytes > s_end
        s_next = s + total_bytes

        if bw == 64
          p = s
          k = 0
          while k < count
            dst[k] = (p[0].to_u64 << 56) | (p[1].to_u64 << 48) | (p[2].to_u64 << 40) | (p[3].to_u64 << 32) |
                     (p[4].to_u64 << 24) | (p[5].to_u64 << 16) | (p[6].to_u64 << 8) | p[7].to_u64
            p += 8
            k += 1
          end
          return s_next
        end

        if bw <= 56
          mask = (1_u64 << bw) - 1_u64
          acc = 0_u64
          bits = 0
          p = s
          k = 0
          while k < count
            while bits < bw
              acc = (acc << 8) | p.value.to_u64
              p += 1
              bits += 8
            end
            bits -= bw
            dst[k] = (acc >> bits) & mask
            k += 1
          end
        else
          # Rare case: PATCHED_BASE patch width `pgw + pw` in 57..63 bits
          p = s
          acc = 0_u64
          bits_in_acc = 0
          k = 0
          while k < count
            val = 0_u64
            need = bw
            while need > 0
              if bits_in_acc == 0
                acc = p.value.to_u64
                p += 1
                bits_in_acc = 8
              end
              take = Math.min(need, bits_in_acc)
              bits_in_acc -= take
              chunk = (acc >> bits_in_acc) & ((1_u64 << take) - 1_u64)
              val = (val << take) | chunk
              need -= take
            end
            dst[k] = val
            k += 1
          end
        end

        s_next
      end

      @[AlwaysInline]
      private def read_uvarint_ptr(s : Pointer(UInt8), s_end : Pointer(UInt8)) : {UInt64, Pointer(UInt8)}
        u = 0_u64
        shift = 0
        p = s
        loop do
          raise FormatError.new("Unexpected EOF reading RLEv2 varint") if p >= s_end
          b = p.value
          p += 1
          u |= ((b & 0x7F_u8).to_u64 << shift)
          return {u, p} if (b & 0x80_u8) == 0_u8
          shift += 7
          raise FormatError.new("RLEv2 varint overflow") if shift >= 64
        end
      end

      private def check_no_signed_overflow?(a : Int64, b : Int64, diff : Int64) : Bool
        # True iff (b - a) did not overflow Int64
        ((b ^ a) & (b ^ diff)) >= 0
      end

      private def can_encode_monotonic_delta?(values : Slice(Int64) | Array(Int64), offset : Int32, length : Int32) : Bool
        d0 = values[offset + 1] &- values[offset]
        return false unless check_no_signed_overflow?(values[offset], values[offset + 1], d0)
        return false if d0 == 0_i64 # mixed direction ambiguity if first delta is 0

        inc = d0 > 0_i64
        (2...length).each do |k|
          a = values[offset + k - 1]
          b = values[offset + k]
          diff = b &- a
          return false unless check_no_signed_overflow?(a, b, diff)
          if inc
            return false if diff < 0_i64
          else
            return false if diff > 0_i64
          end
        end
        true
      end

      private def pack_bits(io : IO, bw : Int32, count : Int32, & : Int32 -> UInt64) : Nil
        return if count == 0 || bw == 0
        out_buf = uninitialized StaticArray(UInt8, 4096)
        ob = out_buf.to_unsafe
        ob_pos = 0
        acc = 0_u64
        bits_in_acc = 0
        mask = bw >= 64 ? UInt64::MAX : ((1_u64 << bw) - 1_u64)

        if bw == 64
          count.times do |k|
            v = yield k
            if ob_pos + 8 > 4096
              io.write(Bytes.new(ob, ob_pos))
              ob_pos = 0
            end
            8.times do |j|
              ob[ob_pos] = ((v >> (56 - j * 8)) & 0xFF_u64).to_u8
              ob_pos += 1
            end
          end
        elsif bw == 8
          count.times do |k|
            if ob_pos == 4096
              io.write(Bytes.new(ob, ob_pos))
              ob_pos = 0
            end
            ob[ob_pos] = ((yield k) & 0xFF_u64).to_u8
            ob_pos += 1
          end
        elsif bw == 4
          pairs = count >> 1
          p = 0
          while p < pairs
            k = p << 1
            if ob_pos == 4096
              io.write(Bytes.new(ob, ob_pos))
              ob_pos = 0
            end
            ob[ob_pos] = ((((yield k) & 0x0F_u64) << 4) | ((yield(k + 1)) & 0x0F_u64)).to_u8
            ob_pos += 1
            p += 1
          end
          if (count & 1) != 0
            if ob_pos == 4096
              io.write(Bytes.new(ob, ob_pos))
              ob_pos = 0
            end
            ob[ob_pos] = (((yield(count - 1)) & 0x0F_u64) << 4).to_u8
            ob_pos += 1
          end
        else
          count.times do |k|
            v = (yield k) & mask
            rem_bits = bw
            while rem_bits > 0
              space = 64 - bits_in_acc
              take = Math.min(rem_bits, space)
              shift = rem_bits - take
              part = (v >> shift) & (take >= 64 ? UInt64::MAX : ((1_u64 << take) - 1_u64))
              acc = (acc << take) | part
              bits_in_acc += take
              rem_bits -= take
              while bits_in_acc >= 8
                bits_in_acc -= 8
                if ob_pos == 4096
                  io.write(Bytes.new(ob, ob_pos))
                  ob_pos = 0
                end
                ob[ob_pos] = ((acc >> bits_in_acc) & 0xFF_u64).to_u8
                ob_pos += 1
                acc &= (bits_in_acc == 0 ? 0_u64 : ((1_u64 << bits_in_acc) - 1_u64))
              end
            end
          end
          if bits_in_acc > 0
            if ob_pos == 4096
              io.write(Bytes.new(ob, ob_pos))
              ob_pos = 0
            end
            ob[ob_pos] = ((acc << (8 - bits_in_acc)) & 0xFF_u64).to_u8
            ob_pos += 1
          end
        end

        io.write(Bytes.new(ob, ob_pos)) if ob_pos > 0
      end
    end

    # ORC Timestamp helpers (epoch = 2015-01-01 00:00:00 UTC).
    #
    # ```
    # unix_ns = 1_700_000_000_123_456_789_i64
    # orc_sec, nanos = Arrow::ORC::TimestampCodec.split_unix_nanos(unix_ns)
    # encoded_nanos = Arrow::ORC::TimestampCodec.encode_nanos(nanos)
    # restored_nanos = Arrow::ORC::TimestampCodec.decode_nanos(encoded_nanos)
    # Arrow::ORC::TimestampCodec.combine_to_unix_nanos(orc_sec, restored_nanos) == unix_ns # => true
    # ```
    module TimestampCodec
      extend self

      # Unix timestamp in seconds corresponding to the ORC epoch (`2015-01-01 00:00:00 UTC`).
      ORC_EPOCH_SECONDS = 1_420_070_400_i64

      # :nodoc:
      POW10 = StaticArray(Int64, 9).new do |i|
        v = 1_i64
        i.times { v *= 10_i64 }
        v
      end

      # Encodes a nanosecond fractional component (`0..999_999_999`) using ORC's
      # trailing-zero compression in the low 3 bits.
      def encode_nanos(nanos : Int32) : Int64
        return 0_i64 if nanos == 0
        zeros = 0
        return nanos.to_i64 << 3 if nanos < 0
        val = nanos.to_i64
        while val % 10_i64 == 0_i64 && zeros < 7
          val //= 10_i64
          zeros += 1
        end
        if zeros >= 2
          (val << 3) | (zeros - 1).to_i64
        else
          (nanos.to_i64 << 3)
        end
      end

      # Decodes an ORC-encoded nanosecond value back into raw nanoseconds (`0..999_999_999`).
      def decode_nanos(encoded : Int64) : Int32
        zeros = (encoded & 0x07_i64).to_i32
        val = encoded >> 3
        val = val &* POW10[zeros + 1] if zeros != 0
        # arrow-orc 1.0.0 stored up to 1_999_999_999 for values before 1970.
        raise FormatError.new("Invalid ORC timestamp nanoseconds: #{val}") if val.abs >= 2_000_000_000_i64
        val.to_i32
      end

      # Splits Unix epoch nanoseconds `unix_ns` into `{orc_seconds_since_2015, nanos}`
      # with `nanos` always in `0..999_999_999`.
      def split_unix_nanos(unix_ns : Int64) : {Int64, Int32}
        secs = unix_ns >= 0 ? (unix_ns // 1_000_000_000_i64) : ((unix_ns - 999_999_999_i64) // 1_000_000_000_i64)
        ns = (unix_ns - secs * 1_000_000_000_i64).to_i32
        {secs - ORC_EPOCH_SECONDS, ns}
      end

      # Combines `orc_secs` (seconds relative to `ORC_EPOCH_SECONDS`) and `nanos`
      # back into signed Unix epoch nanoseconds.
      def combine_to_unix_nanos(orc_secs : Int64, nanos : Int32) : Int64
        (orc_secs + ORC_EPOCH_SECONDS) * 1_000_000_000_i64 + nanos.to_i64
      end

      # Splits `raw` (in `unit` since the Unix epoch) into the `{seconds, nanos}`
      # pair stored by ORC: seconds relative to `ORC_EPOCH_SECONDS` and
      # nanoseconds ready for `encode_nanos`.
      #
      # ORC readers subtract one second from pre-1970 values whose nanoseconds
      # exceed 999_999, so such values are stored one second higher. That is
      # ambiguous within the last second before 1970, where (like Arrow C++)
      # the nanoseconds are stored negative instead.
      def split_timestamp(raw : Int64, unit : Arrow::TimeUnit) : {Int64, Int32}
        per_sec = units_per_second(unit)
        secs = raw // per_sec
        nanos = ((raw % per_sec) * (1_000_000_000_i64 // per_sec)).to_i32
        if secs < 0 && nanos > 999_999
          secs += 1
          nanos -= 1_000_000_000 if secs == 0
        end
        {secs - ORC_EPOCH_SECONDS, nanos}
      end

      # Combines stored ORC `seconds` (relative to `epoch`) and decoded `nanos`
      # into a timestamp in `unit`, truncating towards negative infinity.
      #
      # `floor_seconds` selects the pre-1970 convention of files written by
      # arrow-orc 1.0.0, and `location` is the writer timezone whose wall clock
      # the value denotes (`nil` for UTC).
      #
      # Writers truncate the seconds of values before 1970 if there are more than
      # `borrow_above` nanoseconds: those of ORC from a millisecond on, and Trino from a
      # microsecond on, if they have no timezone.
      def join_timestamp(
        seconds : Int64,
        nanos : Int32,
        unit : Arrow::TimeUnit,
        epoch : Int64 = ORC_EPOCH_SECONDS,
        floor_seconds : Bool = false,
        location : Time::Location? = nil,
        borrow_above : Int32 = 999_999,
      ) : Int64
        secs = seconds + epoch
        secs -= 1 if !floor_seconds && secs < 0 && nanos > borrow_above
        secs += location.lookup(secs).offset if location
        per_sec = units_per_second(unit)
        sub = nanos.to_i64 // (1_000_000_000_i64 // per_sec)
        # Borrow a second so the multiplication cannot overflow for in-range negative values.
        if secs < 0 && sub > 0
          (secs + 1) * per_sec + (sub - per_sec)
        else
          secs * per_sec + sub
        end
      end

      @[AlwaysInline]
      private def units_per_second(unit : Arrow::TimeUnit) : Int64
        case unit
        when .second?      then 1_i64
        when .millisecond? then 1_000_i64
        when .microsecond? then 1_000_000_i64
        else                    1_000_000_000_i64
        end
      end
    end
  end
end
