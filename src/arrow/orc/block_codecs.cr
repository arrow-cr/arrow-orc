module Arrow
  module ORC
    # Raw LZ4 blocks (without the LZ4 frame format).
    module Lz4Block
      extend self

      # Number of entries in the match table given to `#compress`.
      HASH_SIZE = 1 << 14

      private MIN_MATCH     =      4
      private LAST_LITERALS =      5
      private MATCH_LIMIT   =     12
      private MAX_OFFSET    = 65_535

      # Largest possible size of the block for `size` input bytes.
      def max_compressed_size(size : Int32) : Int32
        size + size // 255 + 16
      end

      # Compresses `src` into `dst`, which must hold `max_compressed_size` bytes,
      # and returns the compressed size. `table` is scratch space.
      def compress(src : Bytes, dst : Pointer(UInt8), table : Slice(Int32)) : Int32
        raise ArgumentError.new("LZ4 match table must have #{HASH_SIZE} entries") if table.size != HASH_SIZE
        input = src.to_unsafe
        size = src.size
        output = dst
        anchor = 0
        if size > MATCH_LIMIT
          table.fill(-1)
          entries = table.to_unsafe
          limit = size - MATCH_LIMIT
          pos = 0
          misses = 0
          while pos <= limit
            word = BlockCopy.read32(input + pos)
            slot = (word &* 2_654_435_761_u32) >> 18
            candidate = entries[slot]
            entries[slot] = pos
            if candidate < 0 || pos - candidate > MAX_OFFSET || BlockCopy.read32(input + candidate) != word
              # Move faster through data that does not compress.
              misses += 1
              pos += 1 + (misses >> 6)
              next
            end
            misses = 0
            while pos > anchor && candidate > 0 && input[pos - 1] == input[candidate - 1]
              pos -= 1
              candidate -= 1
            end
            length = MIN_MATCH + BlockCopy.common_length(input + pos + MIN_MATCH, input + candidate + MIN_MATCH, size - LAST_LITERALS - pos - MIN_MATCH)
            output = write_sequence(output, input + anchor, pos - anchor, pos - candidate, length)
            pos += length
            anchor = pos
          end
        end
        output = write_sequence(output, input + anchor, size - anchor, 0, 0)
        (output - dst).to_i32
      end

      # Decompresses `src` into the `capacity` bytes at `dst` and returns the
      # decompressed size. Raises `FormatError` if `src` is corrupt or too large.
      def decompress(src : Bytes, dst : Pointer(UInt8), capacity : Int32) : Int32
        input = src.to_unsafe
        size = src.size
        pos = 0
        written = 0
        while pos < size
          token = input[pos]
          pos += 1
          literals = (token >> 4).to_i32
          literals, pos = extend_length(input, pos, size, literals) if literals == 15
          corrupt! if literals > size - pos || literals > capacity - written
          (dst + written).copy_from(input + pos, literals)
          pos += literals
          written += literals
          break if pos == size

          corrupt! if size - pos < 2
          offset = input[pos].to_i32 | (input[pos + 1].to_i32 << 8)
          pos += 2
          length = (token & 15).to_i32
          length, pos = extend_length(input, pos, size, length) if length == 15
          length += MIN_MATCH
          corrupt! if offset == 0 || offset > written || length > capacity - written
          BlockCopy.copy_match(dst + written, offset, length)
          written += length
        end
        written
      end

      private def write_sequence(output : Pointer(UInt8), literals : Pointer(UInt8), count : Int32, offset : Int32, length : Int32) : Pointer(UInt8)
        token = output
        output += 1
        token.value = (Math.min(count, 15) << 4).to_u8
        output = write_length(output, count - 15) if count >= 15
        output.copy_from(literals, count)
        output += count
        return output if length == 0
        output[0] = offset.to_u8!
        output[1] = (offset >> 8).to_u8!
        output += 2
        extra = length - MIN_MATCH
        token.value |= Math.min(extra, 15).to_u8
        extra >= 15 ? write_length(output, extra - 15) : output
      end

      private def write_length(output : Pointer(UInt8), rest : Int32) : Pointer(UInt8)
        while rest >= 255
          output.value = 255_u8
          output += 1
          rest -= 255
        end
        output.value = rest.to_u8
        output + 1
      end

      private def extend_length(input : Pointer(UInt8), pos : Int32, size : Int32, length : Int32) : {Int32, Int32}
        loop do
          corrupt! if pos >= size
          byte = input[pos]
          pos += 1
          length += byte
          break if byte != 255
        end
        {length, pos}
      end

      private def corrupt! : NoReturn
        raise FormatError.new("Corrupt LZ4 block")
      end
    end

    # Raw LZO1X blocks.
    module LzoBlock
      extend self

      # Number of entries in the match table given to `#compress`.
      HASH_SIZE = 1 << 14

      private MIN_MATCH     =      4
      private LAST_LITERALS =      5
      private MATCH_LIMIT   =     12
      private MAX_OFFSET    = 0xBFFF
      private END_MARKER    = Bytes[0x11, 0, 0]

      # Largest possible size of the block for `size` input bytes.
      def max_compressed_size(size : Int32) : Int32
        size + size // 255 + 16
      end

      # Compresses `src` into `dst`, which must hold `max_compressed_size` bytes,
      # and returns the compressed size. `table` is scratch space.
      #
      # The codes 0 to 15 are only used for literals. Some decompressors, including that
      # of ORC C++, mix up their other two meanings.
      def compress(src : Bytes, dst : Pointer(UInt8), table : Slice(Int32)) : Int32
        raise ArgumentError.new("LZO match table must have #{HASH_SIZE} entries") if table.size != HASH_SIZE
        return 0 if src.empty?
        input = src.to_unsafe
        size = src.size
        output = dst
        anchor = 0
        if size > MATCH_LIMIT
          table.fill(-1)
          entries = table.to_unsafe
          limit = size - MATCH_LIMIT
          pos = 0
          misses = 0
          while pos <= limit
            word = BlockCopy.read32(input + pos)
            slot = (word &* 2_654_435_761_u32) >> 18
            candidate = entries[slot]
            entries[slot] = pos
            if candidate < 0 || pos - candidate > MAX_OFFSET || BlockCopy.read32(input + candidate) != word
              # Move faster through data that does not compress.
              misses += 1
              pos += 1 + (misses >> 6)
              next
            end
            misses = 0
            while pos > anchor && candidate > 0 && input[pos - 1] == input[candidate - 1]
              pos -= 1
              candidate -= 1
            end
            length = MIN_MATCH + BlockCopy.common_length(input + pos + MIN_MATCH, input + candidate + MIN_MATCH, size - LAST_LITERALS - pos - MIN_MATCH)
            output = write_literals(output, input + anchor, pos - anchor, anchor == 0)
            output = write_match(output, pos - candidate, length)
            pos += length
            anchor = pos
          end
        end
        output = write_literals(output, input + anchor, size - anchor, anchor == 0)
        output.copy_from(END_MARKER.to_unsafe, END_MARKER.size)
        (output - dst).to_i32 + END_MARKER.size
      end

      private def write_literals(output : Pointer(UInt8), literals : Pointer(UInt8), count : Int32, first : Bool) : Pointer(UInt8)
        if first && count < 238
          output.value = (count + 17).to_u8
          output += 1
        elsif count < 4
          # Up to 3 literals are counted in the last two bits of the match before them.
          (output - 2).value |= count.to_u8
        elsif count <= 18
          output.value = (count - 3).to_u8
          output += 1
        else
          output.value = 0_u8
          output = write_length(output + 1, count - 18)
        end
        output.copy_from(literals, count)
        output + count
      end

      private def write_match(output : Pointer(UInt8), offset : Int32, length : Int32) : Pointer(UInt8)
        if length <= 8 && offset <= 0x800
          output[0] = ((length - 1) << 5 | ((offset - 1) & 7) << 2).to_u8
          output[1] = ((offset - 1) >> 3).to_u8
          return output + 2
        end
        if offset <= 0x4000
          output = write_code(output, 0x20, length - 2, 31)
          offset -= 1
        else
          output = write_code(output, offset < 0x8000 ? 0x10 : 0x18, length - 2, 7)
        end
        output[0] = (offset << 2).to_u8!
        output[1] = (offset >> 6).to_u8!
        output + 2
      end

      private def write_code(output : Pointer(UInt8), code : Int32, length : Int32, longest : Int32) : Pointer(UInt8)
        if length <= longest
          output.value = (code | length).to_u8
          return output + 1
        end
        output.value = code.to_u8
        write_length(output + 1, length - longest)
      end

      # Writes `rest`, which is more than 0, as zeros for 255 each and a last byte.
      private def write_length(output : Pointer(UInt8), rest : Int32) : Pointer(UInt8)
        while rest > 255
          output.value = 0_u8
          output += 1
          rest -= 255
        end
        output.value = rest.to_u8
        output + 1
      end

      # Decompresses `src` into the `capacity` bytes at `dst` and returns the
      # decompressed size. Raises `FormatError` if `src` is corrupt or too large.
      def decompress(src : Bytes, dst : Pointer(UInt8), capacity : Int32) : Int32
        input = src.to_unsafe
        size = src.size
        pos = 0
        written = 0
        # Compressors may concatenate blocks, each with its own end marker.
        while pos < size
          first = true
          previous = 0
          loop do
            corrupt! if pos >= size
            command = input[pos].to_i32
            pos += 1
            # A match at the least distance of its kind is the end marker instead.
            break if command == 0x11 && size - pos >= 2 && input[pos] == 0 && input[pos + 1] == 0
            length = 0
            offset = 0

            if command < 0x10
              if previous == 0
                literals = command
                literals, pos = extend_length(input, pos, size, 15) if literals == 0
                literals += 3
              else
                corrupt! if pos >= size
                offset = (command >> 2) | (input[pos].to_i32 << 2)
                pos += 1
                literals = command & 3
                if previous <= 3
                  length = 2
                else
                  length = 3
                  offset += 0x800
                end
                offset += 1
              end
            elsif first
              literals = command - 17
              corrupt! if literals < 0
            elsif command < 0x40
              if command < 0x20
                length = command & 7
                length, pos = extend_length(input, pos, size, 7) if length == 0
                offset = (command & 8) == 0 ? 0x4000 : 0x8000
              else
                length = command & 31
                length, pos = extend_length(input, pos, size, 31) if length == 0
                offset = 1
              end
              length += 2
              corrupt! if size - pos < 2
              trailer = input[pos].to_i32 | (input[pos + 1].to_i32 << 8)
              pos += 2
              offset += trailer >> 2
              literals = trailer & 3
            else
              corrupt! if pos >= size
              length = (command >> 5) + 1
              offset = (((command >> 2) & 7) | (input[pos].to_i32 << 3)) + 1
              pos += 1
              literals = command & 3
            end
            first = false

            if length > 0
              corrupt! if offset > written || length > capacity - written
              BlockCopy.copy_match(dst + written, offset, length)
              written += length
            end
            corrupt! if literals > size - pos || literals > capacity - written
            (dst + written).copy_from(input + pos, literals)
            pos += literals
            written += literals
            previous = literals
          end
          pos += 2
        end
        written
      end

      private def extend_length(input : Pointer(UInt8), pos : Int32, size : Int32, length : Int32) : {Int32, Int32}
        loop do
          corrupt! if pos >= size
          byte = input[pos]
          pos += 1
          return {length + byte, pos} if byte != 0
          length += 255
        end
      end

      private def corrupt! : NoReturn
        raise FormatError.new("Corrupt LZO block")
      end
    end

    # :nodoc:
    module BlockCopy
      def self.common_length(a : Pointer(UInt8), b : Pointer(UInt8), limit : Int32) : Int32
        count = 0
        while count + 8 <= limit
          diff = read64(a + count) ^ read64(b + count)
          return count + (diff.trailing_zeros_count >> 3).to_i32 if diff != 0
          count += 8
        end
        while count < limit && a[count] == b[count]
          count += 1
        end
        count
      end

      @[AlwaysInline]
      def self.read32(ptr : Pointer(UInt8)) : UInt32
        value = uninitialized UInt32
        pointerof(value).as(Pointer(UInt8)).copy_from(ptr, 4)
        value
      end

      @[AlwaysInline]
      def self.read64(ptr : Pointer(UInt8)) : UInt64
        value = uninitialized UInt64
        pointerof(value).as(Pointer(UInt8)).copy_from(ptr, 8)
        value
      end

      # Copies `length` bytes from `offset` bytes before `dst`, repeating the
      # copied bytes if the ranges overlap.
      @[AlwaysInline]
      def self.copy_match(dst : Pointer(UInt8), offset : Int32, length : Int32) : Nil
        src = dst - offset
        if offset >= length
          dst.copy_from(src, length)
        elsif offset == 1
          Slice.new(dst, length).fill(src.value)
        else
          # Each pass doubles the number of bytes that can be copied at once.
          done = 0
          available = offset
          while done < length
            count = Math.min(available, length - done)
            (dst + done).copy_from(src, count)
            done += count
            available += count
          end
        end
      end
    end
  end
end
