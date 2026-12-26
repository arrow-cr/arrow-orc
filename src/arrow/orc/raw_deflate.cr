require "compress/deflate"

module Arrow
  module ORC
    @[Link("z")]
    private lib LibZReset
      fun inflateReset(stream : LibZ::ZStream*) : LibZ::Error
    end

    # :nodoc:
    # Growable byte buffer outside the GC heap, which can be written to like an `IO`.
    class RawBuffer < IO
      getter size : Int32 = 0
      getter capacity : Int32 = 0
      @ptr : Pointer(UInt8) = Pointer(UInt8).null

      def to_unsafe : Pointer(UInt8)
        @ptr
      end

      def to_slice : Bytes
        Bytes.new(@ptr, @size)
      end

      def read(slice : Bytes)
        raise IO::Error.new("Not readable")
      end

      def write(slice : Bytes) : Nil
        append(slice)
      end

      def write_byte(byte : UInt8) : Nil
        reserve(1).value = byte
        @size += 1
      end

      def clear : Nil
        @size = 0
      end

      # Makes room for `extra` bytes after `#size` and returns their address.
      def reserve(extra : Int32) : Pointer(UInt8)
        needed = @size.to_i64 + extra
        raise FormatError.new("ORC stream exceeds #{Int32::MAX} bytes") if needed > Int32::MAX
        if needed > @capacity
          grown = Math.min(Math.max(needed, @capacity.to_i64 * 2), Int32::MAX.to_i64)
          ptr = LibC.realloc(@ptr.as(Void*), grown)
          raise FormatError.new("Out of memory for an ORC stream of #{needed} bytes") if ptr.null?
          @ptr = ptr.as(Pointer(UInt8))
          @capacity = grown.to_i32
        end
        @ptr + @size
      end

      def advance(count : Int32) : Nil
        @size += count
      end

      def append(bytes : Bytes) : Nil
        reserve(bytes.size).copy_from(bytes.to_unsafe, bytes.size)
        @size += bytes.size
      end

      # Frees the memory if it is larger than `limit` bytes.
      def trim(limit : Int32) : Nil
        free if @capacity > limit
      end

      def finalize
        free
      end

      # Frees the memory. The buffer is empty afterwards.
      def free : Nil
        LibC.free(@ptr.as(Void*))
        @ptr = Pointer(UInt8).null
        @capacity = @size = 0
      end
    end

    # :nodoc:
    # Raw RFC 1951 blocks, compressed by a zlib state that is reused between blocks.
    class RawDeflate
      @deflate = LibZ::ZStream.new
      @deflating = false
      @inflate = LibZ::ZStream.new
      @inflating = false

      # Appends the compressed form of `src` to `dst`.
      def compress(src : Bytes, dst : RawBuffer) : Nil
        start_deflate
        stream = pointerof(@deflate)
        stream.value.next_in = src.to_unsafe
        stream.value.avail_in = src.size.to_u32
        step = src.size + (src.size >> 10) + 64
        loop do
          stream.value.next_out = dst.reserve(step)
          stream.value.avail_out = step.to_u32
          status = LibZ.deflate(stream, LibZ::Flush::FINISH)
          dst.advance(step - stream.value.avail_out.to_i32)
          break if status.stream_end?
          raise FormatError.new("ORC zlib deflate failed: #{status}") unless status.ok? || status.buf_error?
        end
      end

      # Appends the decompressed form of `src` to `dst`, raising `FormatError` if
      # it is corrupt or larger than `limit` bytes.
      def decompress(src : Bytes, dst : RawBuffer, limit : Int32) : Nil
        start_inflate
        stream = pointerof(@inflate)
        stream.value.next_in = src.to_unsafe
        stream.value.avail_in = src.size.to_u32
        written = 0
        # Room for an ordinary ratio, more if that turns out to be too little.
        room = Math.min(limit.to_i64, Math.max(src.size.to_i64 * 8, 4096_i64)).to_i32
        loop do
          room = Math.min(room, limit - written)
          stream.value.next_out = dst.reserve(room)
          stream.value.avail_out = room.to_u32
          status = LibZ.inflate(stream, LibZ::Flush::NO_FLUSH)
          produced = room - stream.value.avail_out.to_i32
          dst.advance(produced)
          written += produced
          break if status.stream_end?
          full = stream.value.avail_out == 0
          raise FormatError.new("ORC zlib inflate failed: #{status}") unless full && (status.ok? || status.buf_error?)
          # The end marker may still follow a block of exactly `limit` bytes.
          raise FormatError.new("ORC zlib chunk is larger than the #{limit} byte compression block") if room == 0
          room = room < 1 << 30 ? room * 2 : room
        end
      end

      def finalize
        LibZ.deflateEnd(pointerof(@deflate)) if @deflating
        LibZ.inflateEnd(pointerof(@inflate)) if @inflating
      end

      private def start_deflate : Nil
        status = if @deflating
                   LibZ.deflateReset(pointerof(@deflate))
                 else
                   LibZ.deflateInit2(pointerof(@deflate), 1, LibZ::Z_DEFLATED, -LibZ::MAX_BITS, LibZ::DEF_MEM_LEVEL,
                     Compress::Deflate::Strategy::DEFAULT.value, LibZ.zlibVersion, sizeof(LibZ::ZStream))
                 end
        raise FormatError.new("Cannot start zlib: #{status}") unless status.ok?
        @deflating = true
      end

      private def start_inflate : Nil
        status = if @inflating
                   LibZReset.inflateReset(pointerof(@inflate))
                 else
                   LibZ.inflateInit2(pointerof(@inflate), -LibZ::MAX_BITS, LibZ.zlibVersion, sizeof(LibZ::ZStream))
                 end
        raise FormatError.new("Cannot start zlib: #{status}") unless status.ok?
        @inflating = true
      end
    end
  end
end
