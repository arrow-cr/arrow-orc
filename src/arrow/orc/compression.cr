require "arrow-array"
require "compress/deflate"
require "snappy"
require "sync"
require "./proto"

module Arrow
  module ORC
    # :nodoc:
    # Reusable thread-safe scratch pool for ORC Snappy/Zlib compression & decompression.
    class CompressionScratch
      MAX_POOLED = 16
      @@mutex = Sync::Mutex.new
      @@pool = [] of CompressionScratch

      property snappy_ht : Slice(UInt16)? = nil
      property comp_buf : Bytes = Bytes.empty
      @zlib_io : IO::Memory? = nil

      def self.acquire : CompressionScratch
        @@mutex.synchronize { @@pool.pop? } || new
      end

      def release : Nil
        if io = @zlib_io
          if io.bytesize > 4 * 1024 * 1024
            @zlib_io = nil
          else
            io.clear
          end
        end
        @comp_buf = Bytes.empty if @comp_buf.size > 4 * 1024 * 1024
        @@mutex.synchronize do
          @@pool << self if @@pool.size < MAX_POOLED
        end
      end

      def compress_snappy(raw : Bytes) : Bytes
        bound = ::Snappy.max_compressed_length(raw.size)
        if @comp_buf.size < bound
          @comp_buf = Bytes.new(Math.max(bound, @comp_buf.size * 2))
        end
        ht = @snappy_ht ||= Slice(UInt16).new(::Snappy::HASH_SIZE, 0_u16)
        written = ::Snappy.compress_into(raw, @comp_buf.to_unsafe, ht)
        @comp_buf[0, written]
      rescue ex : ::Snappy::Error
        raise FormatError.new(ex.message)
      end

      def compress_zlib(raw : Bytes) : Bytes
        io = @zlib_io ||= IO::Memory.new(raw.size)
        io.clear
        Compress::Deflate::Writer.open(io, level: 1) { |w| w.write(raw) }
        io.to_slice
      rescue ex : Compress::Deflate::Error
        raise FormatError.new("ORC zlib deflate failed: #{ex.message}")
      end

      def decompress_zlib_into(compressed : Bytes, io : IO::Memory) : Nil
        return if compressed.empty?
        Compress::Deflate::Reader.open(IO::Memory.new(compressed, writable: false)) { |r| IO.copy(r, io) }
      rescue ex : Compress::Deflate::Error
        raise FormatError.new("ORC zlib inflate failed: #{ex.message}")
      end
    end

    # Apache ORC v0.12 compression chunk codec (`NONE`, `ZLIB`, `SNAPPY`).
    #
    # Compressed streams consist of chunks with a 3-byte little-endian header:
    # `header = (compressed_length << 1) | (is_original ? 1 : 0)`.
    # `ZLIB` uses raw RFC 1951 deflate; `SNAPPY` uses raw Snappy blocks.
    #
    # ```
    # raw = ("apache-orc-data-" * 64).to_slice
    # compressed = Arrow::ORC::CompressionChunkCodec.compress_stream(
    #   raw,
    #   Arrow::ORC::CompressionKind::Snappy,
    # )
    # restored = Arrow::ORC::CompressionChunkCodec.decompress_stream(
    #   compressed,
    #   Arrow::ORC::CompressionKind::Snappy,
    # )
    # restored == raw # => true
    # ```
    module CompressionChunkCodec
      extend self

      # Default uncompressed compression chunk size in bytes (256 KiB).
      DEFAULT_BLOCK_SIZE = 262_144 # 256 KiB

      # Tracks the mapping from raw uncompressed byte ranges to compressed chunk offsets.
      struct ChunkPos
        # Starting byte offset in the uncompressed input stream.
        getter raw_start : Int32

        # Exclusive ending byte offset in the uncompressed input stream.
        getter raw_end : Int32

        # Starting byte offset of the chunk header in the compressed output stream.
        getter comp_start : Int32

        # Creates a chunk offset mapping from `[raw_start, raw_end)` to `comp_start`.
        def initialize(@raw_start : Int32, @raw_end : Int32, @comp_start : Int32)
        end
      end

      # Compresses `raw` into an ORC chunked stream using `kind` and `block_size`.
      #
      # Returns `raw` unchanged when `kind` is `CompressionKind::None`, or
      # `Bytes.empty` when `raw` is empty. Chunks that do not shrink under
      # compression are stored verbatim with the `is_original` header flag set.
      def compress_stream(
        raw : Bytes,
        kind : CompressionKind,
        block_size : Int32 = DEFAULT_BLOCK_SIZE,
      ) : Bytes
        return raw if kind.none?
        return Bytes.empty if raw.empty?

        io = IO::Memory.new(raw.size + 16)
        write_compressed_chunks(io, raw, kind, block_size)
        io.to_slice
      end

      # Compresses `raw` into ORC compression chunks and writes them directly to `io`.
      #
      # Splits `raw` into blocks of at most `block_size` bytes. When `kind` is
      # `CompressionKind::None`, writes `raw` verbatim without chunk headers.
      def write_compressed_chunks(
        io : IO,
        raw : Bytes,
        kind : CompressionKind,
        block_size : Int32 = DEFAULT_BLOCK_SIZE,
        scratch : CompressionScratch? = nil,
      ) : Nil
        if kind.none?
          io.write(raw) unless raw.empty?
          return
        end

        owned = scratch.nil?
        sc = scratch || CompressionScratch.acquire
        begin
          pos = 0
          n = raw.size
          while pos < n
            chunk_len = Math.min(block_size, n - pos)
            slice = raw[pos, chunk_len]
            compressed = compress_block_with_scratch(slice, kind, sc)
            if compressed.size < slice.size
              write_chunk_header(io, compressed.size, original: false)
              io.write(compressed)
            else
              write_chunk_header(io, slice.size, original: true)
              io.write(slice)
            end
            pos += chunk_len
          end
        ensure
          sc.release if owned
        end
      end

      # Compresses `raw` into `io` and returns the chunk offset table for building
      # spec-compliant `RowIndexEntry.positions` on continuous streams.
      def write_compressed_chunks_tracked(
        io : IO::Memory,
        raw : Bytes,
        kind : CompressionKind,
        block_size : Int32 = DEFAULT_BLOCK_SIZE,
        scratch : CompressionScratch? = nil,
      ) : Array(ChunkPos)
        chunks = [] of ChunkPos
        if kind.none?
          unless raw.empty?
            chunks << ChunkPos.new(0, raw.size, io.size)
            io.write(raw)
          end
          return chunks
        end

        owned = scratch.nil?
        sc = scratch || CompressionScratch.acquire
        begin
          pos = 0
          n = raw.size
          while pos < n
            comp_start = io.size
            chunk_len = Math.min(block_size, n - pos)
            slice = raw[pos, chunk_len]
            compressed = compress_block_with_scratch(slice, kind, sc)
            if compressed.size < slice.size
              write_chunk_header(io, compressed.size, original: false)
              io.write(compressed)
            else
              write_chunk_header(io, slice.size, original: true)
              io.write(slice)
            end
            chunks << ChunkPos.new(pos, pos + chunk_len, comp_start)
            pos += chunk_len
          end
          chunks
        ensure
          sc.release if owned
        end
      end

      # Decompresses an ORC chunked stream produced with `kind` into raw bytes.
      #
      # Returns `compressed` unchanged when `kind` is `CompressionKind::None` or
      # when `compressed` is empty. Raises `FormatError` on truncated headers or
      # corrupt payloads, and `UnsupportedError` for unsupported codecs.
      def decompress_stream(compressed : Bytes, kind : CompressionKind) : Bytes
        return compressed if kind.none? || compressed.empty?

        n = compressed.size
        raise FormatError.new("Truncated ORC compression chunk header at offset 0") if n < 3
        p = compressed.to_unsafe
        header0 = p[0].to_u32 | (p[1].to_u32 << 8) | (p[2].to_u32 << 16)
        is_orig0 = (header0 & 1_u32) != 0_u32
        len0 = (header0 >> 1).to_i32
        raise FormatError.new("Truncated ORC compression chunk payload (#{len0} bytes at 3/#{n})") if 3 + len0 > n

        # Fast path: single-chunk stream (avoids IO::Memory allocation and extra memcpy!)
        if 3 + len0 == n
          payload = compressed[3, len0]
          if is_orig0
            return payload
          elsif kind.snappy?
            begin
              return ::Snappy.decompress(payload)
            rescue ex : ::Snappy::Error
              raise FormatError.new(ex.message)
            end
          elsif kind.zlib?
            begin
              return Compress::Deflate::Reader.open(IO::Memory.new(payload, writable: false), &.getb_to_end)
            rescue ex : Compress::Deflate::Error
              raise FormatError.new("ORC zlib inflate failed: #{ex.message}")
            end
          end
        end

        # Multi-chunk Snappy fast path: pre-calculate exact uncompressed length and decompress directly
        if kind.snappy?
          total_uncomp = compute_snappy_stream_uncompressed_size(compressed)
          return Bytes.empty if total_uncomp == 0
          dst = Bytes.new(total_uncomp)
          decompress_snappy_stream_into(compressed, dst.to_unsafe, total_uncomp)
          return dst
        end

        io = IO::Memory.new(n * 4)
        sc = CompressionScratch.acquire
        begin
          pos = 0
          while pos < n
            raise FormatError.new("Truncated ORC compression chunk header at offset #{pos}") if pos + 3 > n
            header = p[pos].to_u32 | (p[pos + 1].to_u32 << 8) | (p[pos + 2].to_u32 << 16)
            pos += 3
            is_original = (header & 1_u32) != 0_u32
            chunk_len = (header >> 1).to_i32
            raise FormatError.new("Truncated ORC compression chunk payload (#{chunk_len} bytes at #{pos}/#{n})") if pos + chunk_len > n
            payload = compressed[pos, chunk_len]
            pos += chunk_len
            if is_original
              io.write(payload)
            elsif kind.zlib?
              sc.decompress_zlib_into(payload, io)
            else
              raise UnsupportedError.new("Unsupported ORC compression codec: #{kind}")
            end
          end
        ensure
          sc.release
        end
        io.to_slice
      end

      # Decompresses an ORC stream directly into a newly allocated `AlignedBuffer` from `pool`,
      # avoiding intermediate GC `Bytes` copies for Snappy and uncompressed streams.
      def decompress_stream_to_aligned(
        compressed : Bytes,
        kind : CompressionKind,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Int32}
        if compressed.empty?
          return {Arrow::AlignedBuffer.allocate(0_i64, pool: pool, zero: false), 0}
        end

        if kind.none?
          buf = Arrow::AlignedBuffer.allocate(compressed.size.to_i64, pool: pool, zero: false)
          Intrinsics.memcpy(buf.data_ptr.as(Void*), compressed.to_unsafe.as(Void*), compressed.size.to_u64, false)
          return {buf, compressed.size}
        end

        if kind.snappy?
          total_uncomp = compute_snappy_stream_uncompressed_size(compressed)
          buf = Arrow::AlignedBuffer.allocate(total_uncomp.to_i64, pool: pool, zero: false)
          begin
            decompress_snappy_stream_into(compressed, buf.data_ptr, total_uncomp) if total_uncomp > 0
            return {buf, total_uncomp}
          rescue ex
            buf.release
            raise ex
          end
        end

        raw = decompress_stream(compressed, kind)
        buf = Arrow::AlignedBuffer.allocate(raw.size.to_i64, pool: pool, zero: false)
        if raw.size > 0
          Intrinsics.memcpy(buf.data_ptr.as(Void*), raw.to_unsafe.as(Void*), raw.size.to_u64, false)
        end
        {buf, raw.size}
      end

      private def compute_snappy_stream_uncompressed_size(compressed : Bytes) : Int32
        p = compressed.to_unsafe
        n = compressed.size
        pos = 0
        total = 0
        while pos < n
          raise FormatError.new("Truncated ORC compression chunk header at offset #{pos}") if pos + 3 > n
          header = p[pos].to_u32 | (p[pos + 1].to_u32 << 8) | (p[pos + 2].to_u32 << 16)
          pos += 3
          is_original = (header & 1_u32) != 0_u32
          chunk_len = (header >> 1).to_i32
          raise FormatError.new("Truncated ORC compression chunk payload (#{chunk_len} bytes at #{pos}/#{n})") if pos + chunk_len > n
          if is_original
            total += chunk_len
          else
            total += begin
              ::Snappy.uncompressed_length(compressed[pos, chunk_len])
            rescue ex : ::Snappy::Error
              raise FormatError.new(ex.message)
            end
          end
          pos += chunk_len
        end
        total
      end

      private def decompress_snappy_stream_into(compressed : Bytes, dst_ptr : Pointer(UInt8), dst_cap : Int32) : Int32
        p = compressed.to_unsafe
        n = compressed.size
        pos = 0
        out_pos = 0
        while pos < n
          header = p[pos].to_u32 | (p[pos + 1].to_u32 << 8) | (p[pos + 2].to_u32 << 16)
          pos += 3
          is_original = (header & 1_u32) != 0_u32
          chunk_len = (header >> 1).to_i32
          if is_original
            Intrinsics.memcpy((dst_ptr + out_pos).as(Void*), (p + pos).as(Void*), chunk_len.to_u64, false)
            out_pos += chunk_len
          else
            written = begin
              ::Snappy.decompress_into(compressed[pos, chunk_len], dst_ptr + out_pos, dst_cap - out_pos)
            rescue ex : ::Snappy::Error
              raise FormatError.new(ex.message)
            end
            out_pos += written
          end
          pos += chunk_len
        end
        out_pos
      end

      private def write_chunk_header(io : IO, length : Int32, original : Bool) : Nil
        header = (length.to_u32 << 1) | (original ? 1_u32 : 0_u32)
        io.write_byte((header & 0xFF_u32).to_u8)
        io.write_byte(((header >> 8) & 0xFF_u32).to_u8)
        io.write_byte(((header >> 16) & 0xFF_u32).to_u8)
      end

      private def compress_block_with_scratch(raw : Bytes, kind : CompressionKind, sc : CompressionScratch) : Bytes
        case kind
        when .zlib?
          sc.compress_zlib(raw)
        when .snappy?
          sc.compress_snappy(raw)
        else
          raise UnsupportedError.new("Unsupported ORC compression codec: #{kind}")
        end
      end
    end
  end
end
