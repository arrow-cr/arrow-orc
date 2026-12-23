require "arrow-array"
require "deflate"
require "snappy"
require "sync"
require "./proto"

module Arrow
  module ORC
    # Thin ORC Snappy wrapper delegating block compression/decompression to `::Snappy`.
    module SnappyCodec
      extend self

      HASH_BITS          = ::Snappy::HASH_BITS
      HASH_SIZE          = ::Snappy::HASH_SIZE
      MAX_BLOCK_SIZE     = ::Snappy::MAX_BLOCK_SIZE
      INPUT_MARGIN_BYTES = ::Snappy::INPUT_MARGIN_BYTES
      MAX_COPY_OFFSET    = ::Snappy::MAX_COPY_OFFSET

      @[AlwaysInline]
      def max_compressed_length(src_size : Int32) : Int32
        ::Snappy.max_compressed_length(src_size)
      end

      # Reads the uncompressed byte length from a Snappy block header without decompressing.
      @[AlwaysInline]
      def uncompressed_length(src : Bytes) : Int32
        ::Snappy.uncompressed_length(src)
      rescue ex : ::Snappy::Error
        raise FormatError.new(ex.message)
      end

      def decompress(src : Bytes) : Bytes
        ::Snappy.decompress(src)
      rescue ex : ::Snappy::Error
        raise FormatError.new(ex.message)
      end

      # Decompresses a Snappy block directly into `dst_ptr` (which must have capacity >= `dst_cap`).
      # Returns the exact number of uncompressed bytes written.
      def decompress_into(src : Bytes, dst_ptr : Pointer(UInt8), dst_cap : Int32) : Int32
        ::Snappy.decompress_into(src, dst_ptr, dst_cap)
      rescue ex : ::Snappy::Error
        raise FormatError.new(ex.message)
      end

      def compress(src : Bytes) : Bytes
        ::Snappy.compress(src)
      end

      def compress_into(
        src : Bytes,
        dst_ptr : Pointer(UInt8),
        hash_table : Slice(UInt16)? = nil,
      ) : Int32
        ::Snappy.compress_into(src, dst_ptr, hash_table)
      rescue ex : ::Snappy::Error
        raise FormatError.new(ex.message)
      end
    end

    # Reusable thread-safe scratch pool for ORC Snappy/Zlib compression & decompression,
    # delegating raw deflate stream pooling to `::Deflate::ScratchPool` and Snappy to `::Snappy`.
    class CompressionScratch
      MAX_POOLED = 16
      @@mutex = Sync::Mutex.new
      @@pool = [] of CompressionScratch

      property snappy_ht : Slice(UInt16)? = nil
      property comp_buf : Bytes = Bytes.empty
      @deflate : ::Deflate::Scratch? = nil

      def self.acquire : CompressionScratch
        @@mutex.synchronize { @@pool.pop? } || new
      end

      def release : Nil
        if d = @deflate
          @deflate = nil
          ::Deflate::ScratchPool.release(d)
        end
        @comp_buf = Bytes.empty if @comp_buf.size > 4 * 1024 * 1024
        @@mutex.synchronize do
          @@pool << self if @@pool.size < MAX_POOLED
        end
      end

      def compress_snappy(raw : Bytes) : Bytes
        bound = SnappyCodec.max_compressed_length(raw.size)
        if @comp_buf.size < bound
          @comp_buf = Bytes.new(Math.max(bound, @comp_buf.size * 2))
        end
        ht = @snappy_ht ||= Slice(UInt16).new(SnappyCodec::HASH_SIZE, 0_u16)
        written = SnappyCodec.compress_into(raw, @comp_buf.to_unsafe, ht)
        @comp_buf[0, written]
      end

      def compress_zlib(raw : Bytes) : Bytes
        sc = @deflate ||= ::Deflate::ScratchPool.acquire
        sc.compress_raw(raw)
      rescue ex : ::Deflate::Error
        raise FormatError.new("ORC zlib deflate failed: #{ex.message}")
      end

      def decompress_zlib_into(compressed : Bytes, io : IO::Memory) : Nil
        return if compressed.empty?
        sc = @deflate ||= ::Deflate::ScratchPool.acquire
        raw = sc.decompress_raw(compressed)
        io.write(raw) unless raw.empty?
      rescue ex : ::Deflate::Error
        raise FormatError.new("ORC zlib inflate failed: #{ex.message}")
      end
    end

    # Apache ORC v0.12 compression chunk codec (`NONE`, `ZLIB`, `SNAPPY`).
    #
    # Compressed streams consist of chunks with a 3-byte little-endian header:
    # `header = (compressed_length << 1) | (is_original ? 1 : 0)`.
    # `ZLIB` uses raw RFC 1951 deflate; `SNAPPY` uses raw Snappy blocks.
    module CompressionChunkCodec
      extend self

      DEFAULT_BLOCK_SIZE = 262_144 # 256 KiB

      # Tracks the mapping from raw uncompressed byte ranges to compressed chunk offsets.
      struct ChunkPos
        getter raw_start : Int32
        getter raw_end : Int32
        getter comp_start : Int32

        def initialize(@raw_start : Int32, @raw_end : Int32, @comp_start : Int32)
        end
      end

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
            return SnappyCodec.decompress(payload)
          elsif kind.zlib?
            begin
              return ::Deflate.decompress_raw(payload)
            rescue ex : ::Deflate::Error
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
              io.write(decompress_block(payload, kind))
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

      # Decompresses a single ORC compression chunk sequence starting at `start_offset`
      # up to `end_offset` (or end of `compressed`).
      def decompress_slice(
        compressed : Bytes,
        kind : CompressionKind,
        start_offset : Int32,
        end_offset : Int32 = compressed.size,
      ) : Bytes
        return Bytes.empty if start_offset >= end_offset
        decompress_stream(compressed[start_offset, end_offset - start_offset], kind)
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
            total += SnappyCodec.uncompressed_length(compressed[pos, chunk_len])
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
            written = SnappyCodec.decompress_into(compressed[pos, chunk_len], dst_ptr + out_pos, dst_cap - out_pos)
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

      private def compress_block(raw : Bytes, kind : CompressionKind) : Bytes
        sc = CompressionScratch.acquire
        begin
          compress_block_with_scratch(raw, kind, sc).dup
        ensure
          sc.release
        end
      end

      private def decompress_block(compressed : Bytes, kind : CompressionKind) : Bytes
        case kind
        when .zlib?
          begin
            ::Deflate.decompress_raw(compressed)
          rescue ex : ::Deflate::Error
            raise FormatError.new("ORC zlib inflate failed: #{ex.message}")
          end
        when .snappy?
          SnappyCodec.decompress(compressed)
        else
          raise UnsupportedError.new("Unsupported ORC compression codec: #{kind}")
        end
      end
    end
  end
end
