require "compress/deflate"
require "querious-columnar"
require "./proto"

module Querious
  module Orc
    # Pure-Crystal Snappy block compressor/decompressor for ORC `SNAPPY` chunks.
    module SnappyCodec
      extend self

      HASH_BITS       = 14
      HASH_SIZE       = 1 << HASH_BITS
      MAX_COPY_OFFSET = 65_535

      # Reads the uncompressed byte length from a Snappy block header without decompressing.
      @[AlwaysInline]
      def uncompressed_length(src : Bytes) : Int32
        return 0 if src.empty?
        len, _ = read_uvarint_ptr(src.to_unsafe, src.to_unsafe + src.size)
        len.to_i32
      end

      def decompress(src : Bytes) : Bytes
        return Bytes.empty if src.empty?
        s = src.to_unsafe
        s_end = s + src.size
        uncompressed_len, s = read_uvarint_ptr(s, s_end)
        return Bytes.empty if uncompressed_len == 0_u64

        ulen = uncompressed_len.to_i32
        dst = Bytes.new(ulen)
        decompress_body(s, s_end, dst.to_unsafe, ulen)
        dst
      end

      # Decompresses a Snappy block directly into `dst_ptr` (which must have capacity >= `dst_cap`).
      # Returns the exact number of uncompressed bytes written.
      def decompress_into(src : Bytes, dst_ptr : Pointer(UInt8), dst_cap : Int32) : Int32
        return 0 if src.empty?
        s = src.to_unsafe
        s_end = s + src.size
        uncompressed_len, s = read_uvarint_ptr(s, s_end)
        ulen = uncompressed_len.to_i32
        return 0 if ulen == 0
        raise FormatError.new("Snappy output (#{ulen}) exceeds destination capacity (#{dst_cap})") if ulen > dst_cap
        decompress_body(s, s_end, dst_ptr, ulen)
        ulen
      end

      private def decompress_body(s : Pointer(UInt8), s_end : Pointer(UInt8), d_base : Pointer(UInt8), ulen : Int32) : Nil
        d = d_base
        d_end = d_base + ulen

        while s < s_end
          tag = s.value
          s += 1
          tag_type = tag & 0x03_u8

          if tag_type == 0_u8
            len_code = (tag >> 2).to_i32
            lit_len = if len_code < 60
                        len_code + 1
                      else
                        extra_bytes = len_code - 59
                        raise FormatError.new("Truncated Snappy literal length") if s + extra_bytes > s_end
                        val = case extra_bytes
                              when 1 then s[0].to_i32
                              when 2 then s[0].to_i32 | (s[1].to_i32 << 8)
                              when 3 then s[0].to_i32 | (s[1].to_i32 << 8) | (s[2].to_i32 << 16)
                              else        (s[0].to_u32 | (s[1].to_u32 << 8) | (s[2].to_u32 << 16) | (s[3].to_u32 << 24)).to_i32
                              end
                        s += extra_bytes
                        val + 1
                      end
            raise FormatError.new("Truncated Snappy literal") if s + lit_len > s_end
            raise FormatError.new("Snappy literal overflow") if d + lit_len > d_end
            if lit_len <= 16 && s + 16 <= s_end && d + 16 <= d_end
              Intrinsics.memcpy(d.as(Void*), s.as(Void*), 8_u64, false)
              if lit_len > 8
                Intrinsics.memcpy((d + 8).as(Void*), (s + 8).as(Void*), 8_u64, false)
              end
            else
              Intrinsics.memcpy(d.as(Void*), s.as(Void*), lit_len.to_u64, false)
            end
            s += lit_len
            d += lit_len
          elsif tag_type == 1_u8
            raise FormatError.new("Truncated Snappy copy-1") if s >= s_end
            copy_len = ((tag >> 2) & 0x07_u8).to_i32 + 4
            offset = (((tag & 0xE0_u8).to_i32) << 3) | s.value.to_i32
            s += 1
            d = copy_match_ptr(d_base, d, d_end, offset, copy_len)
          elsif tag_type == 2_u8
            raise FormatError.new("Truncated Snappy copy-2") if s + 2 > s_end
            copy_len = (tag >> 2).to_i32 + 1
            offset = s[0].to_i32 | (s[1].to_i32 << 8)
            s += 2
            d = copy_match_ptr(d_base, d, d_end, offset, copy_len)
          else
            raise FormatError.new("Truncated Snappy copy-4") if s + 4 > s_end
            copy_len = (tag >> 2).to_i32 + 1
            offset = (s[0].to_u32 |
                      (s[1].to_u32 << 8) |
                      (s[2].to_u32 << 16) |
                      (s[3].to_u32 << 24)).to_i32
            s += 4
            d = copy_match_ptr(d_base, d, d_end, offset, copy_len)
          end
        end

        out_len = (d - d_base).to_i32
        raise FormatError.new("Snappy output size mismatch: expected #{ulen}, got #{out_len}") unless out_len == ulen
      end

      @[AlwaysInline]
      private def copy_match_ptr(
        d_base : Pointer(UInt8),
        d : Pointer(UInt8),
        d_end : Pointer(UInt8),
        offset : Int32,
        copy_len : Int32,
      ) : Pointer(UInt8)
        raise FormatError.new("Invalid Snappy copy offset #{offset}") if offset <= 0 || (d - d_base) < offset
        raise FormatError.new("Snappy copy overflow") if d + copy_len > d_end
        src = d - offset
        if offset >= 8 && d + 16 <= d_end
          if copy_len <= 8
            Intrinsics.memcpy(d.as(Void*), src.as(Void*), 8_u64, false)
          elsif copy_len <= 16
            Intrinsics.memcpy(d.as(Void*), src.as(Void*), 8_u64, false)
            Intrinsics.memcpy((d + 8).as(Void*), (src + 8).as(Void*), 8_u64, false)
          else
            off = 0
            while off + 8 <= copy_len
              Intrinsics.memcpy((d + off).as(Void*), (src + off).as(Void*), 8_u64, false)
              off += 8
            end
            if off < copy_len
              Intrinsics.memcpy((d + copy_len - 8).as(Void*), (src + copy_len - 8).as(Void*), 8_u64, false)
            end
          end
        elsif offset >= copy_len
          Intrinsics.memcpy(d.as(Void*), src.as(Void*), copy_len.to_u64, false)
        elsif offset == 1
          Intrinsics.memset(d.as(Void*), src.value, copy_len.to_u64, false)
        else
          k = 0
          while k < copy_len
            d[k] = src[k]
            k += 1
          end
        end
        d + copy_len
      end

      def compress(src : Bytes) : Bytes
        io = IO::Memory.new(src.size + 32)
        write_uvarint(io, src.size.to_u64)
        return io.to_slice if src.empty?

        n = src.size
        if n < 8
          emit_literal(io, src)
          return io.to_slice
        end

        table = Slice(Int32).new(HASH_SIZE, -1)
        ip = 0
        next_emit = 0
        ip_limit = n - 4

        while ip <= ip_limit
          h = hash4(src, ip)
          candidate = table[h]
          table[h] = ip

          if candidate >= 0 && (ip - candidate) <= MAX_COPY_OFFSET &&
             src[candidate] == src[ip] &&
             src[candidate + 1] == src[ip + 1] &&
             src[candidate + 2] == src[ip + 2] &&
             src[candidate + 3] == src[ip + 3]
            emit_literal(io, src[next_emit, ip - next_emit]) if ip > next_emit
            match_len = 4
            while ip + match_len < n && src[candidate + match_len] == src[ip + match_len]
              match_len += 1
            end
            emit_copy(io, ip - candidate, match_len)
            ip += match_len
            next_emit = ip
            table[hash4(src, ip - 1)] = ip - 1 if ip <= ip_limit
          else
            ip += 1
          end
        end

        emit_literal(io, src[next_emit, n - next_emit]) if next_emit < n
        io.to_slice
      end

      @[AlwaysInline]
      private def hash4(src : Bytes, pos : Int32) : Int32
        v = src[pos].to_u32 |
            (src[pos + 1].to_u32 << 8) |
            (src[pos + 2].to_u32 << 16) |
            (src[pos + 3].to_u32 << 24)
        ((v &* 0x1e35a7bd_u32) >> (32 - HASH_BITS)).to_i32
      end

      private def emit_literal(io : IO, lit : Bytes) : Nil
        len = lit.size
        return if len == 0
        n = len - 1
        if n < 60
          io.write_byte((n << 2).to_u8)
        elsif n < (1 << 8)
          io.write_byte((60 << 2).to_u8)
          io.write_byte(n.to_u8)
        elsif n < (1 << 16)
          io.write_byte((61 << 2).to_u8)
          io.write_byte((n & 0xFF).to_u8)
          io.write_byte(((n >> 8) & 0xFF).to_u8)
        elsif n < (1 << 24)
          io.write_byte((62 << 2).to_u8)
          io.write_byte((n & 0xFF).to_u8)
          io.write_byte(((n >> 8) & 0xFF).to_u8)
          io.write_byte(((n >> 16) & 0xFF).to_u8)
        else
          io.write_byte((63 << 2).to_u8)
          io.write_bytes(n.to_u32, IO::ByteFormat::LittleEndian)
        end
        io.write(lit)
      end

      private def emit_copy(io : IO, offset : Int32, length : Int32) : Nil
        rem = length
        while rem >= 68
          emit_copy_2(io, offset, 64)
          rem -= 64
        end
        if rem > 64
          emit_copy_2(io, offset, 60)
          rem -= 60
        end
        if rem >= 4 && rem <= 11 && offset < 2048
          tag = 1_u8 | (((rem - 4) << 2).to_u8) | (((offset >> 8) << 5).to_u8)
          io.write_byte(tag)
          io.write_byte((offset & 0xFF).to_u8)
        else
          emit_copy_2(io, offset, rem)
        end
      end

      private def emit_copy_2(io : IO, offset : Int32, length : Int32) : Nil
        tag = 2_u8 | (((length - 1) << 2).to_u8)
        io.write_byte(tag)
        io.write_byte((offset & 0xFF).to_u8)
        io.write_byte(((offset >> 8) & 0xFF).to_u8)
      end

      @[AlwaysInline]
      private def read_uvarint_ptr(s : Pointer(UInt8), s_end : Pointer(UInt8)) : {UInt64, Pointer(UInt8)}
        res = 0_u64
        shift = 0
        p = s
        loop do
          raise FormatError.new("Unexpected EOF in Snappy varint") if p >= s_end
          b = p.value
          p += 1
          res |= ((b & 0x7F_u8).to_u64 << shift)
          return {res, p} if (b & 0x80_u8) == 0_u8
          shift += 7
          raise FormatError.new("Snappy varint overflow") if shift >= 64
        end
      end

      private def write_uvarint(io : IO, v : UInt64) : Nil
        n = v
        loop do
          b = (n & 0x7F_u64).to_u8
          n >>= 7
          if n != 0_u64
            io.write_byte(b | 0x80_u8)
          else
            io.write_byte(b)
            break
          end
        end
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
      ) : Nil
        if kind.none?
          io.write(raw) unless raw.empty?
          return
        end

        pos = 0
        n = raw.size
        while pos < n
          chunk_len = Math.min(block_size, n - pos)
          slice = raw[pos, chunk_len]
          compressed = compress_block(slice, kind)
          if compressed.size < slice.size
            write_chunk_header(io, compressed.size, original: false)
            io.write(compressed)
          else
            write_chunk_header(io, slice.size, original: true)
            io.write(slice)
          end
          pos += chunk_len
        end
      end

      # Compresses `raw` into `io` and returns the chunk offset table for building
      # spec-compliant `RowIndexEntry.positions` on continuous streams.
      def write_compressed_chunks_tracked(
        io : IO::Memory,
        raw : Bytes,
        kind : CompressionKind,
        block_size : Int32 = DEFAULT_BLOCK_SIZE,
      ) : Array(ChunkPos)
        chunks = [] of ChunkPos
        if kind.none?
          unless raw.empty?
            chunks << ChunkPos.new(0, raw.size, io.size)
            io.write(raw)
          end
          return chunks
        end

        pos = 0
        n = raw.size
        while pos < n
          comp_start = io.size
          chunk_len = Math.min(block_size, n - pos)
          slice = raw[pos, chunk_len]
          compressed = compress_block(slice, kind)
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
          return is_orig0 ? payload : decompress_block(payload, kind)
        end

        # Multi-chunk Snappy fast path: pre-calculate exact uncompressed length and decompress directly
        if kind.snappy?
          total_uncomp = compute_snappy_stream_uncompressed_size(compressed)
          return Bytes.empty if total_uncomp == 0
          dst = Bytes.new(total_uncomp)
          decompress_snappy_stream_into(compressed, dst.to_unsafe, total_uncomp)
          return dst
        end

        io = IO::Memory.new(n * 2)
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
          else
            io.write(decompress_block(payload, kind))
          end
        end
        io.to_slice
      end

      # Decompresses an ORC stream directly into a newly allocated `AlignedBuffer` from `pool`,
      # avoiding intermediate GC `Bytes` copies for Snappy and uncompressed streams.
      def decompress_stream_to_aligned(
        compressed : Bytes,
        kind : CompressionKind,
        pool : Columnar::MemoryPool,
      ) : {Columnar::AlignedBuffer, Int32}
        if compressed.empty?
          return {Columnar::AlignedBuffer.allocate(0_i64, pool: pool, zero: false), 0}
        end

        if kind.none?
          buf = Columnar::AlignedBuffer.allocate(compressed.size.to_i64, pool: pool, zero: false)
          Intrinsics.memcpy(buf.data_ptr.as(Void*), compressed.to_unsafe.as(Void*), compressed.size.to_u64, false)
          return {buf, compressed.size}
        end

        if kind.snappy?
          total_uncomp = compute_snappy_stream_uncompressed_size(compressed)
          buf = Columnar::AlignedBuffer.allocate(total_uncomp.to_i64, pool: pool, zero: false)
          begin
            decompress_snappy_stream_into(compressed, buf.data_ptr, total_uncomp) if total_uncomp > 0
            return {buf, total_uncomp}
          rescue ex
            buf.release
            raise ex
          end
        end

        raw = decompress_stream(compressed, kind)
        buf = Columnar::AlignedBuffer.allocate(raw.size.to_i64, pool: pool, zero: false)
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

      private def compress_block(raw : Bytes, kind : CompressionKind) : Bytes
        case kind
        when .zlib?
          buf = IO::Memory.new(Math.max(32, raw.size // 2))
          Compress::Deflate::Writer.open(buf) do |deflate|
            deflate.write(raw)
          end
          buf.to_slice
        when .snappy?
          SnappyCodec.compress(raw)
        else
          raise UnsupportedError.new("Unsupported ORC compression codec: #{kind}")
        end
      end

      private def decompress_block(compressed : Bytes, kind : CompressionKind) : Bytes
        case kind
        when .zlib?
          buf = IO::Memory.new(Math.max(64, compressed.size * 2))
          Compress::Deflate::Reader.open(IO::Memory.new(compressed, writable: false)) do |inflate|
            IO.copy(inflate, buf)
          end
          buf.to_slice
        when .snappy?
          SnappyCodec.decompress(compressed)
        else
          raise UnsupportedError.new("Unsupported ORC compression codec: #{kind}")
        end
      end
    end
  end
end
