require "compress/deflate"
require "sync"
require "arrow-array"
require "./proto"

module Arrow
  module ORC
    @[Link("z")]
    private lib LibOrcZ
      fun inflateReset(stream : LibZ::ZStream*) : LibZ::Error
    end

    # Pure-Crystal Snappy block compressor/decompressor for ORC `SNAPPY` chunks.
    module SnappyCodec
      extend self

      HASH_BITS          = 14
      HASH_SIZE          = 1 << HASH_BITS
      MAX_BLOCK_SIZE     = 65_536
      INPUT_MARGIN_BYTES =     15
      MAX_COPY_OFFSET    = 65_535

      @[AlwaysInline]
      def max_compressed_length(src_size : Int32) : Int32
        32 + src_size + (src_size // 6)
      end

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
        dst = Bytes.new(max_compressed_length(src.size))
        written = compress_into(src, dst.to_unsafe)
        dst[0, written]
      end

      def compress_into(
        src : Bytes,
        dst_ptr : Pointer(UInt8),
        hash_table : Slice(UInt16)? = nil,
      ) : Int32
        n = src.size
        d = write_uvarint_ptr(dst_ptr, n.to_u64)
        return (d - dst_ptr).to_i32 if n == 0

        s = src.to_unsafe
        if n < 16
          d = emit_literal_slow(d, s, n)
          return (d - dst_ptr).to_i32
        end

        table_ptr = if ht = hash_table
                      ht.to_unsafe
                    else
                      first_block = n < MAX_BLOCK_SIZE ? n : MAX_BLOCK_SIZE
                      ht_bits = 8
                      while ht_bits < HASH_BITS && (1 << ht_bits) < first_block
                        ht_bits += 1
                      end
                      Slice(UInt16).new(1 << ht_bits, 0_u16).to_unsafe
                    end

        offset = 0
        while offset < n
          rem = n - offset
          block_len = rem > MAX_BLOCK_SIZE ? MAX_BLOCK_SIZE : rem
          d = compress_fragment(s + offset, block_len, d, table_ptr)
          offset += block_len
        end

        (d - dst_ptr).to_i32
      end

      @[AlwaysInline]
      private def hash_u32(v : UInt32, shift : Int32) : Int32
        ((v &* 0x1e35a7bd_u32) >> shift).to_i32
      end

      private def compress_fragment(
        s : Pointer(UInt8),
        n : Int32,
        d : Pointer(UInt8),
        table_ptr : Pointer(UInt16),
      ) : Pointer(UInt8)
        return emit_literal_slow(d, s, n) if n < 16

        ht_bits = 8
        while ht_bits < HASH_BITS && (1 << ht_bits) < n
          ht_bits += 1
        end
        ht_size = 1 << ht_bits
        shift = 32 - ht_bits
        Intrinsics.memset(table_ptr.as(Void*), 0_u8, (ht_size << 1).to_u64, false)

        ip_limit = n - INPUT_MARGIN_BYTES
        ip = 1
        next_emit = 0
        cur_u32 = load_u32_le(s + 1)
        next_hash = hash_u32(cur_u32, shift)

        loop do
          skip = 32
          candidate = 0
          found = false

          loop do
            ip_next = ip &+ (skip >> 5)
            skip &+= 1
            break if ip_next > ip_limit

            next_u32 = load_u32_le(s + ip_next)
            h = next_hash
            next_hash = hash_u32(next_u32, shift)
            candidate = table_ptr[h].to_i32
            table_ptr[h] = ip.to_u16!
            if load_u32_le(s + candidate) == cur_u32
              found = true
              break
            end
            ip = ip_next
            cur_u32 = next_u32
          end

          break unless found

          if ip > next_emit
            d = emit_literal_fast(d, s + next_emit, ip &- next_emit)
          end

          done_block = false
          loop do
            base_ip = ip
            match_len = extend_match(s, candidate, ip, n)
            ip &+= match_len
            next_emit = ip
            d = emit_copy_ptr(d, base_ip &- candidate, match_len)
            if ip >= ip_limit
              done_block = true
              break
            end

            x = load_u64_le(s + (ip &- 1))
            prev_u32 = x.to_u32!
            curr_u32 = (x >> 8).to_u32!
            table_ptr[hash_u32(prev_u32, shift)] = (ip &- 1).to_u16!
            h = hash_u32(curr_u32, shift)
            candidate = table_ptr[h].to_i32
            table_ptr[h] = ip.to_u16!
            if load_u32_le(s + candidate) != curr_u32
              ip &+= 1
              cur_u32 = (x >> 16).to_u32!
              next_hash = hash_u32(cur_u32, shift)
              break
            end
          end

          break if done_block
        end

        if next_emit < n
          d = emit_literal_slow(d, s + next_emit, n - next_emit)
        end
        d
      end

      @[AlwaysInline]
      private def load_u32_le(ptr : Pointer(UInt8)) : UInt32
        v = 0_u32
        Intrinsics.memcpy(pointerof(v).as(Void*), ptr.as(Void*), 4_u64, false)
        v
      end

      @[AlwaysInline]
      private def load_u64_le(ptr : Pointer(UInt8)) : UInt64
        v = 0_u64
        Intrinsics.memcpy(pointerof(v).as(Void*), ptr.as(Void*), 8_u64, false)
        v
      end

      @[AlwaysInline]
      private def extend_match(s : Pointer(UInt8), cand : Int32, ip : Int32, n : Int32) : Int32
        p1 = s + cand + 4
        p2 = s + ip + 4
        limit = s + n
        while p2 + 8 <= limit
          diff = load_u64_le(p1) ^ load_u64_le(p2)
          if diff != 0_u64
            return ((p2 - (s + ip)) + (diff.trailing_zeros_count >> 3)).to_i32
          end
          p1 += 8
          p2 += 8
        end
        while p2 < limit && p1.value == p2.value
          p1 += 1
          p2 += 1
        end
        (p2 - (s + ip)).to_i32
      end

      @[AlwaysInline]
      private def emit_literal_fast(d : Pointer(UInt8), src : Pointer(UInt8), len : Int32) : Pointer(UInt8)
        n = len &- 1
        if n < 60
          d.value = (n << 2).to_u8!
          d += 1
          if len <= 16
            Intrinsics.memcpy(d.as(Void*), src.as(Void*), 8_u64, false)
            Intrinsics.memcpy((d + 8).as(Void*), (src + 8).as(Void*), 8_u64, false) if len > 8
            return d + len
          end
        else
          d = emit_literal_header(d, n)
        end
        Intrinsics.memcpy(d.as(Void*), src.as(Void*), len.to_u64, false)
        d + len
      end

      @[AlwaysInline]
      private def emit_literal_slow(d : Pointer(UInt8), src : Pointer(UInt8), len : Int32) : Pointer(UInt8)
        return d if len == 0
        n = len &- 1
        if n < 60
          d.value = (n << 2).to_u8!
          d += 1
        else
          d = emit_literal_header(d, n)
        end
        Intrinsics.memcpy(d.as(Void*), src.as(Void*), len.to_u64, false)
        d + len
      end

      @[AlwaysInline]
      private def emit_literal_header(d : Pointer(UInt8), n : Int32) : Pointer(UInt8)
        if n < (1 << 8)
          d[0] = (60 << 2).to_u8
          d[1] = n.to_u8
          d + 2
        elsif n < (1 << 16)
          d[0] = (61 << 2).to_u8
          d[1] = (n & 0xFF).to_u8
          d[2] = ((n >> 8) & 0xFF).to_u8
          d + 3
        elsif n < (1 << 24)
          d[0] = (62 << 2).to_u8
          d[1] = (n & 0xFF).to_u8
          d[2] = ((n >> 8) & 0xFF).to_u8
          d[3] = ((n >> 16) & 0xFF).to_u8
          d + 4
        else
          d[0] = (63 << 2).to_u8
          u32 = n.to_u32
          Intrinsics.memcpy((d + 1).as(Void*), pointerof(u32).as(Void*), 4_u64, false)
          d + 5
        end
      end

      @[AlwaysInline]
      private def emit_copy_ptr(d : Pointer(UInt8), offset : Int32, length : Int32) : Pointer(UInt8)
        rem = length
        while rem >= 68
          d[0] = (2_u8 | (63_u8 << 2))
          d[1] = (offset & 0xFF).to_u8
          d[2] = ((offset >> 8) & 0xFF).to_u8
          d += 3
          rem -= 64
        end
        if rem > 64
          d[0] = (2_u8 | (59_u8 << 2))
          d[1] = (offset & 0xFF).to_u8
          d[2] = ((offset >> 8) & 0xFF).to_u8
          d += 3
          rem -= 60
        end
        if rem >= 4 && rem <= 11 && offset < 2048
          d[0] = (1_u8 | (((rem &- 4) << 2).to_u8) | (((offset >> 8) << 5).to_u8))
          d[1] = (offset & 0xFF).to_u8
          d + 2
        else
          d[0] = (2_u8 | (((rem &- 1) << 2).to_u8))
          d[1] = (offset & 0xFF).to_u8
          d[2] = ((offset >> 8) & 0xFF).to_u8
          d + 3
        end
      end

      @[AlwaysInline]
      private def write_uvarint_ptr(d : Pointer(UInt8), v : UInt64) : Pointer(UInt8)
        n = v
        p = d
        loop do
          b = (n & 0x7F_u64).to_u8
          n >>= 7
          if n != 0_u64
            p.value = b | 0x80_u8
            p += 1
          else
            p.value = b
            return p + 1
          end
        end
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
    end

    # Reusable thread-safe scratch pool for ORC Snappy/Zlib compression & decompression.
    class CompressionScratch
      MAX_POOLED = 16
      @@mutex = Sync::Mutex.new
      @@pool = [] of CompressionScratch

      property snappy_ht : Slice(UInt16)? = nil
      property comp_buf : Bytes = Bytes.empty
      @z_def_init : Bool = false
      @z_def : LibZ::ZStream = LibZ::ZStream.new
      @z_inf_init : Bool = false
      @z_inf : LibZ::ZStream = LibZ::ZStream.new

      def self.acquire : CompressionScratch
        @@mutex.synchronize { @@pool.pop? } || new
      end

      def release : Nil
        @comp_buf = Bytes.empty if @comp_buf.size > 4 * 1024 * 1024
        kept = @@mutex.synchronize do
          if @@pool.size < MAX_POOLED
            @@pool << self
            true
          else
            false
          end
        end
        unless kept
          finalize_streams
        end
      end

      def finalize
        finalize_streams
      end

      private def finalize_streams : Nil
        if @z_def_init
          LibZ.deflateEnd(pointerof(@z_def))
          @z_def_init = false
        end
        if @z_inf_init
          LibZ.inflateEnd(pointerof(@z_inf))
          @z_inf_init = false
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
        unless @z_def_init
          @z_def = LibZ::ZStream.new
          err = LibZ.deflateInit2(
            pointerof(@z_def),
            1, # Z_BEST_SPEED: RFC-1951 compliant, avoids zlib lvl-6 pathological float64 hash chains
            LibZ::Z_DEFLATED,
            -LibZ::MAX_BITS,
            LibZ::DEF_MEM_LEVEL,
            0,
            LibZ.zlibVersion,
            sizeof(LibZ::ZStream),
          )
          raise FormatError.new("ORC zlib deflateInit2 failed: #{err}") unless err.ok?
          @z_def_init = true
        else
          err = LibZ.deflateReset(pointerof(@z_def))
          raise FormatError.new("ORC zlib deflateReset failed: #{err}") unless err.ok?
        end

        bound = raw.size + (raw.size >> 8) + 64
        if @comp_buf.size < bound
          @comp_buf = Bytes.new(Math.max(bound, @comp_buf.size * 2))
        end

        @z_def.next_in = raw.to_unsafe
        @z_def.avail_in = raw.size.to_u32
        @z_def.next_out = @comp_buf.to_unsafe
        @z_def.avail_out = @comp_buf.size.to_u32

        res = LibZ.deflate(pointerof(@z_def), LibZ::Flush::FINISH)
        unless res.stream_end?
          raise FormatError.new("ORC zlib deflate failed: #{res}")
        end
        @comp_buf[0, @z_def.total_out.to_i32]
      end

      def decompress_zlib_into(compressed : Bytes, io : IO::Memory) : Nil
        return if compressed.empty?
        unless @z_inf_init
          @z_inf = LibZ::ZStream.new
          err = LibZ.inflateInit2(
            pointerof(@z_inf),
            -LibZ::MAX_BITS,
            LibZ.zlibVersion,
            sizeof(LibZ::ZStream),
          )
          raise FormatError.new("ORC zlib inflateInit2 failed: #{err}") unless err.ok?
          @z_inf_init = true
        else
          err = LibOrcZ.inflateReset(pointerof(@z_inf))
          raise FormatError.new("ORC zlib inflateReset failed: #{err}") unless err.ok?
        end

        out_cap = Math.max(262_144, compressed.size * 4)
        if @comp_buf.size < out_cap
          @comp_buf = Bytes.new(out_cap)
        end

        @z_inf.next_in = compressed.to_unsafe
        @z_inf.avail_in = compressed.size.to_u32

        loop do
          @z_inf.next_out = @comp_buf.to_unsafe
          @z_inf.avail_out = @comp_buf.size.to_u32
          res = LibZ.inflate(pointerof(@z_inf), LibZ::Flush::NO_FLUSH)
          produced = @comp_buf.size - @z_inf.avail_out.to_i32
          io.write(@comp_buf[0, produced]) if produced > 0
          break if res.stream_end?
          if res.ok? || res.buf_error?
            break if @z_inf.avail_in == 0 && produced == 0
          else
            raise FormatError.new("ORC zlib inflate failed: #{res}")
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
            io = IO::Memory.new(Math.max(64, len0 * 4))
            sc = CompressionScratch.acquire
            begin
              sc.decompress_zlib_into(payload, io)
            ensure
              sc.release
            end
            return io.to_slice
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
