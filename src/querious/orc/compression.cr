require "compress/deflate"
require "./proto"

module Querious
  module Orc
    # Pure-Crystal Snappy block compressor/decompressor for ORC `SNAPPY` chunks.
    module SnappyCodec
      extend self

      HASH_BITS       = 14
      HASH_SIZE       = 1 << HASH_BITS
      MAX_COPY_OFFSET = 65_535

      def decompress(src : Bytes) : Bytes
        return Bytes.empty if src.empty?
        pos = 0
        uncompressed_len, pos = read_uvarint(src, pos)
        return Bytes.empty if uncompressed_len == 0

        dst = Bytes.new(uncompressed_len.to_i32)
        out_pos = 0
        src_len = src.size

        while pos < src_len
          tag = src[pos]
          pos += 1
          tag_type = tag & 0x03_u8

          case tag_type
          when 0_u8
            len_code = (tag >> 2).to_i32
            lit_len = if len_code < 60
                        len_code + 1
                      else
                        extra_bytes = len_code - 59
                        raise FormatError.new("Truncated Snappy literal length") if pos + extra_bytes > src_len
                        val = 0
                        extra_bytes.times { |k| val |= src[pos + k].to_i32 << (k * 8) }
                        pos += extra_bytes
                        val + 1
                      end
            raise FormatError.new("Truncated Snappy literal") if pos + lit_len > src_len
            raise FormatError.new("Snappy literal overflow") if out_pos + lit_len > dst.size
            src[pos, lit_len].copy_to(dst[out_pos, lit_len])
            pos += lit_len
            out_pos += lit_len
          when 1_u8
            raise FormatError.new("Truncated Snappy copy-1") if pos >= src_len
            copy_len = ((tag >> 2) & 0x07_u8).to_i32 + 4
            offset = (((tag & 0xE0_u8).to_i32) << 3) | src[pos].to_i32
            pos += 1
            out_pos = copy_match(dst, out_pos, offset, copy_len)
          when 2_u8
            raise FormatError.new("Truncated Snappy copy-2") if pos + 2 > src_len
            copy_len = (tag >> 2).to_i32 + 1
            offset = src[pos].to_i32 | (src[pos + 1].to_i32 << 8)
            pos += 2
            out_pos = copy_match(dst, out_pos, offset, copy_len)
          else
            raise FormatError.new("Truncated Snappy copy-4") if pos + 4 > src_len
            copy_len = (tag >> 2).to_i32 + 1
            offset = (src[pos].to_u32 |
                      (src[pos + 1].to_u32 << 8) |
                      (src[pos + 2].to_u32 << 16) |
                      (src[pos + 3].to_u32 << 24)).to_i32
            pos += 4
            out_pos = copy_match(dst, out_pos, offset, copy_len)
          end
        end

        raise FormatError.new("Snappy output size mismatch: expected #{dst.size}, got #{out_pos}") unless out_pos == dst.size
        dst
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

      @[AlwaysInline]
      private def copy_match(dst : Bytes, out_pos : Int32, offset : Int32, copy_len : Int32) : Int32
        raise FormatError.new("Invalid Snappy copy offset #{offset}") if offset <= 0 || offset > out_pos
        raise FormatError.new("Snappy copy overflow") if out_pos + copy_len > dst.size
        src_pos = out_pos - offset
        if offset >= copy_len
          dst[src_pos, copy_len].copy_to(dst[out_pos, copy_len])
        else
          copy_len.times { |k| dst[out_pos + k] = dst[src_pos + k] }
        end
        out_pos + copy_len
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

      private def read_uvarint(src : Bytes, pos : Int32) : {UInt64, Int32}
        res = 0_u64
        shift = 0
        i = pos
        loop do
          raise FormatError.new("Unexpected EOF in Snappy varint") if i >= src.size
          b = src[i]
          i += 1
          res |= ((b & 0x7F_u8).to_u64 << shift)
          return {res, i} if (b & 0x80_u8) == 0_u8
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

      def decompress_stream(compressed : Bytes, kind : CompressionKind) : Bytes
        return compressed if kind.none? || compressed.empty?

        io = IO::Memory.new(compressed.size * 2)
        pos = 0
        n = compressed.size
        while pos < n
          raise FormatError.new("Truncated ORC compression chunk header at offset #{pos}") if pos + 3 > n
          header = compressed[pos].to_u32 |
                   (compressed[pos + 1].to_u32 << 8) |
                   (compressed[pos + 2].to_u32 << 16)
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

      # Decompresses a single ORC compression chunk sequence starting at `chunk_offset`
      # up to `chunk_end_offset` (or end of `compressed`).
      def decompress_slice(
        compressed : Bytes,
        kind : CompressionKind,
        start_offset : Int32,
        end_offset : Int32 = compressed.size,
      ) : Bytes
        return Bytes.empty if start_offset >= end_offset
        decompress_stream(compressed[start_offset, end_offset - start_offset], kind)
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
