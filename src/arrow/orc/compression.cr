require "arrow-array"
require "snappy"
require "sync"
require "zstd"
require "./proto"
require "./block_codecs"
require "./raw_deflate"

module Arrow
  module ORC
    # :nodoc:
    # Reusable thread-safe scratch pool for ORC compression & decompression.
    class CompressionScratch
      MAX_POOLED = 16
      private MAX_BUFFER = 4 * 1024 * 1024
      @@mutex = Sync::Mutex.new
      @@pool = [] of CompressionScratch

      @snappy_table : Slice(UInt16)? = nil
      @match_table : Slice(Int32)? = nil
      @deflate = RawDeflate.new
      @block = RawBuffer.new
      # Decompressed streams, handed out by `#borrow_buffer`.
      @buffers = [] of RawBuffer

      def self.acquire : CompressionScratch
        @@mutex.synchronize { @@pool.pop? } || new
      end

      def release : Nil
        @block.trim(MAX_BUFFER)
        @buffers.each(&.trim(MAX_BUFFER))
        @@mutex.synchronize do
          @@pool << self if @@pool.size < MAX_POOLED
        end
      end

      # Yields an empty buffer that is reused once the block returns.
      def borrow_buffer(& : RawBuffer -> T) : T forall T
        buffer = @buffers.pop? || RawBuffer.new
        buffer.clear
        begin
          yield buffer
        ensure
          @buffers << buffer
        end
      end

      # Compresses one block. The result is valid until the next call.
      def compress(raw : Bytes, kind : CompressionKind) : Bytes
        @block.clear
        case kind
        when .zlib?
          @deflate.compress(raw, @block)
        when .snappy?
          dst = @block.reserve(::Snappy.max_compressed_length(raw.size))
          table = @snappy_table ||= Slice(UInt16).new(::Snappy::HASH_SIZE, 0_u16)
          @block.advance(::Snappy.compress_into(raw, dst, table))
        when .lz4?
          dst = @block.reserve(Lz4Block.max_compressed_size(raw.size))
          table = @match_table ||= Slice(Int32).new(Lz4Block::HASH_SIZE, -1)
          @block.advance(Lz4Block.compress(raw, dst, table))
        when .lzo?
          dst = @block.reserve(LzoBlock.max_compressed_size(raw.size))
          table = @match_table ||= Slice(Int32).new(LzoBlock::HASH_SIZE, -1)
          @block.advance(LzoBlock.compress(raw, dst, table))
        when .zstd?
          bound = ::Zstd.compress_bound(raw.size)
          @block.advance(::Zstd.compress_into(raw, Bytes.new(@block.reserve(bound), bound), ZSTD_LEVEL))
        else
          raise UnsupportedError.new("Cannot write ORC files with #{kind} compression")
        end
        @block.to_slice
      rescue ex : ::Snappy::Error | ::Zstd::Error
        raise FormatError.new("ORC #{kind} compression failed: #{ex.message}")
      end

      private ZSTD_LEVEL = 1

      # Appends the decompressed form of one block to `output`, which grows by at
      # most `limit` bytes.
      def decompress(block : Bytes, kind : CompressionKind, limit : Int32, output : RawBuffer) : Nil
        return if block.empty?
        case kind
        when .zlib?
          @deflate.decompress(block, output, limit)
        when .snappy?
          length = CompressionChunkCodec.snappy_uncompressed_length(block, limit)
          output.advance(::Snappy.decompress_into(block, output.reserve(length), length))
        when .lz4?
          room = Math.min(limit.to_i64, block.size.to_i64 * 255).to_i32
          output.advance(Lz4Block.decompress(block, output.reserve(room), room))
        when .lzo?
          room = Math.min(limit.to_i64, block.size.to_i64 * 255).to_i32
          output.advance(LzoBlock.decompress(block, output.reserve(room), room))
        when .zstd?
          size = ::Zstd.decompressed_size(block)
          raise FormatError.new("ORC zstd chunk of #{size} bytes exceeds the #{limit} byte compression block") if size && size > limit
          room = size ? size.to_i32 : limit
          output.advance(::Zstd.decompress_into(block, Bytes.new(output.reserve(room), room)))
        else
          raise UnsupportedError.new("Unsupported ORC compression codec: #{kind}")
        end
      rescue ex : ::Snappy::Error | ::Zstd::Error
        raise FormatError.new("Corrupt ORC #{kind} chunk: #{ex.message}")
      end
    end

    # Apache ORC v0.12 compression chunk codec (`NONE`, `ZLIB`, `SNAPPY`, `LZ4`,
    # `LZO`, and `ZSTD`).
    #
    # Compressed streams consist of chunks with a 3-byte little-endian header:
    # `header = (compressed_length << 1) | (is_original ? 1 : 0)`.
    # `ZLIB` uses raw RFC 1951 deflate; the other codecs use their raw block or
    # frame format.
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

      # Largest chunk length representable in the 23-bit ORC chunk header.
      MAX_BLOCK_SIZE = 8_388_607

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
      #
      # Yields the uncompressed size of each chunk before it is written.
      def write_compressed_chunks(
        io : IO,
        raw : Bytes,
        kind : CompressionKind,
        block_size : Int32 = DEFAULT_BLOCK_SIZE,
        scratch : CompressionScratch? = nil,
      ) : Nil
        write_compressed_chunks(io, raw, kind, block_size, scratch) { }
      end

      # :ditto:
      def write_compressed_chunks(
        io : IO,
        raw : Bytes,
        kind : CompressionKind,
        block_size : Int32 = DEFAULT_BLOCK_SIZE,
        scratch : CompressionScratch? = nil,
        & : Int32 ->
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
            yield chunk_len
            compressed = sc.compress(slice, kind)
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
            compressed = sc.compress(slice, kind)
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

      # Metadata may take this much decompressed, or `MAX_METADATA_RATIO` times its
      # compressed size if that is more.
      private MAX_METADATA_BYTES = 64 * 1024 * 1024
      private MAX_METADATA_RATIO = 64

      # :nodoc:
      # Like `#decompress_stream`, for metadata, which a small file cannot make very large.
      def decompress_metadata(compressed : Bytes, kind : CompressionKind, block_size : Int32) : Bytes
        return compressed if kind.none? || compressed.empty?
        if original = single_original_chunk(compressed)
          return original
        end
        limit = Math.max(MAX_METADATA_BYTES.to_i64, compressed.size.to_i64 * MAX_METADATA_RATIO)
        with_scratch do |scratch|
          scratch.borrow_buffer do |buffer|
            decompress_stream_into(buffer, compressed, kind, block_size, scratch, limit)
            raise FormatError.new("ORC metadata of #{compressed.size} bytes expands to more than #{limit}") if buffer.size > limit
            buffer.to_slice.dup
          end
        end
      end

      # Decompresses an ORC chunked stream produced with `kind` into raw bytes.
      #
      # Returns `compressed` unchanged when `kind` is `CompressionKind::None` or
      # when `compressed` is empty. Raises `FormatError` on truncated headers,
      # corrupt payloads, and chunks larger than `block_size`.
      def decompress_stream(compressed : Bytes, kind : CompressionKind, block_size : Int32 = MAX_BLOCK_SIZE) : Bytes
        return compressed if kind.none? || compressed.empty?
        if original = single_original_chunk(compressed)
          return original
        end
        with_scratch do |scratch|
          scratch.borrow_buffer do |buffer|
            decompress_stream_into(buffer, compressed, kind, block_size, scratch)
            buffer.to_slice.dup
          end
        end
      end

      # :nodoc:
      # Appends the decompressed chunks of `compressed` to `output`, until that has more
      # than `needed` bytes.
      def decompress_stream_into(
        output : RawBuffer,
        compressed : Bytes,
        kind : CompressionKind,
        block_size : Int32,
        scratch : CompressionScratch,
        needed : Int64 = Int64::MAX,
      ) : Nil
        each_chunk(compressed) do |payload, original|
          if original
            output.append(payload)
          else
            scratch.decompress(payload, kind, block_size, output)
          end
          return if output.size > needed
        end
      end

      # :nodoc:
      # The chunk that two consecutive parts of a stream share.
      class SharedChunk
        @position = -1_i64
        @bytes = RawBuffer.new

        def [](position : Int64) : Bytes?
          @bytes.to_slice if position == @position
        end

        def []=(position : Int64, bytes : Bytes) : Nil
          return if position == @position
          @bytes.clear
          @bytes.append(bytes)
          @position = position
        end

        def release : Nil
          @bytes.free
          @position = -1_i64
        end
      end

      # :nodoc:
      # Like `#decompress_stream_into` for the part of a stream that starts at chunk
      # `offset`. Stops once it has `needed` bytes from chunk `last` on, which is kept
      # in `shared`, or more than `total` bytes.
      def decompress_part_into(
        output : RawBuffer,
        compressed : Bytes,
        kind : CompressionKind,
        block_size : Int32,
        scratch : CompressionScratch,
        offset : Int64,
        last : Int64,
        needed : Int32,
        shared : SharedChunk?,
        total : Int64,
      ) : Nil
        mark = 0
        each_chunk(compressed, partial: true) do |payload, original|
          position = offset + (payload.to_unsafe - compressed.to_unsafe) - 3
          mark = output.size if position == last
          if known = shared.try(&.[position])
            output.append(known)
          elsif original
            output.append(payload)
          else
            scratch.decompress(payload, kind, block_size, output)
          end
          return if output.size > total
          next if position < last
          shared[position] = output.to_slice + mark if shared && position == last
          return if output.size - mark >= needed
        end
      end

      # Decompresses an ORC stream directly into a newly allocated `AlignedBuffer` from `pool`,
      # avoiding intermediate GC `Bytes` copies. It may stop after more than `needed` bytes.
      def decompress_stream_to_aligned(
        compressed : Bytes,
        kind : CompressionKind,
        pool : Arrow::MemoryPool,
        block_size : Int32 = MAX_BLOCK_SIZE,
        needed : Int64 = Int64::MAX,
      ) : {Arrow::AlignedBuffer, Int32}
        return copy_to_aligned(compressed, pool) if kind.none? || compressed.empty?
        return snappy_to_aligned(compressed, pool, block_size) if kind.snappy?
        with_scratch do |scratch|
          scratch.borrow_buffer do |buffer|
            decompress_stream_into(buffer, compressed, kind, block_size, scratch, needed)
            copy_to_aligned(buffer.to_slice, pool)
          end
        end
      end

      # :nodoc:
      # Snappy expands at most 64 bytes per 3-byte copy element, so a larger claim is
      # corrupt and must be rejected before allocating for it.
      def snappy_uncompressed_length(chunk : Bytes, limit : Int32) : Int32
        length = ::Snappy.uncompressed_length(chunk)
        if length > limit || length.to_i64 > chunk.size.to_i64 * 64
          raise FormatError.new("Invalid Snappy uncompressed length #{length} for #{chunk.size} bytes")
        end
        length
      end

      private def with_scratch(& : CompressionScratch -> T) : T forall T
        scratch = CompressionScratch.acquire
        begin
          yield scratch
        ensure
          scratch.release
        end
      end

      private def copy_to_aligned(bytes : Bytes, pool : Arrow::MemoryPool) : {Arrow::AlignedBuffer, Int32}
        buf = Arrow::AlignedBuffer.allocate(bytes.size.to_i64, pool: pool, zero: false)
        buf.data_ptr.copy_from(bytes.to_unsafe, bytes.size)
        {buf, bytes.size}
      end

      private def snappy_to_aligned(compressed : Bytes, pool : Arrow::MemoryPool, block_size : Int32) : {Arrow::AlignedBuffer, Int32}
        total = 0
        each_chunk(compressed) do |payload, original|
          total += original ? payload.size : snappy_uncompressed_length(payload, block_size)
        end
        buf = Arrow::AlignedBuffer.allocate(total.to_i64, pool: pool, zero: false)
        begin
          written = 0
          each_chunk(compressed) do |payload, original|
            if original
              (buf.data_ptr + written).copy_from(payload.to_unsafe, payload.size)
              written += payload.size
            else
              written += ::Snappy.decompress_into(payload, buf.data_ptr + written, total - written)
            end
          end
          {buf, written}
        rescue ex
          buf.release
          raise ex
        end
      rescue ex : ::Snappy::Error
        raise FormatError.new("Corrupt ORC Snappy chunk: #{ex.message}")
      end

      # Returns the content of a stream that is one uncompressed chunk.
      private def single_original_chunk(compressed : Bytes) : Bytes?
        return nil if compressed.size < 3 || compressed[0].bit(0) == 0
        length = (IO::ByteFormat::LittleEndian.decode(UInt16, compressed).to_i32 | (compressed[2].to_i32 << 16)) >> 1
        compressed[3, length] if 3 + length == compressed.size
      end

      private def each_chunk(compressed : Bytes, partial : Bool = false, & : Bytes, Bool ->) : Nil
        p = compressed.to_unsafe
        n = compressed.size
        pos = 0
        while pos < n
          if pos + 3 > n
            return if partial
            raise FormatError.new("Truncated ORC compression chunk header at offset #{pos}")
          end
          header = p[pos].to_i32 | (p[pos + 1].to_i32 << 8) | (p[pos + 2].to_i32 << 16)
          pos += 3
          length = header >> 1
          if length > n - pos
            return if partial
            raise FormatError.new("Truncated ORC compression chunk payload (#{length} bytes at #{pos}/#{n})")
          end
          yield compressed[pos, length], header.odd?
          pos += length
        end
      end

      private def write_chunk_header(io : IO, length : Int32, original : Bool) : Nil
        header = (length.to_u32 << 1) | (original ? 1_u32 : 0_u32)
        io.write_byte((header & 0xFF_u32).to_u8)
        io.write_byte(((header >> 8) & 0xFF_u32).to_u8)
        io.write_byte(((header >> 16) & 0xFF_u32).to_u8)
      end
    end
  end
end
