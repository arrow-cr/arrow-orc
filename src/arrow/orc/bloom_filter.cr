module Arrow
  module ORC
    # Bloom filter of one row group, compatible with the ORC Java and C++ libraries.
    #
    # ```
    # filter = Arrow::ORC::BloomFilter.for(10_000, 0.01)
    # filter.add(42_i64)
    # filter.includes?(42_i64) # => true
    # ```
    class BloomFilter
      # Number of bits set per value.
      getter hash_functions : Int32

      @words : Array(UInt64)

      # Creates a filter over existing 64-bit `words`.
      def initialize(@words : Array(UInt64), hash_functions : UInt32)
        @hash_functions = Math.min(hash_functions, 1024_u32).to_i32
      end

      # Creates an empty filter for `entries` values with a false positive
      # probability of `fpp`.
      def self.for(entries : Int32, fpp : Float64) : BloomFilter
        entries = Math.max(entries, 1)
        log2 = Math.log(2)
        bits = (-entries * Math.log(fpp) / (log2 * log2)).to_i64
        bits += 64 - bits % 64
        bits = Math.min(bits, Int32::MAX.to_i64 - 63)
        functions = Math.max(1, (bits / entries * log2).round(:ties_away).to_i32)
        new(Array(UInt64).new((bits // 64).to_i32, 0_u64), functions.to_u32)
      end

      # Creates a filter from the little-endian bytes of its words.
      def self.from_bytes(bytes : Bytes, hash_functions : UInt32) : BloomFilter
        words = Array(UInt64).new(bytes.size // 8) do |i|
          IO::ByteFormat::LittleEndian.decode(UInt64, bytes[i * 8, 8])
        end
        new(words, hash_functions)
      end

      # Returns the words as little-endian bytes.
      def to_bytes : Bytes
        bytes = Bytes.new(@words.size * 8)
        @words.each_with_index { |word, i| IO::ByteFormat::LittleEndian.encode(word, bytes[i * 8, 8]) }
        bytes
      end

      # Whether the filter has bits to test. An empty filter excludes nothing.
      def usable? : Bool
        !@words.empty? && @hash_functions > 0 && @words.size <= Int32::MAX // 64
      end

      # Adds an integer, a date (in days), or a timestamp (in UTC milliseconds).
      def add(value : Int64) : Nil
        set(BloomFilter.hash(value))
      end

      # Adds a floating-point value.
      def add(value : Float64) : Nil
        add(BloomFilter.bits(value))
      end

      # Adds the bytes of a string, a binary value, or a decimal in text form.
      def add(value : Bytes) : Nil
        set(BloomFilter.hash(value))
      end

      # Returns `false` if `value` was certainly not added.
      def includes?(value : Int64 | Float64 | Bytes) : Bool
        return true unless usable?
        hash = case value
               in Int64   then BloomFilter.hash(value)
               in Float64 then BloomFilter.hash(BloomFilter.bits(value))
               in Bytes   then BloomFilter.hash(value)
               end
        each_position(hash) { |pos| return false if @words.unsafe_fetch(pos >> 6).bit(pos & 63) == 0 }
        true
      end

      private def set(hash : UInt64) : Nil
        each_position(hash) { |pos| @words.to_unsafe[pos >> 6] |= 1_u64 << (pos & 63) }
      end

      @[AlwaysInline]
      private def each_position(hash : UInt64, & : Int32 ->) : Nil
        low = hash.to_i32!
        high = (hash >> 32).to_i32!
        bits = @words.size &* 64
        combined = low
        @hash_functions.times do
          combined &+= high
          yield (combined < 0 ? ~combined : combined).remainder(bits)
        end
      end

      protected def self.bits(value : Float64) : Int64
        value.nan? ? 0x7ff8000000000000_i64 : value.unsafe_as(Int64)
      end

      # Thomas Wang's 64-bit integer hash.
      protected def self.hash(key : Int64) : UInt64
        key = ~key &+ (key << 21)
        key ^= key >> 24
        key = key &+ (key << 3) &+ (key << 8)
        key ^= key >> 14
        key = key &+ (key << 2) &+ (key << 4)
        key ^= key >> 28
        (key &+ (key << 31)).to_u64!
      end

      private C1   = 0x87c37b91114253d5_u64
      private C2   = 0x4cf5ad432745937f_u64
      private SEED =            104_729_u64

      # The 64-bit variant of Murmur3 used by ORC.
      protected def self.hash(bytes : Bytes) : UInt64
        ptr = bytes.to_unsafe
        size = bytes.size
        hash = SEED
        blocks = size >> 3
        blocks.times do |i|
          hash ^= mix(IO::ByteFormat::LittleEndian.decode(UInt64, Bytes.new(ptr + i * 8, 8)))
          hash = hash.rotate_left(27) &* 5 &+ 0x52dce729_u64
        end
        rest = size & 7
        if rest > 0
          tail = 0_u64
          rest.times { |i| tail |= ptr[blocks * 8 + i].to_u64 << (i * 8) }
          hash ^= mix(tail)
        end
        hash ^= size.to_u64
        hash ^= hash >> 33
        hash &*= 0xff51afd7ed558ccd_u64
        hash ^= hash >> 33
        hash &*= 0xc4ceb9fe1a85ec53_u64
        hash ^ (hash >> 33)
      end

      @[AlwaysInline]
      private def self.mix(k : UInt64) : UInt64
        (k &* C1).rotate_left(31) &* C2
      end
    end
  end
end
