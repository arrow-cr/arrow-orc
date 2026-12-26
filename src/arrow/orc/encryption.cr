require "./proto"
require "openssl/cipher"

module Arrow
  module ORC
    # Raised when a column would be read as its masked values, but `MaskedColumns::Refuse`
    # was asked for.
    class MaskedColumnError < Error
    end

    # Raised when a key does not decrypt the columns that name it.
    class EncryptionKeyError < Error
    end

    # What to do with encrypted columns that no key is available for.
    enum MaskedColumns
      # Return the masked values that the writer stored for readers without the key, as all
      # ORC readers do. They are nulls unless the writer chose another mask. The fields of
      # such columns have the metadata `OrcSchemaMapper::MASKED_META_KEY`.
      Read

      # Raise `MaskedColumnError` when a masked column is read or filtered by.
      Refuse
    end

    # Gives access to the local keys of a file, which are stored encrypted with master keys.
    #
    # `Keyring` holds master keys in memory. Subclass this to ask a key management service.
    # It is only called while the metadata of a file is read.
    abstract class KeyProvider
      # Returns the 16 or 32 bytes of the local key that is stored as `encrypted`, or `nil`
      # without access to the master key `key`. Its columns are masked then.
      abstract def local_key(key : EncryptionKey, encrypted : Bytes) : Bytes?
    end

    # Master keys by name, for files written with the key provider of Hadoop, which is also
    # that of Ranger and of the `InMemoryKeystore` of ORC Java.
    #
    # ```
    # keys = Arrow::ORC::Keyring.new({"pii" => ("0123456789abcdef").to_slice})
    # meta = Arrow::ORC::Reader.read_file_meta(io, keys: keys)
    # meta.masked_columns.map(&.name) # => the columns that need other keys
    # ```
    class Keyring < KeyProvider
      @keys = {} of {String, UInt32?} => Bytes

      # Creates a keyring from the bytes of keys by name.
      def initialize(keys : Hash(String, Bytes) = {} of String => Bytes)
        keys.each { |name, bytes| add(name, bytes) }
      end

      # Adds a key of 16 or 32 bytes. Without a `version` it stands for all versions that
      # are not added.
      def add(name : String, bytes : Bytes, version : UInt32? = nil) : self
        raise ArgumentError.new("The key #{name.inspect} has #{bytes.size} bytes, not 16 or 32") unless bytes.size.in?(16, 32)
        @keys[{name, version}] = bytes.dup
        self
      end

      # :inherit:
      def local_key(key : EncryptionKey, encrypted : Bytes) : Bytes?
        return nil unless master = @keys[{key.name, key.version}]? || @keys[{key.name, nil}]?
        unless key.provider.hadoop? || key.provider.unknown?
          raise UnsupportedError.new("The local keys of #{key} are encrypted by #{key.provider}, which needs a KeyProvider of its own")
        end
        unless master.size == key.algorithm.key_size && encrypted.size == master.size
          raise EncryptionKeyError.new("#{key} needs a key of #{key.algorithm.key_size} bytes, not #{master.size}")
        end
        AesCounter.new(master).apply(encrypted[0, 16].dup, encrypted)
      end

      # Leaves out the keys.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ' ' << @keys.keys.map(&.[0]).uniq! << '>'
      end

      # :ditto:
      def to_s(io : IO) : Nil
        inspect(io)
      end
    end

    # A column of a file that is stored encrypted, next to masked values for readers
    # without the key. Columns below it are encrypted with it.
    class EncryptedColumn
      # ORC column id.
      getter id : Int32

      # Index of the top-level field that is or contains the column, or `nil` if it is
      # the row itself, which contains all fields.
      getter field : Int32?

      # The key that encrypted the column.
      getter key : EncryptionKey

      # How the masked values were made, if the file tells.
      getter mask : DataMask?

      # Whether the masked values are read, as the key is not available.
      getter? masked : Bool

      # :nodoc:
      def initialize(@types : Array(OrcType), @id : Int32, @field : Int32?, @key : EncryptionKey, @mask : DataMask?, @masked : Bool)
      end

      # Names of the fields that lead to the column. Lists have `element`, maps `key` and
      # `value`, and unions `_union_0`, `_union_1`, …
      def path : Array(String)
        path = [] of String
        current = 0
        until current == @id
          type = @types[current]
          index = type.subtypes.rindex! { |child| child <= @id }
          path << case type.kind
          when .struct? then type.field_names[index]? || "col_#{index}"
          when .list?   then "element"
          when .map?    then index == 0 ? "key" : "value"
          else               "_union_#{index}"
          end
          current = type.subtypes[index].to_i32
        end
        path
      end

      # `#path` joined by dots.
      def name : String
        path.join('.')
      end
    end

    # :nodoc:
    # AES in counter mode.
    class AesCounter
      @cipher : OpenSSL::Cipher

      def initialize(key : Bytes)
        @cipher = OpenSSL::Cipher.new("aes-#{key.size * 8}-ctr")
        @cipher.decrypt
        @cipher.key = key
      end

      # Returns `bytes` decrypted, where `iv` is the counter of the first block and `skip`
      # the number of bytes in it before them.
      def apply(iv : Bytes, bytes : Bytes, skip : Int32 = 0) : Bytes
        @cipher.iv = iv
        @cipher.update(Bytes.new(skip)) if skip > 0
        @cipher.update(bytes)
      rescue ex : OpenSSL::Error
        raise EncryptionKeyError.new("OpenSSL failed to decrypt an ORC column: #{ex.message}")
      end
    end

    # :nodoc:
    # The streams of one stripe, or of the file tail, that one local key encrypts.
    class StreamCipher
      def initialize(key : Bytes, @stripe_id : UInt64)
        raise FormatError.new("ORC encryption stripe id #{@stripe_id} is out of range") unless 1 <= @stripe_id <= 0xffffff
        @counter = AesCounter.new(key)
        @iv = Bytes.new(16)
      end

      # Decrypts the part of a stream that starts at its byte `offset`.
      def decrypt(column : Int32, kind : UInt32, offset : Int64, bytes : Bytes) : Bytes
        return bytes if bytes.empty?
        raise FormatError.new("ORC column id #{column} is out of range for encryption") if column > 0xffffff
        IO::ByteFormat::BigEndian.encode((column.to_u32 << 8) | (kind >> 8), @iv)
        IO::ByteFormat::BigEndian.encode((kind << 24) | @stripe_id.to_u32, @iv + 4)
        IO::ByteFormat::BigEndian.encode((offset // 16).to_u64, @iv + 8)
        @counter.apply(@iv, bytes, (offset % 16).to_i32)
      end
    end

    # :nodoc:
    # The encrypted columns of a file, and the keys of those that can be decrypted.
    class FileEncryption
      # An encrypted subtree of the columns `root..last`, whose key is available.
      record Variant, index : Int32, root : Int32, last : Int32, footer_key : Bytes, stripe_keys : Array(Bytes)

      STRIPE_STATISTICS = 100_u32
      FILE_STATISTICS   = 101_u32

      getter columns : Array(EncryptedColumn)
      getter variants = [] of Variant

      @variant_of : Array(Variant?)
      @stripe_ids : Array(UInt64)
      @masked_fields : Set(Int32)
      @all_masked : Bool

      def initialize(@encryption : Encryption, footer : Footer, keys : KeyProvider?)
        types = footer.types
        lasts = last_ids(types)
        fields = types[0].kind.struct? ? types[0].subtypes : [0_u32]
        available = {} of UInt32 => Bool
        roots = @encryption.variants.map { |variant| check_root(variant, types.size) }
        masks = {} of UInt32 => DataMask
        @encryption.masks.each { |mask| mask.columns.each { |column| masks[column] ||= mask } }
        @variant_of = Array(Variant?).new(types.size, nil)
        @stripe_ids = stripe_ids(footer.stripes)
        local_keys = {} of {UInt32, Bytes} => Bytes
        # Each column belongs to the first variant whose key is available. `free` leads
        # from a column to the next one without a variant.
        free = Array(Int32).new(types.size + 1, &.itself)

        roots.each_with_index do |root, index|
          variant = @encryption.variants[index]
          next if available[variant.key]? == false
          key = @encryption.keys[variant.key]
          footer_key = local_key(keys, local_keys, key, variant.key, variant.encrypted_key)
          available[variant.key] = !footer_key.nil?
          next unless footer_key
          column = next_free(free, root)
          next if column > lasts[root]
          found = Variant.new(index, root, lasts[root], footer_key, stripe_keys(footer.stripes, index, key, variant.key, keys.not_nil!, local_keys))
          @variants << found
          while column <= lasts[root]
            @variant_of[column] = found
            free[column] = column + 1
            column = next_free(free, column)
          end
        end

        seen = Set(Int32).new
        @columns = roots.each_with_index.compact_map do |root, index|
          next unless seen.add?(root)
          field = (fields.bsearch_index { |id| id > root } || fields.size) - 1
          key = @encryption.keys[@variant_of[root].try { |found| @encryption.variants[found.index].key } || @encryption.variants[index].key]
          EncryptedColumn.new(types, root, field < 0 ? nil : field, key, masks[root]?, @variant_of[root].nil?)
        end.to_a
        masked = @columns.select(&.masked?)
        @all_masked = masked.any?(&.field.nil?)
        @masked_fields = masked.compact_map(&.field).to_set
      end

      # The variant to read column `id` from, or `nil` for the unencrypted streams.
      def variant(id : Int32) : Variant?
        @variant_of[id]?
      end

      # The cipher of a variant in stripe `index`.
      def cipher(variant : Variant, index : Int32) : StreamCipher
        StreamCipher.new(variant.stripe_keys[index], @stripe_ids[index])
      end

      # Whether a field that is read contains columns with masked values.
      def masked_field?(index : Int32) : Bool
        @all_masked || @masked_fields.includes?(index)
      end

      # The cipher of the statistics in the file tail.
      private def tail_cipher(variant : Variant) : StreamCipher
        StreamCipher.new(variant.footer_key, @stripe_ids.size.to_u64 + 1)
      end

      # Replaces the statistics of masked values in `footer` and `metadata` by those of the
      # real ones. The block returns encrypted bytes from an offset in the encrypted stripe
      # statistics, and `unpack` decompresses.
      def reveal_statistics(footer : Footer, metadata : FileMetadata?, unpack : Bytes -> Bytes, & : Int64, Int64 -> Bytes) : Nil
        offsets = statistics_offsets
        @variants.each do |variant|
          key = @encryption.keys[@encryption.variants[variant.index].key]
          cipher = tail_cipher(variant)
          stored = @encryption.variants[variant.index]
          with_key(key) do
            stats = StripeStatistics.decode(unpack.call(cipher.decrypt(variant.root, FILE_STATISTICS, 0_i64, stored.file_statistics))).col_stats
            replace(footer.statistics, stats, variant)
          end
          next unless metadata
          offset = offsets[variant.index]
          stored.stripe_statistics.each do |stream|
            length = stream.length.to_i64
            column = stream.column.to_i32
            if stream.kind.stripe_statistics? && @variant_of[column]?.try(&.index) == variant.index
              bytes = yield offset, length
              stats = with_key(key) { StripeStatistics.decode(unpack.call(cipher.decrypt(column, STRIPE_STATISTICS, 0_i64, bytes))).col_stats }
              raise FormatError.new("ORC column #{column} has statistics of #{stats.size} stripes, not #{@stripe_ids.size}") unless stats.size == @stripe_ids.size
              metadata.stripe_stats.each_with_index do |stripe, i|
                stripe.col_stats[column] = stats[i] if column < stripe.col_stats.size && i < stats.size
              end
            end
            offset += length
          end
        end
      end

      private def statistics_offsets : Array(Int64)
        offset = 0_i64
        @encryption.variants.map do |variant|
          start = offset
          variant.stripe_statistics.each { |stream| offset += stream.length.to_i64 }
          start
        end
      end

      private def replace(all : Array(ColumnStatistics), stats : Array(ColumnStatistics), variant : Variant) : Nil
        expected = variant.last - variant.root + 1
        raise FormatError.new("statistics of #{stats.size} columns, not #{expected}") unless stats.size == expected
        stats.each_with_index do |entry, i|
          column = variant.root + i
          all[column] = entry if column < all.size && @variant_of[column].try(&.index) == variant.index
        end
      end

      # Counter mode returns something for every key. What comes out of the wrong one is
      # neither compressed data nor a message.
      private def with_key(key : EncryptionKey, & : -> T) : T forall T
        yield
      rescue ex : FormatError | UnsupportedError | OverflowError | IndexError | ::ArgumentError
        raise EncryptionKeyError.new("The key for #{key} does not decrypt this file, or the file is corrupt: #{ex.message}", cause: ex)
      end

      private def check_root(variant : EncryptionVariant, columns : Int32) : Int32
        raise FormatError.new("Encrypted ORC column #{variant.root} does not exist") unless variant.root < columns
        raise FormatError.new("Encryption key #{variant.key} of ORC column #{variant.root} does not exist") unless variant.key < @encryption.keys.size
        variant.root.to_i32
      end

      private def next_free(free : Array(Int32), column : Int32) : Int32
        until free[column] == column
          free[column] = free[free[column]]
          column = free[column]
        end
        column
      end

      # The last column below each column. Ids are in pre-order, which was checked.
      private def last_ids(types : Array(OrcType)) : Array(Int32)
        lasts = Array(Int32).new(types.size, &.itself)
        (types.size - 1).downto(0) do |id|
          types[id].subtypes.last?.try { |child| lasts[id] = lasts[child.to_i32] }
        end
        lasts
      end

      private def stripe_ids(stripes : Array(StripeInformation)) : Array(UInt64)
        previous = 0_u64
        stripes.map { |stripe| previous = stripe.encrypt_stripe_id || previous &+ 1 }
      end

      private def stripe_keys(
        stripes : Array(StripeInformation),
        variant : Int32,
        key : EncryptionKey,
        key_index : UInt32,
        provider : KeyProvider,
        known : Hash({UInt32, Bytes}, Bytes),
      ) : Array(Bytes)
        current : Bytes? = nil
        stripes.map do |stripe|
          unless stripe.encrypted_local_keys.empty?
            encrypted = stripe.encrypted_local_keys[variant]? || raise FormatError.new("An ORC stripe lacks the local key of encryption variant #{variant}")
            current = local_key(provider, known, key, key_index, encrypted) || raise EncryptionKeyError.new("The local key of an ORC stripe cannot be decrypted with #{key}")
          end
          current || raise FormatError.new("ORC stripes have no local keys")
        end
      end

      private def local_key(provider : KeyProvider?, known : Hash({UInt32, Bytes}, Bytes), key : EncryptionKey, index : UInt32, encrypted : Bytes) : Bytes?
        return nil unless provider
        if found = known[{index, encrypted}]?
          return found
        end
        size = key.algorithm.key_size
        return nil if size == 0
        raise FormatError.new("The local key of #{key} has #{encrypted.size} bytes") if encrypted.empty?
        return nil unless bytes = provider.local_key(key, encrypted)
        raise EncryptionKeyError.new("The local key of #{key} has #{bytes.size} bytes, not #{size}") unless bytes.size == size
        known[{index, encrypted}] = bytes
      end
    end
  end
end
