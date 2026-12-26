require "arrow-schema"
require "./column_storage"
require "./encryption"
require "./proto"

module Arrow
  module ORC
    # Maps between `Arrow::Schema` and the pre-order list of `OrcType`s of a file.
    #
    # | Arrow | ORC |
    # |-------|-----|
    # | `Boolean`, `Int8`, `Int16`, `Int32`, `Int64` | `BOOLEAN`, `BYTE`, `SHORT`, `INT`, `LONG` |
    # | `Float32`, `Float64`, `Date32` | `FLOAT`, `DOUBLE`, `DATE` |
    # | `Utf8View` | `STRING`, `CHAR(n)`, `VARCHAR(n)` (see `TYPE_META_KEY`) |
    # | `BinaryView` | `BINARY`, `GEOMETRY`, `GEOGRAPHY` |
    # | `Timestamp` without / with a timezone | `TIMESTAMP` / `TIMESTAMP_INSTANT` |
    # | `Decimal128` | `DECIMAL` |
    # | `List`, `Map`, `Struct` | `LIST`, `MAP`, `STRUCT` |
    # | dense `Union` | `UNION` |
    #
    # These are only written, and read as the type above that the ORC type stands for:
    #
    # | Arrow | ORC |
    # |-------|-----|
    # | `Float16`, `Date64`, `FixedSizeBinary` | `FLOAT`, `DATE`, `BINARY` |
    # | `Decimal32`, `Decimal64`, `Decimal256` of up to 38 digits | `DECIMAL` |
    # | `ListView`, `FixedSizeList`, sparse `Union` | `LIST`, `LIST`, `UNION` |
    # | `Dictionary`, `RunEndEncoded` | the type of its values |
    #
    # ```
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
    #   Arrow::Field.new("tags", Arrow::DataType.list(Arrow::DataType.utf8_view), nullable: true),
    # ])
    # orc_types = Arrow::ORC::OrcSchemaMapper.to_orc_types(schema)
    # orc_types.map(&.kind) # => [Struct, Long, List, String]
    # ```
    module OrcSchemaMapper
      extend self

      # User metadata key storing per-column Arrow timestamp `Arrow::TimeUnit` overrides.
      TIME_UNIT_META_KEY = "arrow.time_units"

      # User metadata key marking files whose timestamps follow the standard ORC
      # convention for values before 1970. arrow-orc 1.0.0 wrote `TIME_UNIT_META_KEY`
      # without it and stored floored seconds.
      TIMESTAMP_CONVENTION_META_KEY = "arrow.timestamp_convention"

      # `Arrow::Field` metadata key holding the ORC type of a column that contains
      # `char(n)` or `varchar(n)`, for example `"array<varchar(10)>"`. It is set on
      # fields read from such files, and selects these types when writing.
      TYPE_META_KEY = "orc.type"

      # `Arrow::Field` metadata key that is `"true"` for columns that contain encrypted
      # values without a key: they are read as masked values. It is not written.
      MASKED_META_KEY = "orc.masked"

      # Name of the only column of a file whose rows are not structs.
      ROOT_VALUE_NAME = "value"

      # Deepest nesting of types that is read or written.
      MAX_NESTING = 200

      # Hive 0.11 wrote decimals without a precision and scale.
      private LEGACY_DECIMAL = {38, 18}

      # Returns `true` if `footer` was written by arrow-orc 1.0.0 with timestamps.
      def legacy_timestamps?(footer : Footer) : Bool
        footer.metadata.has_key?(TIME_UNIT_META_KEY) && !footer.metadata.has_key?(TIMESTAMP_CONVENTION_META_KEY)
      end

      # Builds the pre-order ORC type tree (root `STRUCT` at index `0`) for `schema`.
      #
      # Raises `UnsupportedError` if ORC has no equivalent of a column's type.
      def to_orc_types(schema : Arrow::Schema) : Array(OrcType)
        types = [OrcType.new(TypeKind::Struct)]
        schema = ColumnStorage.schema(schema)
        subtypes = schema.fields.map do |field|
          id = types.size
          append_type(types, field.data_type, 1)
          apply_field_metadata(types, id, field)
          id.to_u32
        end
        types[0] = OrcType.new(TypeKind::Struct, subtypes: subtypes, field_names: schema.fields.map(&.name))
        types
      end

      # Converts an `Arrow::DataType` to its corresponding ORC `TypeKind`.
      #
      # Raises `UnsupportedError` if the Arrow type is not supported by ORC.
      def arrow_to_orc_kind(dt : Arrow::DataType) : TypeKind
        case ColumnStorage.type(dt).kind
        when .boolean?     then TypeKind::Boolean
        when .int8?        then TypeKind::Byte
        when .int16?       then TypeKind::Short
        when .int32?       then TypeKind::Int
        when .int64?       then TypeKind::Long
        when .float32?     then TypeKind::Float
        when .float64?     then TypeKind::Double
        when .utf8_view?   then TypeKind::String
        when .binary_view? then TypeKind::Binary
        when .date32?      then TypeKind::Date
        when .timestamp?   then dt.timezone ? TypeKind::TimestampInstant : TypeKind::Timestamp
        when .decimal128?  then TypeKind::Decimal
        when .list?        then TypeKind::List
        when .map?         then TypeKind::Map
        when .struct?      then TypeKind::Struct
        when .union?       then TypeKind::Union
        when .dictionary?  then arrow_to_orc_kind(dt.child_types.not_nil![1])
        else                    raise UnsupportedError.new("Unsupported Arrow type for ORC: #{dt}")
        end
      end

      # Returns the ORC column id of each top-level field of the file.
      def column_ids(footer : Footer) : Array(Int32)
        footer.types[0].kind.struct? ? footer.types[0].subtypes.map(&.to_i32) : [0]
      end

      # Reconstructs an `Arrow::Schema` from an ORC `Footer`'s root `STRUCT` type,
      # the time units in its metadata, and its other user metadata.
      def to_arrow_schema(footer : Footer, encryption : FileEncryption? = nil) : Arrow::Schema
        raise FormatError.new("ORC footer has no root type") if footer.types.empty?
        root = footer.types[0]
        unless root.kind.struct?
          type, _ = read_type(footer.types, 0_u32, 0, 1) { |id| time_unit(footer, id) }
          return Arrow::Schema.new([Arrow::Field.new(ROOT_VALUE_NAME, type, nullable: true, metadata: field_metadata(footer.types, 0, encryption.try(&.masked_field?(0)) || false))])
        end

        units = parse_time_units(footer.metadata[TIME_UNIT_META_KEY]?)
        legacy_ts = legacy_timestamps?(footer)
        next_id = 1
        fields = root.subtypes.map_with_index do |col_id, idx|
          name = root.field_names[idx]? || "col_#{idx}"
          unit = units[idx.to_s]?
          dt, next_id = read_type(footer.types, col_id, next_id, 1) do |id|
            (id == col_id ? unit : units["##{id}"]?) || time_unit(footer, id)
          end
          dt = Arrow::DataType.timestamp(dt.time_unit.not_nil!, "UTC") if legacy_ts && dt.kind.timestamp?
          Arrow::Field.new(name, dt, nullable: true, metadata: field_metadata(footer.types, col_id.to_i32, encryption.try(&.masked_field?(idx)) || false))
        end
        Arrow::Schema.new(fields, metadata: schema_metadata(footer))
      end

      # Milliseconds since 1970 that fit in nanoseconds in every timezone.
      private NANOSECOND_RANGE = (Int64::MIN // 1_000_000 + 2 * 86_400_000)..(Int64::MAX // 1_000_000 - 2 * 86_400_000)

      # ORC has nanoseconds in every year, but Arrow only from 1677 to 2262. Columns with
      # values outside of that, according to the statistics, get microseconds.
      private def time_unit(footer : Footer, id : UInt32) : Arrow::TimeUnit
        if stats = footer.statistics[id]?.try(&.timestamp_statistics)
          bounds = {stats.minimum_utc, stats.maximum_utc, stats.minimum_local, stats.maximum_local}
          return Arrow::TimeUnit::Microsecond if bounds.any? { |bound| bound && !NANOSECOND_RANGE.includes?(bound) }
        end
        Arrow::TimeUnit::Nanosecond
      end

      # Encodes timestamp column `Arrow::TimeUnit` metadata for storage under
      # `TIME_UNIT_META_KEY` in the ORC `Footer`, or returns `nil` when `schema`
      # contains no timestamp columns.
      #
      # Top-level columns are identified by their index, as in arrow-orc 1.0.0, and
      # nested ones by `#` and their ORC column id.
      def encode_time_units(schema : Arrow::Schema) : Bytes?
        parts = [] of String
        next_id = 1
        ColumnStorage.schema(schema).fields.each_with_index do |field, idx|
          top = next_id
          next_id = each_leaf(field.data_type, next_id) do |id, dt|
            next unless dt.kind.timestamp?
            unit = dt.time_unit || Arrow::TimeUnit::Nanosecond
            parts << (id == top ? "#{idx}:#{unit.value}" : "##{id}:#{unit.value}")
          end
        end
        parts.empty? ? nil : parts.join(',').to_slice.dup
      end

      # Renders the type at `id` in the notation of ORC schemas, for example
      # `"struct<a:int,b:array<char(3)>>"`.
      def type_text(types : Array(OrcType), id : Int32) : String
        String.build { |io| write_type(io, types, id) }
      end

      private def append_type(types : Array(OrcType), dt : Arrow::DataType, depth : Int32) : UInt32
        raise UnsupportedError.new("ORC types can be nested at most #{MAX_NESTING} levels deep") if depth > MAX_NESTING
        return append_type(types, dt.child_types.not_nil![1], depth) if dt.kind.dictionary?
        id = types.size
        kind = arrow_to_orc_kind(dt)
        types << OrcType.new(kind)
        case kind
        when .decimal?
          types[id] = OrcType.new(kind, precision: dt.precision.not_nil!.to_u32, scale: dt.scale.not_nil!.to_u32)
        when .list?, .map?, .struct?, .union?
          subtypes = dt.child_types.not_nil!.map { |child| append_type(types, child, depth + 1) }
          raise UnsupportedError.new("ORC unions need a member") if kind.union? && subtypes.empty?
          names = kind.struct? ? dt.child_names.not_nil! : [] of String
          types[id] = OrcType.new(kind, subtypes: subtypes, field_names: names)
        end
        id.to_u32
      end

      private def each_leaf(dt : Arrow::DataType, id : Int32, &block : Int32, Arrow::DataType ->) : Int32
        return each_leaf(dt.child_types.not_nil![1], id, &block) if dt.kind.dictionary?
        children = dt.child_types
        block.call(id, dt) unless children
        next_id = id + 1
        children.try &.each { |child| next_id = each_leaf(child, next_id, &block) }
        next_id
      end

      # Column ids must be pre-order, which also rules out cycles and shared nodes.
      private def read_type(types : Array(OrcType), col_id : UInt32, next_id : Int32, depth : Int32, &unit : UInt32 -> Arrow::TimeUnit) : {Arrow::DataType, Int32}
        raise FormatError.new("Unexpected ORC column id #{col_id} (expected #{next_id})") unless col_id == next_id
        raise UnsupportedError.new("ORC types are nested deeper than #{MAX_NESTING} levels") if depth > MAX_NESTING
        type = types[col_id]? || raise FormatError.new("ORC schema references missing type #{col_id}")
        next_id += 1
        children = type.subtypes.map do |child_id|
          child, next_id = read_type(types, child_id, next_id, depth + 1, &unit)
          child
        end
        {build_type(type, children, unit.call(col_id)), next_id}
      end

      private def build_type(type : OrcType, children : Array(Arrow::DataType), unit : Arrow::TimeUnit) : Arrow::DataType
        case type.kind
        in .boolean?                   then Arrow::DataType.boolean
        in .byte?                      then Arrow::DataType.int8
        in .short?                     then Arrow::DataType.int16
        in .int?                       then Arrow::DataType.int32
        in .long?                      then Arrow::DataType.int64
        in .float?                     then Arrow::DataType.float32
        in .double?                    then Arrow::DataType.float64
        in .string?, .varchar?, .char? then Arrow::DataType.utf8_view
        in .binary?, .geometry?        then Arrow::DataType.binary_view
        in .geography?                 then Arrow::DataType.binary_view
        in .date?                      then Arrow::DataType.date32
        in .timestamp?                 then Arrow::DataType.timestamp(unit)
        in .timestamp_instant?         then Arrow::DataType.timestamp(unit, "UTC")
        in .decimal?                   then decimal_type(type)
        in .list?
          expect_children(type, children, 1)
          Arrow::DataType.list(children[0])
        in .map?
          expect_children(type, children, 2)
          Arrow::DataType.map(children[0], children[1])
        in .struct?
          Arrow::DataType.struct_type(children.map_with_index { |child, i| {type.field_names[i]? || "col_#{i}", child} })
        in .union?
          raise FormatError.new("ORC union has #{children.size} types") unless 1 <= children.size <= 128
          # ORC has no names for them. These are the ones that Arrow C++ uses.
          fields = children.map_with_index { |child, i| Arrow::Field.new("_union_#{i}", child, nullable: true) }
          Arrow::DataType.union(fields, Arrow::UnionMode::Dense)
        end
      end

      private def expect_children(type : OrcType, children : Array(Arrow::DataType), count : Int32) : Nil
        raise FormatError.new("ORC #{type.kind} type has #{children.size} children") unless children.size == count
      end

      private def decimal_type(type : OrcType) : Arrow::DataType
        precision = type.precision || 0_u32
        return Arrow::DataType.decimal128(*LEGACY_DECIMAL) if precision == 0
        scale = type.scale || 0_u32
        unless precision <= 38 && scale <= precision
          raise FormatError.new("Invalid ORC decimal type decimal(#{precision},#{scale})")
        end
        Arrow::DataType.decimal128(precision, scale)
      end

      private def field_metadata(types : Array(OrcType), id : Int32, masked : Bool) : Hash(String, String)?
        metadata = types[id].attributes.try(&.dup)
        (metadata ||= {} of String => String)[MASKED_META_KEY] = "true" if masked
        if sized_text?(types, id)
          (metadata ||= {} of String => String)[TYPE_META_KEY] = type_text(types, id)
        end
        metadata
      end

      private def sized_text?(types : Array(OrcType), id : Int32) : Bool
        type = types[id]
        type.kind.char? || type.kind.varchar? || type.subtypes.any? { |child| sized_text?(types, child.to_i32) }
      end

      private def schema_metadata(footer : Footer) : Hash(String, String)?
        metadata = {} of String => String
        footer.metadata.each do |key, value|
          next if key == TIME_UNIT_META_KEY || key == TIMESTAMP_CONVENTION_META_KEY
          text = String.new(value)
          metadata[key] = text if text.valid_encoding?
        end
        metadata.empty? ? nil : metadata
      end

      private def parse_time_units(raw : Bytes?) : Hash(String, Arrow::TimeUnit)
        res = {} of String => Arrow::TimeUnit
        return res unless raw && !raw.empty?
        String.new(raw).split(',') do |entry|
          column, _, value = entry.rpartition(':')
          unit = value.to_u8?.try { |v| Arrow::TimeUnit.from_value?(v) }
          res[column] = unit if unit
        end
        res
      end

      private def apply_field_metadata(types : Array(OrcType), id : Int32, field : Arrow::Field) : Nil
        return unless metadata = field.metadata
        if text = metadata[TYPE_META_KEY]?
          TypeParser.new(text).apply(types, id)
        end
        attributes = metadata.reject(TYPE_META_KEY, MASKED_META_KEY)
        return if attributes.empty?
        type = types[id]
        type.attributes = attributes
        types[id] = type
      end

      private def write_type(io : IO, types : Array(OrcType), id : Int32) : Nil
        type = types[id]
        case type.kind
        when .byte?              then io << "tinyint"
        when .short?             then io << "smallint"
        when .long?              then io << "bigint"
        when .timestamp_instant? then io << "timestamp with local time zone"
        when .char?, .varchar?   then io << type.kind.to_s.downcase << '(' << (type.maximum_length || 0) << ')'
        when .decimal?           then io << "decimal(" << (type.precision || 0) << ',' << (type.scale || 0) << ')'
        when .list?, .map?, .union?
          io << (type.kind.list? ? "array" : type.kind.map? ? "map" : "uniontype") << '<'
          type.subtypes.join(io, ',') { |child, _| write_type(io, types, child.to_i32) }
          io << '>'
        when .struct?
          io << "struct<"
          type.subtypes.each_with_index do |child, i|
            io << ',' if i > 0
            name = type.field_names[i]? || "col_#{i}"
            name.matches?(/\A\w+\z/) ? io << name : io << '`' << name.gsub("`", "``") << '`'
            io << ':'
            write_type(io, types, child.to_i32)
          end
          io << '>'
        else io << type.kind.to_s.downcase
        end
      end

      # Reads the notation of `OrcSchemaMapper#type_text` to turn the `STRING`
      # columns of an otherwise equal type into `CHAR(n)` and `VARCHAR(n)`.
      private struct TypeParser
        @pos = 0

        def initialize(@text : String)
          @chars = @text.chars
        end

        def apply(types : Array(OrcType), id : Int32) : Nil
          parse(types, id)
          mismatch(types, id) unless @pos == @chars.size
        end

        private def parse(types : Array(OrcType), id : Int32) : Nil
          type = types[id]
          word = take_while { |c| c != '<' && c != '>' && c != ',' && c != '(' }.strip
          case word
          when "char", "varchar"
            length = arguments.first?.try(&.to_u32?)
            mismatch(types, id) unless type.kind.string? && length && length > 0
            type.kind = word == "char" ? TypeKind::Char : TypeKind::Varchar
            type.maximum_length = length
            types[id] = type
          when "decimal"
            mismatch(types, id) unless type.kind.decimal? && arguments == [type.precision.to_s, type.scale.to_s]
          when "array", "map", "struct", "uniontype"
            expected = case word
                       when "array"  then TypeKind::List
                       when "map"    then TypeKind::Map
                       when "struct" then TypeKind::Struct
                       else               TypeKind::Union
                       end
            mismatch(types, id) unless type.kind == expected
            expect('<', types, id)
            type.subtypes.each_with_index do |child, i|
              expect(',', types, id) if i > 0
              if type.kind.struct?
                mismatch(types, id) unless field_name == type.field_names[i]
                expect(':', types, id)
              end
              parse(types, child.to_i32)
            end
            expect('>', types, id)
          else
            mismatch(types, id) unless word == OrcSchemaMapper.type_text(types, id)
          end
        end

        private def field_name : String
          return take_while { |c| c != ':' } unless @chars[@pos]? == '`'
          String.build do |io|
            @pos += 1
            while char = @chars[@pos]?
              @pos += 1
              if char == '`'
                break unless @chars[@pos]? == '`'
                @pos += 1
              end
              io << char
            end
          end
        end

        private def arguments : Array(String)
          return [] of String unless @chars[@pos]? == '('
          @pos += 1
          list = take_while { |c| c != ')' }
          @pos += 1
          list.split(',').map(&.strip)
        end

        private def take_while(& : Char -> Bool) : String
          start = @pos
          while (char = @chars[@pos]?) && yield char
            @pos += 1
          end
          @chars[start...@pos].join
        end

        private def expect(char : Char, types : Array(OrcType), id : Int32) : Nil
          mismatch(types, id) unless @chars[@pos]? == char
          @pos += 1
        end

        private def mismatch(types : Array(OrcType), id : Int32) : NoReturn
          raise UnsupportedError.new("Field metadata #{TYPE_META_KEY}=#{@text.inspect} does not fit the column type #{OrcSchemaMapper.type_text(types, id)}")
        end
      end
    end
  end
end
