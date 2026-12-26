require "arrow-array"
require "arrow-select"
require "./proto"

module Arrow
  module ORC
    # :nodoc:
    # Turns columns into those types that have a direct ORC equivalent, and gathers and
    # joins columns with unions.
    #
    # The unions it returns are always dense, and no dictionary holds a union.
    module ColumnStorage
      extend self

      private LARGEST_PRECISION = 38_u8

      # Bytes of fixed-size values that one buffer of views refers to.
      private VIEW_BUFFER_SIZE = 1_i64 << 30

      private MILLIS_PER_DAY = 86_400_000_i64

      # Returns the type that a column of type `dt` is stored as.
      #
      # Raises `UnsupportedError` for decimals that ORC has no room for.
      def type(dt : Arrow::DataType) : Arrow::DataType
        case dt.kind
        when .float16?           then Arrow::DataType.float32
        when .date64?            then Arrow::DataType.date32
        when .fixed_size_binary? then Arrow::DataType.binary_view
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          decimal_type(dt)
        when .run_end_encoded?
          type(dt.child_types.not_nil![1])
        when .dictionary?
          values = dt.dict_value_type
          stored = type(values)
          values == stored && !union?(stored) ? dt : stored
        when .fixed_size_list?, .list_view?
          Arrow::DataType.list(child_fields(dt)[0])
        when .list?
          rebuild(dt) { |fields| Arrow::DataType.list(fields[0]) }
        when .struct?
          rebuild(dt) { |fields| Arrow::DataType.struct_type(fields) }
        when .map?
          rebuild(dt) { |fields| Arrow::DataType.map(fields[0], fields[1], dt.keys_sorted?) }
        when .union?
          return Arrow::DataType.union(child_fields(dt), Arrow::UnionMode::Dense, dt.union_type_ids) if dt.union_mode.try(&.sparse?)
          rebuild(dt) { |fields| Arrow::DataType.union(fields, Arrow::UnionMode::Dense, dt.union_type_ids) }
        else
          dt
        end
      end

      # Returns `schema` with each type replaced by the one it is stored as.
      def schema(schema : Arrow::Schema) : Arrow::Schema
        fields = schema.fields
        stored = fields.map { |field| retype(field, type(field.data_type)) }
        return schema if stored.each_with_index.all? { |field, i| field.data_type == fields[i].data_type }
        Arrow::Schema.new(stored, metadata: schema.metadata)
      end

      # Whether there is a union in `dt`, for which the kernels may lack support.
      def union?(dt : Arrow::DataType) : Bool
        dt.kind.union? || (dt.child_types.try(&.any? { |child| union?(child) }) || false)
      end

      private def decimal_type(dt : Arrow::DataType) : Arrow::DataType
        precision = dt.precision.not_nil!
        scale = dt.scale.not_nil!
        # ORC has neither negative scales nor more fractional digits than digits.
        raise UnsupportedError.new("ORC decimals cannot have a negative scale: #{dt}") if scale < 0
        needed = Math.max(precision, scale.to_u8)
        raise UnsupportedError.new("ORC decimals have at most #{LARGEST_PRECISION} digits: #{dt}") if needed > LARGEST_PRECISION
        return dt if dt.kind.decimal128? && needed == precision
        Arrow::DataType.decimal128(needed, scale)
      end

      private def child_fields(dt : Arrow::DataType) : Array(Arrow::Field)
        dt.child_fields.not_nil!.map { |field| retype(field, type(field.data_type)) }
      end

      private def rebuild(dt : Arrow::DataType, & : Array(Arrow::Field) -> Arrow::DataType) : Arrow::DataType
        fields = child_fields(dt)
        types = dt.child_types.not_nil!
        fields.each_with_index.all? { |field, i| field.data_type == types[i] } ? dt : yield(fields)
      end

      private def retype(field : Arrow::Field, dt : Arrow::DataType) : Arrow::Field
        return field if field.data_type == dt
        Arrow::Field.new(field.name, dt, nullable: field.nullable?, metadata: field.metadata)
      end

      # Returns `col` as its storage type, to be released by the caller.
      def convert(col : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        dt = col.data_type
        stored = type(dt)
        return col.retain if stored == dt
        case col
        when Arrow::ConstantArray
          Arrow::Handles.collect { |handles| Arrow::ConstantArray.new(handles.add(convert(col.value, pool)), col.length) }
        when Arrow::DictionaryArray
          keys = Array(Int32).new(col.length) { |i| col.valid?(i) ? col.key_at(i) : -1 }
          converted(col.values, pool) { |values| take_nullable(values, keys, pool) }
        when Arrow::RunEndEncodedArray
          indices = col.value_indices(pool)
          begin
            converted(col.values, pool) { |values| take(values, indices, pool) }
          ensure
            indices.release
          end
        when Arrow::Float16Array
          primitives(col, Float32, stored, pool, &.to_f32)
        when Arrow::Int256Array
          primitives(col, Int128, stored, pool) do |value|
            wide = value.to_i128!
            raise ArgumentError.new("Value of #{dt} has more than #{LARGEST_PRECISION} digits") unless value == wide
            wide
          end
        when Arrow::Decimal128Array
          Arrow::Handles.collect do |handles|
            values = handles.add(col.values.retain)
            Arrow::Decimal128Array.new(values, col.length, handles.add(col.validity.try(&.retain)), stored)
          end
        when Arrow::Int32Array
          primitives(col, Int128, stored, pool, &.to_i128)
        when Arrow::Int64Array
          if dt.kind.date64?
            primitives(col, Int32, stored, pool) do |millis|
              days = millis // MILLIS_PER_DAY
              raise ArgumentError.new("Date64 value #{millis} is out of range") unless Int32::MIN <= days <= Int32::MAX
              days.to_i32
            end
          else
            primitives(col, Int128, stored, pool, &.to_i128)
          end
        when Arrow::FixedSizeBinaryArray then binary_views(col, pool)
        else                                  convert_nested(col, stored, pool)
        end
      end

      private def converted(col : Arrow::ColumnArray, pool : Arrow::MemoryPool, & : Arrow::ColumnArray -> Arrow::ColumnArray) : Arrow::ColumnArray
        values = convert(col, pool)
        begin
          yield values
        ensure
          values.release
        end
      end

      private def primitives(col : Arrow::PrimitiveArray(T), type : U.class, stored : Arrow::DataType, pool : Arrow::MemoryPool, & : T -> U) : Arrow::ColumnArray forall T, U
        Arrow::Handles.collect do |handles|
          buffer = handles.add(Arrow::AlignedBuffer.allocate(col.length.to_i64 * sizeof(U), pool: pool, zero: true))
          source = col.values_ptr
          target = buffer.as_ptr(U)
          validity = col.null_count > 0 ? col.validity : nil
          col.length.times { |i| target[i] = yield source[i] if validity.nil? || validity.valid?(i) }
          bitmap = handles.add(validity.try(&.retain))
          {% if U == Int128 %}
            Arrow::Decimal128Array.new(buffer, col.length, bitmap, stored).as(Arrow::ColumnArray)
          {% else %}
            Arrow::PrimitiveArray(U).new(buffer, col.length, bitmap, stored).as(Arrow::ColumnArray)
          {% end %}
        end
      ensure
        Arrow.keep_alive(col)
      end

      # Refers to the values without copying them, unless they fit in the views.
      private def binary_views(col : Arrow::FixedSizeBinaryArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        width = col.byte_width
        Arrow::Handles.collect do |handles|
          views = handles.add(Arrow::AlignedBuffer.allocate(col.length.to_i64 * sizeof(Arrow::StringView), pool: pool, zero: true))
          target = views.as_ptr(Arrow::StringView)
          source = col.values_ptr
          buffers = [] of Arrow::AlignedBuffer
          if width <= Arrow::StringView::INLINE_MAX_LEN
            col.length.times { |i| target[i] = Arrow::StringView.make_inline(source + i.to_i64 * width, width) }
          else
            per_buffer = Math.max(VIEW_BUFFER_SIZE // width, 1_i64).to_i32
            (0...col.length).step(per_buffer) do |first|
              rows = Math.min(per_buffer, col.length - first)
              values = source + first.to_i64 * width
              rows.times do |i|
                target[first + i] = Arrow::StringView.make_outline(values + i.to_i64 * width, width, buffers.size, i * width)
              end
              buffers << handles.add(col.values.slice(first.to_i64 * width, rows.to_i64 * width))
            end
          end
          Arrow::BinaryViewArray.new(views, buffers, col.length, handles.add(col.validity.try(&.retain)))
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def convert_nested(col : Arrow::ColumnArray, stored : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        Arrow::Handles.collect do |handles|
          case col
          when Arrow::StructArray
            children = col.children.map { |child| handles.add(convert(child, pool)) }
            Arrow::StructArray.new(col.field_names, children, col.length, handles.add(col.validity.try(&.retain)), stored)
          when Arrow::ListArray
            values = handles.add(convert(col.values, pool))
            Arrow::ListArray.new(handles.add(col.offsets.retain), values, col.length, handles.add(col.validity.try(&.retain)), col.offset, stored)
          when Arrow::MapArray
            entries = map_entries(col, col.entries.length, stored, handles) { |child| convert(child, pool) }
            Arrow::MapArray.new(handles.add(col.offsets.retain), entries, col.length, handles.add(col.validity.try(&.retain)), col.offset, stored)
          when Arrow::FixedSizeListArray
            offsets = handles.add(Arrow::AlignedBuffer.allocate((col.length.to_i64 + 1) * 4, pool: pool, zero: false))
            (0..col.length).each { |i| offsets.as_ptr(Int32)[i] = i * col.list_size }
            values = handles.add(convert(col.values, pool))
            Arrow::ListArray.new(offsets, values, col.length, handles.add(col.validity.try(&.retain)), 0, stored)
          when Arrow::ListViewArray
            offsets, elements = col.list_layout(pool)
            handles.add(offsets)
            values = begin
              handles.add(converted(col.values, pool) { |all| take(all, elements, pool) })
            ensure
              elements.release
            end
            Arrow::ListArray.new(offsets, values, col.length, handles.add(col.validity.try(&.retain)), 0, stored)
          when Arrow::UnionArray
            offsets = handles.add(col.offsets.try(&.retain) || Arrow::AlignedBuffer.allocate(col.length.to_i64 * 4, pool: pool, zero: false))
            col.length.times { |i| offsets.as_ptr(Int32)[i] = i } if col.mode.sparse?
            children = col.children.map { |child| handles.add(convert(child, pool)) }
            Arrow::UnionArray.new(handles.add(col.type_ids.retain), children, col.length, stored, offsets)
          else
            raise UnsupportedError.new("Unsupported Arrow type for ORC: #{col.data_type}")
          end
        end
      end

      private def map_entries(
        col : Arrow::MapArray,
        length : Int32,
        dt : Arrow::DataType,
        handles : Arrow::Handles,
        & : Arrow::ColumnArray -> Arrow::ColumnArray
      ) : Arrow::StructArray
        children = col.entries.children.map { |child| handles.add(yield child) }
        Arrow::StructArray.new([dt.map_key_name, dt.map_value_name], children, length, nil, Arrow::DataType.struct_type(dt.child_fields.not_nil!))
      end

      # Like `Kernels.take`, for the types that `#convert` returns.
      def take(col : Arrow::ColumnArray, selection : Arrow::SelectionVector, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow::Kernels.take(col, selection, pool) if col.is_a?(Arrow::ConstantArray) || !union?(col.data_type)
        take_nullable(col, Array(Int32).new(selection.length) { |i| selection.indices_ptr[i].to_i32 }, pool)
      end

      # Like `Kernels.take_nullable`, for the types that `#convert` returns. Unions get a
      # null in their first member.
      def take_nullable(col : Arrow::ColumnArray, indices : Array(Int32), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow::Kernels.take_nullable(col, indices, pool) unless union?(col.data_type)
        if row = indices.find { |index| index >= col.length }
          raise IndexOutOfBoundsError.new("Index #{row} out of bounds for length #{col.length}")
        end
        Arrow::Handles.collect do |handles|
          case col
          when Arrow::ConstantArray
            take_nullable(col.value, indices.map { |index| index < 0 ? -1 : 0 }, pool)
          when Arrow::UnionArray
            take_union(col, indices, pool, handles)
          when Arrow::StructArray
            children = col.children.map { |child| handles.add(take_nullable(child, indices, pool)) }
            Arrow::StructArray.new(col.field_names, children, indices.size, take_validity(col, indices, pool, handles), col.data_type)
          when Arrow::ListArray
            offsets, elements = take_offsets(col, col.offsets_ptr, indices, pool, handles)
            values = handles.add(take_nullable(col.values, elements, pool))
            Arrow::ListArray.new(offsets, values, indices.size, take_validity(col, indices, pool, handles), 0, col.data_type)
          when Arrow::MapArray
            offsets, elements = take_offsets(col, col.offsets_ptr, indices, pool, handles)
            entries = map_entries(col, elements.size, col.data_type, handles) { |child| take_nullable(child, elements, pool) }
            Arrow::MapArray.new(offsets, entries, indices.size, take_validity(col, indices, pool, handles), 0, col.data_type)
          else
            raise UnsupportedError.new("Unexpected ORC column class: #{col.class}")
          end
        end
      ensure
        Arrow.keep_alive(col)
      end

      # Returns a constant column in full.
      def materialize(col : Arrow::ConstantArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow::Kernels.materialize_constant(col, pool) unless union?(col.data_type)
        take_nullable(col, Array(Int32).new(col.length, 0), pool)
      end

      private def take_validity(col : Arrow::ColumnArray, indices : Array(Int32), pool : Arrow::MemoryPool, handles : Arrow::Handles) : Arrow::ValidityBitmap?
        builder = Arrow::ValidityBitmapBuilder.new(indices.size, pool: pool)
        begin
          indices.each { |index| builder.append(index >= 0 && col.valid?(index)) }
          handles.add(builder.finish)
        rescue ex
          builder.release
          raise ex
        end
      end

      private def take_offsets(
        col : Arrow::ColumnArray,
        ranges : Pointer(Int32),
        indices : Array(Int32),
        pool : Arrow::MemoryPool,
        handles : Arrow::Handles,
      ) : {Arrow::AlignedBuffer, Array(Int32)}
        offsets = handles.add(Arrow::AlignedBuffer.allocate((indices.size.to_i64 + 1) * 4, pool: pool, zero: false))
        elements = [] of Int32
        target = offsets.as_ptr(Int32)
        target[0] = 0
        indices.each_with_index do |index, i|
          (ranges[index]...ranges[index + 1]).each { |element| elements << element } if index >= 0 && col.valid?(index)
          target[i + 1] = elements.size
        end
        {offsets, elements}
      end

      private def take_union(col : Arrow::UnionArray, indices : Array(Int32), pool : Arrow::MemoryPool, handles : Arrow::Handles) : Arrow::ColumnArray
        members = Array(Array(Int32)).new(col.children.size) { [] of Int32 }
        ids = col.data_type.union_type_ids.not_nil!
        rows = col.offsets_ptr?.not_nil!
        type_ids = handles.add(Arrow::AlignedBuffer.allocate(indices.size.to_i64, pool: pool, zero: false))
        offsets = handles.add(Arrow::AlignedBuffer.allocate(indices.size.to_i64 * 4, pool: pool, zero: false))
        indices.each_with_index do |index, i|
          member = index < 0 ? 0 : col.child_index(index)
          type_ids.as_ptr(Int8)[i] = ids[member]
          offsets.as_ptr(Int32)[i] = members[member].size
          members[member] << (index < 0 ? -1 : rows[index])
        end
        children = col.children.map_with_index { |child, i| handles.add(take_nullable(child, members[i], pool)) }
        Arrow::UnionArray.new(type_ids, children, indices.size, col.data_type, offsets)
      end

      # Like `Kernels.concat_arrays`, for the types that `#convert` returns.
      def concat(columns : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow::Kernels.concat_arrays(columns, pool) if columns.size == 1 || !union?(columns[0].data_type)
        dt = columns[0].data_type
        length = columns.sum(0_i64, &.length)
        raise OverflowError.new("ORC column of #{length} rows is too long") if length > Int32::MAX
        Arrow::Handles.collect do |handles|
          parts = columns.map { |col| col.is_a?(Arrow::ConstantArray) ? handles.add(materialize(col, pool)) : col }
          result = case first = parts[0]
                   when Arrow::UnionArray
                     concat_unions(parts.map(&.as(Arrow::UnionArray)), length, pool, handles)
                   when Arrow::StructArray
                     children = first.children.map_with_index { |_, i| handles.add(concat(parts.map(&.as(Arrow::StructArray).children[i]), pool)) }
                     Arrow::StructArray.new(first.field_names, children, length.to_i32, concat_validity(parts, pool, handles), dt)
                   when Arrow::ListArray
                     lists = parts.map(&.as(Arrow::ListArray))
                     offsets, ranges = concat_offsets(lists.map(&.offsets_ptr), parts, length, pool, handles)
                     values = handles.add(concat_ranges(lists.map(&.values), ranges, pool))
                     Arrow::ListArray.new(offsets, values, length.to_i32, concat_validity(parts, pool, handles), 0, dt)
                   when Arrow::MapArray
                     maps = parts.map(&.as(Arrow::MapArray))
                     offsets, ranges = concat_offsets(maps.map(&.offsets_ptr), parts, length, pool, handles)
                     column = -1
                     entries = map_entries(first, ranges.sum(&.size), dt, handles) do
                       column += 1
                       concat_ranges(maps.map(&.entries.children[column]), ranges, pool)
                     end
                     Arrow::MapArray.new(offsets, entries, length.to_i32, concat_validity(parts, pool, handles), 0, dt)
                   else
                     raise UnsupportedError.new("Unexpected ORC column class: #{first.class}")
                   end
          parts.each_with_index { |part, i| part.release unless part.same?(columns[i]) }
          result
        end
      end

      private def concat_validity(parts : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool, handles : Arrow::Handles) : Arrow::ValidityBitmap?
        return nil if parts.all? { |part| part.null_count == 0 }
        builder = Arrow::ValidityBitmapBuilder.new(parts.sum(&.length), pool: pool)
        begin
          parts.each do |part|
            validity = part.validity
            validity ? builder.append_bitmap(validity) : builder.append_valid_run(part.length)
          end
          handles.add(builder.finish)
        rescue ex
          builder.release
          raise ex
        end
      end

      # Joins list offsets, and returns them with the elements that each part refers to.
      private def concat_offsets(
        pointers : Array(Pointer(Int32)),
        parts : Array(Arrow::ColumnArray),
        length : Int64,
        pool : Arrow::MemoryPool,
        handles : Arrow::Handles,
      ) : {Arrow::AlignedBuffer, Array(Range(Int32, Int32))}
        ranges = parts.map_with_index { |part, i| pointers[i][0]...pointers[i][part.length] }
        total = ranges.sum(0_i64) { |range| range.end.to_i64 - range.begin }
        raise OverflowError.new("ORC column of #{total} list elements is too long") if total > Int32::MAX
        offsets = handles.add(Arrow::AlignedBuffer.allocate((length + 1) * 4, pool: pool, zero: false))
        target = offsets.as_ptr(Int32)
        target.value = 0
        base = 0
        parts.each_with_index do |part, i|
          target += 1
          part.length.times { |row| target[row] = base + pointers[i][row + 1] - ranges[i].begin }
          target += part.length - 1
          base += ranges[i].size
        end
        {offsets, ranges}
      end

      private def concat_ranges(columns : Array(Arrow::ColumnArray), ranges : Array(Range(Int32, Int32)), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        slices = Array(Arrow::ColumnArray).new(columns.size)
        columns.each_with_index { |col, i| slices << col.slice(ranges[i].begin, ranges[i].size) }
        concat(slices, pool)
      ensure
        slices.try(&.each(&.release))
      end

      private def concat_unions(unions : Array(Arrow::UnionArray), length : Int64, pool : Arrow::MemoryPool, handles : Arrow::Handles) : Arrow::ColumnArray
        members = unions[0].children.size
        type_ids = handles.add(Arrow::AlignedBuffer.allocate(length, pool: pool, zero: false))
        offsets = handles.add(Arrow::AlignedBuffer.allocate(length * 4, pool: pool, zero: false))
        bases = Array(Int64).new(members, 0)
        position = 0
        # A slice of a union keeps its members whole, of which only a part is in use.
        ranges = unions.map do |union|
          rows = union.offsets_ptr?.not_nil!
          bounds = Array({Int32, Int32}).new(members, {Int32::MAX, 0})
          union.length.times do |i|
            member = union.child_index(i)
            low, high = bounds[member]
            bounds[member] = {Math.min(low, rows[i]), Math.max(high, rows[i] + 1)}
          end
          used = bounds.map { |low, high| low < high ? low...high : 0...0 }
          union.length.times do |i|
            member = union.child_index(i)
            type_ids.as_ptr(Int8)[position + i] = union.type_ids_ptr[i]
            offsets.as_ptr(Int32)[position + i] = (bases[member] + rows[i] - used[member].begin).to_i32
          end
          position += union.length
          used.each_with_index { |range, member| bases[member] += range.size }
          used
        end
        children = Array(Arrow::ColumnArray).new(members) do |member|
          handles.add(concat_ranges(unions.map(&.children[member]), ranges.map(&.[member]), pool))
        end
        Arrow::UnionArray.new(type_ids, children, length.to_i32, unions[0].data_type, offsets)
      end

      # Returns about how many bytes `rows` of `col`, a column as `#convert` returns it, take in a
      # stripe before they are compressed. Repeated strings count once if they are stored in a
      # dictionary, which `dictionaries` says is possible.
      def byte_size(col : Arrow::ColumnArray, rows : Range(Int32, Int32), dictionaries : Bool) : Int64
        count = rows.size.to_i64
        return 0_i64 if count == 0
        case col
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          views = col.views_ptr
          total = count * 4
          rows.each { |i| total += views[i].length if col.valid?(i) }
          total
        when Arrow::DictionaryArray
          values = col.values
          total = 0_i64
          rows.each do |i|
            next unless col.valid?(i)
            key = col.key_at(i)
            total += byte_size(values, key...key + 1, dictionaries)
          end
          return total unless dictionaries && values.data_type.string?
          Math.min(total, count * 4 + byte_size(values, 0...values.length, dictionaries))
        when Arrow::ConstantArray
          single = byte_size(col.value, 0...1, dictionaries)
          dictionaries && col.data_type.string? ? single + count * 4 : single * count
        when Arrow::StructArray then col.children.sum(0_i64) { |child| byte_size(child, rows, dictionaries) }
        when Arrow::ListArray   then count * 4 + byte_size(col.values, col.offsets_ptr[rows.begin]...col.offsets_ptr[rows.end], dictionaries)
        when Arrow::MapArray
          entries = col.offsets_ptr[rows.begin]...col.offsets_ptr[rows.end]
          count * 4 + col.entries.children.sum(0_i64) { |child| byte_size(child, entries, dictionaries) }
        when Arrow::UnionArray
          offsets = col.offsets_ptr?.not_nil!
          rows.sum(count) { |i| byte_size(col.children[col.child_index(i)], offsets[i]...offsets[i] + 1, dictionaries) }
        when Arrow::BooleanArray    then count // 8
        when Arrow::Decimal128Array then count * 16
        else                             count * 8
        end
      ensure
        Arrow.keep_alive(col)
      end

      # Joins `batches` into one without a selection.
      def concat_batches(batches : Array(Arrow::RecordBatch), schema : Arrow::Schema, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        rows = batches.sum(&.row_count)
        Arrow::Handles.collect do |handles|
          columns = Array(Arrow::ColumnArray).new(schema.size) { |i| handles.add(concat(batches.map(&.[i]), pool)) }
          Arrow::RecordBatch.new(schema, columns, rows)
        end
      end

      # Returns the selected rows of `batch` in the types of `schema`, as given by `#schema`.
      def store(batch : Arrow::RecordBatch, schema : Arrow::Schema, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        Arrow::Handles.collect do |handles|
          columns = batch.columns.map_with_index do |col, i|
            stored = convert(col, pool)
            unless stored.data_type == schema[i].data_type
              named = begin
                stored.with_data_type(schema[i].data_type)
              ensure
                stored.release
              end
              stored = named
            end
            next handles.add(stored) unless selection = batch.selection
            begin
              handles.add(take(stored, selection, pool))
            ensure
              stored.release
            end
          end
          Arrow::RecordBatch.new(schema, columns, batch.row_count)
        end
      end
    end
  end
end
