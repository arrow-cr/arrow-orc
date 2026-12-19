require "querious-columnar"
require "querious-engine"
require "object-store"
require "./querious/orc/proto"
require "./querious/orc/compression"
require "./querious/orc/rle"
require "./querious/orc/pruner"
require "./querious/orc/writer"
require "./querious/orc/reader"
require "./querious/orc/table_provider"

module Querious
  module Orc
    VERSION = "0.1.0"
  end

  class Session
    def register_orc(name : String, uri : String) : Orc::OrcTableProvider
      store, path = @object_stores.resolve(uri)
      tbl = Orc::OrcTableProvider.new(store, path)
      register_table(name, tbl)
      tbl
    end

    def write_orc(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      options : Orc::WriterOptions = Orc::WriterOptions.new,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      stream = execute_stream(plan)
      rows = 0_i64
      store.open_write(path) do |io|
        writer = Orc::OrcWriter.new(io, stream.schema, options, memory_pool)
        begin
          stream.each_batch do |batch|
            begin
              rows += writer.write_batch(batch)
            ensure
              batch.release
            end
          end
        ensure
          writer.close
        end
      end
      rows
    end
  end
end
