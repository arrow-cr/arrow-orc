require "base64"
require "compress/deflate"
require "./proto"

module Arrow
  module ORC
    # :nodoc:
    # Finds the timezones that ORC writers name in their files.
    #
    # The names come from the system of the writer, so they may be ones that the tz
    # database of this system lacks: Debian and Ubuntu, for example, ship the old names
    # such as `US/Pacific` in a separate package. A copy of the database is built in for
    # those, and for systems without any.
    module WriterTimezone
      extend self

      # The tz database as `scripts/build_timezones.cr` writes it.
      private DATA = {{ read_file("#{__DIR__}/data/timezones.txt") }}

      # Zones that release 2024b of the tz database turned into the local time of cities.
      # Files mean the zones as they were before, whatever the database of this system
      # says. They only differ for years before 1980.
      private HISTORIC = Set{"EST", "MST", "HST", "EST5EDT", "CST6CDT", "MST7MDT", "PST8PDT", "WET", "CET", "MET", "EET"}

      private UTC_NAMES = Set{"", "UTC", "GMT", "Etc/UTC", "Etc/GMT"}

      # Old names that only Java knows.
      private JAVA_NAMES = {
        "ACT" => "Australia/Darwin",
        "AET" => "Australia/Sydney",
        "AGT" => "America/Argentina/Buenos_Aires",
        "ART" => "Africa/Cairo",
        "AST" => "America/Anchorage",
        "BET" => "America/Sao_Paulo",
        "BST" => "Asia/Dhaka",
        "CAT" => "Africa/Harare",
        "CNT" => "America/St_Johns",
        "CST" => "America/Chicago",
        "CTT" => "Asia/Shanghai",
        "EAT" => "Africa/Addis_Ababa",
        "ECT" => "Europe/Paris",
        "IET" => "America/Indiana/Indianapolis",
        "IST" => "Asia/Kolkata",
        "JST" => "Asia/Tokyo",
        "MIT" => "Pacific/Apia",
        "NET" => "Asia/Yerevan",
        "NST" => "Pacific/Auckland",
        "PLT" => "Asia/Karachi",
        "PNT" => "America/Phoenix",
        "PRT" => "America/Puerto_Rico",
        "PST" => "America/Los_Angeles",
        "SST" => "Pacific/Guadalcanal",
        "VST" => "Asia/Ho_Chi_Minh",
      }

      # Timezones that Java makes up for an offset, for example `GMT+05:30`.
      private OFFSET = /\A(?:GMT|UTC|UT)?([+-])(\d{1,2})(?::?([0-5]\d)(?::?([0-5]\d))?)?\z/

      @@lock = Mutex.new
      @@zones : Hash(String, Bytes)? = nil
      @@found = {} of String => Time::Location

      # Returns the timezone called `name`, or `nil` for UTC.
      #
      # Raises `UnsupportedError` if there is none.
      #
      # A location remembers the last zone it found, without a lock, so it must only be used
      # by one thread at a time. Every call returns another one.
      def find(name : String) : Time::Location?
        return nil if UTC_NAMES.includes?(name)
        location = offset(name) || @@lock.synchronize { named(name).try(&.dup) } if name.valid_encoding?
        location || raise UnsupportedError.new("Unknown ORC writer timezone: #{name.inspect}")
      end

      # :nodoc:
      # Like `#find`, but without the tz database of the system.
      def built_in(name : String) : Time::Location?
        @@lock.synchronize { embedded(name) || JAVA_NAMES[name]?.try { |city| embedded(city) } }
      end

      # :nodoc:
      def built_in_names : Array(String)
        @@lock.synchronize { (@@zones ||= unpack).keys }
      end

      private def offset(name : String) : Time::Location?
        return nil unless match = OFFSET.match(name)
        hours = match[2].to_i
        return nil if hours > 23
        seconds = hours * 3600 + (match[3]?.try(&.to_i) || 0) * 60 + (match[4]?.try(&.to_i) || 0)
        Time::Location.fixed(match[1] == "-" ? -seconds : seconds)
      end

      private def named(name : String) : Time::Location?
        # Only names that exist are kept, so files cannot make this grow.
        @@found[name]? || begin
          location = HISTORIC.includes?(name) ? embedded(name) : of_system(name) || embedded(name)
          location ||= JAVA_NAMES[name]?.try { |city| named(city) }
          @@found[name] = location if location
          location
        end
      end

      # `Time::Location.load?` is not used, since it keeps what it loaded in a table that
      # other users of it change without a lock.
      private def of_system(name : String) : Time::Location?
        return nil if name.starts_with?('/') || name.starts_with?('\\') || name.includes?("..")
        source = ENV["TZDIR"]? || ENV["ZONEINFO"]?
        (source ? {source} : Crystal::System::Time.zone_sources).each do |directory|
          path = ::File.join(directory, name)
          next unless ::File.file?(path)
          return ::File.open(path) { |file| Time::Location.read_zoneinfo(name, file) }
        end
      rescue Time::Error | IO::Error | ArgumentError
        # Not a valid name, or not a valid file. The latter may be in the built-in copy.
        nil
      end

      private def embedded(name : String) : Time::Location?
        zones = @@zones ||= unpack
        zones[name]?.try { |data| Time::Location.read_zoneinfo(name, IO::Memory.new(data)) }
      end

      # Each zone is a line of names, a line with the number of bytes, and a TZif file.
      private def unpack : Hash(String, Bytes)
        raw = IO::Memory.new
        Compress::Deflate::Reader.open(IO::Memory.new(Base64.decode(DATA))) { |io| IO.copy(io, raw) }
        raw.rewind
        zones = {} of String => Bytes
        while names = raw.gets
          size = raw.gets.not_nil!.to_i
          data = raw.to_slice[raw.pos, size]
          names.split(' ') { |name| zones[name] = data }
          raw.pos += size
        end
        zones
      end
    end
  end
end
