# Builds src/arrow/orc/data/timezones.txt from a `tzdata.zi` file.
#
# Usage: crystal run scripts/build_timezones.cr -- path/to/tzdata.zi
#
# Needs `zic` of tzcode 2020b or newer. `tzdata.zi` is part of the tz releases
# at https://www.iana.org/time-zones, which are in the public domain.
require "base64"
require "compress/deflate"

OUTPUT = File.expand_path("../src/arrow/orc/data/timezones.txt", __DIR__)

# tz 2024b turned these zones into links to cities, which differ before 1980. Files
# name them for what they meant before.
HISTORIC = {
  "EST"     => "-5 - EST",
  "MST"     => "-7 - MST",
  "HST"     => "-10 - HST",
  "EST5EDT" => "-5 u E%sT",
  "CST6CDT" => "-6 u C%sT",
  "MST7MDT" => "-7 u M%sT",
  "PST8PDT" => "-8 u P%sT",
  "WET"     => "0 E WE%sT",
  "CET"     => "1 c CE%sT",
  "MET"     => "1 c ME%sT",
  "EET"     => "2 E EE%sT",
}

# Zones of Java before version 15, from the file `systemv` of old tz releases.
SYSTEM_V = <<-ZI
  R SystemV 1900 1973 - Ap lastSu 2 1 D
  R SystemV 1900 1973 - O lastSu 2 0 S
  R SystemV 1974 o - Ja 6 2 1 D
  R SystemV 1974 o - N lastSu 2 0 S
  R SystemV 1975 o - F 23 2 1 D
  R SystemV 1975 o - O lastSu 2 0 S
  R SystemV 1976 ma - Ap lastSu 2 1 D
  R SystemV 1976 ma - O lastSu 2 0 S
  Z SystemV/AST4ADT -4 SystemV A%sT
  Z SystemV/EST5EDT -5 SystemV E%sT
  Z SystemV/CST6CDT -6 SystemV C%sT
  Z SystemV/MST7MDT -7 SystemV M%sT
  Z SystemV/PST8PDT -8 SystemV P%sT
  Z SystemV/YST9YDT -9 SystemV Y%sT
  Z SystemV/AST4 -4 - AST
  Z SystemV/EST5 -5 - EST
  Z SystemV/CST6 -6 - CST
  Z SystemV/MST7 -7 - MST
  Z SystemV/PST8 -8 - PST
  Z SystemV/YST9 -9 - YST
  Z SystemV/HST10 -10 - HST
  ZI

lines = File.read_lines(ARGV.first).reject do |line|
  words = line.split(' ')
  (words[0]? == "Z" && HISTORIC.has_key?(words[1])) || (words[0]? == "L" && HISTORIC.has_key?(words[2]))
end
lines.concat(SYSTEM_V.lines)
HISTORIC.each { |name, zone| lines << "Z #{name} #{zone}" }

work = File.tempname("timezones")
Dir.mkdir(work)
source = File.join(work, "tzdata.zi")
File.write(source, lines.join('\n') + '\n')
zones = File.join(work, "zones")
status = Process.run("zic", ["-b", "slim", "-d", zones, source], output: STDOUT, error: STDERR)
abort "zic failed" unless status.success?

names_of = {} of String => Array(String)
Dir.glob("#{zones}/**/*").sort.each do |path|
  next if File.directory?(path)
  (names_of[File.read(path)] ||= [] of String) << path.lchop("#{zones}/")
end

raw = IO::Memory.new
names_of.each do |data, names|
  raw << names.join(' ') << '\n' << data.bytesize << '\n' << data
end
packed = IO::Memory.new
Compress::Deflate::Writer.open(packed, level: 9, &.write(raw.to_slice))
File.write(OUTPUT, Base64.encode(packed.to_slice))
puts "#{names_of.sum { |_, names| names.size }} names of #{names_of.size} zones (#{lines.first?}), #{File.size(OUTPUT)} bytes; work files in #{work}"
