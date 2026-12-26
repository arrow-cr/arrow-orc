require "./spec_helper"

private alias Zone = Arrow::ORC::WriterTimezone

private def offsets(location : Time::Location?, *times : Time) : Array(Int32)
  times.map { |time| location.not_nil!.lookup(time.to_unix).offset }.to_a
end

describe Arrow::ORC::WriterTimezone do
  winter = Time.utc(2020, 1, 15)
  summer = Time.utc(2020, 7, 15)

  it "treats the names of UTC alike" do
    ["", "UTC", "GMT", "Etc/UTC", "Etc/GMT"].each { |name| Zone.find(name).should be_nil }
  end

  # The names that Debian and Ubuntu moved to the package tzdata-legacy.
  it "knows old names whatever the system has" do
    {
      "US/Pacific"         => {-28_800, -25_200},
      "US/Eastern"         => {-18_000, -14_400},
      "Asia/Calcutta"      => {19_800, 19_800},
      "Australia/NSW"      => {39_600, 36_000},
      "GB"                 => {0, 3600},
      "Etc/GMT+8"          => {-28_800, -28_800},
      "America/New_York"   => {-18_000, -14_400},
      "PST"                => {-28_800, -25_200},
      "JST"                => {32_400, 32_400},
      "SystemV/EST5"       => {-18_000, -18_000},
      "SystemV/EST5EDT"    => {-18_000, -14_400},
      "Antarctica/Troll"   => {0, 7200},
      "Africa/Addis_Ababa" => {10_800, 10_800},
    }.each do |name, expected|
      {name, offsets(Zone.built_in(name), winter, summer)}.should eq({name, expected.to_a})
      {name, offsets(Zone.find(name), winter, summer)}.should eq({name, expected.to_a})
    end
  end

  it "keeps what names meant before they became cities" do
    # Panama was at -5:19:36, and Brussels at -0:00 for a time.
    offsets(Zone.find("EST"), Time.utc(1900, 1, 1), winter, summer).should eq([-18_000, -18_000, -18_000])
    offsets(Zone.find("MST"), Time.utc(1918, 7, 1), Time.utc(1943, 1, 1), summer).should eq([-25_200, -25_200, -25_200])
    offsets(Zone.find("HST"), Time.utc(1930, 1, 1), summer).should eq([-36_000, -36_000])
    offsets(Zone.find("CET"), Time.utc(1901, 1, 1), Time.utc(1935, 1, 1), winter, summer).should eq([3600, 3600, 3600, 7200])
    # New York had daylight saving time in 1950, but EST5EDT follows federal rules.
    offsets(Zone.find("EST5EDT"), Time.utc(1950, 7, 1), Time.utc(1970, 7, 1)).should eq([-18_000, -14_400])
  end

  it "understands the offsets that Java names timezones for" do
    {"GMT+05:30" => 19_800, "GMT-08:00" => -28_800, "GMT+8" => 28_800, "UTC+01:00" => 3600, "-0330" => -12_600, "GMT+00:19:32" => 1172}.each do |name, expected|
      {name, offsets(Zone.find(name), winter)}.should eq({name, [expected]})
    end
  end

  it "rejects other names" do
    ["???", "Local", "../UTC", "/etc/passwd", "US", "GMT+24:00", "GMT+1:70", "Europe/Atlantis", "a\0b", "EST\n", "\xff"].each do |name|
      expect_raises(Arrow::ORC::UnsupportedError, "Unknown ORC writer timezone") { Zone.find(name) }
    end
  end

  it "loads every zone it was built with" do
    names = Zone.built_in_names
    names.size.should be > 590
    names.each { |name| Zone.built_in(name).should_not be_nil }
  end

  # A `Time::Location` changes when it is asked for an offset, in several steps.
  it "gives every caller a zone of its own" do
    {"America/New_York", "EST5EDT", "PST", "GMT+05:30"}.each do |name|
      first = Zone.find(name).not_nil!
      Zone.find(name).not_nil!.should_not be(first)
      Zone.built_in(name).should_not be(first)
    end
  end

  {% if flag?(:execution_context) %}
    it "finds the right offsets in parallel" do
      context = Fiber::ExecutionContext::Parallel.new("orc-zones", maximum: 4)
      wrong = Atomic(Int32).new(0)
      done = WaitGroup.new
      4.times do |worker|
        done.add
        context.spawn do
          random = Random.new(worker)
          20.times do
            zone = Zone.find("Europe/Berlin").not_nil!
            5_000.times do
              month = random.rand(12)
              time = Time.utc(1990 + random.rand(40), month + 1, 15)
              expected = 3 <= month <= 8 ? 7200 : (month == 2 || month == 9) ? nil : 3600
              wrong.add(1) if expected && zone.lookup(time.to_unix).offset != expected
            end
          end
        ensure
          done.done
        end
      end
      done.wait
      wrong.get.should eq(0)
    end
  {% end %}
end
