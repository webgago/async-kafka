# frozen_string_literal: true

require_relative "processing_support"
require_relative "producer_support"

# The injected logger, clock and random reach the components that log, read the time or draw random numbers:
# nothing in lib reads Console or the system clock on its own (see the last describe).

# Records every line; any level.
class RtLogger
  attr_reader :lines

  def initialize = @lines = []

  %i[debug info warn error].each do |level|
    define_method(level) {|*args, &block| @lines << [level, *args, block&.call]}
  end

  def texts(level = nil)
    @lines.select {|line| level.nil? || line[0] == level}.map {|line| line.compact.drop(1).map {|part| part.is_a?(Exception) ? part.message : part.to_s}.join(" ")}
  end
end

# A clock that stands still until `jump!`, then leaps `step` seconds on every reading: a deadline measured with it
# is over at its second reading, while the real clock would still wait out the whole timeout.
class RtJumpingClock
  attr_reader :readings

  def initialize(start = 1_000.0)
    @now = start
    @step = 0
    @readings = 0
  end

  def jump!(step = 10_000.0) = @step = step

  def call
    @readings += 1
    value = @now
    @now += @step
    value
  end
end

describe "Async::Kafka::Runtime" do
  it "defaults to Console, the monotonic clock and Random, from one definition" do
    runtime = CK::Runtime.new
    expect(runtime.logger).to be_equal(Console)
    expect(runtime.clock).to be_equal(CK::Runtime::CLOCK)
    expect(runtime.random).to be_equal(Random)
    expect(CK::Runtime.default).to be == runtime
    expect(CK::Runtime::CLOCK.call).to be_a(Float)
  end

  it "is built from resolved options, a missing or nil one taking the default" do
    logger = RtLogger.new
    runtime = CK::Runtime.from(logger: logger, clock: nil, other: 1)
    expect(runtime.logger).to be_equal(logger)
    expect(runtime.clock).to be_equal(CK::Runtime::CLOCK)
    expect(runtime.random).to be_equal(Random)
  end

  it "is the one place of the defaults: the option schemas take theirs from it" do
    [CK::Producer::OPTIONS, CK::Consumer::OPTIONS, CK::Processor::OPTIONS, CK::Cluster::OPTIONS].each do |schema|
      expect(schema.default(:clock)).to be_equal(CK::Runtime::CLOCK)
      expect(schema.default(:logger)).to be_equal(CK::Runtime::LOGGER)
    end
  end
end

describe "Async::Kafka injected logger" do
  it "receives the producer's fatal error and the error of a delivery callback" do
    logger = RtLogger.new
    pt_run(topics: {"t" => 1}, logger: logger) do |producer, _broker, _task|
      producer.__send__(:fatal!, RuntimeError.new("disk on fire"))
      expect(logger.texts(:warn).join("\n")).to be(:include?, "producer failed")
    end
    expect(logger.lines.first[1]).to be_a(CK::Producer)
  end

  it "receives the warning of a failing delivery callback" do
    logger = RtLogger.new
    pt_run(topics: {"t" => 1}, logger: logger) do |producer, _broker, _task|
      producer.produce("t", "a") {raise "callback broke"}
      expect(pt_until {logger.texts(:warn).any? {|text| text.include?("delivery callback raised")}}).to be == true
      expect(logger.texts(:warn).join).to be(:include?, "callback broke")
    end
  end

  it "receives the producer's cluster and connection lines (the Cluster is built with the producer's runtime)" do
    logger = RtLogger.new
    Sync do
      producer = CK::Producer.new(bootstrap_servers: "127.0.0.1:1", logger: logger, security_protocol: :ssl,
        ssl: {verify: false})
      expect(producer.instance_variable_get(:@cluster).runtime.logger).to be_equal(logger)
      expect(logger.texts(:warn).join).to be(:include?, "TLS certificate verification is disabled")
      producer.close(flush: false)
    end
  end

  it "receives the cluster's metadata refresh failure through its tracker" do
    logger = RtLogger.new
    Sync do
      cluster = CK::Cluster.new(bootstrap_servers: ["127.0.0.1:1"], logger: logger, connect_timeout: 0.2)
      expect(cluster.runtime.logger).to be_equal(logger)
      cluster.metadata_tracker.stale!(["t"])
      expect(pt_until(3) {logger.texts(:debug).any? {|text| text.include?("metadata refresh failed")}}).to be == true
      cluster.close
    end
  end

  it "receives the group member's warnings (a rebalance callback that raises)" do
    logger = RtLogger.new
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, events, _task|
      consumer = gt_consumer(broker, "c1", logger: logger)
      begin
        gt_subscribe(consumer, "c1", events, on_assigned: ->(_parts) {raise "assign broke"})
        expect(ct_until {consumer.poll(timeout: 0.01); logger.texts(:warn).any? {|text| text.include?("on_assigned callback")}}).to be == true
        expect(logger.texts(:warn).join).to be(:include?, "assign broke")
        expect(logger.lines.map {|line| line[1].class.name}).to be(:include?, "Async::Kafka::Consumer::Group::Member")
      ensure
        consumer.close
      end
    end
  end

  it "reaches the consumer a processor builds, and the processor's own warnings" do
    logger = RtLogger.new
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events, _task|
      pt_fill(broker, {0 => 1})
      processor = pt_processor(broker, commit: :batch, commit_interval: 60, shutdown_timeout: 0.2, logger: logger)
      task = pt_start(processor) {|_m| sleep 30}
      expect(ct_until {processor.stats.in_flight == 1}).to be == true
      expect(processor.consumer.instance_variable_get(:@runtime).logger).to be_equal(logger)
      processor.stop
      task.wait
      expect(logger.texts(:warn).join).to be(:include?, "did not finish within shutdown_timeout")
    end
  end

  it "stays with a shared cluster: the cluster's own runtime serves what the cluster builds" do
    cluster_log = RtLogger.new
    client_log = RtLogger.new
    FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
      cluster = CK::Cluster.new(bootstrap_servers: [broker.address], logger: cluster_log)
      producer = CK::Producer.new(cluster: cluster, **pt_options(logger: client_log))
      expect(cluster.runtime.logger).to be_equal(cluster_log)
      expect(producer.instance_variable_get(:@runtime).logger).to be_equal(client_log)
      producer.__send__(:fatal!, RuntimeError.new("shared"))
      expect(client_log.texts(:warn).join).to be(:include?, "producer failed")
      expect(cluster_log.texts(:warn)).to be == []
      producer.close(flush: false)
      cluster.close
    end
  end
end

describe "Async::Kafka injected clock" do
  it "bounds Consumer#close: a clock that is past the deadline at once cancels a stalled async commit immediately" do
    clock = RtJumpingClock.new
    logger = RtLogger.new
    gt_run(topics: {"t" => 1}) do |broker, coordinator, events, _task|
      consumer = gt_consumer(broker, "c1", enable_auto_commit: false, api_timeout: 30, close_timeout: 2,
        max_poll_interval: nil, clock: clock, logger: logger)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 1)).to be == true
      coordinator.fail(8, 15, times: 10_000) # the async commit keeps retrying, so close would wait for it
      handle = consumer.commit_async({CK::TopicPartition["t", 0] => 1})
      expect(ct_until {coordinator.request_count(8) >= 1}).to be == true
      readings = clock.readings
      clock.jump!
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      consumer.close
      # with the real clock the close waits for the commit up to close_timeout (2s)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1.0
      expect(clock.readings).to be > readings
      expect(handle.done?).to be == true
      expect(handle.error).to be_a(CK::ConsumerClosedError)
    end
  end

  it "bounds Processor#drain: a clock past shutdown_timeout at once cancels the running handler" do
    clock = RtJumpingClock.new
    logger = RtLogger.new
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events, _task|
      pt_fill(broker, {0 => 1})
      cancelled = false
      processor = pt_processor(broker, commit: :batch, commit_interval: 60, shutdown_timeout: 30, clock: clock,
        logger: logger, max_poll_interval: nil)
      task = pt_start(processor) do |_m|
        sleep 30
      rescue Async::Cancel
        cancelled = true
        raise
      end
      expect(ct_until {processor.stats.in_flight == 1}).to be == true
      clock.jump!
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      processor.stop
      task.wait
      # with the real clock drain waits the whole shutdown_timeout (30s)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 5
      expect(cancelled).to be == true
      expect(logger.texts(:warn).join).to be(:include?, "did not finish within shutdown_timeout")
    end
  end

  it "reaches the consumer's fetcher, member and the cluster it builds" do
    clock = RtJumpingClock.new
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events, _task|
      consumer = gt_consumer(broker, "c1", clock: clock)
      begin
        expect(consumer.cluster.runtime.clock).to be_equal(clock)
        expect(consumer.fetcher.settings.clock).to be_equal(clock)
        expect(consumer.instance_variable_get(:@settings).runtime.clock).to be_equal(clock)
      ensure
        consumer.close
      end
    end
  end
end

describe "Async::Kafka runtime plumbing in lib" do
  lib = File.expand_path("../../../lib", __dir__)
  files = Dir[File.join(lib, "**", "*.rb")]
  code = ->(path) do
    File.readlines(path).reject {|line| line.lstrip.start_with?("#")}.map {|line| line.gsub(/"(?:[^"\\]|\\.)*"/, "")}
  end

  it "has no direct Console call outside the default logger definition" do
    offenders = files.flat_map do |path|
      next [] if path.end_with?("/runtime.rb")
      code.call(path).grep(/\bConsole\b/).map {|line| "#{path}: #{line.strip}"}
    end
    expect(offenders).to be == []
  end

  it "has one monotonic clock definition" do
    offenders = files.flat_map do |path|
      next [] if path.end_with?("/runtime.rb")
      code.call(path).grep(/CLOCK_MONOTONIC|MONOTONIC_CLOCK|\bCLOCK\s*=/).map {|line| "#{path}: #{line.strip}"}
    end
    expect(offenders).to be == []
  end
end
