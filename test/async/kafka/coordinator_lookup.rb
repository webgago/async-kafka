# frozen_string_literal: true

require_relative "consumer_support"
require_relative "fake_broker"

CLU = Async::Kafka unless defined?(CLU)

# The group coordinator lookup (FindCoordinator) runs on Retry.until_deadline: which failures it retries, how many
# attempts it makes, how it stops at its deadline and when it refreshes the metadata.
describe "Async::Kafka::Consumer::Group::Coordinator lookup" do
  Settings = Struct.new(:retry_backoff, :retry_backoff_max, :clock, :random, :logger) unless defined?(Settings)

  # A settings clock that advances by `step` per reading (from `origin`, which may be on any time base) instead of
  # with the wall clock. The lookup's deadline is then spent after a fixed number of readings, whatever the machine's
  # speed, and never in the middle of a request (a real-time deadline expiring mid-request surfaces as a timeout
  # error, not as the last answer). The real-time limits (2 s) stay far away.
  def ticking_clock(origin, step: 0.1)
    ticks = 0
    -> {origin + (ticks += 1) * step}
  end

  def lookup_settings(clock = CLU::Runtime::CLOCK) = Settings.new(0.005, 0.01, clock, Random.new(1), Console)

  # A FindCoordinator answer carrying `code` (the response shape depends on the negotiated version).
  def find_answer(request, code, node_id: 1)
    return CLU::Protocol::Messages::FindCoordinatorResponse.new(error_code: code, node_id: node_id, host: "127.0.0.1", port: 1) if request.version < 4
    entry = CLU::Protocol::Messages::FindCoordinatorResponse::Coordinator.new(key: request.message.coordinator_keys.first,
      node_id: node_id, host: "127.0.0.1", port: 1, error_code: code)
    CLU::Protocol::Messages::FindCoordinatorResponse.new(coordinators: [entry])
  end

  # Runs the block with a coordinator over a real cluster on a fake broker whose FindCoordinator answers are
  # `codes` in turn (the last one repeats), then the broker's own answer.
  def with_lookup(codes, clock: CLU::Runtime::CLOCK)
    FakeBroker.run(topics: {}) do |broker, _task|
      answers = codes.dup
      broker.on(10) do |request|
        code = answers.size > 1 ? answers.shift : answers.first
        code.nil? || code.zero? ? broker.send(:find_coordinator, request) : find_answer(request, code)
      end
      cluster = CLU::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      begin
        coordinator = CLU::Consumer::Group::Coordinator.new(cluster: cluster, group_id: "g", settings: lookup_settings(clock))
        yield coordinator, broker
      ensure
        cluster.close
      end
    end
  end

  def outcome
    yield
  rescue StandardError => e
    e
  end

  it "retries retriable answers and then finds the coordinator" do
    with_lookup([15, 14, 0]) do |coordinator, broker|
      expect(coordinator.ensure!).to be == 1
      expect(broker.requests_for(10).size).to be == 3
      expect(coordinator.lookups).to be == 1
      expect(coordinator).to be(:known?)
    end
  end

  it "stops after `attempts` attempts and raises the last error as it is" do
    with_lookup([15]) do |coordinator, broker|
      error = outcome {coordinator.ensure!(attempts: 3)}
      expect(error).to be_a(CLU::Errors::CoordinatorNotAvailable)
      expect(broker.requests_for(10).size).to be == 3
      expect(coordinator).not.to be(:known?)
    end
  end

  it "makes a single attempt with attempts: 1" do
    with_lookup([15]) do |coordinator, broker|
      expect(outcome {coordinator.ensure!(attempts: 1)}).to be_a(CLU::Errors::CoordinatorNotAvailable)
      expect(broker.requests_for(10).size).to be == 1
    end
  end

  it "raises a non-retriable answer at once" do
    with_lookup([30]) do |coordinator, broker|
      expect(outcome {coordinator.ensure!(attempts: 5)}).to be_a(CLU::Errors::GroupAuthorizationFailed)
      expect(broker.requests_for(10).size).to be == 1
    end
  end

  it "stops retrying at its deadline and raises the last error" do
    with_lookup([15], clock: ticking_clock(Process.clock_gettime(Process::CLOCK_MONOTONIC))) do |coordinator, broker|
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      error = outcome {coordinator.ensure!(deadline: 2)}
      expect(error).to be_a(CLU::Errors::CoordinatorNotAvailable)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 10 # real time: stopped, not run on
      expect(broker.requests_for(10).size).to be > 1
    end
  end

  it "judges the deadline on the injected settings clock, whatever its origin" do
    [1e9, -1e9].each do |shift|
      clock = ticking_clock(Process.clock_gettime(Process::CLOCK_MONOTONIC) + shift)
      with_lookup([15], clock: clock) do |coordinator, broker|
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        expect(outcome {coordinator.ensure!(deadline: 2)}).to be_a(CLU::Errors::CoordinatorNotAvailable)
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 10
        expect(broker.requests_for(10).size).to be > 2 # not given up at once
      end
    end
  end

  # A cluster whose brokers are all unreachable; counts the metadata refreshes.
  class DownCluster
    attr_reader :refreshes, :tries

    def initialize(error = nil)
      @refreshes = 0
      @tries = 0
      @error = error
    end

    def brokers
      @tries += 1
      raise @error if @error
      raise CLU::NoBrokerAvailableError.new([["h:1", CLU::ConnectionError.new("down")]])
    end

    def refresh_metadata!(**) = @refreshes += 1
    def close_owner_connections(*) = nil
  end

  def down_coordinator(cluster) = CLU::Consumer::Group::Coordinator.new(cluster: cluster, group_id: "g", settings: lookup_settings)

  it "refreshes the metadata between attempts when no broker is available" do
    cluster = DownCluster.new
    Sync do
      error = outcome {down_coordinator(cluster).ensure!(attempts: 3)}
      expect(error).to be_a(CLU::NoBrokerAvailableError)
    end
    expect(cluster.tries).to be == 3
    expect(cluster.refreshes).to be == 2 # between attempts, not after the last
  end

  it "does not retry an error that is not retriable (a bug is raised at once)" do
    cluster = DownCluster.new(RuntimeError.new("boom"))
    Sync do
      expect(outcome {down_coordinator(cluster).ensure!(attempts: 5)}).to be_a(RuntimeError)
    end
    expect(cluster.tries).to be == 1
    expect(cluster.refreshes).to be == 0
  end

  it "shares one lookup (retried once) between concurrent callers" do
    with_lookup([15, 0]) do |coordinator, broker|
      Sync do |task|
        results = Array.new(3) {task.async {coordinator.ensure!}}.map(&:wait)
        expect(results).to be == [1, 1, 1]
      end
      expect(broker.requests_for(10).size).to be == 2
      expect(coordinator.lookups).to be == 1
    end
  end
end
