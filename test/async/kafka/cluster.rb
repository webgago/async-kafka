# frozen_string_literal: true

require "async/kafka"
require_relative "fake_broker"

AKCL = Async::Kafka unless defined?(AKCL)

# A settable clock for the metadata age rules.
class TestClock
  attr_accessor :now

  def initialize = @now = 100.0
  def call = @now
end

def dead_port
  server = TCPServer.new("127.0.0.1", 0)
  server.addr[1].tap {server.close}
end

def outcome_of
  yield
rescue => e
  e
end

def cluster_for(broker, **options)
  AKCL::Cluster.new(bootstrap_servers: [broker.address], **options)
end

describe "Async::Kafka::Cluster" do
  describe ".parse_servers" do
    it "accepts arrays, comma separated strings, default ports and IPv6 literals" do
      expect(AKCL::Cluster.parse_servers(["a:1", "b:2"])).to be == [["a", 1], ["b", 2]]
      expect(AKCL::Cluster.parse_servers("a:1, b:2 ,c")).to be == [["a", 1], ["b", 2], ["c", 9092]]
      expect(AKCL::Cluster.parse_servers("[::1]:9093")).to be == [["::1", 9093]]
    end

    it "reads ports as decimal even with leading zeros" do
      expect(AKCL::Cluster.parse_servers("h:010")).to be == [["h", 10]]
      expect(AKCL::Cluster.parse_servers("h:09092")).to be == [["h", 9092]]
      expect(AKCL::Cluster.parse_servers("h")).to be == [["h", 9092]]
    end

    it "rejects empty and malformed lists" do
      expect {AKCL::Cluster.parse_servers([])}.to raise_exception(AKCL::ConfigError)
      expect {AKCL::Cluster.parse_servers("a:b")}.to raise_exception(AKCL::ConfigError)
    end
  end

  it "rejects a non-positive or non-Integer max_in_flight at construction" do
    [0, -1, 1.5, nil, "5"].each do |bad|
      expect {AKCL::Cluster.new(bootstrap_servers: "h:1", max_in_flight: bad)}.to raise_exception(Async::Kafka::ConfigError)
    end
  end

  it "fetches and caches metadata with plain structs" do
    FakeBroker.run(topics: {"orders" => 3}) do |broker|
      cluster = cluster_for(broker)
      metadata = cluster.metadata
      expect(cluster.metadata).to be_equal(metadata)
      expect(broker.requests_for(3).size).to be == 1

      expect(cluster.brokers).to be == [AKCL::Broker.new(node_id: 1, host: "127.0.0.1", port: broker.port, rack: nil)]
      expect(metadata.cluster_id).to be == "fake"
      topic = cluster.topic("orders")
      expect(topic).to be_a(AKCL::TopicInfo)
      expect(topic.partitions.map(&:partition)).to be == [0, 1, 2]
      expect(topic.partitions.first).to be_a(AKCL::PartitionInfo)
      expect(topic.partitions.first.leader).to be == 1
      expect(topic.partitions.first.isr).to be == [1]
      expect(cluster.topics.map(&:name)).to be == ["orders"]
      cluster.close
    end
  end

  it "asks for topics by name (Metadata v12 sends nullable names) and never auto-creates" do
    FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker|
      cluster = cluster_for(broker)
      cluster.refresh_metadata!(topics: ["a"])
      request = broker.requests_for(3).last
      expect(request.version).to be == 12
      expect(request.message.topics.map(&:name)).to be == ["a"]
      expect(request.message.allow_auto_topic_creation).to be == false
      cluster.refresh_metadata!(force: true)
      expect(broker.requests_for(3).last.message.topics).to be == nil
      expect(cluster.topics.map(&:name).sort).to be == %w[a b]
      cluster.close
    end
  end

  it "refuses to fetch metadata from a broker that only speaks Metadata v0-v3 (it could auto-create topics)" do
    ranges = AKCL::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
    ranges[3] = (0..3)
    FakeBroker.run(topics: {"a" => 1}, ranges: ranges) do |broker|
      cluster = cluster_for(broker)
      error = outcome_of {cluster.refresh_metadata!(topics: ["a"])}
      expect(error).to be_a(AKCL::UnsupportedVersionError)
      expect(error.message).to be =~ /Metadata only up to v3/
      expect(broker.requests_for(3)).to be(:empty?) # nothing that could create a topic was sent
      cluster.close
    end
  end

  it "uses Metadata v4 when that is the broker's maximum" do
    ranges = AKCL::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
    ranges[3] = (0..4)
    FakeBroker.run(topics: {"a" => 1}, ranges: ranges) do |broker|
      cluster = cluster_for(broker)
      cluster.refresh_metadata!(topics: ["a"])
      expect(broker.requests_for(3).map(&:version)).to be == [4]
      expect(broker.requests_for(3).last.message.allow_auto_topic_creation).to be == false
      cluster.close
    end
  end

  it "finds partition leaders and raises retriable errors for unknown or leaderless partitions" do
    FakeBroker.run(topics: {"orders" => 2}) do |broker|
      cluster = cluster_for(broker)
      leader = cluster.leader_for("orders", 1)
      expect(leader.node_id).to be == 1
      expect(leader.port).to be == broker.port

      error = begin
        cluster.leader_for("nope", 0)
      rescue AKCL::KafkaError => e
        e
      end
      expect(error).to be_a(AKCL::Errors::UnknownTopicOrPartition)
      expect(error.retriable?).to be == true
      expect {cluster.leader_for("orders", 9)}.to raise_exception(AKCL::Errors::UnknownTopicOrPartition)
      expect {cluster.broker(77)}.to raise_exception(AKCL::Errors::BrokerNotAvailable)
      cluster.close
    end
  end

  it "raises the topic's error code from metadata (unknown topic)" do
    FakeBroker.run(topics: {}) do |broker|
      cluster = cluster_for(broker)
      cluster.refresh_metadata!(topics: ["ghost"])
      expect(cluster.topic("ghost").error_code).to be == 3
      expect {cluster.leader_for("ghost", 0)}.to raise_exception(AKCL::Errors::UnknownTopicOrPartition)
      cluster.close
    end
  end

  it "reports no leader (LEADER_NOT_AVAILABLE) when a partition has leader -1" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      broker.on(3) do |request|
        resp = AKCL::Protocol::Messages::MetadataResponse
        resp.new(
          brokers: [resp::MetadataResponseBroker.new(node_id: 1, host: "127.0.0.1", port: broker.port)],
          topics: [resp::MetadataResponseTopic.new(name: "t", partitions: [
            resp::MetadataResponsePartition.new(partition_index: 0, leader_id: -1, error_code: 5)
          ])]
        )
      end
      cluster = cluster_for(broker)
      expect {cluster.leader_for("t", 0)}.to raise_exception(AKCL::Errors::LeaderNotAvailable)
      cluster.close
    end
  end

  it "makes a single Metadata request for N concurrent refreshes" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, task|
      broker.on(3) {FakeBroker::Delay.new(0.05, nil)}
      cluster = cluster_for(broker)
      results = 20.times.map {task.async {cluster.refresh_metadata!(force: true)}}.map(&:wait)
      expect(broker.requests_for(3).size).to be == 1
      expect(results.uniq.size).to be == 1
      expect(results.first.topics.keys).to be == ["t"]
      cluster.close
    end
  end

  it "shares a failed refresh with all waiters and allows a new one afterwards" do
    FakeBroker.run do |broker, task|
      slow_refusal = ->(_host, _port, connect_timeout:) {sleep 0.05; raise Errno::ECONNREFUSED}
      cluster = AKCL::Cluster.new(bootstrap_servers: ["127.0.0.1:1"], socket_factory: slow_refusal)
      errors = 5.times.map {task.async {begin; cluster.refresh_metadata!; rescue => e; e; end}}.map(&:wait)
      errors.each {|e| expect(e).to be_a(AKCL::NoBrokerAvailableError)}
      expect(errors.uniq.size).to be == 1
      expect(outcome_of {cluster.refresh_metadata!}).to be_a(AKCL::NoBrokerAvailableError) # not stuck
      cluster.close
    end
  end

  it "keeps a refresh running when its caller is cancelled, so an unrelated request on the shared connection survives" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, task|
      cluster = cluster_for(broker)
      cluster.refresh_metadata!(force: true)
      node = cluster.metadata.brokers.keys.first
      before = cluster.cached_metadata
      calls = 0
      answered = false
      broker.on(3) do |request|
        calls += 1
        sleep(0.2) if calls == 1 # the refresh stalls; later Metadata requests are quick
        broker.send(:default_response, request, hook: false).tap {answered = true if calls == 1}
      end
      refresher = task.async {cluster.refresh_metadata!(topics: ["t"], force: true)}
      sleep 0.05
      other = task.async do
        cluster.request(node, AKCL::Protocol::Messages::MetadataRequest.new(topics: nil, allow_auto_topic_creation: false))
        :ok
      rescue => e
        e.class
      end
      sleep 0.05
      refresher.stop # a closing group member / unsubscribe cancels its task mid-refresh
      expect(other.wait).to be == :ok
      100.times {answered ? break : sleep(0.01)} # the refresh the caller stopped waiting for finishes on its own
      expect(answered).to be == true
      sleep 0.02
      expect(cluster.cached_metadata).not.to be_equal(before)
      expect(calls).to be == 2
      cluster.close
    end
  end

  it "applies the min-age floor, bypassed by force" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      clock = TestClock.new
      cluster = cluster_for(broker, clock: clock, metadata_min_age: 5, metadata_max_age: 300)
      cluster.refresh_metadata!
      cluster.refresh_metadata!
      clock.now += 4.9
      cluster.refresh_metadata!
      expect(broker.requests_for(3).size).to be == 1

      clock.now += 0.2
      cluster.refresh_metadata!
      expect(broker.requests_for(3).size).to be == 2

      cluster.refresh_metadata!
      expect(broker.requests_for(3).size).to be == 2
      cluster.refresh_metadata!(force: true)
      expect(broker.requests_for(3).size).to be == 3
      cluster.close
    end
  end

  it "refreshes topics the cache does not cover even inside the min-age window" do
    FakeBroker.run(topics: {"a" => 1, "b" => 2}) do |broker|
      cluster = cluster_for(broker, clock: TestClock.new)
      cluster.refresh_metadata!(topics: ["a"])
      cluster.refresh_metadata!(topics: ["a"])
      expect(broker.requests_for(3).size).to be == 1
      cluster.refresh_metadata!(topics: ["b"])
      expect(broker.requests_for(3).size).to be == 2
      expect(cluster.topics.map(&:name).sort).to be == %w[a b] # partial refreshes merge
      cluster.refresh_metadata! # all topics were never fetched
      expect(broker.requests_for(3).size).to be == 3
      cluster.close
    end
  end

  it "refreshes by itself once metadata is older than metadata_max_age" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      clock = TestClock.new
      cluster = cluster_for(broker, clock: clock, metadata_min_age: 5, metadata_max_age: 60)
      cluster.metadata
      clock.now += 59
      cluster.metadata
      expect(broker.requests_for(3).size).to be == 1
      clock.now += 2
      cluster.metadata
      expect(broker.requests_for(3).size).to be == 2
      cluster.close
    end
  end

  it "falls through to the next bootstrap server when one is down" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      cluster = AKCL::Cluster.new(bootstrap_servers: "127.0.0.1:#{dead_port},#{broker.address}")
      expect(cluster.metadata.topics.keys).to be == ["t"]
      expect(cluster.refresh_metadata!(topics: ["t"], force: true).topics.keys).to be == ["t"]
      cluster.close
    end
  end

  it "raises NoBrokerAvailableError listing every failed bootstrap address" do
    Sync do
      ports = [dead_port, dead_port]
      cluster = AKCL::Cluster.new(bootstrap_servers: ports.map {|p| "127.0.0.1:#{p}"})
      error = begin
        cluster.metadata
      rescue AKCL::NoBrokerAvailableError => e
        e
      end
      expect(error).to be_a(AKCL::NoBrokerAvailableError)
      ports.each {|p| expect(error.message).to be(:include?, "127.0.0.1:#{p}")}
      expect(error.failures.map(&:first)).to be == ports.map {|p| "127.0.0.1:#{p}"}
      expect(error.failures.map {|_, e| e.class}.uniq).to be == [AKCL::ConnectFailedError]
      cluster.close
    end
  end

  it "dials the bootstrap list again when every known broker is unreachable on refresh" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      dead = dead_port
      resp = AKCL::Protocol::Messages::MetadataResponse
      # The metadata advertises node 1 at a dead address, so the only way back in is the bootstrap list.
      broker.on(3) do
        resp.new(
          brokers: [resp::MetadataResponseBroker.new(node_id: 1, host: "127.0.0.1", port: dead)],
          topics: [resp::MetadataResponseTopic.new(name: "t", partitions: [
            resp::MetadataResponsePartition.new(partition_index: 0, leader_id: 1)
          ])]
        )
      end
      cluster = cluster_for(broker)
      cluster.metadata
      expect(cluster.brokers.map(&:port)).to be == [dead]
      expect(broker.connections_accepted).to be == 1

      refreshed = cluster.refresh_metadata!(force: true)
      expect(refreshed.topics.keys).to be == ["t"]
      expect(broker.requests_for(3).size).to be == 2
      expect(broker.connections_accepted).to be == 2 # a fresh bootstrap connection after the known node failed
      cluster.close
    end
  end

  it "reports both the known broker and the bootstrap address when nothing is reachable on refresh" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      dead = dead_port
      resp = AKCL::Protocol::Messages::MetadataResponse
      broker.on(3) do
        resp.new(brokers: [resp::MetadataResponseBroker.new(node_id: 1, host: "127.0.0.1", port: dead)], topics: [])
      end
      cluster = cluster_for(broker)
      cluster.metadata
      broker.stop
      error = outcome_of {cluster.refresh_metadata!(force: true)}
      expect(error).to be_a(AKCL::NoBrokerAvailableError)
      expect(error.failures.map(&:first)).to be == ["127.0.0.1:#{dead}", broker.address]
      cluster.close
    end
  end

  it "keeps separate connections per node and purpose, never sharing the bootstrap connection" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      cluster = cluster_for(broker)
      cluster.metadata
      expect(broker.connections_accepted).to be == 1 # the bootstrap connection, closed after delivering metadata

      normal = cluster.connection(1)
      expect(cluster.connection(1)).to be_equal(normal)
      expect(broker.connections_accepted).to be == 2 # node 1 :normal is a new connection

      fetch = cluster.connection(1, purpose: :fetch)
      group = cluster.connection(1, purpose: :group)
      produce = cluster.connection(1, purpose: :produce)
      expect([normal, fetch, group, produce].uniq.size).to be == 4
      expect(cluster.connection(1, purpose: :fetch)).to be_equal(fetch)
      expect(broker.connections_accepted).to be == 5
      expect(fetch.node_id).to be == 1
      expect {cluster.connection(1, purpose: :bogus)}.to raise_exception(ArgumentError)
      cluster.close
    end
  end

  it "refreshes through node connections after the first metadata load, redialing a dead one lazily" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      cluster = cluster_for(broker)
      cluster.metadata
      # The refresh goes through node 1's :normal connection, so the bootstrap address is not dialed again.
      cluster.refresh_metadata!(force: true)
      expect(broker.connections_accepted).to be == 2

      cluster.connection(1).close # dead connection: replaced on the next use
      cluster.refresh_metadata!(force: true)
      expect(broker.requests_for(3).size).to be == 3
      cluster.close
    end
  end

  it "closes a node's connections when a refresh shows a different host:port and reopens lazily" do
    FakeBroker.run(topics: {"t" => 1}) do |old_broker|
      FakeBroker.run(topics: {"t" => 1}) do |new_broker|
        cluster = cluster_for(old_broker)
        cluster.metadata
        normal = cluster.connection(1)
        fetch = cluster.connection(1, purpose: :fetch)
        expect(normal.port).to be == old_broker.port

        resp = AKCL::Protocol::Messages::MetadataResponse
        old_broker.on(3) do
          resp.new(brokers: [resp::MetadataResponseBroker.new(node_id: 1, host: "127.0.0.1", port: new_broker.port)],
            topics: [])
        end
        cluster.refresh_metadata!(force: true)
        expect(normal.closed?).to be == true
        expect(fetch.closed?).to be == true
        expect(new_broker.connections_accepted).to be == 0 # lazy

        reopened = cluster.connection(1)
        expect(reopened.port).to be == new_broker.port
        expect(reopened.connected?).to be == true
        expect(new_broker.connections_accepted).to be == 1
        cluster.close
      end
    end
  end

  it "dials a broker once for concurrent first uses" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, task|
      cluster = cluster_for(broker)
      cluster.metadata
      connections = 8.times.map {task.async {cluster.connection(1, purpose: :fetch)}}.map(&:wait)
      expect(connections.uniq.size).to be == 1
      expect(broker.connections_accepted).to be == 2
      cluster.close
    end
  end

  it "replaces a dead connection on the next use" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      cluster = cluster_for(broker)
      cluster.metadata
      first = cluster.connection(1, purpose: :fetch)
      first.close
      second = cluster.connection(1, purpose: :fetch)
      expect(second).not.to be_equal(first)
      expect(second.connected?).to be == true
      cluster.close
    end
  end

  it "sends a request to a node through the pool" do
    FakeBroker.run(topics: {"t" => 2}) do |broker|
      cluster = cluster_for(broker)
      cluster.metadata
      response = cluster.request(1, AKCL::Protocol::Messages::MetadataRequest.new(topics: nil), purpose: :group)
      expect(response.topics.map(&:name)).to be == ["t"]
      cluster.close
    end
  end

  it "closes every connection and refuses new ones" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      cluster = cluster_for(broker)
      cluster.metadata
      connections = %i[normal fetch group].map {|purpose| cluster.connection(1, purpose: purpose)}
      cluster.close
      cluster.close
      expect(connections.map(&:closed?)).to be == [true, true, true]
      expect(cluster.closed?).to be == true
      expect {cluster.connection(1)}.to raise_exception(AKCL::ConnectionClosedError)
    end
  end

  # Makes the first request of `api_key` stop inside the broker until the returned `release` queue is pushed to;
  # `started` receives a value once that request has arrived.
  def gate_first(broker, api_key)
    started = Async::Queue.new
    release = Async::Queue.new
    gated = true
    broker.on(api_key) do |_request|
      if gated
        gated = false
        started.push(true)
        release.pop
      end
      FakeBroker::Delay.new(0, nil)
    end
    [started, release]
  end

  def wait_for_broker_to_drop_connections(broker)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    sleep 0.005 until broker.open_connections.zero? || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
  end

  describe "single-flight refreshes with different topic sets" do
    it "runs another refresh when the in-flight one does not cover the topics asked for" do
      FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker, task|
        started, release = gate_first(broker, 3)
        cluster = cluster_for(broker)
        first = task.async {cluster.refresh_metadata!(topics: ["a"], force: true)}
        started.pop
        second = task.async {cluster.refresh_metadata!(topics: ["b"], force: true)}
        release.push(true)
        first.wait
        expect(second.wait.topics.keys).to be(:include?, "b")
        expect(broker.requests_for(3).map {|r| r.message.topics.map(&:name)}).to be == [["a"], ["b"]]
        cluster.close
      end
    end

    it "returns every topic to an all-topics caller that joined a partial refresh" do
      FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker, task|
        started, release = gate_first(broker, 3)
        cluster = cluster_for(broker)
        first = task.async {cluster.refresh_metadata!(topics: ["a"], force: true)}
        started.pop
        second = task.async {cluster.refresh_metadata!(force: true)}
        release.push(true)
        first.wait
        expect(second.wait.topics.keys.sort).to be == %w[a b]
        expect(broker.requests_for(3).size).to be == 2
        cluster.close
      end
    end

    it "still shares one request between callers whose topics are covered" do
      FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker, task|
        started, release = gate_first(broker, 3)
        cluster = cluster_for(broker)
        first = task.async {cluster.refresh_metadata!(force: true)}
        started.pop
        joiners = [["a"], ["b"], nil, ["a", "b"]].map {|topics| task.async {cluster.refresh_metadata!(topics: topics, force: true)}}
        release.push(true)
        snapshot = first.wait
        expect(joiners.map(&:wait).map {|result| result.equal?(snapshot)}).to be == [true] * 4
        expect(broker.requests_for(3).size).to be == 1
        cluster.close
      end
    end
  end

  describe "a refresh that wakes a waiter" do
    # The waiter starts the next flight before the first refresh unwinds on some schedulers; the finished
    # refresh must then leave that newer flight in place so later callers join it.
    it "does not let a finished refresh clear the flight a woken waiter started" do
      FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker, task|
        arrived = Async::Queue.new
        release = Async::Queue.new
        broker.on(3) do |_request|
          arrived.enqueue(true)
          release.dequeue
          FakeBroker::Delay.new(0, nil)
        end
        cluster = cluster_for(broker)
        first = task.async {cluster.refresh_metadata!(topics: ["a"], force: true)}
        arrived.dequeue
        woken = task.async {cluster.refresh_metadata!(topics: ["b"], force: true)} # joins, is not covered, waits
        release.enqueue(true) # the request for "a" finishes; the waiter wakes and starts the "b" refresh
        first.wait
        arrived.dequeue # the "b" request is now in flight
        late = task.async {cluster.refresh_metadata!(topics: ["b"])} # must join the "b" flight
        release.enqueue(true)
        release.enqueue(true) # would serve a duplicate "b" request
        woken.wait
        late.wait
        expect(broker.requests_for(3).map {|r| r.message.topics.map(&:name)}).to be == [["a"], ["b"]]
        cluster.close
      end
    end
  end

  it "does a full refresh after metadata_max_age even while one topic is refreshed often" do
    FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker|
      clock = TestClock.new
      cluster = cluster_for(broker, clock: clock, metadata_min_age: 5, metadata_max_age: 300)
      cluster.refresh_metadata!(force: true) # full snapshot at t=100
      clock.now += 200
      cluster.refresh_metadata!(topics: ["a"], force: true) # partial refresh at t=300
      clock.now += 90
      cluster.metadata # topic b is 290 s old: nothing to do yet
      expect(broker.requests_for(3).size).to be == 2
      clock.now += 20 # t=410: topic b was last fetched 310 s ago, more than metadata_max_age
      cluster.metadata
      expect(broker.requests_for(3).count {|r| r.message.topics.nil?}).to be == 2
      cluster.close
    end
  end

  it "tracks the age of each topic: a partial refresh makes only its own topics younger" do
    FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker|
      clock = TestClock.new
      cluster = cluster_for(broker, clock: clock, metadata_min_age: 0, metadata_max_age: 300)
      expect(cluster.topic_age("a")).to be_nil
      cluster.refresh_metadata!(force: true) # both topics at t=100
      clock.now += 50
      cluster.refresh_metadata!(topics: ["b"], force: true)
      expect(cluster.topic_age("a")).to be == 50
      expect(cluster.topic_age("b")).to be == 0
      expect(cluster.topic_age("unknown")).to be_nil
      clock.now += 10
      cluster.refresh_metadata!(force: true)
      expect([cluster.topic_age("a"), cluster.topic_age("b")]).to be == [0, 0]
      cluster.close
    end
  end

  describe "a known node after metadata_max_age" do
    it "connects from the cached broker list without a blocking full-cluster refresh" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        clock = TestClock.new
        cluster = cluster_for(broker, clock: clock, metadata_min_age: 5, metadata_max_age: 300)
        cluster.refresh_metadata!(force: true)
        clock.now += 301
        expect(cluster.broker(1).node_id).to be == 1
        expect(cluster.connection(1)).to be_a(AKCL::Connection)
        expect(broker.requests_for(3).size).to be == 1 # no second Metadata request, in particular no all-topics one
        cluster.close
      end
    end

    it "serves the broker list from the cache as well" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        clock = TestClock.new
        cluster = cluster_for(broker, clock: clock, metadata_max_age: 300)
        cluster.brokers
        clock.now += 301
        expect(cluster.brokers.map(&:node_id)).to be == [1]
        expect(broker.requests_for(3).size).to be == 1
        cluster.close
      end
    end

    it "refreshes once, for the brokers only, when the node is missing, and then raises" do
      FakeBroker.run(topics: {"t" => 1}) do |broker, task|
        clock = TestClock.new
        cluster = cluster_for(broker, clock: clock, metadata_min_age: 5)
        cluster.refresh_metadata!(force: true)
        clock.now += 10
        errors = 5.times.map {task.async {outcome_of {cluster.broker(99)}}}.map(&:wait)
        errors.each {|e| expect(e).to be_a(AKCL::Error)}
        expect(errors.first.code).to be == AKCL::Errors::Code::BROKER_NOT_AVAILABLE
        requests = broker.requests_for(3)
        expect(requests.size).to be == 2
        expect(requests.last.message.topics.map(&:name)).to be == []
        cluster.close
      end
    end
  end

  describe "freshness of partial refreshes" do
    it "keeps the age of the snapshot's other topics when one topic is refreshed" do
      FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker|
        clock = TestClock.new
        cluster = cluster_for(broker, clock: clock, metadata_min_age: 5, metadata_max_age: 300)
        cluster.refresh_metadata!(force: true)
        full_at = cluster.cached_metadata.fetched_at
        clock.now += 100
        cluster.refresh_metadata!(topics: ["a"], force: true)
        expect(cluster.cached_metadata.fetched_at).to be == full_at # the partial refresh is not a full one
        expect(cluster.cached_metadata.topic_fetched_at).to be == {"a" => 200.0, "b" => 100.0}
        expect(cluster.topic_age("b")).to be == 100
        cluster.close
      end
    end

    it "does not let a refresh of one topic satisfy the min-age floor of another" do
      FakeBroker.run(topics: {"a" => 1, "b" => 1}) do |broker|
        clock = TestClock.new
        cluster = cluster_for(broker, clock: clock, metadata_min_age: 5, metadata_max_age: 300)
        cluster.refresh_metadata!(force: true)
        clock.now += 10
        cluster.refresh_metadata!(topics: ["a"], force: true)
        before = broker.requests_for(3).size
        cluster.refresh_metadata!(topics: ["a"]) # a is 0 s old: served from the cache
        expect(broker.requests_for(3).size).to be == before
        cluster.refresh_metadata!(topics: ["b"]) # b is 10 s old, past the floor: fetched
        expect(broker.requests_for(3).size).to be == before + 1
        cluster.close
      end
    end
  end

  it "leaves no open socket when the cluster is closed during a dial" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, task|
      cluster = cluster_for(broker)
      cluster.metadata # the bootstrap connection is closed again after this
      started, release = gate_first(broker, 18) # the next dial stalls in ApiVersions
      dial = task.async {outcome_of {cluster.connection(1, purpose: :fetch)}}
      started.pop
      cluster.close # runs while the dial is inside connect
      release.push(true)
      expect(dial.wait).to be_a(AKCL::ConnectionClosedError)
      wait_for_broker_to_drop_connections(broker)
      expect(broker.open_connections).to be == 0
    end
  end

  it "hands the host name to the socket factory on every dial and keeps no address, so a broker that moved is found again" do
    FakeBroker.run(topics: {"t" => 1}) do |old_broker|
      FakeBroker.run(topics: {"t" => 1}) do |new_broker|
        resolves_to = old_broker # what the name "kafka.internal" points at now, like DNS after a pod moved
        dialled = []
        factory = lambda do |host, _port, connect_timeout:|
          dialled << host
          ip, port = resolves_to.address.split(":")
          AKCL::Connection::DEFAULT_SOCKET_FACTORY.call(ip, port.to_i, connect_timeout: connect_timeout)
        end
        cluster = AKCL::Cluster.new(bootstrap_servers: ["kafka.internal:9092"], socket_factory: factory)
        cluster.refresh_metadata!(force: true)
        expect(old_broker.requests_for(3).size).to be == 1
        old_broker.stop
        resolves_to = new_broker
        cluster.refresh_metadata!(force: true)
        expect(new_broker.requests_for(3).size).to be == 1
        # Both dials went through the factory with the name as it was given (the bootstrap one) and as the broker advertised
        # it (the fake advertises 127.0.0.1): no resolved address is remembered or substituted.
        expect(dialled).to be == ["kafka.internal", "127.0.0.1"]
        cluster.close
      end
    end
  end
end
