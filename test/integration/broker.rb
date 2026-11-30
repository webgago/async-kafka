# frozen_string_literal: true

# Integration tests against a real Kafka broker. They define nothing unless KAFKA_BOOTSTRAP is set, so the
# default `bundle exec sus` stays fast and network-free. Run them with `bundle exec rake test:integration`
# (KAFKA_BOOTSTRAP defaults to localhost:9092 there); see docs/TESTING.md.
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"]

  def it_closed_port
    server = TCPServer.new("127.0.0.1", 0)
    server.addr[1].tap {server.close}
  end

  # Creates the 3-partition test topic through our own client unless it exists (36 = already exists).
  def it_ensure_topic(cluster)
    topic = IT_MESSAGES::CreateTopicsRequest::CreatableTopic.new(name: IT_TOPIC, num_partitions: 3,
      replication_factor: 1)
    request = IT_MESSAGES::CreateTopicsRequest.new(topics: [topic], timeout_ms: 10_000)
    node = cluster.brokers.first.node_id
    cluster.request(node, request).topics.each do |result|
      IT::Errors.raise_for(result.error_code, "CreateTopics #{result.name}") unless result.error_code == 36
    end
  end

  describe "real broker (#{IT_BOOTSTRAP})" do
    it "negotiates ApiVersions and picks the preferred maximum for every API it supports" do
      Sync do
        conn = IT::Connection.new(*IT::Cluster.parse_servers(IT_BOOTSTRAP).first).connect
        table = conn.versions
        expect(table.size).to be > 20
        [0, 1, 3, 18].each {|key| expect(table.supports?(key)).to be == true}

        IT::Protocol::Messages::REGISTRY.each do |key, entry|
          next unless table.supports?(key)
          expected = [IT::ClientVersions::PREFERRED_MAX.fetch(entry[:name]), table[key].end].min
          expect(table.choose(key)).to be == expected
          preferred = IT::ClientVersions::PREFERRED_MAX.fetch(entry[:name])
          # (an older broker may speak less than the client prefers, e.g. 3.9 has ConsumerGroupHeartbeat v0 only)
          expect(table.choose(key)).to be == preferred if table[key].end >= preferred
        end
        conn.close
      end
    end

    it "answers ApiVersions at every version the client can speak (v0 header quirk included)" do
      Sync do
        conn = IT::Connection.new(*IT::Cluster.parse_servers(IT_BOOTSTRAP).first).connect
        (0..3).each do |version|
          response = conn.request(IT_MESSAGES::ApiVersionsRequest.new(client_software_name: "t",
            client_software_version: "1"), version: version)
          expect(response.error_code).to be == 0
          expect(response.api_keys.size).to be > 20
        end
        conn.close
      end
    end

    it "serves metadata for a 3-partition topic with leaders and the advertised broker address" do
      Sync do
        cluster = it_cluster
        cluster.refresh_metadata!
        it_ensure_topic(cluster)
        metadata = cluster.refresh_metadata!(topics: [IT_TOPIC], force: true)

        topic = metadata.topics.fetch(IT_TOPIC)
        expect(topic.error_code).to be == 0
        expect(topic.partitions.size).to be == 3
        expect(topic.partitions.map(&:partition)).to be == [0, 1, 2]
        expect(topic.topic_id.bytesize).to be == 16
        expect(topic.topic_id).not.to be == ("\x00" * 16).b
        topic.partitions.each do |partition|
          expect(partition.leader).to be >= 0
          expect(partition.isr).to be == partition.replicas
          expect(cluster.leader_for(IT_TOPIC, partition.partition)).to be == metadata.brokers.fetch(partition.leader)
        end

        broker = metadata.brokers.values.first
        expect([broker.host, broker.port]).to be == ["localhost", 9092]
        expect(metadata.cluster_id).to be(:is_a?, String)
        expect(metadata.controller_id).to be == broker.node_id
        cluster.close
      end
    end

    it "serves metadata for all topics" do
      Sync do
        cluster = it_cluster
        cluster.refresh_metadata!
        it_ensure_topic(cluster)
        metadata = cluster.refresh_metadata!(force: true)
        expect(metadata.topics.key?(IT_TOPIC)).to be == true
        expect(cluster.topics.map(&:name)).to be(:include?, IT_TOPIC)
        cluster.close
      end
    end

    it "reports an unknown topic with a retriable error and never auto-creates it" do
      Sync do
        cluster = it_cluster
        name = "async-kafka-missing-#{Process.pid}"
        cluster.refresh_metadata!(topics: [name])
        expect(cluster.topic(name).error_code).to be == 3
        expect {cluster.leader_for(name, 0)}.to raise_exception(IT::Errors::UnknownTopicOrPartition)
        cluster.refresh_metadata!(force: true)
        expect(cluster.topics.map(&:name)).not.to be(:include?, name)
        cluster.close
      end
    end

    it "pipelines concurrent requests on one connection" do
      Sync do |task|
        cluster = it_cluster
        cluster.refresh_metadata!
        it_ensure_topic(cluster)
        conn = cluster.connection(cluster.brokers.first.node_id)
        request = IT_MESSAGES::MetadataRequest.new(topics: nil)
        responses = 30.times.map {task.async {conn.request(request)}}.map(&:wait)
        expect(responses.all? {|r| r.topics.any? {|t| t.name == IT_TOPIC}}).to be == true
        expect(conn.in_flight).to be == 0
        cluster.close
      end
    end

    it "shares one Metadata request between concurrent refreshes" do
      Sync do |task|
        cluster = it_cluster
        cluster.refresh_metadata!
        conn = cluster.connection(cluster.brokers.first.node_id)
        callers = 10
        arrived = 0
        all_arrived = Async::Condition.new
        count = 0
        # A forced refresh that arrives after the previous one completed legitimately starts a new round, and the
        # reactor may run the broker's response between two of the test's own spawns (a stalled process: CI,
        # load). So the Metadata request is held until every caller has entered `refresh_metadata!`: the callers
        # are then concurrent by construction and not by the speed of the machine.
        cluster.singleton_class.prepend(Module.new do
          define_method(:refresh_metadata!) do |*args, **options|
            arrived += 1
            all_arrived.signal if arrived >= callers
            super(*args, **options)
          end
        end)
        conn.singleton_class.prepend(Module.new do
          define_method(:request) do |message, **options|
            if message.is_a?(IT_MESSAGES::MetadataRequest)
              count += 1
              task.with_timeout(10) {all_arrived.wait until arrived >= callers}
            end
            super(message, **options)
          end
        end)

        results = callers.times.map {task.async {cluster.refresh_metadata!(force: true)}}.map(&:wait)
        expect(arrived).to be == callers
        expect(count).to be == 1
        expect(results.uniq.size).to be == 1
        cluster.close
      end
    end

    it "keeps separate TCP connections per purpose" do
      Sync do
        cluster = it_cluster
        node = cluster.brokers.first.node_id
        normal = cluster.connection(node)
        fetch = cluster.connection(node, purpose: :fetch)
        expect(fetch).not.to be_equal(normal)
        expect(fetch.request(IT_MESSAGES::MetadataRequest.new(topics: nil)).brokers.size).to be >= 1
        cluster.close
      end
    end

    it "raises on a request after the connection is closed" do
      Sync do
        conn = IT::Connection.new(*IT::Cluster.parse_servers(IT_BOOTSTRAP).first).connect
        conn.close
        expect {conn.request(IT_MESSAGES::MetadataRequest.new(topics: nil))}.to raise_exception(IT::ConnectionClosedError)
      end
    end

    it "raises NoBrokerAvailableError for a wrong port" do
      Sync do
        port = it_closed_port
        cluster = IT::Cluster.new(bootstrap_servers: "127.0.0.1:#{port}")
        error = begin
          cluster.metadata
        rescue IT::NoBrokerAvailableError => e
          e
        end
        expect(error).to be_a(IT::NoBrokerAvailableError)
        expect(error.message).to be(:include?, "127.0.0.1:#{port}")
        cluster.close
      end
    end
  end
end
