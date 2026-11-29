# frozen_string_literal: true

require_relative "producer_support"

def ad_options(**overrides) = {request_timeout_overhead: 1, metadata_min_age: 0}.merge(overrides)

# A fake broker plus an Admin on it (which owns its cluster).
def ad_run(**broker_options)
  FakeBroker.run(**broker_options) do |broker, task|
    PK::Admin.open(bootstrap_servers: broker.address, **ad_options) {|admin| yield admin, broker, task}
  end
end

describe "Async::Kafka::Admin" do
  describe "lifecycle" do
    it "must be created inside a reactor" do
      error = pt_outcome {PK::Admin.new(bootstrap_servers: "127.0.0.1:1")}
      expect(error).to be_a(PK::ReactorRequiredError)
      expect(error.message).to be(:include?, "Async reactor")
    end

    it "needs bootstrap servers or a cluster, not both" do
      Sync do
        expect {PK::Admin.new}.to raise_exception(PK::ConfigError, message: be(:include?, "bootstrap_servers"))
        cluster = PK::Cluster.new(bootstrap_servers: "127.0.0.1:1")
        expect {PK::Admin.new(bootstrap_servers: "a:1", cluster: cluster)}.to raise_exception(PK::ConfigError)
        cluster.close
      end
    end

    it "closes the cluster it created, but not one it was given" do
      FakeBroker.run(topics: {}) do |broker|
        owned = nil
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          owned = admin.cluster
          expect(owned.closed?).to be == false
        end
        expect(owned.closed?).to be == true

        cluster = PK::Cluster.new(bootstrap_servers: broker.address, **ad_options)
        admin = PK::Admin.new(cluster: cluster)
        admin.close
        expect(cluster.closed?).to be == false
        expect(admin.closed?).to be == true
        expect {admin.topics}.to raise_exception(PK::StateError)
        cluster.close
      end
    end

    it "refuses calls outside a reactor" do
      admin = nil
      FakeBroker.run(topics: {}) do |broker|
        admin = PK::Admin.new(bootstrap_servers: broker.address, **ad_options)
        admin.close
      end
      expect(pt_outcome {admin.topics}).to be_a(PK::ReactorRequiredError)
    end
  end

  describe "#create_topic" do
    it "creates a topic with partitions, replication factor and configs" do
      ad_run(topics: {}) do |admin, broker|
        admin.create_topic("orders", partitions: 3, config: {"retention.ms" => 86_400_000, retention: "x"})
        expect(broker.directory.topics["orders"].size).to be == 3
        expect(broker.directory.topic_configs["orders"]).to be == {"retention.ms" => "86400000", "retention" => "x"}
        request = broker.requests_for(19).last.message.topics.first
        expect(request.replication_factor).to be == 1
        expect(admin.topics.map(&:name)).to be == ["orders"]
      end
    end

    it "makes the topic visible in the cluster metadata before it returns" do
      ad_run(topics: {}) do |admin|
        admin.create_topic("orders", partitions: 2)
        expect(admin.cluster.cached_metadata.topics["orders"].partitions.size).to be == 2
      end
    end

    it "raises TopicAlreadyExists, or swallows it with if_not_exists" do
      ad_run(topics: {"orders" => 1}) do |admin|
        error = pt_outcome {admin.create_topic("orders")}
        expect(error).to be_a(PK::Errors::TopicAlreadyExists)
        expect(error.message).to be(:include?, "orders")
        expect(admin.create_topic("orders", if_not_exists: true)).to be == nil
      end
    end

    it "maps the broker's error codes to Errors classes" do
      ad_run(topics: {}) do |admin|
        expect(pt_outcome {admin.create_topic("t", replication_factor: 3)}).to be_a(PK::Errors::InvalidReplicationFactor)
      end
    end

    it "does not swallow other errors with if_not_exists" do
      ad_run(topics: {}) do |admin|
        error = pt_outcome {admin.create_topic("t", replication_factor: 3, if_not_exists: true)}
        expect(error).to be_a(PK::Errors::InvalidReplicationFactor)
      end
    end

    it "retries once against a refreshed controller after NOT_CONTROLLER" do
      ad_run(topics: {}) do |admin, broker|
        calls = 0
        broker.on(19) do |request|
          calls += 1
          if calls == 1
            PK::Protocol::Messages::CreateTopicsResponse.new(topics: request.message.topics.map do |t|
              PK::Protocol::Messages::CreateTopicsResponse::CreatableTopicResult.new(name: t.name, error_code: 41)
            end)
          else
            broker.send(:default_response, request)
          end
        end
        admin.create_topic("orders")
        expect(calls).to be == 2
        expect(broker.directory.topics.key?("orders")).to be == true
      end
    end

    it "validates its arguments before sending anything" do
      ad_run(topics: {}) do |admin, broker|
        [
          ["ok", {partitions: 0}], ["ok", {partitions: -1}], ["ok", {partitions: 1.5}],
          ["ok", {replication_factor: 0}], ["ok", {replication_factor: "1"}], ["ok", {config: [["a", "b"]]}],
          ["", {}], [".", {}], ["..", {}], ["a b", {}], ["a" * 250, {}], [nil, {}], [:sym, {}]
        ].each do |name, options|
          expect {admin.create_topic(name, **options)}.to raise_exception(PK::ConfigError)
        end
        expect(broker.requests_for(19)).to be(:empty?)
      end
    end
  end

  describe "#topics" do
    it "lists topics with their partition count and internal flag, sorted by name" do
      directory = FakeBroker::Directory.new({"b" => 3, "a" => 1, "__consumer_offsets" => 50})
      directory.internal_topics << "__consumer_offsets"
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          list = admin.topics
          expect(list.map(&:name)).to be == %w[__consumer_offsets a b]
          expect(list.map(&:partitions)).to be == [50, 1, 3]
          expect(list.map(&:internal)).to be == [true, false, false]
          expect(list.first).to be_a(PK::Admin::TopicInfo)
        end
      end
    end

    it "sees topics created after the previous call" do
      ad_run(topics: {}) do |admin, broker|
        expect(admin.topics).to be == []
        broker.directory.topics["late"] = [broker.node_id]
        expect(admin.topics.map(&:name)).to be == ["late"]
      end
    end
  end

  describe "#delete_topic" do
    it "deletes a topic" do
      ad_run(topics: {"orders" => 1, "keep" => 1}) do |admin, broker|
        expect(admin.delete_topic("orders")).to be == nil
        expect(broker.directory.topics.keys).to be == ["keep"]
        expect(admin.topics.map(&:name)).to be == ["keep"]
      end
    end

    it "raises UnknownTopicOrPartition for a topic that does not exist" do
      ad_run(topics: {}) do |admin|
        error = pt_outcome {admin.delete_topic("ghost")}
        expect(error).to be_a(PK::Errors::UnknownTopicOrPartition)
        expect(error.message).to be(:include?, "ghost")
      end
    end

    it "validates the name" do
      ad_run(topics: {}) do |admin|
        expect {admin.delete_topic("a b")}.to raise_exception(PK::ConfigError)
      end
    end

    # DeleteTopics v1-v5 carry names in `topic_names`; v6+ carry `topics` states. The generated request refuses
    # the wrong field for the version, so the request must be built for the version the broker negotiates.
    [5, 1].each do |max|
      it "deletes a topic on a broker that only speaks DeleteTopics up to v#{max}" do
        ranges = PK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
        ranges[20] = (0..max)
        ad_run(topics: {"orders" => 1, "keep" => 1}, ranges: ranges) do |admin, broker|
          expect(admin.delete_topic("orders")).to be == nil
          expect(broker.directory.topics.keys).to be == ["keep"]
          expect(broker.requests_for(20).map(&:version)).to be == [max]
        end
      end
    end
  end
end
