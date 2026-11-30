# frozen_string_literal: true

require "async/kafka"
require_relative "fake_broker"
require_relative "consumer_support"

# B-17: stale leader / stale metadata handling (KIP-320 epoch rules).
describe "Async::Kafka stale metadata handling" do
  SM = Async::Kafka unless defined?(SM)

  def partition(leader:, epoch:, index: 0)
    SM::PartitionInfo.new(topic: "t", partition: index, leader: leader, leader_epoch: epoch, replicas: [leader].freeze,
      isr: [leader].freeze, error_code: 0)
  end

  def snapshot(leader:, epoch:, topic_id: "\x01".b * 16, brokers: [1, 2], error_code: 0)
    infos = brokers.to_h {|id| [id, SM::Broker.new(node_id: id, host: "h#{id}", port: 9092, rack: nil)]}
    topic = SM::TopicInfo.new(name: "t", topic_id: topic_id, error_code: error_code,
      partitions: [partition(leader: leader, epoch: epoch)].freeze, is_internal: false)
    SM::ClusterMetadata.new(cluster_id: "c", controller_id: 1, brokers: infos.freeze, topics: {"t" => topic}.freeze,
      fetched_at: 1.0, topic_fetched_at: {"t" => 1.0}.freeze)
  end

  describe "ClusterMetadata#without_epoch_regressions" do
    it "keeps the cached partition when the answer carries an older leader epoch" do
      cached = snapshot(leader: 2, epoch: 5)
      merged = snapshot(leader: 1, epoch: 4).without_epoch_regressions(cached)
      part = merged.topics["t"].partition(0)
      expect(part.leader).to be == 2
      expect(part.leader_epoch).to be == 5
    end

    it "takes an equal or newer epoch, and any answer when nothing is cached" do
      cached = snapshot(leader: 2, epoch: 5)
      newer = snapshot(leader: 1, epoch: 6)
      expect(newer.without_epoch_regressions(cached)).to be(:equal?, newer)
      same = snapshot(leader: 1, epoch: 5)
      expect(same.without_epoch_regressions(cached).topics["t"].partition(0).leader).to be == 1
      expect(newer.without_epoch_regressions(nil)).to be(:equal?, newer)
    end

    it "takes answers without an epoch (-1)" do
      cached = snapshot(leader: 2, epoch: 5)
      unknown = snapshot(leader: 1, epoch: -1)
      expect(unknown.without_epoch_regressions(cached)).to be(:equal?, unknown)
    end

    it "takes the answer for a topic that was deleted and created again (another topic id)" do
      cached = snapshot(leader: 2, epoch: 5)
      recreated = snapshot(leader: 1, epoch: 0, topic_id: "\x02".b * 16)
      expect(recreated.without_epoch_regressions(cached)).to be(:equal?, recreated)
    end

    it "takes a topic-level error" do
      cached = snapshot(leader: 2, epoch: 5)
      broken = snapshot(leader: 1, epoch: 0, error_code: 3)
      expect(broken.without_epoch_regressions(cached)).to be(:equal?, broken)
    end

    it "adds the kept leader to the broker list when the answer lacks it" do
      cached = snapshot(leader: 2, epoch: 5)
      merged = snapshot(leader: 1, epoch: 4, brokers: [1]).without_epoch_regressions(cached)
      expect(merged.brokers.keys.sort).to be == [1, 2]
    end
  end

  describe "Cluster refresh" do
    def with_two_brokers
      directory = FakeBroker::Directory.new({"t" => [1]})
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        cluster = SM::Cluster.new(bootstrap_servers: [one.address])
        begin
          yield cluster, directory
        ensure
          cluster.close
          two.stop
        end
      end
    end

    it "does not go back to an older leader when a lagging broker answers with an older epoch" do
      with_two_brokers do |cluster, directory|
        directory.move_leader("t", 0, 2) # epoch 1, leader 2
        cluster.refresh_metadata!(force: true)
        expect(cluster.cached_metadata.topics["t"].partition(0).leader).to be == 2
        # a broker that has not seen the election yet
        directory.topics["t"][0] = 1
        directory.log("t", 0).leader_epoch = 0
        cluster.refresh_metadata!(topics: ["t"], force: true) # a partial refresh
        expect(cluster.cached_metadata.topics["t"].partition(0).leader).to be == 2
        cluster.refresh_metadata!(force: true) # a full one
        part = cluster.cached_metadata.topics["t"].partition(0)
        expect([part.leader, part.leader_epoch]).to be == [2, 1]
        expect(cluster.leader_for("t", 0).node_id).to be == 2
        # a newer epoch is applied
        directory.topics["t"][0] = 1
        directory.log("t", 0).leader_epoch = 2
        cluster.refresh_metadata!(topics: ["t"], force: true)
        part = cluster.cached_metadata.topics["t"].partition(0)
        expect([part.leader, part.leader_epoch]).to be == [1, 2]
      end
    end
  end

  describe "a topic created again without topic ids to tell (epochs restart below the cached one)" do
    def with_old_topic
      directory = FakeBroker::Directory.new({"t" => [1]})
      directory.log("t", 0).leader_epoch = 5
      FakeBroker.run(directory: directory, node_id: 1) do |one, _task|
        yield one, directory
      end
    end

    it "lets the consumer recover after repeated UNKNOWN_LEADER_EPOCH" do
      with_old_topic do |one, directory|
        consumer = SM::Consumer.new(bootstrap_servers: one.address, **ct_options)
        begin
          directory.log("t", 0).append(%w[a])
          consumer.assign([SM::TopicPartition["t", 0]], offsets: {SM::TopicPartition["t", 0] => 0})
          expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
          directory.log("t", 0).leader_epoch = 0 # deleted and created again
          directory.log("t", 0).append(%w[b])
          expect(ct_values(ct_collect(consumer, 1, seconds: 5))).to be == %w[b]
          expect(consumer.cluster.cached_metadata.topics["t"].partition(0).leader_epoch).to be == 0
        ensure
          consumer.close
        end
      end
    end

    it "lets a ListOffsets lookup recover" do
      with_old_topic do |one, directory|
        consumer = SM::Consumer.new(bootstrap_servers: one.address, **ct_options(api_timeout: 4))
        begin
          consumer.cluster.refresh_metadata!(force: true)
          directory.log("t", 0).leader_epoch = 0
          tp = SM::TopicPartition["t", 0]
          expect(consumer.end_offsets([tp])).to be == {tp => 0}
        ensure
          consumer.close
        end
      end
    end
  end

  describe "producer" do
    it "refreshes the metadata after KAFKA_STORAGE_ERROR (it is a stale-leader error)" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        producer = SM::Producer.new(bootstrap_servers: broker.address, request_timeout_overhead: 1, linger: 0,
          delivery_timeout: 5, request_timeout: 1, retry_backoff: 0.01, retry_backoff_max: 0.05, metadata_wait: 1)
        begin
          producer.produce_sync("t", "warm", partition: 0, timeout: 3)
          queue = [FakeBroker::Fail.new({["t", 0] => 56})]
          broker.produce_hook = ->(_call) {queue.shift}
          before = broker.requests_for(3).size
          expect(producer.produce_sync("t", "after", partition: 0, timeout: 3).offset).to be == 1
          expect(broker.requests_for(3).size - before).to be >= 1
        ensure
          producer.close(flush: false)
        end
      end
    end
  end

  describe "consumer fetch" do
    def two_brokers(**options)
      directory = FakeBroker::Directory.new({"t" => [1]})
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        consumer = SM::Consumer.new(bootstrap_servers: one.address, **ct_options(**options))
        begin
          yield consumer, one, two, directory
        ensure
          consumer.close
          two.stop
        end
      end
    end

    def fault(code) = FakeBroker::FetchFault.new(codes: {["t", 0] => code}, cut: {})

    it "does not refresh the metadata for UNKNOWN_LEADER_EPOCH but retries the same leader" do
      two_brokers do |consumer, one, _two, directory|
        directory.log("t", 0).append(%w[a])
        consumer.assign([SM::TopicPartition["t", 0]], offsets: {SM::TopicPartition["t", 0] => 0})
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        failures = 2
        one.fetch_hook = ->(_call) {(failures -= 1) >= 0 ? fault(75) : nil}
        before = one.requests_for(3).size
        directory.log("t", 0).append(%w[b])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
        expect(failures).to be < 0
        expect(one.requests_for(3).size).to be == before # no Metadata request
      end
    end

    it "gives up waiting for a broker that stays behind: after a few tries the partition is refreshed and rerouted" do
      two_brokers do |consumer, one, _two, directory|
        directory.log("t", 0).append(%w[a])
        consumer.assign([SM::TopicPartition["t", 0]], offsets: {SM::TopicPartition["t", 0] => 0})
        expect(ct_collect(consumer, 1).size).to be == 1
        failures = 6
        one.fetch_hook = ->(_call) {(failures -= 1) >= 0 ? fault(75) : nil}
        before = one.requests_for(3).size
        directory.log("t", 0).append(%w[b])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
        expect(one.requests_for(3).size).to be > before
      end
    end

    it "refreshes the metadata for FENCED_LEADER_EPOCH" do
      two_brokers do |consumer, one, _two, directory|
        directory.log("t", 0).append(%w[a])
        consumer.assign([SM::TopicPartition["t", 0]], offsets: {SM::TopicPartition["t", 0] => 0})
        expect(ct_collect(consumer, 1).size).to be == 1
        failures = 1
        one.fetch_hook = ->(_call) {(failures -= 1) >= 0 ? fault(74) : nil}
        before = one.requests_for(3).size
        directory.log("t", 0).append(%w[b])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
        expect(one.requests_for(3).size).to be > before
      end
    end

    it "stops fetching from the old leader when the metadata names a newer leader, even if the old one still answers" do
      two_brokers do |consumer, one, two, directory|
        directory.log("t", 0).append(%w[a])
        consumer.assign([SM::TopicPartition["t", 0]], offsets: {SM::TopicPartition["t", 0] => 0})
        expect(ct_collect(consumer, 1).size).to be == 1
        # a deposed leader that does not know it: it answers every Fetch with an empty, successful response
        one.fetch_hook = lambda do |call|
          parts = call.partitions.map do |part|
            SM::Protocol::Messages::FetchResponse::PartitionData.new(partition_index: part.partition, error_code: 0,
              high_watermark: 1, last_stable_offset: 1, log_start_offset: 0, records: "".b, preferred_read_replica: -1,
              diverging_epoch: SM::Protocol::Messages::FetchResponse::EpochEndOffset.new, aborted_transactions: [])
          end
          topic = SM::Protocol::Messages::FetchResponse::FetchableTopicResponse.new(topic: "t", partitions: parts)
          FakeBroker::Delay.new(0.03, SM::Protocol::Messages::FetchResponse.new(responses: [topic]))
        end
        directory.move_leader("t", 0, 2)
        directory.log("t", 0).append(%w[b])
        tracker = consumer.cluster.metadata_tracker # somebody else (another client) refreshes the shared cache
        tracker.wait(tracker.stale!(["t"]), timeout: 2)
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
        expect(two.fetch_calls.size).to be >= 1
      end
    end

    it "does not fall back to an older leader when a lagging broker answers with an older epoch" do
      two_brokers do |consumer, _one, _two, directory|
        directory.move_leader("t", 0, 2)
        directory.log("t", 0).append(%w[a])
        consumer.assign([SM::TopicPartition["t", 0]], offsets: {SM::TopicPartition["t", 0] => 0})
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        directory.topics["t"][0] = 1
        directory.log("t", 0).leader_epoch = 0
        consumer.cluster.refresh_metadata!(topics: ["t"], force: true)
        expect(consumer.cluster.cached_metadata.topics["t"].partition(0).leader).to be == 2
        directory.topics["t"][0] = 2
        directory.log("t", 0).leader_epoch = 1
        directory.log("t", 0).append(%w[b])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
      end
    end

    it "sends the cached leader epoch in ListOffsets lookups" do
      two_brokers do |consumer, one, _two, directory|
        directory.log("t", 0).append(%w[a b])
        directory.move_leader("t", 0, 1) # epoch 1, still broker 1
        consumer.cluster.refresh_metadata!(force: true)
        tp = SM::TopicPartition["t", 0]
        expect(consumer.end_offsets([tp])).to be == {tp => 2}
        sent = one.list_offsets_calls.last.message.topics.flat_map(&:partitions).map(&:current_leader_epoch)
        expect(sent).to be == [1]
      end
    end

    it "retries a ListOffsets lookup that was fenced (the cache is behind) after refreshing the metadata" do
      two_brokers do |consumer, one, _two, directory|
        directory.log("t", 0).append(%w[a b])
        consumer.cluster.refresh_metadata!(force: true)
        directory.log("t", 0).leader_epoch += 1 # a leader restart: the cache has the old epoch
        tp = SM::TopicPartition["t", 0]
        expect(consumer.end_offsets([tp])).to be == {tp => 2}
        epochs = one.list_offsets_calls.map {|r| r.message.topics.flat_map(&:partitions).map(&:current_leader_epoch)}.flatten
        expect(epochs).to be == [0, 1]
      end
    end
  end

  describe "admin" do
    it "tries NOT_CONTROLLER again, several times, before giving up" do
      FakeBroker.run(topics: {}) do |broker|
        calls = 0
        broker.on(19) do |request|
          calls += 1
          if calls <= 3
            SM::Protocol::Messages::CreateTopicsResponse.new(topics: request.message.topics.map do |t|
              SM::Protocol::Messages::CreateTopicsResponse::CreatableTopicResult.new(name: t.name, error_code: 41)
            end)
          else
            broker.send(:default_response, request)
          end
        end
        Async::Kafka::Admin.open(bootstrap_servers: broker.address) do |admin|
          admin.create_topic("orders")
        end
        expect(calls).to be == 4
        expect(broker.directory.topics.key?("orders")).to be == true
      end
    end

    it "gives up on NOT_CONTROLLER once the budget is spent, with the last answer as the cause" do
      FakeBroker.run(topics: {}) do |broker|
        calls = 0
        broker.on(19) do |request|
          calls += 1
          SM::Protocol::Messages::CreateTopicsResponse.new(topics: request.message.topics.map do |t|
            SM::Protocol::Messages::CreateTopicsResponse::CreatableTopicResult.new(name: t.name, error_code: 41)
          end)
        end
        Async::Kafka::Admin.open(bootstrap_servers: broker.address, api_timeout: 0.5, retry_backoff: 0.01, retry_backoff_max: 0.05) do |admin|
          error = begin
            admin.create_topic("orders")
          rescue StandardError => e
            e
          end
          expect(error).to be_a(Async::Kafka::Deadline::Exceeded)
          expect(error.cause).to be_a(SM::Errors::NotController)
        end
        expect(calls).to be > 5
      end
    end
  end
end
