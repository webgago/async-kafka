# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer leader hints in Fetch answers (KIP-951)" do
  FR = Async::Kafka::Protocol::Messages::FetchResponse unless defined?(FR)

  # Broker 1 leads "t"-0; broker 2 is up and in the metadata the consumer loads. Metadata API key is 3.
  def hinted(hints: true, **options)
    directory = FakeBroker::Directory.new({"t" => [1]})
    FakeBroker.run(directory: directory, node_id: 1) do |one, task|
      two = FakeBroker.new(node_id: 2, directory: directory).start(task)
      one.leader_hints = hints
      two.leader_hints = hints
      consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options(metadata_max_age: 600, **options))
      begin
        yield consumer, one, two, directory, task
      ensure
        consumer.close
        two.stop
      end
    end
  end

  def metadata_requests(*brokers) = brokers.sum {|b| b.requests_for(3).size}

  def warm(consumer, directory)
    directory.log("t", 0).append(%w[a b])
    consumer.assign([TP["t", 0]])
    expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
  end

  it "moves the partition to the hinted leader without a Metadata request" do
    hinted do |consumer, one, two, directory|
      warm(consumer, directory)
      before = metadata_requests(one, two)
      directory.move_leader("t", 0, 2) # the epoch goes up; the consumer does not know
      directory.log("t", 0).append(%w[c d])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[c d]
      expect(metadata_requests(one, two) - before).to be == 0
      state = consumer.fetcher.positions[TP["t", 0]]
      expect([state.leader, state.leader_epoch]).to be == [2, 1]
      expect(consumer.fetcher.positions.led_by(2).map(&:tp)).to be == [TP["t", 0]]
      expect(two.fetch_calls).not.to be == []
      expect(consumer.cluster.cached_metadata.topics["t"].partition(0).leader).to be == 2
    end
  end

  it "validates the position against the new leader epoch (KIP-320) after following a hint" do
    hinted do |consumer, one, two, directory|
      warm(consumer, directory)
      directory.move_leader("t", 0, 2)
      directory.log("t", 0).append(%w[c])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
      expect(two.epoch_calls.size).to be >= 1
    end
  end

  it "follows a FENCED_LEADER_EPOCH hint to the same leader's new epoch without a Metadata request" do
    hinted do |consumer, one, two, directory|
      warm(consumer, directory)
      before = metadata_requests(one, two)
      directory.log("t", 0).leader_epoch += 1 # the leader restarted: a newer epoch than the consumer's
      directory.log("t", 0).append(%w[c])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
      expect(metadata_requests(one, two) - before).to be == 0
      expect(consumer.fetcher.positions[TP["t", 0]].leader_epoch).to be == 1
    end
  end

  it "refreshes metadata when the broker sends no hint" do
    hinted(hints: false) do |consumer, one, two, directory|
      warm(consumer, directory)
      before = metadata_requests(one, two)
      directory.move_leader("t", 0, 2)
      directory.log("t", 0).append(%w[c d])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[c d]
      expect(metadata_requests(one, two) - before).to be >= 1
    end
  end

  it "ignores a hint whose epoch is not newer than the cached one and refreshes instead" do
    hinted do |consumer, one, two, directory|
      warm(consumer, directory)
      before = metadata_requests(one, two)
      directory.topics["t"] = [2] # moved without a new epoch: the hint carries the cached epoch
      directory.log("t", 0).append(%w[c])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
      expect(metadata_requests(one, two) - before).to be >= 1
      expect(consumer.fetcher.positions[TP["t", 0]].leader).to be == 2
    end
  end

  it "refreshes when the hinted leader is not a known broker and no endpoint names it" do
    hinted do |consumer, one, two, directory, task|
      warm(consumer, directory)
      three = FakeBroker.new(node_id: 3, directory: directory).start(task) # joins after the consumer's metadata
      three.leader_hints = true
      begin
        before = metadata_requests(one, two)
        directory.move_leader("t", 0, 3)
        directory.log("t", 0).append(%w[c])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
        expect(metadata_requests(one, two, three) - before).to be >= 1 # Fetch v12 has no node_endpoints
        expect(consumer.fetcher.positions[TP["t", 0]].leader).to be == 3
      ensure
        three.stop
      end
    end
  end

  describe "node_endpoints of the answer" do
    def hint_response(leader, epoch, code: 6, endpoints: [])
      leader_epoch = FR::LeaderIdAndEpoch.new(leader_id: leader, leader_epoch: epoch)
      partition = FR::PartitionData.new(partition_index: 0, error_code: code, current_leader: leader_epoch)
      FR.new(responses: [FR::FetchableTopicResponse.new(topic: "t", partitions: [partition])], node_endpoints: endpoints)
    end

    def answer(consumer, node_id, response)
      fetcher = consumer.fetcher
      state = fetcher.positions[TP["t", 0]]
      entry = CK::Consumer::BrokerFetcher::Entry.new(state, state.token, state.fetch_offset, 1000, nil)
      fetcher.fetch_completed(node_id, [entry], response, fetcher.clock)
      state
    end

    it "adds a broker the consumer did not know and routes to it at once" do
      hinted(hints: false) do |consumer, one, two, directory, task|
        warm(consumer, directory)
        three = FakeBroker.new(node_id: 3, directory: directory).start(task)
        begin
          cluster = consumer.cluster
          expect(cluster.cached_metadata.brokers.key?(3)).to be == false
          endpoint = Async::Kafka::Protocol::Messages::FetchResponse::NodeEndpoint.new(node_id: 3, host: "127.0.0.1", port: three.port)
          directory.move_leader("t", 0, 3)
          before = metadata_requests(one, two)
          state = answer(consumer, 1, hint_response(3, 1, endpoints: [endpoint]))
          expect(cluster.cached_metadata.brokers.key?(3)).to be == true
          directory.log("t", 0).append(%w[c])
          expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
          expect(state.leader).to be == 3
          expect(metadata_requests(one, two, three) - before).to be == 0
        ensure
          three.stop
        end
      end
    end

    it "ignores a hint without a leader or epoch (-1) and any other error code" do
      hinted(hints: false) do |consumer, one, two, directory|
        warm(consumer, directory)
        cluster = consumer.cluster
        applied = []
        cluster.singleton_class.prepend(Module.new {define_method(:apply_leader_hint) {|*a, **k| applied << k; super(*a, **k)}})
        answer(consumer, 1, hint_response(-1, -1))
        answer(consumer, 1, hint_response(2, 5, code: 3)) # UNKNOWN_TOPIC_OR_PARTITION never counts
        expect(applied).to be == []
        expect(consumer.cluster.cached_metadata.topics["t"].partition(0).leader).to be == 1
      end
    end

    it "drops a preferred read replica along with the old leader" do
      directory = FakeBroker::Directory.new({"t" => [1]})
      directory.prefer_replica("t", 0, 2)
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options(client_rack: "r1", metadata_max_age: 600))
        begin
          directory.log("t", 0).append(%w[a])
          consumer.assign([TP["t", 0]])
          expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
          expect(ct_until {consumer.fetcher.positions[TP["t", 0]].preferred_replica == 2}).to be == true
          directory.prefer_replica("t", 0, nil)
          directory.move_leader("t", 0, 2)
          state = answer(consumer, 2, hint_response(2, 1))
          expect(state.preferred_replica).to be == nil
          expect(ct_until {state.leader == 2}).to be == true
        ensure
          consumer.close
          two.stop
        end
      end
    end
  end
end
