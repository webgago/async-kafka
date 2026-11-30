# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

def ff_fault(code) = FakeBroker::FetchFault.new(codes: {["t", 0] => code}, cut: {})

def ff_nodes(broker) = broker.fetch_calls.flat_map(&:partitions).map(&:partition)

describe "Async::Kafka::Consumer follower fetching (KIP-392)" do
  # Broker 1 leads "t"-0, broker 2 holds a replica of it and is the leader's preferred read replica.
  def with_replica(prefer: 2, **options)
    directory = FakeBroker::Directory.new({"t" => [1]})
    directory.prefer_replica("t", 0, prefer) if prefer
    directory.add_replica("t", 0, 2)
    FakeBroker.run(directory: directory, node_id: 1) do |one, task|
      two = FakeBroker.new(node_id: 2, directory: directory).start(task)
      consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options(**options))
      begin
        yield consumer, one, two, directory
      ensure
        consumer.close
        two.stop
      end
    end
  end

  def rack_ids(broker) = broker.fetch_calls.map {|call| call.request.message.rack_id}.uniq

  it "sends client_rack as the Fetch rack_id and reads from the replica the leader names" do
    with_replica(client_rack: "r1") do |consumer, one, two, directory|
      directory.log("t", 0).append(%w[a b])
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
      expect(rack_ids(one)).to be == ["r1"]
      expect(ct_until {consumer.fetcher.positions[TP["t", 0]].preferred_replica == 2}).to be == true
      before = one.fetch_calls.size
      directory.log("t", 0).append(%w[c d])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[c d]
      expect(rack_ids(two)).to be == ["r1"]
      expect(two.fetch_calls.flat_map(&:partitions).map(&:offset)).to be(:include?, 2)
      expect(ct_until {consumer.fetcher.positions.led_by(2).map(&:tp) == [TP["t", 0]]}).to be == true
      expect(consumer.fetcher.positions.led_by(1)).to be == []
      expect(one.fetch_calls.size - before).to be <= 1 # at most the request that was already on the wire
    end
  end

  it "sends an empty rack_id and keeps fetching from the leader without client_rack" do
    with_replica do |consumer, one, two, directory|
      directory.log("t", 0).append(%w[a b])
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
      directory.log("t", 0).append(%w[c])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
      expect(rack_ids(one)).to be == [""]
      expect(two.fetch_calls).to be == []
      expect(consumer.fetcher.positions[TP["t", 0]].preferred_replica).to be == nil
    end
  end

  it "ignores a preferred replica that is not in the metadata" do
    with_replica(prefer: 9, client_rack: "r1") do |consumer, one, two, directory|
      directory.log("t", 0).append(%w[a])
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
      directory.log("t", 0).append(%w[b])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
      expect(consumer.fetcher.positions[TP["t", 0]].preferred_replica).to be == nil
      expect(two.fetch_calls).to be == []
    end
  end

  it "falls back to the leader when the replica answers NOT_LEADER_OR_FOLLOWER or REPLICA_NOT_AVAILABLE" do
    [6, 9].each do |code|
      with_replica(client_rack: "r1") do |consumer, one, two, directory|
        two.fetch_hook = ->(_call) {ff_fault(code)}
        directory.log("t", 0).append(%w[a b c])
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        directory.log("t", 0).append(%w[d])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[d]
        expect(two.fetch_calls).not.to be == [] # it was tried
      end
    end
  end

  it "falls back to the leader when the replica drops the connection" do
    with_replica(client_rack: "r1") do |consumer, one, two, directory|
      two.fetch_hook = ->(_call) {FakeBroker::Disconnect.new}
      directory.log("t", 0).append(%w[a b])
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
      directory.log("t", 0).append(%w[c])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
      expect(two.fetch_calls).not.to be == []
    end
  end

  it "does not reset the position when the replica says OFFSET_OUT_OF_RANGE: the leader is asked instead" do
    with_replica(client_rack: "r1", auto_offset_reset: :none) do |consumer, one, two, directory|
      two.fetch_hook = ->(_call) {ff_fault(1)}
      directory.log("t", 0).append(%w[a b c])
      consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 1})
      records = ct_collect(consumer, 2) # would raise OffsetOutOfRangeError from poll with :none if it was surfaced
      expect(ct_values(records)).to be == %w[b c]
      expect(records.map(&:offset)).to be == [1, 2]
      expect(ct_until {!two.fetch_calls.empty?}).to be == true # the replica was asked and sent the position back
    end
  end

  it "goes back to the leader after metadata_max_age" do
    with_replica(client_rack: "r1", metadata_max_age: 0.4) do |consumer, one, two, directory|
      directory.log("t", 0).append(%w[a])
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
      expect(ct_until {consumer.fetcher.positions[TP["t", 0]].preferred_replica == 2}).to be == true
      directory.prefer_replica("t", 0, nil) # the leader stops naming it
      expect(ct_until(3) {consumer.fetcher.positions[TP["t", 0]].preferred_replica.nil?}).to be == true
      directory.log("t", 0).append(%w[b])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
      expect(consumer.fetcher.positions.led_by(1).map(&:tp)).to be == [TP["t", 0]]
      expect(consumer.fetcher.positions.led_by(2)).to be == []
    end
  end

  it "forgets the replica when the leader changes" do
    positions = CK::Consumer::Positions.new(fetch_size: 1000, default_reset: :earliest)
    positions.assign([TP["t", 0]])
    state = positions[TP["t", 0]]
    state.leader = 1
    state.prefer_replica(2, 100)
    expect(state.fetch_node).to be == 2
    expect(positions.led_by(2)).to be == [state]
    expect(positions.led_by(1)).to be == []
    state.leader = 3
    expect(state.preferred_replica).to be == nil
    expect(state.fetch_node).to be == 3
    expect(positions.led_by(2)).to be == []
    state.prefer_replica(3, 100) # naming the leader itself is no replica
    expect(state.preferred_replica).to be == nil
    state.prefer_replica(2, 100)
    state.clear_preferred_replica
    expect(positions.leader_nodes).to be == [3]
  end

  describe "client_rack" do
    it "must be a non-empty String" do
      ["", :r1, 7].each do |bad|
        error = Sync {ct_outcome {CK::Consumer.new(bootstrap_servers: "127.0.0.1:1", client_rack: bad)}}
        expect(error).to be_a(CK::ConfigError)
      end
    end

    it "travels as rack_id in the group subscription (version 3), and is absent without it" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        [["r1", "r1"], [nil, nil]].each do |rack, expected|
          consumer = gt_consumer(broker, "c-#{rack || "none"}", **(rack ? {client_rack: rack} : {}))
          begin
            gt_subscribe(consumer, "c", events)
            expect(gt_stable(consumer)).to be == true
          ensure
            consumer.close
          end
          join = broker.requests_for(11).find {|r| r.message.member_id.to_s.start_with?("c-#{rack || "none"}")} ||
            broker.requests_for(11).last
          blob = join.message.protocols.first.metadata
          expect(CK::Protocol::ConsumerProtocol.decode_subscription(blob).rack_id).to be == expected
          expect(blob.unpack1("s>")).to be == (rack ? 3 : 0)
        end
      end
    end
  end
end
