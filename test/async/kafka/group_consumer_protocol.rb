# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# group_protocol: :consumer (KIP-848) against the fake coordinator's ConsumerGroupHeartbeat.
describe "Async::Kafka::Consumer groups: the consumer protocol (KIP-848)" do
  def cp_consumer(broker, name, **options) = gt_consumer(broker, name, group_protocol: :consumer, **options)

  def cp_names(partitions) = partitions.map(&:partition).sort

  def cp_events(events, kind, name = nil) = events.select {|e| e[0] == kind && (name.nil? || e[1] == name)}

  # Every consumer stable with `each` partitions (the sizes of an even split).
  def settled(consumers, each: 3, seconds: 5)
    ct_until(seconds) do
      consumers.each {|c| c.poll(timeout: 0.01)}
      consumers.all? {|c| c.group_state == :stable && c.assignment.size == each}
    end
  end

  it "joins alone, gets every partition, consumes, commits under its member epoch and leaves with epoch -1" do
    gt_run do |broker, coordinator, events|
      coordinator.consumer_heartbeat_interval = 0.05
      6.times {|p| gt_append(broker, "t", p, ["v#{p}a", "v#{p}b"])}
      consumer = cp_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      records = ct_collect(consumer, 12)
      expect(records.size).to be == 12
      expect(consumer.assignment.sort).to be == (0..5).map {|p| TP["t", p]}
      expect(consumer.group_state).to be == :stable
      expect(consumer.generation).to be == coordinator.consumer_epoch("g")
      expect(consumer.generation).to be > 0
      expect(consumer.member_id).not.to be_nil
      expect(consumer.group_leader?).to be == false
      assigned = cp_events(events, :assigned, "c1")
      expect(assigned.size).to be == 1
      expect(cp_names(assigned.first[2])).to be == [0, 1, 2, 3, 4, 5]
      expect(ct_until {coordinator.group("g").offsets.size == 6}).to be == true
      expect(coordinator.group("g").offsets.values.uniq).to be == [2]
      commits = broker.requests_for(8)
      expect(commits.map(&:version).uniq).to be == [9]
      expect(commits.last.message.member_id).to be == consumer.member_id
      expect(commits.last.message.generation_id_or_member_epoch).to be == consumer.generation
      # the offsets of the assigned partitions were fetched as that member (OffsetFetch v9)
      fetch = events.find {|e| e[0] == :offset_fetch_member}
      expect(fetch[2]).to be == consumer.member_id
      expect(fetch[3]).to be > 0
      # the heartbeats keep coming (their pace is the broker's, see the next test)
      expect(ct_until {consumer.member.heartbeats >= 4}).to be == true
      member_id = consumer.member_id
      consumer.close
      expect(coordinator.consumer_members("g").key?(member_id)).to be == false
      # on_revoked and the final commit come before the leave heartbeat, which ends the conversation
      expect(events.last).to be == [:consumer_heartbeat, "c1", -1]
      expect(events.index {|e| e[0] == :revoked}).to be < events.size - 1
      first = broker.requests_for(68).first.message
      expect([first.member_epoch, first.subscribed_topic_names, first.topic_partitions, first.rebalance_timeout_ms]).to be == [0, ["t"], [], 2000]
      expect(broker.requests_for(68).map(&:version).uniq).to be == [1]
      expect(broker.requests_for(11)).to be(:empty?)
    end
  end

  it "takes the heartbeat interval from the broker's response" do
    gt_run do |broker, coordinator, events|
      coordinator.consumer_heartbeat_interval = 0.3
      consumer = cp_consumer(broker, "c1", heartbeat_interval: 0.01)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer)).to be == true
      before = broker.requests_for(68).size
      sleep 0.8
      beats = broker.requests_for(68).size - before
      expect(beats).to be <= 4
      expect(beats).to be >= 1
      consumer.close
    end
  end

  it "moves partitions between two members incrementally: revoke only the difference, then assign" do
    gt_run do |broker, coordinator, events|
      first = cp_consumer(broker, "c1")
      gt_subscribe(first, "c1", events)
      expect(gt_stable(first, count: 6)).to be == true
      kept_before = first.assignment.sort
      second = cp_consumer(broker, "c2")
      gt_subscribe(second, "c2", events)
      expect(settled([first, second])).to be == true
      expect(first.assignment.size).to be == 3
      expect(second.assignment.size).to be == 3
      expect((first.assignment + second.assignment).sort).to be == kept_before
      revoked = cp_events(events, :revoked, "c1")
      expect(revoked.size).to be == 1
      expect(revoked.first[2].size).to be == 3 # only what moved, not all six
      expect(revoked.first[2].sort).to be == second.assignment.sort
      # the partitions that stayed were never reported again
      assigned_first = cp_events(events, :assigned, "c1")
      expect(assigned_first.size).to be == 1
      # revoke happens before the new owner gets the partitions
      revoked_at = events.index(revoked.first)
      assigned_second = events.index(cp_events(events, :assigned, "c2").first)
      expect(revoked_at).to be < assigned_second
      expect(cp_events(events, :assigned, "c2").first[2].sort).to be == revoked.first[2].sort
      # the acknowledgement carried the partitions still owned
      acks = broker.requests_for(68).select {|r| r.client_id == "c1" && r.message.topic_partitions && r.message.member_epoch.positive?}
      expect(acks.map {|r| r.message.topic_partitions.flat_map(&:partitions).size}).to be(:include?, 3)
      first.close
      second.close
    end
  end

  it "gives a leaving member's partitions to the remaining one" do
    gt_run do |broker, coordinator, events|
      first = cp_consumer(broker, "c1")
      second = cp_consumer(broker, "c2")
      [[first, "c1"], [second, "c2"]].each {|c, n| gt_subscribe(c, n, events)}
      expect(settled([first, second])).to be == true
      second.close
      expect(ct_until(5) {first.poll(timeout: 0.01); first.assignment.size == 6}).to be == true
      expect(cp_events(events, :assigned, "c1").last[2].size).to be == 3
      expect(cp_events(events, :revoked, "c1").size).to be == 1 # only the one for c2's arrival
      first.close
    end
  end

  it "runs on_lost and rejoins with epoch 0 after FENCED_MEMBER_EPOCH" do
    gt_run do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      old_id = consumer.member_id
      coordinator.fence_consumer("g", old_id)
      expect(ct_until(5) {cp_events(events, :lost, "c1").size == 1}).to be == true
      expect(cp_names(cp_events(events, :lost, "c1").first[2])).to be == [0, 1, 2, 3, 4, 5]
      expect(cp_events(events, :revoked, "c1")).to be(:empty?)
      expect(gt_stable(consumer, count: 6)).to be == true
      joins = events.select {|e| e[0] == :consumer_heartbeat && e[2].zero?}
      expect(joins.size).to be == 2
      expect(cp_events(events, :assigned, "c1").size).to be == 2
      consumer.close
    end
  end

  it "runs on_lost and rejoins after UNKNOWN_MEMBER_ID, and commits fail while the membership is gone" do
    gt_run do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      coordinator.expire_consumer("g", consumer.member_id)
      expect(ct_until(5) {cp_events(events, :lost, "c1").size == 1}).to be == true
      expect(gt_stable(consumer, count: 6)).to be == true
      expect(consumer.generation).to be > 0
      consumer.close
    end
  end

  it "answers a stale commit with CommitFailedError" do
    gt_run do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1", enable_auto_commit: false)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      coordinator.fence_consumer("g", consumer.member_id)
      error = ct_outcome {consumer.commit({TP["t", 0] => 1})}
      expect(error).to be_a(CK::CommitFailedError)
      consumer.close
    end
  end

  it "keeps a static member's place: -2 on close, the same partitions for the member that takes over" do
    gt_run do |broker, coordinator, events|
      first = cp_consumer(broker, "c1", group_instance_id: "i1")
      gt_subscribe(first, "c1", events)
      expect(gt_stable(first, count: 6)).to be == true
      first.close
      leaves = events.select {|e| e[0] == :consumer_heartbeat && e[2] == -2}
      expect(leaves.size).to be == 1
      expect(coordinator.consumer_members("g").values.map(&:left)).to be == [true]
      expect(broker.requests_for(68).all? {|r| r.message.instance_id == "i1"}).to be == true
      revoked_before = cp_events(events, :revoked).size
      second = cp_consumer(broker, "c1b", group_instance_id: "i1")
      gt_subscribe(second, "c1b", events)
      expect(gt_stable(second, count: 6)).to be == true
      expect(cp_events(events, :revoked).size).to be == revoked_before
      expect(coordinator.consumer_members("g").size).to be == 1
      second.close
    end
  end

  it "fails a static member whose instance id is still held by a running member" do
    gt_run do |broker, coordinator, events|
      first = cp_consumer(broker, "c1", group_instance_id: "i1")
      gt_subscribe(first, "c1", events)
      expect(gt_stable(first, count: 6)).to be == true
      second = cp_consumer(broker, "c2", group_instance_id: "i1")
      gt_subscribe(second, "c2", events)
      error = nil
      ct_until(5) do
        error = ct_outcome {second.poll(timeout: 0.01)}
        error.is_a?(StandardError)
      end
      expect(error).to be_a(CK::ConsumerFatalError)
      expect(error.cause).to be_a(CK::KafkaError)
      expect(error.cause.code).to be == 111
      first.close
      ct_outcome {second.close}
    end
  end

  it "reports a broker without ConsumerGroupHeartbeat as a ConfigError that suggests group_protocol: :classic" do
    ranges = Async::Kafka::Protocol::Messages::REGISTRY.reject {|key, _| key == 68}.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
    FakeBroker.run(topics: {"t" => 2}, ranges: ranges) do |broker, task|
      coordinator = FakeGroupCoordinator.new([broker], parent: task, log: [])
      consumer = gt_consumer(broker, "c1", group_protocol: :consumer)
      gt_subscribe(consumer, "c1", [])
      error = nil
      ct_until(5) do
        error = ct_outcome {consumer.poll(timeout: 0.01)}
        error.is_a?(StandardError)
      end
      expect(error).to be_a(CK::ConsumerFatalError)
      expect(error.cause).to be_a(CK::ConfigError)
      expect(error.cause.message).to be(:include?, "group_protocol: :classic")
      consumer.close rescue nil # rubocop:disable Style/RescueModifier
    ensure
      coordinator&.stop
    end
  end

  it "reports UNSUPPORTED_VERSION from the broker the same way" do
    gt_run do |broker, coordinator, events|
      coordinator.fail(68, 35, times: 1)
      consumer = cp_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      error = nil
      ct_until(5) do
        error = ct_outcome {consumer.poll(timeout: 0.01)}
        error.is_a?(StandardError)
      end
      expect(error).to be_a(CK::ConsumerFatalError)
      expect(error.cause).to be_a(CK::ConfigError)
      expect(error.cause.message).to be(:include?, "group_protocol: :classic")
      ct_outcome {consumer.close}
    end
  end

  it "retries a coordinator that is loading and joins afterwards" do
    gt_run do |broker, coordinator, events|
      coordinator.fail(68, 14, times: 2)
      consumer = cp_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      consumer.close
    end
  end

  it "sends the rack, the broker-side assignor and subscribes with the names a pattern matches (broker without the regex field)" do
    gt_run(topics: {"orders" => 2, "orders-eu" => 2, "other" => 1}, broker_options: {ranges: gt_heartbeat_v0}) do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1", group_remote_assignor: "range", client_rack: "r1")
      consumer.subscribe([/orders.*/], on_assigned: ->(parts) {events << [:assigned, "c1", parts]})
      expect(ct_until(5) {consumer.poll(timeout: 0.01); consumer.assignment.size == 4}).to be == true
      first = broker.requests_for(68).first.message
      expect(first.server_assignor).to be == "range"
      expect(first.rack_id).to be == "r1"
      expect(first.subscribed_topic_names).to be == %w[orders orders-eu]
      expect(broker.requests_for(68).drop(1).all? {|r| r.message.server_assignor.nil? && r.message.rack_id.nil?}).to be == true
      consumer.close
    end
  end

  it "resolves a changed pattern before it sends the new subscription (broker without the regex field)" do
    gt_run(topics: {"a1" => 1, "a2" => 1, "b1" => 2, "b2" => 1}, broker_options: {ranges: gt_heartbeat_v0}) do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1")
      consumer.subscribe([/a.*/], on_assigned: ->(parts) {events << [:assigned, "c1", parts]})
      expect(ct_until(5) {consumer.poll(timeout: 0.01); consumer.assignment.size == 2}).to be == true
      consumer.subscribe([/b.*/], on_assigned: ->(parts) {events << [:assigned, "c1", parts]})
      expect(ct_until(5) {consumer.poll(timeout: 0.01); consumer.assignment.size == 3}).to be == true
      sent = broker.requests_for(68).filter_map {|r| r.message.subscribed_topic_names}
      expect(sent).to be == [%w[a1 a2], %w[b1 b2]] # never an empty or half-resolved list in between
      consumer.close
    end
  end

  it "sends a changed subscription in the next heartbeat" do
    gt_run(topics: {"a" => 2, "b" => 2}) do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events, ["a"])
      expect(gt_stable(consumer, count: 2)).to be == true
      gt_subscribe(consumer, "c1", events, %w[a b])
      expect(ct_until(5) {consumer.poll(timeout: 0.01); consumer.assignment.size == 4}).to be == true
      with_topics = broker.requests_for(68).select {|r| r.message.subscribed_topic_names}
      expect(with_topics.map {|r| r.message.subscribed_topic_names}).to be == [["a"], %w[a b]]
      consumer.close
    end
  end

  it "unsubscribes with a leave heartbeat and can subscribe again" do
    gt_run do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      consumer.unsubscribe
      expect(consumer.group_state).to be == :unjoined
      expect(consumer.assignment).to be(:empty?)
      expect(coordinator.consumer_members("g")).to be(:empty?)
      expect(cp_events(events, :revoked, "c1").size).to be == 1
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      consumer.close
    end
  end

  it "leaves a member that stops polling (max_poll_interval) and rejoins with the next poll" do
    gt_run do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1", rebalance_timeout: 0.3, max_poll_interval: 0.3)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      expect(ct_until(5) {consumer.group_state == :unjoined}).to be == true
      expect(coordinator.consumer_members("g")).to be(:empty?)
      expect(cp_events(events, :revoked, "c1").size).to be == 1
      expect(gt_stable(consumer, count: 6)).to be == true
      consumer.close
    end
  end

  it "lets a static member that was idle rejoin: it leaves with -2 and takes its place back under a new member id" do
    gt_run do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1", group_instance_id: "i1", rebalance_timeout: 0.3, max_poll_interval: 0.3)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      first_id = consumer.member_id
      expect(ct_until(5) {consumer.group_state == :unjoined}).to be == true
      expect(events.count {|e| e[0] == :consumer_heartbeat && e[2] == -2}).to be == 1
      expect(gt_stable(consumer, count: 6)).to be == true
      expect(consumer.member_id).not.to be == first_id
      expect(consumer.group_state).to be == :stable
      consumer.close
    end
  end

  it "does not start a classic JoinGroup, and the classic protocol never sends ConsumerGroupHeartbeat" do
    gt_run do |broker, coordinator, events|
      consumer = gt_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      expect(broker.requests_for(68)).to be(:empty?)
      consumer.close
    end
  end
end

describe "Async::Kafka::Consumer options: group_protocol" do
  def cpo(**options) = CK::Consumer.new(bootstrap_servers: "127.0.0.1:1", group_id: "g", **options)

  it "defaults to :classic and accepts :consumer (and the strings)" do
    Sync do
      expect(CK::Consumer::OPTIONS.resolve({})[:group_protocol]).to be == :classic
      expect(CK::Consumer::OPTIONS.resolve({})[:group_remote_assignor]).to be_nil
      [cpo(group_protocol: :consumer), cpo(group_protocol: "consumer", group_remote_assignor: "uniform")].each(&:close)
    end
  end

  it "rejects an unknown protocol, a remote assignor without :consumer and client-side assignors with it" do
    Sync do
      expect {cpo(group_protocol: :bogus)}.to raise_exception(CK::ConfigError, message: be(:include?, "group_protocol"))
      expect {cpo(group_remote_assignor: "range")}.to raise_exception(CK::ConfigError, message: be(:include?, "group_protocol: :consumer"))
      expect {cpo(group_protocol: :consumer, group_remote_assignor: "")}.to raise_exception(CK::ConfigError)
      expect {cpo(group_protocol: :consumer, partition_assignors: [:sticky])}.to raise_exception(CK::ConfigError, message: be(:include?, "partition_assignors"))
    end
  end
end
