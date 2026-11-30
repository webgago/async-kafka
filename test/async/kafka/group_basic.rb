# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer groups: membership" do
  def settle(consumers, seconds: 5)
    ct_until(seconds) do
      consumers.each {|c| c.poll(timeout: 0.01)}
      consumers.all? {|c| c.group_state == :stable} && consumers.map(&:generation).uniq.size == 1 &&
        consumers.sum {|c| c.assignment.size} == 6
    end
  end

  it "joins alone, gets every partition, consumes and auto-commits" do
    gt_run do |broker, coordinator, events|
      6.times {|p| gt_append(broker, "t", p, ["v#{p}a", "v#{p}b"])}
      consumer = gt_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      records = ct_collect(consumer, 12)
      expect(records.size).to be == 12
      expect(consumer.assignment.sort).to be == (0..5).map {|p| TP["t", p]}
      expect(consumer.generation).to be == 1
      expect(consumer.group_state).to be == :stable
      expect(consumer.member_id).to be(:start_with?, "c1-")
      expect(consumer.group_leader?).to be == true
      expect(events.count {|e| e[0] == :assigned}).to be == 1
      expect(ct_until {coordinator.group("g").offsets.size == 6}).to be == true
      expect(coordinator.group("g").offsets.values.uniq).to be == [2]
      consumer.close
    end
  end

  it "speaks JoinGroup v7 with the MEMBER_ID_REQUIRED round trip, SyncGroup v5, Heartbeat v4, OffsetFetch v9, OffsetCommit v9" do
    gt_run do |broker, _coordinator, events|
      consumer = gt_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events)
      gt_append(broker, "t", 0, ["x"])
      expect(gt_stable(consumer)).to be == true
      # wait for the requests asserted on below (a fixed sleep was too short on a loaded CI runner: no OffsetFetch yet)
      expect(ct_until(5) {[9, 10, 11, 12, 14].all? {|api_key| broker.requests_for(api_key).any?}}).to be == true
      joins = broker.requests_for(11)
      expect(joins.map(&:version).uniq).to be == [7]
      expect(joins.first.message.member_id).to be == ""
      expect(joins.last.message.member_id).to be(:start_with?, "c1-")
      expect(joins.last.message.protocol_type).to be == "consumer"
      expect(joins.last.message.protocols.map(&:name)).to be == %w[range roundrobin]
      expect(broker.requests_for(14).first.version).to be == 5
      expect(broker.requests_for(12).first.version).to be == 4
      expect(broker.requests_for(10).first.version).to be == 4
      expect(broker.requests_for(9).first.version).to be == 9
      consumer.poll(timeout: 0.5)
      consumer.commit({TP["t", 0] => 1})
      expect(broker.requests_for(8).first.version).to be == 9
      consumer.close
    end
  end

  it "gives three members (a leader and two followers) disjoint, complete assignments" do
    gt_run do |broker, coordinator, events|
      consumers = %w[c1 c2 c3].map {|n| gt_consumer(broker, n).tap {|c| gt_subscribe(c, n, events)}}
      expect(settle(consumers)).to be == true
      all = consumers.flat_map(&:assignment)
      expect(all.sort).to be == (0..5).map {|p| TP["t", p]}
      expect(consumers.map {|c| c.assignment.size}).to be == [2, 2, 2]
      expect(consumers.count(&:group_leader?)).to be == 1
      stored = coordinator.assignments("g").values.flatten(1)
      expect(stored.sort).to be == all.map(&:to_ary).sort
      consumers.each(&:close)
    end
  end

  it "supports the roundrobin assignor and custom assignor objects" do
    gt_run(topics: {"t" => 4}) do |broker, coordinator, events|
      reverse = Class.new do
        def name = "reverse"

        def assign(members, partitions)
          tps = partitions.flat_map {|topic, n| (0...n).map {|p| [topic, p]}}.reverse
          ids = members.map(&:member_id).sort
          ids.to_h {|id| [id, []]}.tap {|r| tps.each_with_index {|tp, i| r[ids[i % ids.size]] << tp}}
        end
      end.new
      a = gt_consumer(broker, "a", partition_assignors: [reverse])
      b = gt_consumer(broker, "b", partition_assignors: [reverse])
      [a, b].each_with_index {|c, i| gt_subscribe(c, %w[a b][i], events)}
      ok = ct_until(5) do
        [a, b].each {|c| c.poll(timeout: 0.01)}
        [a, b].all? {|c| c.group_state == :stable} && [a, b].sum {|c| c.assignment.size} == 4 && a.generation == b.generation
      end
      expect(ok).to be == true
      expect(coordinator.group("g").protocol).to be == "reverse"
      expect((a.assignment + b.assignment).sort).to be == (0..3).map {|p| TP["t", p]}
      expect(a.assignment.size).to be == 2
      [a, b].each(&:close)
    end

    gt_run(topics: {"t" => 4}) do |broker, coordinator, events|
      a = gt_consumer(broker, "a", partition_assignors: [:roundrobin])
      b = gt_consumer(broker, "b", partition_assignors: [:roundrobin])
      [a, b].each_with_index {|c, i| gt_subscribe(c, %w[a b][i], events)}
      ok = ct_until(5) do
        [a, b].each {|c| c.poll(timeout: 0.01)}
        [a, b].all? {|c| c.group_state == :stable} && [a, b].sum {|c| c.assignment.size} == 4 && a.generation == b.generation
      end
      expect(ok).to be == true
      expect(coordinator.group("g").protocol).to be == "roundrobin"
      [a, b].each(&:close)
    end
  end

  it "sends its owned partitions and generation under the sticky assignor and keeps them when a member joins" do
    gt_run(topics: {"t" => 4}) do |broker, coordinator, events|
      a = gt_consumer(broker, "a", partition_assignors: [:sticky])
      gt_subscribe(a, "a", events)
      expect(ct_until(5) {a.poll(timeout: 0.01); a.group_state == :stable && a.assignment.size == 4}).to be == true
      before = a.assignment.sort
      b = gt_consumer(broker, "b", partition_assignors: [:sticky])
      gt_subscribe(b, "b", events)
      ok = ct_until(5) do
        [a, b].each {|c| c.poll(timeout: 0.01)}
        [a, b].all? {|c| c.group_state == :stable && c.assignment.size == 2} && a.generation == b.generation
      end
      expect(ok).to be == true
      expect(coordinator.group("g").protocol).to be == "sticky"
      expect((a.assignment - before)).to be == []
      sub = broker.requests_for(11).select {|r| r.message.member_id.start_with?("a-")}.last
      meta = Async::Kafka::Protocol::ConsumerProtocol.decode_subscription(sub.message.protocols.first.metadata)
      expect(meta.owned_partitions.sort).to be == before.map(&:to_ary)
      expect(meta.generation_id).to be >= 1
      [a, b].each(&:close)
    end
  end

  it "rebalances when a member joins: revoke, then commit, then JoinGroup" do
    gt_run do |broker, _coordinator, events|
      6.times {|p| gt_append(broker, "t", p, %w[a b c])}
      c1 = gt_consumer(broker, "c1", auto_commit_interval: 60)
      gt_subscribe(c1, "c1", events)
      expect(ct_collect(c1, 18).size).to be == 18
      expect(gt_stable(c1, count: 6)).to be == true
      events.clear
      c2 = gt_consumer(broker, "c2", auto_commit_interval: 60)
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      mine = events.select {|e| e[1] == "c1"}.map(&:first)
      revoked = mine.index(:revoked)
      commit = mine.index(:commit)
      rejoin = mine.index(:join)
      expect(revoked).not.to be_nil
      expect(revoked).to be < commit
      expect(commit).to be < rejoin
      expect(mine.count(:commit)).to be == 1
      expect(events.find {|e| e[0] == :commit && e[1] == "c1"}[2].size).to be == 6
      expect(c1.assignment.size).to be == 3
      expect(c2.assignment.size).to be == 3
      expect([c1, c2].map(&:generation).uniq).to be == [2]
      [c1, c2].each(&:close)
    end
  end

  it "skips the commit on revoke when nothing was delivered, or when auto-commit is off" do
    gt_run do |broker, _coordinator, events|
      c1 = gt_consumer(broker, "c1", auto_commit_interval: 60)
      gt_subscribe(c1, "c1", events)
      expect(gt_stable(c1, count: 6)).to be == true
      c2 = gt_consumer(broker, "c2")
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      expect(events.count {|e| e[0] == :commit}).to be == 0
      [c1, c2].each(&:close)
    end

    gt_run do |broker, _coordinator, events|
      6.times {|p| gt_append(broker, "t", p, %w[a])}
      c1 = gt_consumer(broker, "c1", enable_auto_commit: false)
      gt_subscribe(c1, "c1", events)
      expect(ct_collect(c1, 6).size).to be == 6
      c2 = gt_consumer(broker, "c2", enable_auto_commit: false)
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      expect(events.count {|e| e[0] == :commit}).to be == 0
      [c1, c2].each(&:close)
    end
  end

  it "rebalances when a member leaves and gives its partitions to the others" do
    gt_run do |broker, _coordinator, events|
      c1 = gt_consumer(broker, "c1")
      c2 = gt_consumer(broker, "c2")
      gt_subscribe(c1, "c1", events)
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      before = c1.generation
      c2.close
      ok = ct_until(5) do
        c1.poll(timeout: 0.01)
        c1.group_state == :stable && c1.assignment.size == 6
      end
      expect(ok).to be == true
      expect(c1.generation).to be == before + 1
      c1.close
    end
  end

  it "starts from the committed offsets and from auto_offset_reset where there are none" do
    gt_run do |broker, coordinator, events|
      6.times {|p| gt_append(broker, "t", p, %w[a b c d])}
      coordinator.group("g").offsets[["t", 0]] = 3
      coordinator.group("g").offsets[["t", 1]] = 1
      consumer = gt_consumer(broker, "c1", auto_offset_reset: :earliest)
      gt_subscribe(consumer, "c1", events)
      records = ct_collect(consumer, 1 + 3 + 4 * 4)
      firsts = records.group_by(&:partition).transform_values {|rs| rs.first.offset}
      expect(firsts).to be == {0 => 3, 1 => 1, 2 => 0, 3 => 0, 4 => 0, 5 => 0}
      expect(consumer.positions[TP["t", 0]]).to be == 4
      consumer.close
    end

    gt_run do |broker, coordinator, events|
      6.times {|p| gt_append(broker, "t", p, %w[a b c d])}
      coordinator.group("g").offsets[["t", 2]] = 2
      consumer = gt_consumer(broker, "c1", auto_offset_reset: :latest)
      gt_subscribe(consumer, "c1", events)
      records = ct_collect(consumer, 2, seconds: 1)
      expect(records.map {|r| [r.partition, r.offset]}).to be == [[2, 2], [2, 3]]
      expect(consumer.position(TP["t", 0])).to be == 4
      consumer.close
    end
  end

  it "applies auto_offset_reset :none as an error for partitions without a committed offset" do
    gt_run do |broker, _coordinator, events|
      consumer = gt_consumer(broker, "c1", auto_offset_reset: :none)
      gt_subscribe(consumer, "c1", events)
      expect(ct_until {consumer.group_state == :stable && !consumer.assignment.empty?}).to be == true
      error = ct_outcome {5.times {consumer.poll(timeout: 0.1)}}
      expect(error).to be_a(CK::NoOffsetError)
      consumer.close
    end
  end

  it "rejoins when a subscribed topic gains partitions" do
    gt_run(topics: {"t" => 2}) do |broker, coordinator, events|
      consumer = gt_consumer(broker, "c1", metadata_max_age: 0.1)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 2)).to be == true
      expect(consumer.generation).to be == 1
      broker.directory.topics["t"] << broker.node_id << broker.node_id
      ok = ct_until(5) do
        consumer.poll(timeout: 0.01)
        consumer.group_state == :stable && consumer.assignment.size == 4
      end
      expect(ok).to be == true
      expect(consumer.generation).to be == 2
      expect(coordinator.group("g").generation).to be == 2
      consumer.close
    end
  end

  it "assigns a topic that did not exist at join time once it appears" do
    gt_run(topics: {"t" => 2}) do |broker, _coordinator, events|
      consumer = gt_consumer(broker, "c1", metadata_max_age: 0.1)
      gt_subscribe(consumer, "c1", events, %w[t later])
      expect(gt_stable(consumer, count: 2)).to be == true
      broker.directory.topics["later"] = [broker.node_id]
      ok = ct_until(5) do
        consumer.poll(timeout: 0.01)
        consumer.assignment.size == 3 && consumer.group_state == :stable
      end
      expect(ok).to be == true
      expect(consumer.assignment).to be(:include?, TP["later", 0])
      consumer.close
    end
  end

  it "rebalances when the subscription changes" do
    gt_run(topics: {"t" => 2, "u" => 3}) do |broker, _coordinator, events|
      consumer = gt_consumer(broker, "c1")
      gt_subscribe(consumer, "c1", events, %w[t])
      expect(gt_stable(consumer, count: 2)).to be == true
      gt_subscribe(consumer, "c1", events, %w[t u])
      ok = ct_until(5) do
        consumer.poll(timeout: 0.01)
        consumer.assignment.size == 5 && consumer.group_state == :stable
      end
      expect(ok).to be == true
      consumer.close
    end
  end

  it "keeps assign and subscribe apart" do
    gt_run do |broker, _coordinator, events|
      manual = gt_consumer(broker, "m")
      manual.assign([TP["t", 0]])
      error = ct_outcome {manual.subscribe(["t"])}
      expect(error).to be_a(CK::StateError)
      expect(error.message).to be(:include?, "assign")
      manual.close

      subscribed = gt_consumer(broker, "s")
      gt_subscribe(subscribed, "s", events)
      error = ct_outcome {subscribed.assign([TP["t", 0]])}
      expect(error).to be_a(CK::StateError)
      expect(error.message).to be(:include?, "subscribed")
      subscribed.close

      plain = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
      expect(ct_outcome {plain.subscribe(["t"])}).to be_a(CK::ConfigError)
      plain.assign([TP["t", 0]])
      plain.close
    end
  end

  it "validates the group options" do
    Sync do
      bad = [{group_id: ""}, {group_id: 1}, {group_instance_id: "i"}, {group_id: "g", group_instance_id: ""},
             {group_id: "g", session_timeout: 0}, {group_id: "g", heartbeat_interval: 50, session_timeout: 45},
             {group_id: "g", rebalance_timeout: -1}, {group_id: "g", partition_assignors: []},
             {group_id: "g", partition_assignors: [:"cooperative-sticky"]}, {group_id: "g", partition_assignors: %i[range range]},
             {group_id: "g", enable_auto_commit: "yes"}, {group_id: "g", auto_commit_interval: 0},
             {group_id: "g", max_poll_interval: 0}]
      bad.each do |options|
        error = ct_outcome {CK::Consumer.new(bootstrap_servers: "127.0.0.1:1", **options)}
        expect(error).to be_a(CK::ConfigError)
      end
      consumer = CK::Consumer.new(bootstrap_servers: "127.0.0.1:1", group_id: "g", max_poll_interval: nil)
      expect(consumer.group_state).to be == :unjoined
      consumer.close
      expect(CK::Consumer.new(bootstrap_servers: "127.0.0.1:1").tap(&:close).group_state).to be_nil
    end
  end
end
