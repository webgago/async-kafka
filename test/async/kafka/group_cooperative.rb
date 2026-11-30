# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer::Assignors::CooperativeSticky" do
  CA = Async::Kafka::Consumer::Assignors unless defined?(CA)

  let(:assignor) {CA::CooperativeSticky.new}

  def member(id, topics, owned: [], generation: -1)
    CA::Member.new(member_id: id, topics: topics, owned_partitions: owned.map {|t, p| TP[t, p]}, generation_id: generation)
  end

  def tps(topic, *parts) = parts.map {|p| TP[topic, p]}

  it "is cooperative, named cooperative-sticky and built in under both spellings" do
    expect(assignor.name).to be == "cooperative-sticky"
    expect(CA.cooperative?(assignor)).to be == true
    expect(CA.cooperative?(CA::Sticky.new)).to be == false
    expect(CA.cooperative?(CA::Range.new)).to be == false
    expect(CA.resolve("cooperative-sticky")).to be_a(CA::CooperativeSticky)
    expect(CA.resolve(:cooperative_sticky)).to be_a(CA::CooperativeSticky)
  end

  it "assigns a fresh group like Sticky" do
    members = %w[c1 c2 c3].map {|id| member(id, ["t"])}
    expect(assignor.assign(members, {"t" => 7})).to be == CA::Sticky.new.assign(members, {"t" => 7})
  end

  it "does not hand a partition to a new owner in the rebalance that takes it from the old one" do
    members = [
      member("c1", ["t"], owned: [["t", 0], ["t", 1], ["t", 2]], generation: 3),
      member("c2", ["t"], owned: [["t", 3], ["t", 4], ["t", 5]], generation: 3),
      member("c3", ["t"])
    ]
    first = assignor.assign(members, {"t" => 6})
    # sticky would give c3 two partitions, one from each owner; here they are left out and the owners revoke them
    expect(first["c3"]).to be == []
    expect(first["c1"].size).to be == 2
    expect(first["c2"].size).to be == 2
    expect(first["c1"] - tps("t", 0, 1, 2)).to be == []
    expect(first["c2"] - tps("t", 3, 4, 5)).to be == []

    # the follow-up rebalance: the owners hold what they kept, the freed partitions are unowned
    members = [
      member("c1", ["t"], owned: first["c1"].map {|tp| [tp.topic, tp.partition]}, generation: 4),
      member("c2", ["t"], owned: first["c2"].map {|tp| [tp.topic, tp.partition]}, generation: 4),
      member("c3", ["t"], generation: 4)
    ]
    second = assignor.assign(members, {"t" => 6})
    expect(second["c1"]).to be == first["c1"]
    expect(second["c2"]).to be == first["c2"]
    expect(second["c3"].size).to be == 2
    expect(second.values.sum([]).sort_by(&:partition)).to be == tps("t", *0..5)
  end

  it "assigns the partitions of a member that left directly, nothing is revoked from anybody" do
    members = [
      member("c1", ["t"], owned: [["t", 0], ["t", 1]], generation: 4),
      member("c2", ["t"], owned: [["t", 2], ["t", 3]], generation: 4)
    ]
    result = assignor.assign(members, {"t" => 6})
    expect(result["c1"].size).to be == 3
    expect(result["c2"].size).to be == 3
    expect(result["c1"] & tps("t", 0, 1)).to be == tps("t", 0, 1)
    expect(result["c2"] & tps("t", 2, 3)).to be == tps("t", 2, 3)
  end

  it "assigns directly to a member that owned nothing when nobody else claims the partition (an eager member)" do
    members = [member("c1", ["t"], owned: [["t", 0], ["t", 1], ["t", 2]], generation: 1), member("c2", ["t"])]
    first = assignor.assign(members, {"t" => 4})
    expect(first["c2"]).to be == tps("t", 3) # the unowned one goes at once, the others wait for c1 to revoke
    expect(first["c1"].size).to be == 2
  end

  it "keeps a balanced group as it is" do
    members = [member("c1", ["t"], owned: [["t", 0], ["t", 2]], generation: 1), member("c2", ["t"], owned: [["t", 1]], generation: 1)]
    expect(assignor.assign(members, {"t" => 3})).to be == {"c1" => tps("t", 0, 2), "c2" => tps("t", 1)}
  end

  it "withholds a partition that moves between topics' subscribers just the same" do
    members = [
      member("c1", %w[a b], owned: [["a", 0], ["b", 0]], generation: 1),
      member("c2", %w[a], generation: 1)
    ]
    result = assignor.assign(members, {"a" => 1, "b" => 1})
    expect(result["c2"]).to be == []
    expect(result["c1"]).to be == tps("b", 0)
  end

  it "sends the owned partitions in the subscription and only the generation as user data" do
    blob = assignor.subscription_metadata(%w[a b], owned: [TP["a", 0], TP["b", 1]], generation: 7)
    sub = Async::Kafka::Protocol::ConsumerProtocol.decode_subscription(blob)
    expect(sub.owned_partitions).to be == [["a", 0], ["b", 1]]
    expect(sub.generation_id).to be == 7
    expect(CA::Sticky.decode_user_data(sub.user_data)).to be == [[], 7]
  end
end

describe "Async::Kafka::Consumer groups: cooperative rebalancing (KIP-429)" do
  def settle(consumers, total: 6, seconds: 8)
    ct_until(seconds) do
      consumers.each {|c| c.poll(timeout: 0.01)}
      consumers.all? {|c| c.group_state == :stable} && consumers.map(&:generation).uniq.size == 1 &&
        consumers.sum {|c| c.assignment.size} == total
    end
  end

  def coop(broker, name, **options) = gt_consumer(broker, name, partition_assignors: %i[cooperative_sticky], **options)

  it "joins alone under cooperative-sticky and sends its owned partitions on the next join" do
    gt_run do |broker, coordinator, events|
      c1 = coop(broker, "c1")
      gt_subscribe(c1, "c1", events)
      expect(gt_stable(c1, count: 6)).to be == true
      expect(coordinator.group("g").protocol).to be == "cooperative-sticky"
      expect(events.select {|e| e[0] == :assigned}.map {|e| e[2].size}).to be == [6]
      c2 = coop(broker, "c2")
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      joins = broker.requests_for(11).select {|r| r.message.member_id.start_with?("c1-")}
      subs = joins.map {|j| Async::Kafka::Protocol::ConsumerProtocol.decode_subscription(j.message.protocols.first.metadata)}
      expect(joins.map {|j| j.message.protocols.map(&:name)}.uniq).to be == [["cooperative-sticky"]]
      rejoin = subs.find {|sub| sub.owned_partitions.size == 6}
      expect(rejoin).not.to be_nil
      expect(rejoin.generation_id).to be == 1
      [c1, c2].each(&:close)
    end
  end

  it "rebalances in two phases when a member joins: kept partitions are never revoked or interrupted" do
    gt_run do |broker, coordinator, events|
      6.times {|p| gt_append(broker, "t", p, %w[a b c])}
      held_during_revoke = nil
      c1 = coop(broker, "c1", auto_commit_interval: 60)
      gt_subscribe(c1, "c1", events, ["t"], on_revoked: lambda do |parts|
        held_during_revoke = (c1.assignment - parts).map {|tp| c1.fetcher.positions[tp].held} # what stays is not held
      end)
      expect(ct_collect(c1, 18).size).to be == 18
      expect(gt_stable(c1, count: 6)).to be == true
      states = c1.assignment.to_h {|tp| [tp, c1.fetcher.positions[tp]]}
      events.clear
      c2 = coop(broker, "c2")
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true

      c1_events = events.select {|e| e[1] == "c1" && %i[assigned revoked lost].include?(e[0])}
      revoked = c1_events.select {|e| e[0] == :revoked}
      expect(revoked.size).to be == 1
      expect(revoked[0][2].size).to be == 3 # only what moves to c2
      expect(events.count {|e| e[0] == :lost}).to be == 0
      # c1 was told about no added partitions (an empty assignment) and its kept partitions were not held
      expect(c1_events.select {|e| e[0] == :assigned}.map {|e| e[2]}).to be == [[], []]
      expect(held_during_revoke).to be == [false, false, false]
      kept = c1.assignment
      expect(kept.size).to be == 3
      expect(kept.all? {|tp| states[tp].equal?(c1.fetcher.positions[tp])}).to be == true # same state objects: nothing was dropped
      # c2 got nothing in the first rebalance and the freed partitions in the second
      expect(events.select {|e| e[1] == "c2" && e[0] == :assigned}.map {|e| e[2].size}).to be == [0, 3]
      expect(c2.assignment.sort & c1.assignment).to be == []
      expect(c1.assignment.size + c2.assignment.size).to be == 6
      expect(c1.generation).to be == 3
      expect(coordinator.group("g").protocol).to be == "cooperative-sticky"
      # the revoked partitions were committed before the second join, the kept ones were not
      commits = events.select {|e| e[0] == :commit && e[1] == "c1"}
      expect(commits.size).to be == 1
      expect(commits[0][2].map {|t, p, _| TP[t, p]}.sort).to be == revoked[0][2].sort
      [c1, c2].each(&:close)
    end
  end

  it "keeps delivering the kept partitions through the rebalance" do
    gt_run do |broker, _coordinator, events|
      6.times {|p| gt_append(broker, "t", p, ["x"])}
      c1 = coop(broker, "c1")
      gt_subscribe(c1, "c1", events)
      expect(ct_collect(c1, 6).size).to be == 6
      c2 = coop(broker, "c2")
      gt_subscribe(c2, "c2", events)
      seen = Hash.new(0)
      ok = ct_until(10) do
        # a steady stream into every partition while the group rebalances
        6.times {|p| gt_append(broker, "t", p, ["y"])} if seen.empty? || seen.values.min < 3
        c1.poll(timeout: 0.01).each {|r| seen[r.partition] += 1}
        c2.poll(timeout: 0.01)
        c1.group_state == :stable && c2.group_state == :stable && c1.generation == c2.generation && c1.assignment.size == 3 &&
          c2.assignment.size == 3
      end
      expect(ok).to be == true
      kept = c1.assignment.map(&:partition)
      expect(kept.all? {|p| seen[p].positive?}).to be == true
      [c1, c2].each(&:close)
    end
  end

  it "assigns what a leaving member held with one rebalance and no revocation" do
    gt_run do |broker, coordinator, events|
      c1 = coop(broker, "c1")
      c2 = coop(broker, "c2")
      gt_subscribe(c1, "c1", events)
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      kept = c1.assignment
      before = events.size
      generation = c1.generation
      c2.close
      expect(ct_until(8) {c1.poll(timeout: 0.01); c1.group_state == :stable && c1.assignment.size == 6}).to be == true
      after = events[before..]
      expect(after.select {|e| e[0] == :revoked && e[1] == "c1"}).to be == []
      added = after.find {|e| e[0] == :assigned && e[1] == "c1"}[2]
      expect(added.size).to be == 3 # on_assigned only for the new ones
      expect(added & kept).to be == []
      expect(c1.generation).to be == generation + 1
      expect(coordinator.group("g").generation).to be == generation + 1
      c1.close
    end
  end

  it "falls back to eager rebalancing while a member's list has an eager assignor, and goes cooperative when all agree" do
    gt_run do |broker, coordinator, events|
      both = %i[range cooperative_sticky]
      c1 = gt_consumer(broker, "c1", partition_assignors: both)
      c2 = gt_consumer(broker, "c2", partition_assignors: both)
      gt_subscribe(c1, "c1", events)
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      expect(coordinator.group("g").protocol).to be == "range" # everybody prefers range
      # an upgraded member (cooperative only) joins: the only protocol all support is the cooperative one
      events.clear
      c3 = coop(broker, "c3")
      gt_subscribe(c3, "c3", events)
      expect(settle([c1, c2, c3])).to be == true
      expect(coordinator.group("g").protocol).to be == "cooperative-sticky"
      # c1 and c2 still speak eager: they gave up everything before joining (their subscriptions owned nothing)
      expect(events.select {|e| e[0] == :revoked && e[1] == "c1"}.first[2].size).to be == 3
      expect(events.select {|e| e[0] == :revoked && e[1] == "c2"}.first[2].size).to be == 3
      expect([c1, c2, c3].map {|c| c.assignment.size}).to be == [2, 2, 2]
      # the cooperative member leaves: the eager protocol is chosen again, and still works
      c3.close
      expect(settle([c1, c2])).to be == true
      expect(coordinator.group("g").protocol).to be == "range"
      [c1, c2].each(&:close)
    end
  end

  it "mixes with a sticky-only member: the group stays on the eager protocols it shares" do
    gt_run do |broker, coordinator, events|
      c1 = gt_consumer(broker, "c1", partition_assignors: %i[sticky])
      c2 = gt_consumer(broker, "c2", partition_assignors: %i[cooperative_sticky sticky])
      gt_subscribe(c1, "c1", events)
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      expect(coordinator.group("g").protocol).to be == "sticky"
      expect(events.count {|e| e[0] == :lost}).to be == 0
      [c1, c2].each(&:close)
    end
  end

  it "reports the partitions of a cooperative member the broker forgot as lost, all of them" do
    gt_run do |broker, coordinator, events|
      c1 = coop(broker, "c1")
      gt_subscribe(c1, "c1", events)
      expect(gt_stable(c1, count: 6)).to be == true
      events.clear
      coordinator.fail(12, 25) # Heartbeat: UNKNOWN_MEMBER_ID
      expect(ct_until(8) {c1.poll(timeout: 0.01); events.any? {|e| e[0] == :lost}}).to be == true
      expect(events.find {|e| e[0] == :lost}[2].size).to be == 6
      expect(events.count {|e| e[0] == :revoked}).to be == 0
      expect(gt_stable(c1, count: 6)).to be == true
      c1.close
    end
  end

  it "reports everything as lost when the join says the member id is unknown, then joins as a new member" do
    gt_run do |broker, coordinator, events|
      c1 = coop(broker, "c1")
      c2 = coop(broker, "c2")
      gt_subscribe(c1, "c1", events)
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      events.clear
      old_id = c1.member_id
      c1_rejoin = ->(request) {request.client_id == "c1" && request.message.member_id == old_id}
      coordinator.fail(11, 25, only: c1_rejoin) # JoinGroup: UNKNOWN_MEMBER_ID
      c3 = coop(broker, "c3") # forces a rebalance, so c1 rejoins
      gt_subscribe(c3, "c3", events)
      expect(settle([c1, c2, c3])).to be == true
      lost = events.select {|e| e[0] == :lost && e[1] == "c1"}
      expect(lost.map {|e| e[2].size}).to be == [3]
      expect(c1.member_id).not.to be == old_id
      expect(events.count {|e| e[0] == :revoked && e[1] == "c1"}).to be == 0
      [c1, c2, c3].each(&:close)
    end
  end

  it "reports the kept partitions as lost when the coordinator is out of reach for a whole session while rejoining" do
    gt_run do |broker, coordinator, events|
      c1 = coop(broker, "c1", session_timeout: 0.6, heartbeat_interval: 0.05)
      c2 = coop(broker, "c2")
      gt_subscribe(c1, "c1", events)
      gt_subscribe(c2, "c2", events)
      expect(settle([c1, c2])).to be == true
      events.clear
      coordinator.disconnect(11, times: 1000, only: ->(request) {request.client_id == "c1"}) # c1 cannot join any more
      c3 = coop(broker, "c3")
      gt_subscribe(c3, "c3", events)
      expect(ct_until(8) {[c1, c2, c3].each {|c| c.poll(timeout: 0.01)}; events.any? {|e| e[0] == :lost && e[1] == "c1"}}).to be == true
      expect(events.find {|e| e[0] == :lost && e[1] == "c1"}[2].size).to be == 3
      expect(c1.assignment).to be == []
      coordinator.clear_faults
      expect(settle([c1, c2, c3])).to be == true
      [c1, c2, c3].each(&:close)
    end
  end

  it "gives up the partitions it kept, with callback and commit, when it is closed in the middle of a rejoin" do
    gt_run do |broker, coordinator, events|
      6.times {|p| gt_append(broker, "t", p, %w[a b])}
      c1 = coop(broker, "c1", auto_commit_interval: 60)
      gt_subscribe(c1, "c1", events)
      expect(ct_collect(c1, 12).size).to be == 12
      expect(gt_stable(c1, count: 6)).to be == true
      events.clear
      coordinator.delay(11, 5, times: 1, only: ->(request) {request.client_id == "c1" && !request.message.member_id.empty?})
      c2 = coop(broker, "c2")
      gt_subscribe(c2, "c2", events)
      expect(ct_until(8) {c2.poll(timeout: 0.01); c1.group_state == :joining}).to be == true
      expect(c1.assignment.size).to be == 6 # kept through the rejoin
      c1.close
      revoked = events.select {|e| e[0] == :revoked && e[1] == "c1"}
      expect(revoked.map {|e| e[2].size}).to be == [6]
      expect(coordinator.group("g").offsets.size).to be == 6
      c2.close
    end
  end

  it "revokes the partitions of a topic that the subscription dropped, and keeps the others" do
    gt_run(topics: {"a" => 2, "b" => 2}) do |broker, _coordinator, events|
      c1 = coop(broker, "c1")
      gt_subscribe(c1, "c1", events, %w[a b])
      expect(gt_stable(c1, count: 4)).to be == true
      kept = c1.assignment.select {|tp| tp.topic == "a"}
      events.clear
      gt_subscribe(c1, "c1", events, ["a"])
      expect(ct_until(8) {c1.poll(timeout: 0.01); c1.group_state == :stable && c1.assignment.size == 2}).to be == true
      expect(events.select {|e| e[0] == :revoked}.map {|e| e[2].sort}).to be == [[TP["b", 0], TP["b", 1]]]
      expect(c1.assignment.sort).to be == kept.sort
      c1.close
    end
  end
end
