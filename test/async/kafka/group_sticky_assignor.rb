# frozen_string_literal: true

require "async/kafka"

describe "Async::Kafka::Consumer::Assignors::Sticky" do
  A = Async::Kafka::Consumer::Assignors unless defined?(StickyA)
  TP = Async::Kafka::TopicPartition unless defined?(StickyTP)

  let(:sticky) {A::Sticky.new}

  def member(id, topics, owned: [], generation: -1, user_data: nil)
    A::Member.new(member_id: id, topics: topics, owned_partitions: owned.map {|t, p| TP[t, p]}, generation_id: generation,
      user_data: user_data)
  end

  def tps(topic, *parts) = parts.map {|p| TP[topic, p]}
  def sizes(result) = result.values.map(&:size).sort
  def moved(before, after) = before.sum {|id, tps| (tps - after.fetch(id, [])).size}

  it "has the protocol name sticky and is built in" do
    expect(sticky.name).to be == "sticky"
    expect(A.resolve("sticky")).to be_a(A::Sticky)
  end

  it "balances a fresh assignment deterministically" do
    members = %w[c1 c2 c3].map {|id| member(id, ["t"])}
    result = sticky.assign(members, {"t" => 7})
    expect(sizes(result)).to be == [2, 2, 3]
    expect(result.values.sum([]).sort_by(&:partition)).to be == tps("t", *0..6)
    expect(sticky.assign(members.reverse, {"t" => 7})).to be == result
  end

  it "gives every member an entry, also when nothing is assignable" do
    expect(sticky.assign([member("c1", ["t"])], {})).to be == {"c1" => []}
    expect(sticky.assign([], {"t" => 2})).to be == {}
  end

  it "moves as little as possible when a member joins" do
    before = {"c1" => tps("t", 0, 1, 2), "c2" => tps("t", 3, 4, 5)}
    members = [
      member("c1", ["t"], owned: [["t", 0], ["t", 1], ["t", 2]], generation: 3),
      member("c2", ["t"], owned: [["t", 3], ["t", 4], ["t", 5]], generation: 3),
      member("c3", ["t"])
    ]
    result = sticky.assign(members, {"t" => 6})
    expect(sizes(result)).to be == [2, 2, 2]
    expect(moved(before, result)).to be == 2
    expect(result["c3"].size).to be == 2
  end

  it "redistributes the partitions of a member that left and keeps the others" do
    members = [
      member("c1", ["t"], owned: [["t", 0], ["t", 1]], generation: 4),
      member("c2", ["t"], owned: [["t", 2], ["t", 3]], generation: 4)
    ]
    result = sticky.assign(members, {"t" => 6})
    expect(sizes(result)).to be == [3, 3]
    expect(result["c1"]).to be(:include?, tps("t", 0, 1)[0])
    expect((tps("t", 0, 1) - result["c1"])).to be == []
    expect((tps("t", 2, 3) - result["c2"])).to be == []
  end

  it "does not move anything when the group is already balanced" do
    members = [
      member("c1", ["t"], owned: [["t", 0], ["t", 2]], generation: 1),
      member("c2", ["t"], owned: [["t", 1]], generation: 1)
    ]
    expect(sticky.assign(members, {"t" => 3})).to be == {"c1" => tps("t", 0, 2), "c2" => tps("t", 1)}
  end

  it "trims an over-loaded member down to balance" do
    members = [member("c1", ["t"], owned: (0..3).map {|p| ["t", p]}, generation: 1), member("c2", ["t"])]
    result = sticky.assign(members, {"t" => 4})
    expect(sizes(result)).to be == [2, 2]
    expect(moved({"c1" => tps("t", 0, 1, 2, 3)}, result)).to be == 2
  end

  it "drops claims on partitions that are gone or topics the member left" do
    members = [
      member("c1", ["a"], owned: [["a", 0], ["a", 5], ["b", 0]], generation: 2),
      member("c2", ["a"])
    ]
    result = sticky.assign(members, {"a" => 2, "b" => 1})
    expect(result["c1"]).to be == tps("a", 0)
    expect(result["c2"]).to be == tps("a", 1)
  end

  it "respects different subscriptions and balances along a chain" do
    members = [member("c1", %w[a b]), member("c2", %w[b]), member("c3", %w[a])]
    result = sticky.assign(members, {"a" => 2, "b" => 2})
    expect(result["c2"].map(&:topic).uniq).to be == ["b"]
    expect(result["c3"].map(&:topic).uniq).to be == ["a"]
    expect(sizes(result).last - sizes(result).first).to be <= 1
    expect(result.values.sum(0, &:size)).to be == 4

    # c1 holds three b partitions, c2 only subscribes to b and holds none: the chain via b gives c2 one
    skewed = [member("c1", %w[a b], owned: [["b", 0], ["b", 1], ["b", 2]], generation: 1), member("c2", ["b"])]
    out = sticky.assign(skewed, {"a" => 1, "b" => 3})
    expect(out["c1"].size).to be == 2
    expect(out["c2"].size).to be == 2
  end

  it "leaves partitions of topics nobody subscribes to unassigned" do
    result = sticky.assign([member("c1", ["a"])], {"a" => 1, "b" => 4})
    expect(result).to be == {"c1" => tps("a", 0)}
  end

  it "lets the highest generation win a conflicting claim" do
    members = [
      member("c1", ["t"], owned: [["t", 0], ["t", 1]], generation: 2),
      member("c2", ["t"], owned: [["t", 1], ["t", 2]], generation: 5)
    ]
    result = sticky.assign(members, {"t" => 4})
    expect(result["c2"]).to be(:include?, TP["t", 1])
    expect(result["c1"]).not.to be(:include?, TP["t", 1])
    expect(result["c1"]).to be(:include?, TP["t", 0])
    expect(result["c2"]).to be(:include?, TP["t", 2])
    expect(sizes(result)).to be == [2, 2]
  end

  it "breaks a tie of equal generations by the smaller member id" do
    members = [
      member("b", ["t"], owned: [["t", 0], ["t", 1]], generation: 2),
      member("a", ["t"], owned: [["t", 0], ["t", 1]], generation: 2)
    ]
    expect(sticky.assign(members, {"t" => 2})).to be == {"a" => tps("t", 0), "b" => tps("t", 1)}
  end

  it "prefers a direct transfer over another donor's longer chain" do
    members = [
      member("c0", %w[a b], owned: [["a", 0], ["b", 0], ["b", 1], ["b", 2]], generation: 1),
      member("c1", %w[a b c], owned: [["c", 0], ["c", 1], ["c", 2]], generation: 1),
      member("c2", %w[a c])
    ]
    before = {"c0" => tps("a", 0) + tps("b", 0, 1, 2), "c1" => tps("c", 0, 1, 2), "c2" => []}
    result = sticky.assign(members, {"a" => 1, "b" => 3, "c" => 3})
    expect(sizes(result)).to be == [2, 2, 3]
    expect(moved(before, result)).to be == 2
    expect(result["c2"]).to be == tps("a", 0) + tps("c", 2)
  end

  it "assigns an already balanced group of 500 members quickly without moving anything" do
    members = (0...500).map {|i| member(format("c%03d", i), ["t"], owned: [["t", i]], generation: 1)}
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    result = sticky.assign(members, {"t" => 500})
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    expect(result.all? {|id, tps| tps == [TP["t", id[1..].to_i]]}).to be == true
    expect(elapsed).to be < 1.0
  end

  describe "subscription metadata and user data" do
    it "round-trips the owned partitions and the generation through a v2 subscription" do
      blob = sticky.subscription_metadata(["a", "b"], owned: [TP["a", 0], TP["a", 2], TP["b", 1]], generation: 7)
      sub = Async::Kafka::Protocol::ConsumerProtocol.decode_subscription(blob)
      expect(sub.topics).to be == ["a", "b"]
      expect(sub.owned_partitions).to be == [["a", 0], ["a", 2], ["b", 1]]
      expect(sub.generation_id).to be == 7
      expect(sticky.class.decode_user_data(sub.user_data)).to be == [[TP["a", 0], TP["a", 2], TP["b", 1]], 7]
    end

    it "reads previous assignments from the user data when no owned partitions are sent (eager Java members)" do
      data = sticky.class.encode_user_data(tps("t", 0, 1), 3)
      members = [
        member("c1", ["t"], user_data: data),
        member("c2", ["t"], owned: [["t", 1]], generation: 1)
      ]
      expect(sticky.assign(members, {"t" => 2})).to be == {"c1" => tps("t", 0), "c2" => tps("t", 1)}
    end

    it "ignores user data that cannot be read" do
      expect(sticky.class.decode_user_data("\xFF\xFF".b)).to be == [[], -1]
      expect(sticky.class.decode_user_data(nil)).to be == [[], -1]
    end
  end
end
