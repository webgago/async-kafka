# frozen_string_literal: true

require "async/kafka"

# Every vector is taken from Kafka 4.0.0's RangeAssignorTest / RoundRobinAssignorTest (the non rack-aware cases).
describe "Async::Kafka::Consumer::Assignors" do
  GAssignors = Async::Kafka::Consumer::Assignors unless defined?(A)

  def member(id, topics, instance: nil) = GAssignors::Member.new(member_id: id, topics: topics, group_instance_id: instance)
  def tps(topic, *parts) = parts.map {|p| Async::Kafka::TopicPartition[topic, p]}

  describe GAssignors::Range do
    let(:range) {GAssignors::Range.new}

    it "has the protocol name range" do
      expect(range.name).to be == "range"
    end

    it "gives a lone consumer nothing without topics and ignores topics that do not exist" do
      expect(range.assign([member("c", [])], {"t" => 3})).to be == {"c" => []}
      expect(range.assign([member("c", ["t"])], {})).to be == {"c" => []}
    end

    it "gives one consumer every partition of its topics only (testOnlyAssignsPartitionsFromSubscribedTopics)" do
      expect(range.assign([member("c", ["t"])], {"t" => 3, "other" => 3})).to be == {"c" => tps("t", 0, 1, 2)}
    end

    it "splits one partition between two consumers (testTwoConsumersOneTopicOnePartition)" do
      result = range.assign([member("consumer1", ["t"]), member("consumer2", ["t"])], {"t" => 1})
      expect(result).to be == {"consumer1" => tps("t", 0), "consumer2" => []}
    end

    it "handles consumers with mixed subscriptions (testMultipleConsumersMixedTopics)" do
      members = [member("consumer1", %w[topic1]), member("consumer2", %w[topic1 topic2]), member("consumer3", %w[topic1])]
      result = range.assign(members, {"topic1" => 3, "topic2" => 2})
      expect(result["consumer1"]).to be == tps("topic1", 0)
      expect(result["consumer2"]).to be == tps("topic1", 1) + tps("topic2", 0, 1)
      expect(result["consumer3"]).to be == tps("topic1", 2)
    end

    it "gives the first consumer the extra partitions (testTwoConsumersTwoTopicsSixPartitions)" do
      members = [member("consumer1", %w[topic1 topic2]), member("consumer2", %w[topic1 topic2])]
      result = range.assign(members, {"topic1" => 3, "topic2" => 3})
      expect(result["consumer1"]).to be == tps("topic1", 0, 1) + tps("topic2", 0, 1)
      expect(result["consumer2"]).to be == tps("topic1", 2) + tps("topic2", 2)
    end

    it "orders by group instance id, not member id (testTwoStaticConsumersTwoTopicsSixPartitions)" do
      members = [member("consumer-b", %w[topic1 topic2], instance: "instance1"),
                 member("consumer-a", %w[topic1 topic2], instance: "instance2")]
      result = range.assign(members, {"topic1" => 3, "topic2" => 3})
      expect(result["consumer-b"]).to be == tps("topic1", 0, 1) + tps("topic2", 0, 1)
      expect(result["consumer-a"]).to be == tps("topic1", 2) + tps("topic2", 2)
    end

    it "puts a static member before a dynamic one (testOneStaticConsumerAndOneDynamicConsumer...)" do
      members = [member("consumer-a", %w[topic1 topic2]), member("consumer-b", %w[topic1 topic2], instance: "instance1")]
      result = range.assign(members, {"topic1" => 3, "topic2" => 3})
      expect(result["consumer-b"]).to be == tps("topic1", 0, 1) + tps("topic2", 0, 1)
      expect(result["consumer-a"]).to be == tps("topic1", 2) + tps("topic2", 2)
    end

    it "keeps static members' ranges when the dynamic member is replaced (testStaticMemberRangeAssignmentPersistent)" do
      statics = [member("consumer1", %w[topic1 topic2], instance: "instance1"),
                 member("consumer2", %w[topic1 topic2], instance: "instance2"),
                 member("consumer3", %w[topic1 topic2], instance: "instance3")]
      counts = {"topic1" => 5, "topic2" => 4}
      result = range.assign(statics + [member("consumer4", %w[topic1 topic2])], counts)
      expect(result).to be == {
        "consumer1" => tps("topic1", 0, 1) + tps("topic2", 0), "consumer2" => tps("topic1", 2) + tps("topic2", 1),
        "consumer3" => tps("topic1", 3) + tps("topic2", 2), "consumer4" => tps("topic1", 4) + tps("topic2", 3)
      }
      replaced = range.assign(statics + [member("consumer5", %w[topic1 topic2])], counts)
      expect(replaced["consumer5"]).to be == tps("topic1", 4) + tps("topic2", 3)
      expect(replaced.except("consumer5")).to be == result.except("consumer4")
    end

    it "gives the same instance the same partitions after its member id changed" do
      counts = {"topic1" => 5, "topic2" => 5}
      before = [member("consumer1", %w[topic1 topic2], instance: "instance1"),
                member("consumer2", %w[topic1 topic2], instance: "instance2"),
                member("consumer3", %w[topic1 topic2], instance: "instance3")]
      after = [before[0], member("consumer5", %w[topic1 topic2], instance: "instance2"),
               member("consumer4", %w[topic1 topic2], instance: "instance3")]
      one = range.assign(before, counts)
      two = range.assign(after, counts)
      expect(two["consumer5"]).to be == one["consumer2"]
      expect(two["consumer4"]).to be == one["consumer3"]
    end

    it "covers every partition exactly once for any member count" do
      (1..9).each do |count|
        members = Array.new(count) {|i| member("m#{i}", %w[a b])}
        result = range.assign(members, {"a" => 7, "b" => 4})
        all = result.values.flatten(1)
        expect(all.sort).to be == (tps("a", *0..6) + tps("b", *0..3)).sort
        sizes = result.values.map(&:size)
        expect(sizes.max - sizes.min).to be <= 2
      end
    end
  end

  describe GAssignors::RoundRobin do
    let(:robin) {GAssignors::RoundRobin.new}

    it "has the protocol name roundrobin" do
      expect(robin.name).to be == "roundrobin"
    end

    it "assigns one consumer everything it subscribed to (testOneConsumerMultipleTopics)" do
      result = robin.assign([member("c", %w[t1 t2])], {"t1" => 1, "t2" => 2})
      expect(result).to be == {"c" => tps("t1", 0) + tps("t2", 0, 1)}
      expect(robin.assign([member("c", ["t"])], {"t" => 3, "other" => 3})).to be == {"c" => tps("t", 0, 1, 2)}
      expect(robin.assign([member("c", ["gone"])], {})).to be == {"c" => []}
    end

    it "deals one partition to the first consumer (testTwoConsumersOneTopicOnePartition)" do
      result = robin.assign([member("consumer1", ["t"]), member("consumer2", ["t"])], {"t" => 1})
      expect(result).to be == {"consumer1" => tps("t", 0), "consumer2" => []}
    end

    it "skips consumers that do not subscribe (testMultipleConsumersMixedTopics)" do
      members = [member("consumer1", %w[topic1]), member("consumer2", %w[topic1 topic2]), member("consumer3", %w[topic1])]
      result = robin.assign(members, {"topic1" => 3, "topic2" => 2})
      expect(result["consumer1"]).to be == tps("topic1", 0)
      expect(result["consumer2"]).to be == tps("topic1", 1) + tps("topic2", 0, 1)
      expect(result["consumer3"]).to be == tps("topic1", 2)
    end

    it "interleaves across topics (testTwoDynamicConsumersTwoTopicsSixPartitions)" do
      members = [member("consumer1", %w[topic1 topic2]), member("consumer2", %w[topic1 topic2])]
      result = robin.assign(members, {"topic1" => 3, "topic2" => 3})
      expect(result["consumer1"]).to be == tps("topic1", 0, 2) + tps("topic2", 1)
      expect(result["consumer2"]).to be == tps("topic1", 1) + tps("topic2", 0, 2)
    end

    it "ranks a static member before a dynamic one (testOneStaticConsumerAndOneDynamicConsumer...)" do
      members = [member("consumer-a", %w[topic1 topic2]), member("consumer-b", %w[topic1 topic2], instance: "instance1")]
      result = robin.assign(members, {"topic1" => 3, "topic2" => 3})
      expect(result["consumer-b"]).to be == tps("topic1", 0, 2) + tps("topic2", 1)
      expect(result["consumer-a"]).to be == tps("topic1", 1) + tps("topic2", 0, 2)
    end

    it "keeps static members' partitions when the dynamic member is replaced (testStaticMemberRoundRobinAssignmentPersistent)" do
      statics = [member("consumer1", %w[topic1 topic2], instance: "instance1"),
                 member("consumer2", %w[topic1 topic2], instance: "instance2"),
                 member("consumer3", %w[topic1 topic2], instance: "instance3")]
      counts = {"topic1" => 3, "topic2" => 3}
      expected = {"consumer1" => tps("topic1", 0) + tps("topic2", 1), "consumer2" => tps("topic1", 1) + tps("topic2", 2),
                  "consumer3" => tps("topic1", 2)}
      result = robin.assign(statics + [member("consumer4", %w[topic1 topic2])], counts)
      expect(result).to be == expected.merge("consumer4" => tps("topic2", 0))
      result = robin.assign(statics + [member("consumer5", %w[topic1 topic2])], counts)
      expect(result).to be == expected.merge("consumer5" => tps("topic2", 0))
    end

    it "gives the same instance the same partitions after its member id changed (...AfterMemberIdChanges)" do
      counts = {"topic1" => 5, "topic2" => 5}
      expected = {"instance1" => tps("topic1", 0, 3) + tps("topic2", 1, 4), "instance2" => tps("topic1", 1, 4) + tps("topic2", 2),
                  "instance3" => tps("topic1", 2) + tps("topic2", 0, 3)}
      [%w[consumer1 consumer2 consumer3], %w[consumer1 consumer5 consumer4]].each do |ids|
        members = ids.zip(%w[instance1 instance2 instance3]).map {|id, inst| member(id, %w[topic1 topic2], instance: inst)}
        result = robin.assign(members, counts)
        expect(members.to_h {|m| [m.group_instance_id, result[m.member_id]]}).to be == expected
      end
    end
  end

  describe "resolve" do
    it "builds the built-in assignors from symbols or names and accepts objects with #name and #assign" do
      expect(GAssignors.resolve(:range)).to be_a(GAssignors::Range)
      expect(GAssignors.resolve("roundrobin")).to be_a(GAssignors::RoundRobin)
      expect(GAssignors.resolve(:sticky)).to be_a(GAssignors::Sticky)
      custom = Struct.new(:name) {def assign(*) = {}}.new("mine")
      expect(GAssignors.resolve(custom)).to be_equal(custom)
    end

    it "rejects unknown names and objects without the interface" do
      expect {GAssignors.resolve(:"cooperative-sticky")}.to raise_exception(Async::Kafka::ConfigError,
        message: be(:include?, "cooperative-sticky"))
      expect {GAssignors.resolve(Object.new)}.to raise_exception(Async::Kafka::ConfigError)
    end
  end
end
