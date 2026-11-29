# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer partitions are TopicPartitions" do
  it "accepts TopicPartitions and [topic, partition] pairs and returns TopicPartitions" do
    ct_run do |consumer, broker|
      ct_log(broker, "t", 0).append(%w[a b c])
      consumer.assign([["t", 0], TP["t", 1]], offsets: {["t", 0] => 1})
      expect(consumer.assignment).to be == [TP["t", 0], TP["t", 1]]
      expect(consumer.assignment.all? {|tp| tp.is_a?(TP)}).to be == true
      expect(consumer.position(["t", 0])).to be == 1
      expect(consumer.position(TP["t", 0])).to be == 1
      consumer.seek(["t", 0], 2)
      expect(consumer.positions).to be == {TP["t", 0] => 2}
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
      consumer.pause(["t", 0], TP["t", 1])
      expect(consumer.paused).to be == [TP["t", 0], TP["t", 1]]
      consumer.resume(["t", 0], TP["t", 1])
      expect(consumer.paused).to be == []
    end
  end

  it "finds entries of the Hashes it returns with a TopicPartition, not with an Array" do
    ct_run do |consumer, broker|
      ct_log(broker).append(%w[a b])
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
      expect(consumer.positions[TP["t", 0]]).to be == 2
      expect(consumer.positions[["t", 0]]).to be == nil
      expect(consumer.end_offsets([["t", 0]])[TP["t", 0]]).to be == 2
      expect(consumer.beginning_offsets([TP["t", 0]])[TP["t", 0]]).to be == 0
      expect(consumer.offsets_for_times({["t", 0] => 0}).keys).to be == [TP["t", 0]]
    end
  end

  it "no longer takes the (topic, partition) forms of seek and position" do
    ct_run do |consumer|
      consumer.assign([TP["t", 0]])
      expect {consumer.seek("t", 0, 1)}.to raise_exception(ArgumentError)
      expect {consumer.position("t", 0)}.to raise_exception(ArgumentError)
      expect {consumer.seek("t", 1)}.to raise_exception(ArgumentError, message: be(:include?, "TopicPartition["))
      expect {consumer.position("t")}.to raise_exception(ArgumentError, message: be(:include?, "TopicPartition["))
    end
  end

  it "takes one partition per argument in pause/resume (no list-of-pairs heuristic)" do
    ct_run do |consumer|
      consumer.assign([TP["t", 0], TP["t", 1]])
      expect {consumer.pause([TP["t", 0], TP["t", 1]])}.to raise_exception(ArgumentError, message: be(:include?, "TopicPartition["))
      expect {consumer.resume([["t", 0], ["t", 1]])}.to raise_exception(ArgumentError)
      consumer.pause(*consumer.assignment)
      expect(consumer.paused.size).to be == 2
    end
  end

  it "names the TopicPartition form and the topic-name rule in its argument errors" do
    ct_run do |consumer|
      consumer.assign([TP["t", 0]])
      [-> {consumer.seek(["bad topic", 0], 0)}, -> {consumer.position(["t", -1])}, -> {consumer.assign([["", 0]])},
        -> {consumer.pause("t-0")}, -> {consumer.beginning_offsets([["t"]])}, -> {consumer.end_offsets(["t", 0])},
        -> {consumer.seek_to_beginning(["..", 0])}].each do |call|
        error = ct_outcome(&call)
        expect(error).to be_a(ArgumentError)
        expect(error.message).to be(:include?, "TopicPartition[")
        expect(error.message).to be(:include?, "a-z A-Z 0-9 . _ -")
      end
    end
  end

  it "seek_to_beginning and seek_to_end without arguments move every assigned partition" do
    ct_run do |consumer, broker|
      ct_log(broker, "t", 0).append(%w[a b c])
      ct_log(broker, "t", 1).append(%w[x y])
      consumer.assign([TP["t", 0], TP["t", 1]], offsets: {TP["t", 0] => 2, TP["t", 1] => 1})
      consumer.seek_to_end
      expect(consumer.position(TP["t", 0])).to be == 3
      expect(consumer.position(TP["t", 1])).to be == 2
      consumer.seek_to_beginning
      expect(consumer.position(TP["t", 0])).to be == 0
      expect(consumer.position(TP["t", 1])).to be == 0
      expect(ct_values(ct_collect(consumer, 5)).sort).to be == %w[a b c x y]
    end
  end

  it "seek_to_beginning with partitions moves only those" do
    ct_run do |consumer, broker|
      ct_log(broker, "t", 0).append(%w[a b c])
      ct_log(broker, "t", 1).append(%w[x y])
      consumer.assign([TP["t", 0], TP["t", 1]], offsets: {TP["t", 0] => 3, TP["t", 1] => 2})
      consumer.seek_to_beginning(["t", 1])
      expect(consumer.position(TP["t", 0])).to be == 3
      expect(consumer.position(TP["t", 1])).to be == 0
    end
  end

  it "seek_to_beginning without arguments is a no-op on a consumer with no assignment" do
    ct_run do |consumer|
      expect(consumer.seek_to_beginning).to be_equal(consumer)
      expect(consumer.assignment).to be == []
    end
  end
end
