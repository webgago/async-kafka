# frozen_string_literal: true

require_relative "consumer_support"
require_relative "processing_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer lag" do
  it "is end offset minus position, per partition and in total" do
    ct_run(topics: {"t" => 2}) do |consumer, broker|
      ct_log(broker, "t", 0).append(%w[a b c d e])
      ct_log(broker, "t", 1).append(%w[x y])
      consumer.assign([TP["t", 0], TP["t", 1]])
      expect(consumer.lag).to be == {TP["t", 0] => 5, TP["t", 1] => 2}
      expect(consumer.total_lag).to be == 7
      consumer.seek(TP["t", 0], 3)
      expect(consumer.lag([TP["t", 0]])).to be == {TP["t", 0] => 2}
      expect(consumer.lag([["t", 1]])).to be == {TP["t", 1] => 2}
      expect(consumer.total_lag([TP["t", 0]])).to be == 2
    end
  end

  it "shrinks as records are polled" do
    ct_run(topics: {"t" => 1}) do |consumer, broker|
      ct_log(broker).append(%w[a b c d])
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 3, max_records: 3))).to be == %w[a b c]
      expect(consumer.total_lag).to be == 1
    end
  end

  it "includes paused partitions, whose lag grows" do
    ct_run(topics: {"t" => 2}) do |consumer, broker|
      ct_log(broker, "t", 0).append(%w[a b])
      consumer.assign([TP["t", 0], TP["t", 1]])
      ct_collect(consumer, 2)
      consumer.pause(TP["t", 0])
      ct_log(broker, "t", 0).append(%w[c d e])
      expect(consumer.lag).to be == {TP["t", 0] => 3, TP["t", 1] => 0}
      expect(consumer.total_lag).to be == 3
    end
  end

  it "is 0 for an empty log" do
    ct_run(topics: {"t" => 1}) do |consumer|
      consumer.assign([TP["t", 0]])
      expect(consumer.lag).to be == {TP["t", 0] => 0}
      expect(consumer.total_lag).to be == 0
    end
  end

  it "is 0 when the position is past the end" do
    ct_run(topics: {"t" => 1}) do |consumer, broker|
      ct_log(broker).append(%w[a b])
      consumer.assign([TP["t", 0]])
      consumer.seek(TP["t", 0], 10)
      expect(consumer.lag).to be == {TP["t", 0] => 0}
    end
  end

  it "refuses a partition that is not assigned and is empty without an assignment" do
    ct_run(topics: {"t" => 2}) do |consumer|
      expect(consumer.lag).to be == {}
      expect(consumer.total_lag).to be == 0
      consumer.assign([TP["t", 0]])
      expect {consumer.lag([TP["t", 1]])}.to raise_exception(CK::NotAssignedError)
      expect {consumer.total_lag([TP["t", 0], TP["t", 1]])}.to raise_exception(CK::NotAssignedError)
    end
  end

  it "looks up a missing position, and raises NoOffsetError with auto_offset_reset: :none" do
    ct_run(topics: {"t" => 1}, auto_offset_reset: :latest) do |consumer, broker|
      ct_log(broker).append(%w[a b c])
      consumer.assign([TP["t", 0]])
      expect(consumer.lag).to be == {TP["t", 0] => 0} # :latest starts at the end
    end
    ct_run(topics: {"t" => 1}, auto_offset_reset: :none) do |consumer, broker|
      ct_log(broker).append(%w[a])
      consumer.assign([TP["t", 0]])
      expect {consumer.lag}.to raise_exception(CK::NoOffsetError)
    end
  end

  it "raises ConsumerClosedError once closed" do
    ct_run(topics: {"t" => 1}) do |consumer|
      consumer.close
      expect {consumer.lag}.to raise_exception(CK::ConsumerClosedError)
    end
  end

  describe "fetched_lag" do
    it "uses the last fetch's high watermark without I/O and leaves out partitions never fetched" do
      ct_run(topics: {"t" => 2}) do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a b c d])
        consumer.assign([TP["t", 0]])
        expect(consumer.fetched_lag).to be == {}
        expect(ct_until {consumer.fetched_lag == {TP["t", 0] => 4}}).to be == true # fetched, not yet polled
        expect(ct_collect(consumer, 2, max_records: 2).size).to be == 2
        expect(consumer.fetched_lag).to be == {TP["t", 0] => 2}
      end
    end
  end
end

describe "Async::Kafka::Processor stats lag" do
  it "reports the offsets still to read per partition" do
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
      pt_fill(broker, {0 => 6})
      processor = pt_processor(broker, commit: :batch, concurrency: 1, max_queued_records: 1)
      release = Async::Queue.new
      task = pt_start(processor) {|_m| release.dequeue}
      expect(ct_until {processor.stats.in_flight == 1}).to be == true
      expect(ct_until {processor.stats.lag == {TP["t", 0] => 5}}).to be == true
      processor.stop
      release.enqueue(:go) # let the handler end
      task.wait
    end
  end
end
