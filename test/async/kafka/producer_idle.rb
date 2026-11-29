# frozen_string_literal: true

require_relative "producer_support"

describe "Async::Kafka::Producer idle topics (metadata_max_idle)" do
  it "forgets a topic nothing was produced to, releases its metadata watch, and produces to it again later" do
    pt_run(topics: {"a" => 2, "b" => 1}, metadata_max_idle: 0.4) do |producer, broker|
      tracker = pt_cluster(producer).metadata_tracker
      accumulator = pt_accumulator(producer)
      first = pt_wait_all([producer.produce("a", "a1", partition: 0), producer.produce("b", "b1")])
      expect(first.map(&:class).uniq).to be == [PK::DeliveryReport]
      expect(tracker.watchers("a")).to be == 1
      expect(accumulator.queue_count).to be == 2

      # keep producing to "b" only: "a" ages out, "b" stays
      deadline = pt_now + 3
      while tracker.watching?("a") && pt_now < deadline
        pt_wait_all([producer.produce("b", "again")])
        sleep 0.05
      end
      expect(tracker.watching?("a")).to be == false
      expect(tracker.watching?("b")).to be == true
      expect(accumulator.topic_queued?("a")).to be == false
      expect(accumulator.topic_queued?("b")).to be == true
      expect(producer.instance_variable_get(:@partition_cache).key?("a")).to be == false

      # "a" is written again: it works like a new topic and is watched again
      report = producer.produce("a", "a2", partition: 1).wait(timeout: 5)
      expect(report.partition).to be == 1
      expect(tracker.watchers("a")).to be == 1
      expect(pt_log(broker, "a", 1).map(&:value)).to be == ["a2"]
    end
  end

  it "releases every watch when everything has gone idle, and keeps an idempotent partition's sequence" do
    pt_run(topics: {"a" => 1}, metadata_max_idle: 0.4) do |producer, broker|
      tracker = pt_cluster(producer).metadata_tracker
      expect(producer.idempotent?).to be == true
      pt_wait_all(3.times.map {|i| producer.produce("a", "v#{i}", partition: 0)})
      expect(pt_until(4) {tracker.watched.empty? && pt_accumulator(producer).queue_count.zero?}).to be == true
      # the broker still expects sequence 3 for this producer id and partition
      reports = pt_wait_all([producer.produce("a", "late", partition: 0)])
      expect(reports.map(&:class)).to be == [PK::DeliveryReport]
      expect(pt_log(broker, "a", 0).map(&:value)).to be == %w[v0 v1 v2 late]
    end
  end

  it "does not evict a topic that still has records waiting" do
    pt_run(topics: {"a" => 1}, metadata_max_idle: 0.4, linger: 1.5, delivery_timeout: 10, request_timeout: 1) do |producer|
      tracker = pt_cluster(producer).metadata_tracker
      handle = producer.produce("a", "slow", partition: 0)
      sleep 0.9 # longer than metadata_max_idle, the batch is still lingering
      expect(tracker.watching?("a")).to be == true
      expect(pt_accumulator(producer).topic_queued?("a")).to be == true
      expect(handle.wait(timeout: 4)).to be_a(PK::DeliveryReport)
    end
  end

  it "validates the option" do
    expect {PK::Producer::Config.build(metadata_max_idle: 0)}.to raise_exception(PK::ConfigError)
    expect(PK::Producer::Config.build.metadata_max_idle).to be == 300
  end
end
