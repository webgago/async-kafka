# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer fetching a partition added while a long poll is outstanding" do
  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  # Wraps the broker's Fetch handling to record every partition that is in two Fetches at the same time
  # (from the moment a request arrives until its answer is returned).
  def watch_concurrent_fetches(broker)
    active = Hash.new(0)
    doubled = []
    original = broker.method(:fetch)
    broker.define_singleton_method(:fetch) do |request, hook:|
      parts = request.message.topics.flat_map {|t| t.partitions.map {|p| [t.topic, p.partition]}}
      parts.each do |tp|
        doubled << tp if active[tp].positive?
        active[tp] += 1
      end
      begin
        original.call(request, hook: hook)
      ensure
        parts.each {|tp| active[tp] -= 1}
      end
    end
    doubled
  end

  it "delivers the new partition's records well before fetch_max_wait" do
    ct_run(topics: {"t" => 2}, fetch_max_wait: 1.0, request_timeout: 3, api_timeout: 5) do |consumer, broker|
      ct_log(broker, "t", 1).append(%w[a b c])
      consumer.assign([TP["t", 0]])
      expect(ct_until {broker.fetch_calls.size == 1}).to be == true
      sleep 0.1 # the long poll for the empty partition 0 is now outstanding on the broker
      started = now
      consumer.assign([TP["t", 0], TP["t", 1]])
      expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
      expect(now - started).to be < 0.5
    end
  end

  it "never has a partition in two outstanding Fetches at once" do
    ct_run(topics: {"t" => 3}, fetch_max_wait: 0.3) do |consumer, broker|
      doubled = watch_concurrent_fetches(broker)
      consumer.assign([TP["t", 0]])
      expect(ct_until {broker.fetch_calls.size >= 1}).to be == true
      sleep 0.05
      consumer.assign([TP["t", 0], TP["t", 1]])
      sleep 0.05
      consumer.assign([TP["t", 0], TP["t", 1], TP["t", 2]])
      ct_log(broker, "t", 1).append(%w[x])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[x]
      ct_log(broker, "t", 2).append(%w[y])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[y]
      sleep 0.7 # several long-poll rounds
      expect(broker.fetch_calls.size).to be > 2
      expect(doubled).to be == []
    end
  end

  it "discards the late answer of a partition that was revoked while its Fetch was outstanding" do
    ct_run(topics: {"t" => 2}, fetch_max_wait: 0.5) do |consumer, broker|
      consumer.assign([TP["t", 0], TP["t", 1]])
      expect(ct_until {broker.fetch_calls.size == 1}).to be == true
      consumer.assign([TP["t", 0]])
      ct_log(broker, "t", 1).append(%w[late])
      ct_log(broker, "t", 0).append(%w[kept])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[kept]
      expect(ct_collect(consumer, 1, seconds: 0.7)).to be == []
    end
  end

  it "does not fetch a revoked and re-added partition while its old Fetch is still outstanding" do
    ct_run(topics: {"t" => 2}, fetch_max_wait: 0.5) do |consumer, broker|
      doubled = watch_concurrent_fetches(broker)
      consumer.assign([TP["t", 0], TP["t", 1]])
      expect(ct_until {broker.fetch_calls.size == 1}).to be == true
      consumer.assign([TP["t", 0]])
      consumer.assign([TP["t", 0], TP["t", 1]])
      ct_log(broker, "t", 1).append(%w[again])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[again]
      expect(doubled).to be == []
    end
  end
end
