# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer groups: pattern subscriptions" do
  CProtoPattern = Async::Kafka::Protocol::ConsumerProtocol

  def add_topic(broker, name, partitions = 1, internal: false)
    broker.directory.topics[name] = Array.new(partitions) {broker.node_id}
    broker.directory.internal_topics << name if internal
  end

  def subscribed_topics(broker)
    blob = broker.requests_for(11).last.message.protocols.first.metadata
    CProtoPattern.decode_subscription(blob).topics.sort
  end

  def assigned_topics(consumer) = consumer.assignment.map(&:topic).uniq.sort

  def pattern_consumer(broker, name = "c1") = gt_consumer(broker, name, metadata_max_age: 0.15)

  it "joins with the concrete topics matching the pattern, ignoring other and internal topics" do
    gt_run(topics: {"orders-a" => 2, "orders-b" => 1, "billing" => 1, "__consumer_offsets" => 1}) do |broker, _c, events|
      broker.directory.internal_topics << "__consumer_offsets"
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/orders-.*/])
      expect(gt_stable(consumer)).to be == true
      expect(subscribed_topics(broker)).to be == %w[orders-a orders-b]
      expect(assigned_topics(consumer)).to be == %w[orders-a orders-b]
      expect(consumer.assignment.size).to be == 3
      consumer.close
    end
  end

  it "does not match internal topics even when the pattern allows them" do
    gt_run(topics: {"t" => 1, "__consumer_offsets" => 1}) do |broker, _c, events|
      broker.directory.internal_topics << "__consumer_offsets"
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/.*/])
      expect(gt_stable(consumer)).to be == true
      expect(subscribed_topics(broker)).to be == %w[t]
      consumer.close
    end
  end

  it "joins a topic created later that matches, after a metadata refresh" do
    gt_run(topics: {"orders-a" => 1}) do |broker, _c, events|
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/orders-.*/])
      expect(gt_stable(consumer)).to be == true
      expect(consumer.generation).to be == 1
      add_topic(broker, "other")
      add_topic(broker, "orders-new", 2)
      expect(ct_until(5) {consumer.poll(timeout: 0.01); assigned_topics(consumer) == %w[orders-a orders-new]}).to be == true
      expect(subscribed_topics(broker)).to be == %w[orders-a orders-new]
      expect(consumer.generation).to be == 2
      consumer.close
    end
  end

  it "does not rejoin for a new topic that does not match, or for a new internal one" do
    gt_run(topics: {"orders-a" => 1}) do |broker, _c, events|
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/orders-.*/])
      expect(gt_stable(consumer)).to be == true
      add_topic(broker, "billing")
      add_topic(broker, "orders-internal", 1, internal: true)
      ct_until(0.8) {consumer.poll(timeout: 0.01); false}
      expect(consumer.generation).to be == 1
      expect(assigned_topics(consumer)).to be == %w[orders-a]
      consumer.close
    end
  end

  it "drops a deleted topic from the subscription and rejoins" do
    gt_run(topics: {"orders-a" => 1, "orders-b" => 1}) do |broker, _c, events|
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/orders-.*/])
      expect(gt_stable(consumer, count: 2)).to be == true
      broker.directory.topics.delete("orders-b")
      expect(ct_until(5) {consumer.poll(timeout: 0.01); assigned_topics(consumer) == %w[orders-a]}).to be == true
      expect(subscribed_topics(broker)).to be == %w[orders-a]
      consumer.close
    end
  end

  it "joins with an empty subscription when nothing matches, and picks up the first match later" do
    gt_run(topics: {"billing" => 1}) do |broker, _c, events|
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/orders-.*/])
      expect(ct_until(5) {consumer.poll(timeout: 0.01); consumer.group_state == :stable}).to be == true
      expect(subscribed_topics(broker)).to be == []
      expect(consumer.assignment).to be == []
      add_topic(broker, "orders-1")
      expect(ct_until(5) {consumer.poll(timeout: 0.01); assigned_topics(consumer) == %w[orders-1]}).to be == true
      consumer.close
    end
  end

  it "mixes explicit names (kept even when absent) with patterns" do
    gt_run(topics: {"orders-a" => 1, "audit" => 1, "ignored" => 1}) do |broker, _c, events|
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, ["audit", "later", /orders-.*/])
      expect(gt_stable(consumer)).to be == true
      expect(subscribed_topics(broker)).to be == %w[audit later orders-a]
      expect(assigned_topics(consumer)).to be == %w[audit orders-a]
      consumer.close
    end
  end

  it "matches the whole topic name: /orders/ does not match orders-dlq, /orders.*/ does" do
    gt_run(topics: {"orders" => 1, "orders-dlq" => 1, "my-orders" => 1}) do |broker, _c, events|
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/orders/])
      expect(gt_stable(consumer)).to be == true
      expect(subscribed_topics(broker)).to be == %w[orders]
      consumer.close
      other = pattern_consumer(broker, "c2")
      gt_subscribe(other, "c2", events, [/orders.*/i])
      expect(gt_stable(other)).to be == true
      expect(subscribed_topics(broker)).to be == %w[orders orders-dlq]
      other.close
    end
  end

  it "does not rebalance when subscribe is called again with the same pattern (e.g. to replace callbacks)" do
    gt_run(topics: {"orders-a" => 1}) do |broker, _c, events|
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/orders-.*/])
      expect(gt_stable(consumer)).to be == true
      gt_subscribe(consumer, "c1", events, [/orders-.*/])
      ct_until(0.8) {consumer.poll(timeout: 0.01); false}
      expect(consumer.generation).to be == 1
      expect(assigned_topics(consumer)).to be == %w[orders-a]
      consumer.close
    end
  end

  it "consumes records from a matching topic" do
    gt_run(topics: {"orders-a" => 1}) do |broker, _c, events|
      gt_append(broker, "orders-a", 0, %w[x y])
      consumer = pattern_consumer(broker)
      gt_subscribe(consumer, "c1", events, [/orders.*/])
      expect(ct_collect(consumer, 2).map(&:value)).to be == %w[x y]
      consumer.close
    end
  end

  it "rejects an empty subscription" do
    gt_run do |broker, _c, _events|
      consumer = pattern_consumer(broker)
      expect {consumer.subscribe([])}.to raise_exception(ArgumentError)
      consumer.close
    end
  end
end
