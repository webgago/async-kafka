# frozen_string_literal: true

# Shared by the numbered examples: where the broker is, and a small "create these topics" helper built on
# Async::Kafka::Admin.
require "async"
require "async/kafka"
require "json"

$stdout.sync = true

module Examples
  BOOTSTRAP = ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:#{ENV.fetch("KAFKA_PORT", "9092")}")

  ORDERS = "orders"
  TOTALS = "order-totals"

  module_function

  # Creates the topics that do not exist yet ({name => partitions}) with Async::Kafka::Admin; returns once the
  # metadata shows them.
  def create_topics(cluster, topics, replication_factor: 1)
    admin = Async::Kafka::Admin.new(cluster: cluster)
    existing = admin.topics.map(&:name)
    topics.each do |name, partitions|
      admin.create_topic(name, partitions: partitions, replication_factor: replication_factor, if_not_exists: true)
      puts(existing.include?(name) ? "topic #{name} already exists" : "created topic #{name}")
    end
  end

  # All TopicPartitions of a topic, for manual assignment.
  def partitions_of(cluster, topic)
    cluster.refresh_metadata!(topics: [topic], force: true).topics.fetch(topic).partitions.map {|p| Async::Kafka::TopicPartition[topic, p.partition]}
  end

  def describe(record)
    "#{record.topic}-#{record.partition}@#{record.offset} key=#{record.key.inspect} value=#{record.value}"
  end
end
