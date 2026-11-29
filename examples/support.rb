# frozen_string_literal: true

# Shared by the numbered examples: where the broker is, and a small "create these topics" helper (the gem has
# no admin API yet, so this sends a CreateTopics request through the low-level Cluster).
require "async"
require "async/kafka"
require "json"

$stdout.sync = true

module Examples
  BOOTSTRAP = ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:#{ENV.fetch("KAFKA_PORT", "9092")}")

  ORDERS = "orders"
  TOTALS = "order-totals"
  TOPIC_ALREADY_EXISTS = 36

  module_function

  # Creates the topics that do not exist yet ({name => partitions}) and waits until the metadata shows them.
  def create_topics(cluster, topics, replication_factor: 1)
    messages = Async::Kafka::Protocol::Messages
    creatable = topics.map do |name, partitions|
      messages::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions,
        replication_factor: replication_factor)
    end
    request = messages::CreateTopicsRequest.new(topics: creatable, timeout_ms: 10_000)
    response = cluster.request(cluster.brokers.first.node_id, request)
    response.topics.each do |result|
      case result.error_code
      when 0 then puts "created topic #{result.name}"
      when TOPIC_ALREADY_EXISTS then puts "topic #{result.name} already exists"
      else Async::Kafka::Errors.raise_for(result.error_code, "CreateTopics #{result.name}")
      end
    end

    Async::Kafka::Retry.run(retries: 20, deadline: 30) do
      metadata = cluster.refresh_metadata!(topics: topics.keys, force: true)
      missing = topics.keys.reject {|name| metadata.topics[name]&.partitions&.any?}
      raise Async::Kafka::Errors::UnknownTopicOrPartition, "waiting for #{missing.join(", ")}" unless missing.empty?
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
