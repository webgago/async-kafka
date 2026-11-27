# frozen_string_literal: true

require_relative "errors"
require_relative "protocol"

module Async
  module Kafka
    Broker = Data.define(:node_id, :host, :port, :rack) do
      def address = "#{host}:#{port}"
    end

    # `leader` is the leader's node id (-1 when there is none); `leader_epoch` is -1 on old brokers.
    PartitionInfo = Data.define(:topic, :partition, :leader, :leader_epoch, :replicas, :isr, :error_code) do
      def leader? = leader >= 0
    end

    # `topic_id` is the raw 16-byte id (all zero on brokers older than Metadata v10).
    TopicInfo = Data.define(:name, :topic_id, :error_code, :partitions, :is_internal) do
      def partition(index)
        found = partitions[index]
        found&.partition == index ? found : partitions.find {|p| p.partition == index}
      end
    end

    # An immutable snapshot of cluster metadata. `brokers` is {node_id => Broker}, `topics` {name => TopicInfo}.
    ClusterMetadata = Data.define(:cluster_id, :controller_id, :brokers, :topics, :fetched_at) do
      def self.from_response(response, fetched_at:)
        brokers = response.brokers.to_h do |b|
          [b.node_id, Broker.new(node_id: b.node_id, host: b.host, port: b.port, rack: b.rack)]
        end
        topics = response.topics.each_with_object({}) do |t, acc|
          next if t.name.nil? # only possible when the request used topic ids
          acc[t.name] = topic_info(t)
        end
        new(cluster_id: response.cluster_id, controller_id: response.controller_id, brokers: brokers.freeze,
          topics: topics.freeze, fetched_at: fetched_at)
      end

      def self.topic_info(topic)
        partitions = topic.partitions.map do |p|
          PartitionInfo.new(topic: topic.name, partition: p.partition_index, leader: p.leader_id,
            leader_epoch: p.leader_epoch, replicas: p.replica_nodes.freeze, isr: p.isr_nodes.freeze,
            error_code: p.error_code)
        end.sort_by(&:partition).freeze
        TopicInfo.new(name: topic.name, topic_id: topic.topic_id, error_code: topic.error_code,
          partitions: partitions, is_internal: topic.is_internal)
      end
      private_class_method :topic_info

      # A snapshot where the given partial update replaces (only) the topics it contains.
      def merge_topics(update)
        with(brokers: update.brokers, controller_id: update.controller_id, cluster_id: update.cluster_id,
          topics: topics.merge(update.topics).freeze, fetched_at: update.fetched_at)
      end
    end
  end
end
