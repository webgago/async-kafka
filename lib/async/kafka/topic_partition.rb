# frozen_string_literal: true

module Async
  module Kafka
    # One partition of a topic: the type every Consumer / Processor method takes and returns where it names a
    # partition (`seek`, `position`, `pause`, `assignment`, `positions`, the keys of `commit(offsets)` and
    # `committed`, the arguments of the rebalance callbacks, ...).
    #
    #   tp = Async::Kafka::TopicPartition["orders", 0]
    #   tp.topic      # => "orders"
    #   tp.partition  # => 0
    #   tp.to_s       # => "orders-0"
    #   topic, partition = tp                # destructures like ["orders", 0] (to_ary, deconstruct)
    #
    # Methods that take partitions accept a TopicPartition or a `["orders", 0]` Array (see `TopicPartition.wrap`) and
    # always return TopicPartition. A TopicPartition is a value: it is frozen, equal to another with the same topic
    # and partition, and finds the same Hash entry. It is NOT equal to the Array `["orders", 0]`, so a Hash
    # returned by the consumer (`positions`, `committed`, `end_offsets`, ...) must be looked up with a
    # TopicPartition, not with an Array. Because it has `to_ary`, `Array#flatten` flattens it: use `flat_map`
    # carefully.
    #
    # The topic name must be 1-249 characters of `a-z A-Z 0-9 . _ -` and not "." or ".."; the partition a
    # non-negative Integer. Anything else raises ArgumentError.
    TopicPartition = Data.define(:topic, :partition) do
      include Comparable

      # Raises ArgumentError unless `topic` is a valid topic name; returns it.
      def self.check_topic!(topic)
        unless topic.is_a?(String) && TopicPartition::TOPIC_NAME.match?(topic) && topic != "." && topic != ".."
          raise ArgumentError, "invalid topic name #{topic.inspect} (#{TopicPartition::TOPIC_RULE})"
        end
        topic
      end

      # A TopicPartition is returned as is; a 2-element Array `["orders", 0]` is converted; anything else raises
      # ArgumentError.
      def self.wrap(value)
        return value if value.is_a?(self)
        reason = "expected a TopicPartition"
        if value.is_a?(Array) && value.size == 2
          begin
            return new(value[0], value[1])
          rescue ArgumentError => e
            reason = e.message
          end
        end
        raise ArgumentError, "invalid topic-partition #{value.inspect} (#{reason}): use Async::Kafka::TopicPartition[\"topic\", partition] " \
          "or [\"topic\", partition]; topic: #{TopicPartition::TOPIC_RULE}; partition: a non-negative Integer"
      end

      def initialize(topic:, partition:)
        TopicPartition.check_topic!(topic)
        unless partition.is_a?(Integer) && partition >= 0
          raise ArgumentError, "invalid partition #{partition.inspect} for topic #{topic.inspect} (a non-negative Integer)"
        end
        super(topic: topic.frozen? ? topic : topic.dup.freeze, partition: partition)
      end

      def to_ary = [topic, partition]
      alias_method :deconstruct, :to_ary

      def to_s = "#{topic}-#{partition}"
      def inspect = "#<Async::Kafka::TopicPartition #{self}>"

      def <=>(other)
        return nil unless other.is_a?(TopicPartition)
        [topic, partition] <=> [other.topic, other.partition]
      end
    end

    TopicPartition::TOPIC_NAME = /\A[a-zA-Z0-9._-]{1,249}\z/
    TopicPartition::TOPIC_RULE = "1-249 characters of a-z A-Z 0-9 . _ -, not \".\" or \"..\""
  end
end
