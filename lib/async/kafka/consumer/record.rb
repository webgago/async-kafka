# frozen_string_literal: true

module Async
  module Kafka
    # One record handed out by Consumer#poll (and to the handler of a Processor, see also `Async::Kafka::Message`).
    # `offset` is absolute; `timestamp` is milliseconds since the epoch (-1 or nil when unset) and `timestamp_type`
    # is :create_time or :log_append_time. `key` and `value` are binary Strings or nil, unless the consumer was
    # given a `key_deserializer:` / `value_deserializer:`: then they are what the deserializer returned and
    # `raw_key` / `raw_value` keep the bytes (without deserializers they are the same objects as `key` / `value`).
    # `headers` is an Array of [key, value] pairs (UTF-8 key, binary String or nil value; see `headers_hash`),
    # `leader_epoch` is the partition leader epoch stored in the record's batch (-1 when unknown).
    #
    #   record.headers_hash      # => {"trace" => "abc"} (last value wins)
    #   record.topic_partition   # => TopicPartition["orders", 3]
    #   record.time              # => Time (nil when the record has no timestamp)
    #
    # To test a handler without a broker, build records with `ConsumerRecord.build`:
    #
    #   record = Async::Kafka::ConsumerRecord.build(topic: "orders", value: '{"id":1}', headers: {"trace" => "abc"})
    #   handler.call(record)
    ConsumerRecord = Data.define(:topic, :partition, :offset, :timestamp, :timestamp_type, :key, :value, :headers,
      :leader_epoch, :raw_key, :raw_value) do
      # `raw_key` / `raw_value` default to `key` / `value`.
      def initialize(key:, value:, raw_key: key, raw_value: value, **fields)
        super(key: key, value: value, raw_key: raw_key, raw_value: raw_value, **fields)
      end

      # A record for tests: `timestamp` is a Time or milliseconds (nil: unset, stored as -1), `headers` a Hash or an
      # Array of [key, value] pairs. Everything else is what a plain poll would return (`:create_time`, no leader
      # epoch).
      def self.build(topic:, value:, partition: 0, offset: 0, key: nil, headers: [], timestamp: Time.now,
        timestamp_type: :create_time, leader_epoch: -1)
        TopicPartition.check_topic!(topic)
        unless partition.is_a?(Integer) && partition >= 0
          raise ArgumentError, "partition must be a non-negative Integer (got #{partition.inspect})"
        end
        raise ArgumentError, "offset must be a non-negative Integer (got #{offset.inspect})" unless offset.is_a?(Integer) && offset >= 0
        new(topic: topic, partition: partition, offset: offset, timestamp: milliseconds(timestamp) || -1,
          timestamp_type: timestamp_type, key: key, value: value, headers: build_headers(headers),
          leader_epoch: leader_epoch)
      end

      # Milliseconds since the epoch of a Time or an Integer of milliseconds; nil for nil. (Shared by the APIs that
      # accept either, e.g. Consumer#offsets_for_times.)
      def self.milliseconds(timestamp)
        case timestamp
        when nil then nil
        when Integer then timestamp
        when Time then (timestamp.to_r * 1000).floor
        else raise ArgumentError, "timestamp must be an Integer (ms), a Time or nil (got #{timestamp.class})"
        end
      end

      def self.build_headers(headers)
        pairs = case headers
        when nil then []
        when Hash then headers.to_a
        when Array then headers
        else raise ArgumentError, "headers must be a Hash or an Array of [key, value] pairs (got #{headers.class})"
        end
        pairs.map do |pair|
          unless pair.is_a?(Array) && pair.size == 2 && (pair[0].is_a?(String) || pair[0].is_a?(Symbol)) &&
              (pair[1].nil? || pair[1].is_a?(String))
            raise ArgumentError, "invalid header #{pair.inspect}: expected [String key, String or nil value]"
          end
          [pair[0].to_s.dup.freeze, pair[1]&.b&.freeze].freeze
        end
      end
      private_class_method :build_headers

      # {header key => value}; when a key repeats, the last value wins. `headers` keeps every pair.
      def headers_hash = headers.to_h

      def topic_partition = TopicPartition.new(topic, partition)

      # The record's timestamp as a Time, nil when it has none (nil or negative).
      def time = timestamp.is_a?(Integer) && timestamp >= 0 ? Time.at(Rational(timestamp, 1000)) : nil

      # A copy whose key and value went through the given callables (nil keys and values are left alone); the
      # original bytes stay in `raw_key` / `raw_value`. Returns self when both are nil. A deserializer that raises
      # fails with DeserializationError naming topic, partition and offset.
      def deserialize(key_deserializer: nil, value_deserializer: nil)
        return self if key_deserializer.nil? && value_deserializer.nil?
        new_key = deserialize_field(:key, raw_key, key_deserializer)
        new_value = deserialize_field(:value, raw_value, value_deserializer)
        self.class.new(**to_h, key: new_key, value: new_value)
      end

      private

      def deserialize_field(field, bytes, deserializer)
        return bytes if deserializer.nil? || bytes.nil?
        deserializer.call(bytes)
      rescue StandardError => e
        raise DeserializationError.new("#{field}_deserializer raised #{e.class}: #{e.message}", record: self, field: field),
          cause: e
      end
    end

    # What `Consumer#poll` returns and a Processor handler receives: the same class under the shorter name.
    Message = ConsumerRecord
  end
end
