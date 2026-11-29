# frozen_string_literal: true

require_relative "../errors"
require_relative "../topic_partition"
require_relative "accumulator"
require_relative "batch"

module Async
  module Kafka
    class Producer
      INT64_MAX = 2**63 - 1

      # One record as `produce` receives it, validated and serialized: key and value as frozen Strings (or
      # nil), headers as frozen [String key, String or nil value] pairs, the timestamp in milliseconds, the
      # explicit partition (or nil) and `size`, the upper bound of its encoded size inside a batch. Building one
      # touches neither the buffer nor the broker, so `produce_many` can check every record before it buffers any.
      RecordInput = Data.define(:topic, :key, :value, :headers, :timestamp, :partition, :size) do
        # Raises ArgumentError (bad input; the serializers' errors included) or MessageTooLargeError.
        def self.build(config, topic, value, key:, partition:, headers:, timestamp:)
          key = bytes_arg(:key, serialize(:key, config.key_serializer, key))
          value = bytes_arg(:value, serialize(:value, config.value_serializer, value))
          pairs = normalize_headers(headers)
          timestamp = normalize_timestamp(timestamp)
          partition = validate_partition(partition)
          size = Accumulator.record_size(key, value, pairs)
          if size + Batch::OVERHEAD > config.max_message_bytes
            raise MessageTooLargeError, "record for topic #{topic.inspect} needs up to #{size + Batch::OVERHEAD} bytes " \
              "in a batch, more than the limit of #{config.max_message_bytes} (max_message_bytes)"
          end
          if size > config.max_buffered_bytes
            raise MessageTooLargeError, "record for topic #{topic.inspect} needs up to #{size} bytes, more than " \
              "max_buffered_bytes (#{config.max_buffered_bytes})"
          end
          new(topic: topic, key: key, value: value, headers: pairs, timestamp: timestamp, partition: partition, size: size)
        end

        def self.validate_topic!(topic)
          unless topic.is_a?(String) && TopicPartition::TOPIC_NAME.match?(topic) && topic != "." && topic != ".."
            raise ArgumentError, "invalid topic name #{topic.inspect} (1-249 characters of a-z A-Z 0-9 . _ -)"
          end
        end

        def self.serialize(name, serializer, value)
          return value if serializer.nil? || value.nil?
          serializer.call(value)
        rescue StandardError => e
          raise ArgumentError, "#{name}_serializer raised #{e.class}: #{e.message}"
        end

        def self.bytes_arg(name, value)
          return nil if value.nil?
          unless value.is_a?(String)
            hint = name == :key || name == :value ? "; pass #{name}_serializer: to produce other objects" : ""
            raise ArgumentError, "#{name} must be a String or nil (got #{value.class})#{hint}"
          end
          value.frozen? ? value : value.dup.freeze
        end

        def self.normalize_headers(headers)
          return [].freeze if headers.nil?
          pairs = case headers
          when Hash then headers.to_a
          when Array then headers
          else raise ArgumentError, "headers must be a Hash or an Array of [key, value] pairs (got #{headers.class})"
          end
          pairs.map do |pair|
            key, value = pair
            unless pair.is_a?(Array) && pair.size == 2 && (key.is_a?(String) || key.is_a?(Symbol))
              raise ArgumentError, "invalid header #{pair.inspect}: expected [String key, String or nil value]"
            end
            [header_key(key), bytes_arg("header #{key}", value)].freeze
          end.freeze
        end

        # Header keys go out as UTF-8 (the Java client's Strings are), so transcode here: the size estimate then
        # counts the real bytes and a key that cannot be converted fails this call instead of the sender fiber.
        def self.header_key(key)
          key = key.to_s
          return key.dup.freeze if key.encoding == Encoding::UTF_8 || key.encoding == Encoding::BINARY
          key.encode(Encoding::UTF_8).freeze
        rescue EncodingError => e
          raise ArgumentError, "header key #{key.inspect} cannot be converted to UTF-8: #{e.message}"
        end

        def self.normalize_timestamp(timestamp)
          ms = case timestamp
          when nil then return Process.clock_gettime(Process::CLOCK_REALTIME, :millisecond)
          when Integer then timestamp
          when Time then (timestamp.to_r * 1000).floor
          else raise ArgumentError, "timestamp must be an Integer (ms), a Time or nil (got #{timestamp.class})"
          end
          # Java's ProducerRecord rejects negative timestamps; the protocol field is a signed 64-bit integer.
          raise ArgumentError, "timestamp must be between 0 and #{INT64_MAX} milliseconds (got #{ms})" unless ms.between?(0, INT64_MAX)
          ms
        end

        def self.validate_partition(partition)
          return nil if partition.nil?
          unless partition.is_a?(Integer) && partition >= 0
            raise ArgumentError, "partition must be a non-negative Integer or nil (got #{partition.inspect})"
          end
          partition
        end

        private_class_method :serialize, :bytes_arg, :normalize_headers, :header_key, :normalize_timestamp,
          :validate_partition
      end
    end
  end
end
