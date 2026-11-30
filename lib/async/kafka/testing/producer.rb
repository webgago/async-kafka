# frozen_string_literal: true

require_relative "../errors"
require_relative "../validate"
require_relative "../topic_partition"
require_relative "../producer/delivery"

module Async
  module Kafka
    module Testing
      # One record a Testing::Producer was given. `headers` is an Array of [key, value] pairs (see `headers_hash`),
      # `timestamp` milliseconds since the epoch, `offset` the one the DeliveryReport carried.
      ProducedRecord = Data.define(:topic, :partition, :key, :value, :headers, :timestamp, :offset) do
        def headers_hash = headers.to_h
        def topic_partition = TopicPartition.new(topic, partition)
      end

      # A stand-in for Producer that sends nothing: it keeps what it is given in `records` and settles every
      # DeliveryHandle at once with a DeliveryReport (offsets count up per partition from 0). It has the sending
      # half of the Producer interface: `produce`, `produce_many`, `produce_sync`, `flush`, `close`, `closed?`.
      #
      #   producer = Async::Kafka::Testing::Producer.new
      #   code_under_test(producer)
      #   producer.records("orders").map(&:value)     # => ["a", "b"]
      #   producer.fail_next(Async::Kafka::DeliveryTimeoutError.new("timed out"))   # the next record fails
      #
      # Records without `partition:` go to partition 0 (there is no cluster to choose from). Serializers and
      # partitioners are not applied: the value and key are recorded as given.
      class Producer
        def initialize
          @records = []
          @offsets = Hash.new(0)
          @failures = []
          @closed = false
        end

        # Every record produced so far, in order (all topics), or those of `topic`.
        def records(topic = nil)
          topic ? @records.select {|record| record.topic == topic} : @records.dup
        end

        # Forgets the recorded records (offsets keep counting).
        def clear = (@records.clear; self)

        # The next record that is produced fails with `error` (several calls queue up): its handle is failed and
        # `produce_sync` raises it; nothing is recorded for it.
        def fail_next(error = Error.new("delivery failed (Testing::Producer)"))
          @failures << error
          self
        end

        def closed? = @closed

        def produce(topic, value, key: nil, partition: nil, headers: nil, timestamp: nil, &callback)
          raise ProducerClosedError, "this producer is closed" if @closed
          Validate.topic!(topic)
          partition ||= 0
          unless partition.is_a?(Integer) && partition >= 0
            raise ArgumentError, "partition must be a non-negative Integer (got #{partition.inspect})"
          end
          handle = DeliveryHandle.new(topic, partition)
          if (error = @failures.shift)
            handle.settle(error: error)
          else
            handle.settle(report: record(topic, partition, key, value, headers, timestamp))
          end
          callback&.call(handle)
          handle
        end

        # `records` are Hashes with value: (required) and optionally key:, headers:, timestamp:, partition:.
        def produce_many(topic, records, &callback)
          unless records.is_a?(Array) && records.all?(Hash)
            raise ArgumentError, "records must be an Array of Hashes with value:, key:, headers:, timestamp:, partition:"
          end
          records.map do |record|
            raise ArgumentError, "value: is required (pass value: nil for a tombstone)" unless record.key?(:value)
            produce(topic, record[:value], **record.slice(:key, :headers, :timestamp, :partition), &callback)
          end
        end

        def produce_sync(topic, value, timeout: nil, **options) = produce(topic, value, **options).wait(timeout: timeout)

        def flush(timeout: nil) = nil

        def close(flush: true, timeout: nil, wait_callbacks: true) = (@closed = true; self)

        private

        def record(topic, partition, key, value, headers, timestamp)
          tp = TopicPartition.new(topic, partition)
          offset = @offsets[tp]
          @offsets[tp] += 1
          millis = ConsumerRecord.milliseconds(timestamp) || (Time.now.to_r * 1000).floor
          pairs = headers.to_a.map {|k, v| [k.to_s.freeze, v&.b&.freeze].freeze}
          @records << ProducedRecord.new(topic: topic, partition: partition, key: key, value: value, headers: pairs.freeze,
            timestamp: millis, offset: offset)
          DeliveryReport.new(topic: topic, partition: partition, offset: offset, timestamp: millis)
        end
      end
    end
  end
end
