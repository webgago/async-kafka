# frozen_string_literal: true

require "async"
require "async/condition"

module Async
  module Kafka
    # The broker-side result of one record. `offset` is -1 when it is unknown (acks=0, or a retried batch the
    # broker had already stored and answered with DUPLICATE_SEQUENCE_NUMBER); `timestamp` is in milliseconds
    # (the log append time when the topic uses it, else the record's own create time).
    DeliveryReport = Data.define(:topic, :partition, :offset, :timestamp)

    # What `Producer#produce` returns: settles exactly once, with a DeliveryReport or an error.
    class DeliveryHandle
      class Expired < StandardError; end
      private_constant :Expired

      attr_reader :topic, :partition, :report, :error

      def initialize(topic, partition)
        @topic = topic
        @partition = partition
        @done = false
        @condition = nil
      end

      def done? = @done
      def succeeded? = @done && @error.nil?
      def failed? = @done && !@error.nil?

      # Blocks the calling fiber until the record is delivered; returns the DeliveryReport or raises the
      # delivery error (a KafkaError, DeliveryTimeoutError, ProducerClosedError, ...). `timeout` only bounds
      # this wait (WaitTimeoutError); the record stays in flight.
      def wait(timeout: nil)
        unless @done
          condition = (@condition ||= Async::Condition.new)
          begin
            if timeout
              Async::Task.current.with_timeout(timeout, Expired) {condition.wait until @done}
            else
              condition.wait until @done
            end
          rescue Expired
            raise WaitTimeoutError, "record for #{@topic}-#{@partition} was not delivered within #{timeout}s"
          end
        end
        raise @error if @error
        @report
      end

      # Internal: first settle wins; returns whether this call settled the handle.
      def settle(report: nil, error: nil)
        return false if @done
        @report = report
        @error = error
        @done = true
        @condition&.signal
        true
      end
    end
  end
end
