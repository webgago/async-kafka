# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "../waiting"

module Async
  module Kafka
    # The broker-side result of one record. `offset` is -1 when it is unknown (acks=0, or a retried batch the
    # broker had already stored and answered with DUPLICATE_SEQUENCE_NUMBER); `timestamp` is in milliseconds
    # (the log append time when the topic uses it, else the record's own create time).
    DeliveryReport = Data.define(:topic, :partition, :offset, :timestamp)

    # What `Producer#produce` returns: settles exactly once, with a DeliveryReport or an error.
    class DeliveryHandle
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
          Waiting.wait(@condition ||= Async::Condition.new, timeout) {@done} or
            raise WaitTimeoutError, "record for #{@topic}-#{@partition} was not delivered within #{timeout}s"
        end
        raise @error if @error
        @report
      end

      # Waits for every handle of `handles` (an Enumerable of DeliveryHandle, e.g. what `produce_many` returns) and
      # returns their DeliveryReports in the order of the handles. `timeout` is one budget for the whole wait, not
      # per handle; when it passes before all are settled it raises WaitTimeoutError (the records stay in flight).
      # It always waits until every handle has settled before raising a delivery error, so nothing is left
      # unobserved: if some failed, it then raises the error of the first failed handle in the order given (the
      # others are in their handles: `failed?`, `error`). An empty list returns [].
      def self.wait_all(handles, timeout: nil)
        handles = handles.to_a
        bad = handles.reject {|handle| handle.is_a?(DeliveryHandle)}.first
        raise ArgumentError, "wait_all takes DeliveryHandles (got #{bad.class})" if bad
        deadline = timeout && Producer::MONOTONIC_CLOCK.call + timeout
        handles.each do |handle|
          left = deadline && deadline - Producer::MONOTONIC_CLOCK.call
          handle.wait_settled(left) or
            raise WaitTimeoutError, "#{handles.count {|h| !h.done?}} of #{handles.size} records were not delivered within #{timeout}s"
        end
        failed = handles.find(&:failed?)
        raise failed.error if failed
        handles.map(&:report)
      end

      # @api private -- waits until settled (true) or `timeout` seconds passed (false); never raises the error.
      def wait_settled(timeout)
        return true if @done
        Waiting.wait(@condition ||= Async::Condition.new, timeout) {@done}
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
