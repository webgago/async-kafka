# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "errors"
require_relative "waiting"

module Async
  module Kafka
    # One piece of work in progress that any number of fibers wait for: the worker calls `finish` with the value
    # or the error, every waiter gets it (the error is re-raised in each). The owner keeps the current flight in
    # a variable and clears it when the work ends. `key` is whatever the owner needs to tell what the flight
    # covers (the Cluster stores the topics being refreshed).
    class SingleFlight
      attr_reader :key

      def initialize(key = nil)
        @key = key
        @condition = Async::Condition.new
        @done = false
        @value = nil
        @error = nil
      end

      def done? = @done

      # Blocks until `finish`, then returns the value or raises the error. After `timeout` seconds the block
      # is called (it is expected to raise; without one it is a WaitTimeoutError); the work itself carries on.
      # Cancelling the waiter only stops its waiting.
      def wait(timeout = nil)
        unless Waiting.wait(@condition, timeout) {@done}
          return yield if block_given?
          raise WaitTimeoutError, "still waiting after #{timeout}s"
        end
        raise @error if @error
        @value
      end

      # The first call wins; later ones are ignored.
      def finish(value: nil, error: nil)
        return false if @done
        @value = value
        @error = error
        @done = true
        @condition.signal
        true
      end
    end
  end
end
