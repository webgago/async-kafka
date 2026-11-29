# frozen_string_literal: true

require "async"

require_relative "errors"
require_relative "runtime"

module Async
  module Kafka
    # Absolute deadlines for operations that span several steps (metadata, dial, handshake, wait for a
    # slot, wire time). The caller turns its budget into one monotonic limit when the call starts and
    # wraps each step in `within(remaining)`, so the steps share the budget instead of each taking its own.
    module Deadline
      # Raised when the time is up before or inside a step. Nothing of the caller's request was sent by
      # the step that was cut short, so it is retriable; the connection is not poisoned by it.
      class Exceeded < RequestTimeoutError
        def initialize(message = "deadline exceeded", **) = super(message, request_sent: false, **)
      end

      # What the timer injects into the running fiber. It is deliberately not a StandardError (an `ensure` still
      # runs) so that handlers in between, such as "try the next broker on ConnectionError", cannot swallow
      # it and carry on past the deadline; `within` turns it into Exceeded at its own boundary.
      class Expired < Exception # rubocop:disable Lint/InheritException
      end
      private_constant :Expired

      # Now, on the default monotonic clock. Deadlines bound real timers (`Task#with_timeout`), so they never use an
      # injected clock: a frozen or jumping test clock must not make a step expire early or never.
      def self.now = Runtime::CLOCK.call

      # Runs the block, abandoning it with Exceeded once `remaining` seconds have passed. nil means no limit.
      # An enclosing `within` that expires first is not intercepted; it keeps unwinding to its own boundary.
      #
      # `message` is a String, or a callable that is called with `detail` only when the deadline is missed: a
      # caller on a hot path then builds no diagnostic text for the calls that succeed.
      def self.within(remaining, message = "deadline exceeded", detail = nil)
        return yield if remaining.nil?
        raise Exceeded, text_of(message, detail) if remaining <= 0
        limit = now + remaining
        Async::Task.current.with_timeout(remaining, Expired) {yield}
      rescue Expired
        raise if limit.nil? || now < limit
        raise Exceeded, text_of(message, detail)
      end

      def self.text_of(message, detail) = message.respond_to?(:call) ? message.call(detail) : message
      private_class_method :text_of
    end
  end
end
