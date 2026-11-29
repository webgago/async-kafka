# frozen_string_literal: true

require "async"
require "async/condition"

module Async
  module Kafka
    # The one timed wait on a condition: blocks the calling fiber until a predicate holds or a timeout passes.
    module Waiting
      # What the timer injects into the waiting fiber. It is deliberately not a StandardError (an `ensure` still
      # runs, but a `rescue StandardError` in between cannot swallow it), like Deadline::Expired. Each wait tags
      # its timer with a token, so a wait only takes its own expiry and lets an enclosing timer's one unwind.
      class Expired < Exception # rubocop:disable Lint/InheritException
        attr_reader :token

        def initialize(token = nil)
          @token = token
          super("wait expired")
        end
      end
      private_constant :Expired

      # Waits on `condition` (anything with `#wait`, signalled by whoever changes the state) until the block
      # returns true. Returns true then, false when `timeout` seconds passed first (the predicate is checked once
      # more at expiry, so a change that raced the timer still counts). The block is checked before waiting, and
      # again after every wake-up, so a signal sent before the wait started is not lost and a spurious wake-up
      # just waits again. A nil timeout waits for as long as it takes; a timeout of zero or less never waits.
      # Cancelling the fiber (Async::Stop) propagates untouched.
      def self.wait(condition, timeout = nil)
        return true if yield
        return false if timeout && timeout <= 0
        unless timeout
          condition.wait until yield
          return true
        end
        token = Object.new
        begin
          Async::Task.current.with_timeout(timeout, Expired, token) {condition.wait until yield}
          true
        rescue Expired => e
          raise unless e.token.equal?(token)
          yield ? true : false
        end
      end
    end
  end
end
