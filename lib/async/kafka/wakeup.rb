# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "waiting"

module Async
  module Kafka
    # A level-triggered wake-up flag for one waiting fiber: `set` before `wait` is not lost (a plain Condition
    # would lose it). Shared by the producer and consumer fibers.
    class Wakeup
      def initialize
        @condition = Async::Condition.new
        @set = false
      end

      def set
        @set = true
        @condition.signal
      end

      # Blocks the calling fiber until `set` was called (or `timeout` seconds passed), then clears the flag.
      def wait(timeout = nil)
        return if Waiting.wait(@condition, timeout) {@set}
        Async::Task.current.yield if timeout <= 0 # a timeout of zero: let the other fibers run before the caller loops again
      ensure
        @set = false
      end
    end

    # Version counter plus broadcast, for any number of waiters (poll callers): `wait(seen)` returns as soon as
    # `version` differs from `seen`, so a `notify` between reading the version and waiting is never lost.
    class Notifier
      attr_reader :version

      def initialize
        @condition = Async::Condition.new
        @version = 0
      end

      def notify
        @version += 1
        @condition.signal
      end

      # Returns true when notified, false on timeout.
      def wait(seen, timeout = nil)
        Waiting.wait(@condition, timeout) {@version != seen}
      end
    end
  end
end
