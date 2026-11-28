# frozen_string_literal: true

require "async"
require "async/condition"

module Async
  module Kafka
    # A level-triggered wake-up flag for one waiting fiber: `set` before `wait` is not lost (a plain Condition
    # would lose it). Shared by the producer and consumer fibers.
    class Wakeup
      class Expired < StandardError; end
      private_constant :Expired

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
        until @set
          if timeout && timeout <= 0
            Async::Task.current.yield # let the other fibers run before looping again
            return
          end
          if timeout
            begin
              Async::Task.current.with_timeout(timeout, Expired) {@condition.wait}
            rescue Expired
              return
            end
          else
            @condition.wait
          end
        end
      ensure
        @set = false
      end
    end

    # Version counter plus broadcast, for any number of waiters (poll callers): `wait(seen)` returns as soon as
    # `version` differs from `seen`, so a `notify` between reading the version and waiting is never lost.
    class Notifier
      class Expired < StandardError; end
      private_constant :Expired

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
        while @version == seen
          return false if timeout && timeout <= 0
          begin
            if timeout
              Async::Task.current.with_timeout(timeout, Expired) {@condition.wait}
            else
              @condition.wait
            end
          rescue Expired
            return @version != seen
          end
        end
        true
      end
    end
  end
end
