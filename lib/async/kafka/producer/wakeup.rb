# frozen_string_literal: true

require "async"
require "async/condition"

module Async
  module Kafka
    class Producer
      # A level-triggered wake-up flag: `set` before `wait` is not lost (a plain Condition would lose it).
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
    end
  end
end
