# frozen_string_literal: true

require "async"
require "async/condition"

module Async
  module Kafka
    class Consumer
      module Group
        # The result of an asynchronous commit (`commit(sync: false)`). Never raises by itself; `wait` does.
        class CommitHandle
          class Expired < StandardError; end
          private_constant :Expired

          def initialize
            @condition = Async::Condition.new
            @done = false
            @offsets = nil
            @error = nil
          end

          def done? = @done
          def failed? = @done && !@error.nil?

          # The error the commit failed with (nil while pending or when it succeeded).
          attr_reader :error

          # The offsets that were stored ({tp => offset}); nil until done or when it failed.
          attr_reader :offsets

          # Blocks the calling fiber until the commit finished (or `timeout` seconds passed: WaitTimeoutError), then
          # returns the stored offsets or raises the commit's error.
          def wait(timeout = nil)
            unless @done
              if timeout
                begin
                  Async::Task.current.with_timeout(timeout, Expired) {@condition.wait until @done}
                rescue Expired
                  raise WaitTimeoutError, "the commit did not finish within #{timeout}s"
                end
              else
                @condition.wait until @done
              end
            end
            raise @error if @error
            @offsets
          end

          # @api private
          def finish(offsets: nil, error: nil)
            return if @done
            @offsets = offsets
            @error = error
            @done = true
            @condition.signal
          end
        end
      end
    end
  end
end
