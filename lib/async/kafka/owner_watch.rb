# frozen_string_literal: true

require "async"

module Async
  module Kafka
    # Detects that the task which created a client is gone. The client's fibers are transient (so a forgotten
    # `close` does not keep a `Sync` block alive), and async moves the transient children of a finished or
    # stopped task up to its parent instead of stopping them: without a check they would keep fetching, producing
    # and heartbeating for a client nobody can reach any more. The watch is one transient fiber that wakes every
    # `interval` seconds and calls the block once when its parent is no longer `owner`.
    module OwnerWatch
      def self.start(owner, interval:, annotation:, &on_orphan)
        owner.async(transient: true, annotation: annotation) do
          loop do
            sleep(interval)
            next if Async::Task.current.parent.equal?(owner)
            on_orphan.call
            break
          end
        end
      end
    end
  end
end
