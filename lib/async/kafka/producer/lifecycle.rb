# frozen_string_literal: true

require "async/condition"

module Async
  module Kafka
    class Producer
      # Where a producer is in its life, as one value:
      #
      #   :open -> :closing -> :closed        (close: flushing, then shutdown started)
      #   :open -> :failed -> :closing -> :closed   (a fatal error; close still shuts the fibers down)
      #   :open | :failed -> :closed          (stopped from outside, e.g. the reactor ended)
      #
      # `error` is the fatal error, kept once set (also after the producer moved on to :closing/:closed).
      # `done!` marks the end of the shutdown, which closers that arrive later wait for (`wait_done`).
      class Lifecycle
        TRANSITIONS = {
          open: %i[closing closed failed],
          failed: %i[closing closed],
          closing: %i[closed],
          closed: []
        }.freeze

        attr_reader :state, :error

        def initialize
          @state = :open
          @error = nil
          @done = false
          @signal = Async::Condition.new
        end

        def open? = @state == :open
        def closed? = @state == :closed
        # close was called (or the producer was stopped): no new records.
        def shutting_down? = @state == :closing || @state == :closed
        def done? = @done

        # Raises ArgumentError for a move the table does not allow.
        def transition!(to)
          raise ArgumentError, "illegal producer transition #{@state} -> #{to}" unless TRANSITIONS.fetch(@state).include?(to)
          @state = to
        end

        # Records the fatal error (the first one wins); an :open producer becomes :failed. Returns false when
        # an error was already recorded.
        def fail!(error)
          return false if @error
          @error = error
          transition!(:failed) if open?
          true
        end

        def done!
          @done = true
          @signal.signal
        end

        def wait_done
          @signal.wait until @done
        end
      end
    end
  end
end
