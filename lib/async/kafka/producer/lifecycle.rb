# frozen_string_literal: true

require_relative "../client_lifecycle"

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
      # `done!` marks the end of the shutdown, which closers that arrive later wait for (`wait_done`). That latch is
      # the ClientLifecycle::CloseLatch behind `close_once` (the Producer passes its own in), so "closing has
      # started" and "the shutdown is done" are kept in one place and not twice.
      class Lifecycle
        TRANSITIONS = {
          open: %i[closing closed failed],
          failed: %i[closing closed],
          closing: %i[closed],
          closed: []
        }.freeze

        attr_reader :state, :error

        def initialize(latch = ClientLifecycle::CloseLatch.new)
          @state = :open
          @error = nil
          @latch = latch
        end

        def open? = @state == :open
        def closed? = @state == :closed
        # close was called (or the producer was stopped): no new records.
        def shutting_down? = @state == :closing || @state == :closed
        def done? = @latch.done?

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

        def done! = @latch.finish!

        def wait_done = @latch.wait
      end
    end
  end
end
