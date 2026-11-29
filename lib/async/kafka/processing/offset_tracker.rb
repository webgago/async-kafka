# frozen_string_literal: true

module Async
  module Kafka
    module Processing
      # Which of the offsets handed to the handlers are finished, for one partition. Pure data, no I/O.
      #
      # Offsets are reported in the order they are delivered (`delivered`), and marked as they finish, in any order
      # (`done`, `skip`) or never (`fail`). `watermark` is the next offset a commit may store: the lowest delivered
      # offset that is not done, or one past the last delivered offset when everything is. Only delivered offsets
      # count, so holes in the log (compaction, transaction markers, aborted records) never hold the watermark back,
      # and a failed or unfinished offset holds it for good, however many later ones are done.
      class OffsetTracker
        attr_reader :tp, :first, :last

        def initialize(tp)
          @tp = tp
          @offsets = []
          @head = 0
          @state = {}
          @first = nil
          @last = nil
          @watermark = nil
          @failed = 0
          @pending = 0
        end

        # Offsets must be delivered in increasing order (a partition's records come in offset order).
        def delivered(offset)
          unless @last.nil? || offset > @last
            raise ArgumentError, "offset #{offset} of #{tp.join("-")} delivered after offset #{@last}: " \
              "offsets must increase (do not seek a consumer that a processor owns)"
          end
          @first ||= offset
          # everything before was finished: the watermark moves to the new offset (the gap holds no delivered record)
          @watermark = offset if @head == @offsets.size
          @last = offset
          @offsets << offset
          @state[offset] = :pending
          @pending += 1
          self
        end

        # The next offset to commit (nil before the first delivery).
        def watermark = @watermark

        # Something finished contiguously, so the watermark is past the first delivered offset.
        def advanced? = !@first.nil? && @watermark > @first

        # Delivered and not finished yet (running, queued or failed).
        def pending = @pending

        # Delivered offsets the watermark has not passed yet: the pending ones plus the finished ones stuck behind
        # a pending (or failed) offset. This is what the tracker keeps in memory.
        def outstanding = @offsets.size - @head

        def failed? = @failed.positive?
        def empty? = @last.nil?

        # The offset finished successfully. Returns true when the watermark moved.
        def done(offset)
          mark(offset, :done)
          advance
        end
        alias_method :skip, :done

        # The offset failed for good: nothing at or above it is ever committed through this tracker.
        def fail(offset)
          mark(offset, :failed)
          @failed += 1
          false
        end

        private

        def mark(offset, state)
          unless @state[offset] == :pending
            raise ArgumentError, "offset #{offset} of #{tp.join("-")} was not delivered or is already finished"
          end
          @state[offset] = state
          @pending -= 1
        end

        def advance
          before = @watermark
          while @head < @offsets.size && @state[@offsets[@head]] == :done
            @state.delete(@offsets[@head])
            @head += 1
          end
          compact if @head >= 1024 && @head * 2 >= @offsets.size
          @watermark = @head < @offsets.size ? @offsets[@head] : @last + 1
          @watermark != before
        end

        def compact
          @offsets = @offsets.drop(@head)
          @head = 0
        end
      end
    end
  end
end
