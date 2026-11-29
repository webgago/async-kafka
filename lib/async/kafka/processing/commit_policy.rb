# frozen_string_literal: true

module Async
  module Kafka
    module Processing
      MONOTONIC_CLOCK = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}

      # When the processor should commit. The processor reports every resolved message (`resolved`), asks `due?`
      # and sleeps `wait_time` seconds (nil: until the next report); it calls `committed!` when it starts a commit,
      # so messages resolved while that commit is in flight count towards the next one. `force!` makes the next
      # `due?` true (shutdown, revoke). Both policies take the clock as a lambda so tests can move time.
      class CommitPolicy
        def self.build(mode, interval:, threshold:, clock: MONOTONIC_CLOCK)
          case mode
          when :batch then BatchCommit.new(interval: interval, threshold: threshold, clock: clock)
          when :message then MessageCommit.new
          else raise ConfigError, "commit must be :batch or :message (got #{mode.inspect})"
          end
        end

        attr_reader :pending

        def initialize
          @pending = 0
          @forced = false
        end

        def resolved(count = 1) = (@pending += count)
        def force! = (@forced = true)
        def forced? = @forced

        def committed!
          @pending = 0
          @forced = false
        end
      end

      # `commit: :batch`: commit when `threshold` messages were resolved since the last commit, or `interval`
      # seconds after the first of them, whichever comes first.
      class BatchCommit < CommitPolicy
        attr_reader :interval, :threshold

        def initialize(interval:, threshold:, clock: MONOTONIC_CLOCK)
          super()
          @interval = interval
          @threshold = threshold
          @clock = clock
          @since = nil
        end

        def mode = :batch

        def resolved(count = 1)
          @since ||= @clock.call
          super
        end

        def due?
          return true if @forced
          return false if @pending.zero?
          @pending >= @threshold || @clock.call - @since >= @interval
        end

        def wait_time
          return 0 if @forced
          return nil if @pending.zero?
          [@since + @interval - @clock.call, 0].max
        end

        def committed!
          super
          @since = nil
        end
      end

      # `commit: :message`: commit as soon as anything was resolved; never wait on a timer. Messages that finish
      # while a commit is in flight are covered by the next commit (one request in flight, latest watermark wins).
      class MessageCommit < CommitPolicy
        def mode = :message
        def due? = @forced || @pending.positive?
        def wait_time = (@forced ? 0 : nil)
      end
    end
  end
end
