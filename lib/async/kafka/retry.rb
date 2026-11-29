# frozen_string_literal: true

require_relative "errors"
require_relative "deadline"

module Async
  module Kafka
    # Retries a block on retriable errors with exponential backoff and jitter.
    #
    #   Retry.run(retries: 5, deadline: 30) {|attempt| client.fetch_something}
    #
    # Only errors that answer `retriable?` with true are retried (see Error); with `idempotent: true`
    # errors that answer `maybe_delivered?` (a connection that failed after the request was sent) are
    # retried as well. Programmer errors are never retried. The last error is re-raised, annotated with
    # `retry_attempts`. Clock, sleep and randomness are injectable for deterministic tests.
    module Retry
      NEVER_RETRIED = [NoMethodError, NameError, ArgumentError, TypeError].freeze
      MONOTONIC_CLOCK = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}
      SLEEPER = ->(seconds) {sleep(seconds)}

      # Delays between attempts: jittered exponential backoff, built once from the retry settings of an object and
      # shared by all its retry loops. Same arithmetic as Retry.backoff (which it delegates to); the random source
      # is injectable for deterministic tests.
      #
      #   backoff = Retry::Backoff.from(settings)   # settings answer retry_backoff, retry_backoff_max and random
      #   sleep(backoff.delay(attempt))             # attempt is 1-based
      class Backoff
        MULTIPLIER = 2
        JITTER = 0.2

        attr_reader :initial, :maximum, :multiplier, :jitter

        def self.from(settings, **options)
          new(initial: settings.retry_backoff, maximum: settings.retry_backoff_max, random: settings.random, **options)
        end

        def initialize(initial:, maximum:, multiplier: MULTIPLIER, jitter: JITTER, random: Random)
          @initial = initial
          @maximum = maximum
          @multiplier = multiplier
          @jitter = jitter
          @random = random
        end

        # Delay before retry number `attempt` (1-based).
        def delay(attempt) = Retry.backoff(attempt, @initial, @maximum, @multiplier, @jitter, @random)
      end

      # Raised inside an `until_deadline` block to say "not done, try again" when no exception of its own
      # describes it (a partial result, a retriable answer that was not raised). `error`, when given, is what is
      # reported if time runs out. Not a StandardError: nothing between the block and the loop can swallow it.
      class Again < Exception # rubocop:disable Lint/InheritException
        attr_reader :error

        def initialize(error = nil)
          @error = error
          super("try again")
        end
      end

      # Added to the exception that Retry.run re-raises.
      module Annotation
        attr_accessor :retry_attempts
      end

      # `retries` is the number of retries after the first attempt; `deadline` is in seconds from the first
      # attempt. `on_retry` is called as on_retry.call(error, attempt, delay) before each sleep (a good
      # place to refresh metadata).
      def self.run(retries: 5, initial_backoff: 0.25, max_backoff: 5, multiplier: 2, jitter: 0.2, deadline: nil,
        idempotent: false, clock: MONOTONIC_CLOCK, sleeper: SLEEPER, random: Random, on_retry: nil)
        limit = deadline && clock.call + deadline
        attempt = 0
        begin
          attempt += 1
          yield attempt
        rescue => error
          raise annotate(error, attempt) unless retryable?(error, idempotent) && attempt <= retries
          delay = backoff(attempt, initial_backoff, max_backoff, multiplier, jitter, random)
          raise annotate(error, attempt) if limit && clock.call + delay > limit
          # The callback (often a metadata refresh) and the sleep can be slow; do not sleep past the deadline or
          # start an attempt after it.
          on_retry&.call(error, attempt, delay)
          raise annotate(error, attempt) if limit && clock.call + delay > limit
          sleeper.call(delay)
          raise annotate(error, attempt) if limit && clock.call > limit
          retry
        end
      end

      # Loops over the block until it returns, sleeping `backoff.delay(attempt)` between attempts, for a loop that
      # owns its deadline and its error policy (Retry.run, in contrast, has a fixed retry count, a fixed policy and
      # annotates errors). `deadline` is an absolute time on `clock`; nil never expires. The first attempt always
      # runs. The block gets (attempt, last_error): the 1-based attempt number and what the previous attempt failed
      # with (nil at first); the value it returns is the value of the loop.
      #
      # A StandardError that the block raises is passed to `classify.call(error, attempt)`, which answers:
      # * :retry      sleep, then try again (error becomes `last_error`);
      # * :retry_now  try again without sleeping and without `on_retry`;
      # * :raise      raise the error as it is;
      # * :timeout    treat it as the end of time right now (the error itself is not remembered: `timeout` is given
      #               the error of the attempt before).
      # A block that has no error to raise (but is not done) raises Retry::Again, optionally with the error to
      # remember; Again is always retried like :retry.
      #
      # Time is up when the next sleep would end after the deadline, when `on_retry` (called as (error, attempt,
      # delay) before each sleep, a good place for a metadata refresh) used the remaining time, or when the sleep
      # itself overran it: the loop never sleeps past the deadline and never starts an attempt after it. It then raises
      # `timeout.call(last_error)`; by default `last_error`, or Deadline::Exceeded when there was none.
      def self.until_deadline(deadline, backoff:, classify:, timeout: nil, on_retry: nil, clock: MONOTONIC_CLOCK,
        sleeper: SLEEPER)
        timeout ||= ->(last_error) {last_error || Deadline::Exceeded.new("deadline exceeded after the last attempt")}
        attempt = 0
        last_error = nil
        loop do
          attempt += 1
          begin
            return yield(attempt, last_error)
          rescue Again => again
            last_error = again.error
            verdict = :retry
          rescue StandardError => error
            verdict = classify.call(error, attempt)
            raise unless verdict != :raise
            raise timeout.call(last_error) if verdict == :timeout
            last_error = error
            raise ArgumentError, "classify answered #{verdict.inspect}, not :retry, :retry_now, :raise or :timeout" unless
              %i[retry retry_now].include?(verdict)
          end
          next if verdict == :retry_now
          delay = backoff.delay(attempt)
          raise timeout.call(last_error) if deadline && clock.call + delay > deadline
          on_retry&.call(last_error, attempt, delay)
          raise timeout.call(last_error) if deadline && clock.call + delay > deadline
          sleeper.call(delay)
          raise timeout.call(last_error) if deadline && clock.call >= deadline
        end
      end

      # The usual `classify` of `until_deadline`: retry the library's transient errors (see Error#transient?),
      # raise everything else.
      TRANSIENT = ->(error, _attempt) {error.is_a?(Error) && error.transient? ? :retry : :raise}

      # Whether `error` says it is worth another attempt. Only the library's own errors answer `retriable?`; any
      # other StandardError (a custom socket_factory raising RuntimeError, ...) is not retriable and never raises
      # NoMethodError when asked.
      def self.retriable_error?(error) = error.respond_to?(:retriable?) && error.retriable?

      def self.retryable?(error, idempotent)
        return false if NEVER_RETRIED.any? {|klass| error.is_a?(klass)}
        return true if retriable_error?(error)
        idempotent && error.respond_to?(:maybe_delivered?) && error.maybe_delivered?
      end

      # Delay before retry number `attempt` (1-based): initial * multiplier^(attempt-1), capped, +/- jitter.
      def self.backoff(attempt, initial, maximum, multiplier, jitter, random = Random)
        base = [initial * (multiplier**(attempt - 1)), maximum].min
        return base if jitter.zero?
        base * (1 + (random.rand * 2 - 1) * jitter)
      end

      def self.annotate(error, attempts)
        error.extend(Annotation) unless error.frozen? || error.is_a?(Annotation)
        error.retry_attempts = attempts if error.is_a?(Annotation)
        error
      end
      private_class_method :annotate
    end
  end
end
