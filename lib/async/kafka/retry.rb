# frozen_string_literal: true

require_relative "errors"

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
