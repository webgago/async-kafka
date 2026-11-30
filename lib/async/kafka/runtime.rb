# frozen_string_literal: true

require "console"

require_relative "instrumentation"

module Async
  module Kafka
    # The three things a client takes from its surroundings, so tests (and applications) can replace them: where
    # log lines go (`logger`, anything with Console's warn/info/debug/error methods), what time it is (`clock`, a
    # callable returning monotonic seconds) and where randomness comes from (`random`, an object answering `rand`;
    # it jitters the retry backoff).
    #
    # A Producer, Consumer, Processor or Cluster builds one Runtime from its `logger:`, `clock:` and `random:`
    # options and hands it to everything it creates; nothing below that reads Console or the system clock
    # directly. The defaults live here and nowhere else: Console, the monotonic clock and Random.
    #
    # A client that builds its own Cluster passes it its Runtime. A client given a shared `cluster:` keeps its own
    # Runtime for what it creates itself (its fibers, accumulator, fetcher, member, ...), while the connections, the
    # metadata tracker and the metadata ages of that cluster keep using the Runtime the cluster was created with.
    #
    # It also carries the `instrumenter` (nil unless `instrumentation:` was given, see Instrumentation): the callable
    # `(event, payload)` that every component reports its events to.
    Runtime = Data.define(:logger, :clock, :random, :instrumenter)

    class Runtime
      # Seconds on the monotonic clock: the one default clock of the library.
      CLOCK = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}
      LOGGER = Console
      RANDOM = Random

      def initialize(logger: LOGGER, clock: CLOCK, random: RANDOM, instrumenter: nil) = super

      DEFAULT = new.freeze

      def self.default = DEFAULT

      # The runtime for the `logger:`, `clock:`, `random:` and `instrumentation:` among `options` (a resolved options
      # Hash, the others are ignored); a missing or nil one takes the default (no instrumentation).
      def self.from(options)
        logger = options[:logger] || LOGGER
        new(logger: logger, clock: options[:clock] || CLOCK, random: options[:random] || RANDOM,
          instrumenter: Instrumentation.build(options[:instrumentation], logger))
      end

      def now = clock.call

      # Reports an event: the block builds the payload and runs only when there is an instrumenter, so without one
      # this costs a method call and allocates nothing.
      def instrument(event)
        (receiver = instrumenter) && receiver.call(event, yield)
      end
    end
  end
end
