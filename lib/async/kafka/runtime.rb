# frozen_string_literal: true

require "console"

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
    Runtime = Data.define(:logger, :clock, :random)

    class Runtime
      # Seconds on the monotonic clock: the one default clock of the library.
      CLOCK = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}
      LOGGER = Console
      RANDOM = Random

      def initialize(logger: LOGGER, clock: CLOCK, random: RANDOM) = super

      DEFAULT = new.freeze

      def self.default = DEFAULT

      # The runtime for the `logger:`, `clock:` and `random:` among `options` (a resolved options Hash, the others
      # are ignored); a missing or nil one takes the default.
      def self.from(options)
        new(logger: options[:logger] || LOGGER, clock: options[:clock] || CLOCK, random: options[:random] || RANDOM)
      end

      def now = clock.call
    end
  end
end
