# frozen_string_literal: true

require "async"

require_relative "errors"
require_relative "cluster"
require_relative "record_batch"
require_relative "consumer/record"
require_relative "consumer/fetcher"

module Async
  module Kafka
    # A fiber-based Kafka consumer with manual partition assignment. It must be created and used inside an Async
    # reactor (`Sync { ... }`).
    #
    #   Sync do
    #     consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092", auto_offset_reset: :earliest)
    #     consumer.assign([["orders", 0], ["orders", 1]])
    #     loop do
    #       consumer.poll(timeout: 1.0).each {|record| puts "#{record.partition}/#{record.offset}: #{record.value}"}
    #     end
    #   ensure
    #     consumer.close
    #   end
    #
    # Fetching happens in fibers owned by the consumer (see Consumer::Fetcher): one per broker, at most one Fetch
    # request outstanding per broker. Fetched records wait in per-partition buffers; a broker stops being asked
    # for more while the buffers are over `max_buffered_bytes` / `max_buffered_records` (a soft bound: a response
    # already on its way is still buffered), so a slow poller cannot make memory grow without limit. `poll` itself
    # only waits on a condition, never on the reactor.
    #
    # Positions: `position(tp)` is the offset of the next record `poll` will return; it moves only when records are
    # handed out (and past offsets that hold no record: transaction markers, aborted or compacted-away records).
    # Without a starting offset (`assign(offsets:)` or `seek`) a partition starts where `auto_offset_reset` says.
    #
    # Errors: a problem with one partition is raised from `poll` and affects only that partition (see
    # Fetcher). Leader changes are handled by refreshing the metadata (once for many partitions) and rerouting.
    # `close` is idempotent, wakes blocked `poll` callers with ConsumerClosedError and may be called from any
    # fiber, including from inside `each_record`.
    class Consumer
      MONOTONIC_CLOCK = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}
      ISOLATION_LEVELS = %i[read_uncommitted read_committed].freeze
      OFFSET_RESETS = %i[earliest latest none].freeze
      MIB = 1024 * 1024
      MAX_OFFSET = 2**63 - 1 # offsets travel as signed int64
      TOPIC_NAME = /\A[a-zA-Z0-9._-]{1,249}\z/

      OffsetAndTimestamp = Offsets::OffsetAndTimestamp

      # @api private -- for the group coordinator of milestone 6b (assign/revoke hooks, committable offsets).
      attr_reader :fetcher, :cluster

      def self.open(**options)
        consumer = new(**options)
        begin
          yield consumer
        ensure
          consumer.close
        end
      end

      # Either `bootstrap_servers:` ("host:port,host:port" or an Array) or an existing `cluster:` (which the
      # consumer then does not close). Unknown options (request_timeout_overhead:, connect_timeout:,
      # metadata_min_age:, socket_factory:, ...) go to the Cluster.
      #
      # isolation_level::           :read_uncommitted (default) or :read_committed (aborted transactions are
      #                             skipped and only records below the last stable offset are returned)
      # auto_offset_reset::         where a partition without a position starts, or restarts after
      #                             OFFSET_OUT_OF_RANGE: :earliest, :latest (default) or :none (raise
      #                             NoOffsetError / OffsetOutOfRangeError from poll instead)
      # fetch_min_bytes, fetch_max_wait::  the broker answers when this many bytes are ready or this many seconds
      #                             passed (fetch_max_wait must be shorter than request_timeout)
      # fetch_max_bytes::           upper bound of one Fetch response (soft: the first batch is always sent)
      # max_partition_fetch_bytes:: per partition and request; also the size at which a partition's own buffer
      #                             counts as full. A batch larger than this makes the consumer ask for more for
      #                             that partition (doubling, up to max(fetch_max_bytes, this)) before it gives up
      #                             with RecordTooLargeError
      # max_buffered_bytes, max_buffered_records::  bounds on decoded records not yet returned by poll. Bytes are
      #                             an estimate: key + value + headers + 128 per record.
      #                             A fetched chunk's bytes count until all its records were returned
      # request_timeout::           seconds for non-fetch requests (ListOffsets)
      # api_timeout::               seconds `beginning_offsets` & co. keep retrying retriable errors
      # retry_backoff, retry_backoff_max::  jittered exponential backoff of failed fetches and lookups
      # metadata_wait::             seconds a partition may stay without a leader (or its topic be unknown) before
      #                             poll raises UnknownTopicOrPartition / LeaderNotAvailable for it
      def initialize(bootstrap_servers: nil, cluster: nil, client_id: "async-kafka-consumer",
        isolation_level: :read_uncommitted, auto_offset_reset: :latest, fetch_min_bytes: 1, fetch_max_wait: 0.5,
        fetch_max_bytes: 50 * MIB, max_partition_fetch_bytes: MIB, max_buffered_bytes: 64 * MIB,
        max_buffered_records: 50_000, request_timeout: 30, api_timeout: 30, retry_backoff: 0.1,
        retry_backoff_max: 1.0, metadata_wait: 60, clock: MONOTONIC_CLOCK, random: Random, **cluster_options)
        unless Async::Task.current?
          raise ReactorRequiredError, "Async::Kafka::Consumer must be created inside an Async reactor (Sync { ... })"
        end
        raise ArgumentError, "pass bootstrap_servers: or cluster:" if bootstrap_servers.nil? && cluster.nil?
        raise ArgumentError, "pass either bootstrap_servers: or cluster:, not both" if bootstrap_servers && cluster

        isolation_level = isolation_level.to_sym if isolation_level.is_a?(String)
        auto_offset_reset = auto_offset_reset.to_sym if auto_offset_reset.is_a?(String)
        unless ISOLATION_LEVELS.include?(isolation_level)
          raise ConfigError, "isolation_level must be :read_uncommitted or :read_committed (got #{isolation_level.inspect})"
        end
        unless OFFSET_RESETS.include?(auto_offset_reset)
          raise ConfigError, "auto_offset_reset must be :earliest, :latest or :none (got #{auto_offset_reset.inspect})"
        end
        positive!(:fetch_min_bytes, fetch_min_bytes, allow_zero: true)
        positive!(:fetch_max_wait, fetch_max_wait, allow_zero: true)
        positive!(:fetch_max_bytes, fetch_max_bytes)
        positive!(:max_partition_fetch_bytes, max_partition_fetch_bytes)
        int32!(:fetch_min_bytes, fetch_min_bytes)
        int32!(:fetch_max_bytes, fetch_max_bytes)
        int32!(:max_partition_fetch_bytes, max_partition_fetch_bytes)
        int32!(:fetch_max_wait, (fetch_max_wait * 1000).round, "fetch_max_wait (in milliseconds)")
        positive!(:max_buffered_bytes, max_buffered_bytes)
        positive!(:max_buffered_records, max_buffered_records)
        positive!(:request_timeout, request_timeout)
        positive!(:api_timeout, api_timeout)
        positive!(:retry_backoff, retry_backoff)
        positive!(:retry_backoff_max, retry_backoff_max)
        positive!(:metadata_wait, metadata_wait, allow_zero: true)
        if fetch_max_wait >= request_timeout
          raise ConfigError, "fetch_max_wait (#{fetch_max_wait}) must be shorter than request_timeout (#{request_timeout})"
        end

        settings = Settings.new(read_committed: isolation_level == :read_committed,
          auto_offset_reset: auto_offset_reset, fetch_min_bytes: fetch_min_bytes, fetch_max_wait: fetch_max_wait,
          fetch_max_bytes: fetch_max_bytes, max_partition_fetch_bytes: max_partition_fetch_bytes,
          max_buffered_bytes: max_buffered_bytes, max_buffered_records: max_buffered_records,
          request_timeout: request_timeout, retry_backoff: retry_backoff, retry_backoff_max: retry_backoff_max,
          metadata_wait: metadata_wait, api_timeout: api_timeout, clock: clock, random: random)

        @owns_cluster = cluster.nil?
        @cluster = cluster || Cluster.new(bootstrap_servers: bootstrap_servers, client_id: client_id, **cluster_options)
        @closed = false
        @fetcher = Fetcher.new(cluster: @cluster, settings: settings, parent: Async::Task.current)
      end

      def closed? = @closed

      # Replaces the assignment with `partitions` ([["topic", 0], ...]). Partitions that stay keep their position
      # and buffered records; new ones start at their entry in `offsets:` ({["topic", 0] => 42}) or where
      # auto_offset_reset says (resolved lazily); removed ones are dropped. Callable at any time, from any fiber.
      def assign(partitions, offsets: nil)
        check_open!
        tps = normalize_all(partitions)
        offsets = (offsets || {}).to_h do |tp, offset|
          tp = normalize_tp(tp)
          raise ArgumentError, "offset for #{tp.join("-")} is not in the assignment" unless tps.include?(tp)
          [tp, validate_offset(offset)]
        end
        @fetcher.assign(tps, offsets)
        self
      end

      # The assigned [topic, partition] pairs, in assignment order.
      def assignment = @fetcher.positions.assignment

      # Makes `offset` the next offset `poll` returns for the partition; buffered and in-flight data is discarded.
      def seek(topic, partition, offset)
        check_open!
        @fetcher.seek(normalize_tp([topic, partition]), validate_offset(offset))
        self
      end

      # Lazily (resolved by the next fetch or `position`) moves partitions to the first / next-to-be-written offset.
      def seek_to_beginning(*partitions) = reset(partitions, :earliest)
      def seek_to_end(*partitions) = reset(partitions, :latest)

      # The offset of the next record `poll` will return. Looks it up (blocking only the calling fiber) when the
      # partition has no position yet. Raises NoOffsetError for that case with auto_offset_reset: :none.
      def position(topic, partition)
        check_open!
        @fetcher.position(normalize_tp([topic, partition]))
      end

      # {[topic, partition] => position} for the partitions whose position is known (no I/O).
      def positions = @fetcher.snapshot

      # Stops fetching the partitions and drops what is buffered for them; `resume` refetches from the position.
      def pause(*partitions)
        check_open!
        @fetcher.pause(normalize_args(partitions))
        self
      end

      def resume(*partitions)
        check_open!
        @fetcher.resume(normalize_args(partitions))
        self
      end

      def paused = @fetcher.paused

      # Up to `max_records` records, partitions interleaved fairly and each partition in offset order. Waits at
      # most `timeout` seconds for the first record (0 does not wait); returns [] on timeout. Raises the error of
      # a partition that failed (see Fetcher), ConsumerClosedError once the consumer is closed.
      def poll(timeout: 1.0, max_records: 500)
        unless Async::Task.current?
          raise ReactorRequiredError, "Consumer#poll must be called inside an Async reactor"
        end
        raise ArgumentError, "timeout must be a non-negative number (got #{timeout.inspect})" unless
          timeout.is_a?(Numeric) && timeout >= 0
        raise ArgumentError, "max_records must be a positive Integer (got #{max_records.inspect})" unless
          max_records.is_a?(Integer) && max_records.positive?
        check_open!
        @fetcher.poll(timeout, max_records)
      end

      # Yields each non-empty poll result (an Array of records) until the consumer is closed.
      def each_batch(timeout: 1.0, max_records: 500)
        return enum_for(:each_batch, timeout: timeout, max_records: max_records) unless block_given?
        until @closed
          records = begin
            poll(timeout: timeout, max_records: max_records)
          rescue ConsumerClosedError
            break if @closed
            raise
          end
          yield records unless records.empty?
        end
        self
      end

      def each_record(**options)
        return enum_for(:each_record, **options) unless block_given?
        each_batch(**options) do |records|
          records.each do |record|
            break if @closed
            yield record
          end
        end
      end

      # {[topic, partition] => offset} of the first available offset / the offset after the last record (the
      # last stable offset under :read_committed). Leader-routed, retried like fetches; raises when a partition
      # stays unavailable for `api_timeout` seconds.
      def beginning_offsets(partitions) = lookup_offsets(partitions, Offsets::EARLIEST).transform_values(&:offset)
      def end_offsets(partitions) = lookup_offsets(partitions, Offsets::LATEST).transform_values(&:offset)

      # {tp => timestamp (ms)} -> {tp => OffsetAndTimestamp(offset:, timestamp:, leader_epoch:)}: the earliest
      # offset whose timestamp is at or after the given one, nil when there is none.
      def offsets_for_times(timestamps)
        check_open!
        wanted = timestamps.to_h do |tp, ts|
          raise ArgumentError, "timestamp for #{tp.inspect} must be a non-negative Integer (ms)" unless
            ts.is_a?(Integer) && ts >= 0
          [normalize_tp(tp), ts]
        end
        found = @fetcher.offsets.lookup(wanted)
        found.transform_values do |result|
          result.offset.negative? ? nil : OffsetAndTimestamp.new(result.offset, result.timestamp, result.leader_epoch)
        end
      end

      # Idempotent; callable from any fiber (also from inside each_record). Stops every consumer fiber, wakes
      # `poll` callers with ConsumerClosedError and closes the connections it opened.
      def close
        return self if @closed
        @closed = true
        @fetcher.close
        @cluster.close if @owns_cluster
        self
      end

      private

      def check_open!
        raise ConsumerClosedError, "the consumer is closed" if @closed
        @fetcher.check_open!
      end

      def reset(partitions, strategy)
        check_open!
        @fetcher.reset(normalize_args(partitions), strategy)
        self
      end

      def lookup_offsets(partitions, timestamp)
        check_open!
        tps = normalize_all(partitions)
        @fetcher.offsets.lookup(tps.to_h {|tp| [tp, timestamp]})
      end

      def positive!(name, value, allow_zero: false)
        ok = value.is_a?(Numeric) && (allow_zero ? value >= 0 : value.positive?)
        raise ConfigError, "#{name} must be #{allow_zero ? "zero or " : ""}a positive number (got #{value.inspect})" unless ok
      end

      # Options that travel as an int32 in Fetch must be representable there; otherwise the first Fetch
      # would fail with an EncodeError and take the consumer down instead of failing fast here.
      def int32!(name, value, label = name)
        return if value.is_a?(Integer) && value.between?(0, 0x7fff_ffff)
        raise ConfigError, "#{label} must be an Integer no larger than 2**31-1 (got #{value.inspect})"
      end

      def validate_offset(offset)
        raise ArgumentError, "offset must be an Integer between 0 and #{MAX_OFFSET} (got #{offset.inspect})" unless
          offset.is_a?(Integer) && offset >= 0 && offset <= MAX_OFFSET
        offset
      end

      # `pause(["t", 0], ["t", 1])` and `pause([["t", 0], ["t", 1]])` are both fine.
      def normalize_args(args)
        args = args.first if args.size == 1 && args.first.is_a?(Array) && args.first.first.is_a?(Array)
        normalize_all(args)
      end

      def normalize_all(partitions)
        unless partitions.is_a?(Array)
          raise ArgumentError, "partitions must be an Array of [topic, partition] pairs (got #{partitions.class})"
        end
        partitions.map {|tp| normalize_tp(tp)}.uniq
      end

      def normalize_tp(tp)
        topic, partition = tp if tp.is_a?(Array) && tp.size == 2
        unless topic.is_a?(String) && TOPIC_NAME.match?(topic) && partition.is_a?(Integer) && partition >= 0
          raise ArgumentError, "invalid topic-partition #{tp.inspect} (expected [\"topic\", partition])"
        end
        [topic.dup.freeze, partition].freeze
      end
    end
  end
end
