# frozen_string_literal: true

require "set"
require "async"
require "async/condition"
require "async/queue"
require "console"

require_relative "errors"
require_relative "owner_watch"
require_relative "cluster"
require_relative "partitioner"
require_relative "retry"
require_relative "record_batch"
require_relative "producer/delivery"
require_relative "producer/batch"
require_relative "producer/accumulator"
require_relative "producer/idempotence"
require_relative "producer/sender"
require_relative "producer/wakeup"

module Async
  module Kafka
    # A fiber-based Kafka producer. It must be created and used inside an Async reactor (`Sync { ... }`).
    #
    #   Sync do
    #     producer = Async::Kafka::Producer.new(bootstrap_servers: "localhost:9092")
    #     handle = producer.produce("orders", "payload", key: "order-1", headers: {"trace" => "abc"})
    #     report = handle.wait                  # => DeliveryReport(topic:, partition:, offset:, timestamp:)
    #     producer.close                        # flushes, then stops every fiber
    #   end
    #
    # `produce` only appends to an in-memory buffer (it blocks the calling fiber while the buffer is full,
    # never the reactor); fibers owned by the producer batch, send and retry in the background. All of them are
    # children of one task, so stopping the reactor stops the producer and fails whatever was still pending
    # with ProducerClosedError: a DeliveryHandle always settles.
    #
    # Delivery semantics:
    # * `idempotent: true` (the default; same rules as Java 4.0: an unset `idempotent:` is switched off with an info log by
    #   `retries: 0` or an explicit acks other than :all, `idempotent: true` raises ConfigError for them,
    #   and max_in_flight above 5 always raises ConfigError unless `idempotent: false`) acquires a producer id
    #   and sends every batch with a sequence number that never changes on retry, so retries cannot duplicate or
    #   reorder records. It requires `acks: :all`, `retries > 0` and `max_in_flight <= 5`.
    # * Without idempotence at most one request per partition is in flight, so retries keep the order, but a
    #   request whose outcome is unknown (the connection broke after it was sent) may be applied twice if it is
    #   retried: `retry_ambiguous: true` (default) retries it anyway (at least once); `false` fails those records
    #   with the ConnectionError instead (at most once). Ambiguous outcomes are a connection that broke after the
    #   request was sent, a request abandoned at its delivery budget, and the broker answers that come after the
    #   batch may already have been appended: NOT_ENOUGH_REPLICAS_AFTER_APPEND (20) and REQUEST_TIMED_OUT (7);
    #   with `retry_ambiguous: false` these fail with the matching error instead of being resent. (Java retries
    #   those two whenever `retries > 0`; this is a deliberately stricter at-most-once mode.) Errors the broker
    #   returns before appending anything (e.g. NOT_ENOUGH_REPLICAS, 19) are always retried.
    #
    # Strings are sent as their raw bytes. Delivery reports carry millisecond timestamps.
    class Producer
      MONOTONIC_CLOCK = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}
      INT32_MAX = 0x7fff_ffff
      INT64_MAX = 2**63 - 1
      TOPIC_NAME = /\A[a-zA-Z0-9._-]{1,249}\z/
      ACKS = {all: -1, "all" => -1, -1 => -1, 1 => 1, 0 => 0}.freeze
      MAX_IDEMPOTENT_IN_FLIGHT = 5
      # Default of `acks:`, so an explicit `acks: :all` and an omitted one can be told apart.
      ACKS_UNSET = Object.new.freeze
      private_constant :ACKS_UNSET

      # @api private -- read by the sender fibers.
      attr_reader :cluster, :accumulator, :idempotence, :clock, :random, :acks, :retries, :request_timeout,
        :retry_backoff, :retry_backoff_max, :retry_ambiguous, :max_in_flight, :max_request_bytes, :partition_limit,
        :delivery_timeout

      def self.open(**options)
        producer = new(**options)
        begin
          yield producer
        ensure
          producer.close
        end
      end

      # Either `bootstrap_servers:` ("host:port,host:port" or an Array) or an existing `cluster:` (which the
      # producer then does not close). Unknown options (request_timeout_overhead:, connect_timeout:,
      # metadata_min_age:, socket_factory:, ...) go to the Cluster.
      #
      # linger::             seconds a batch may wait for more records
      # max_batch_bytes::    upper bound of one record batch (the encoded batch never exceeds it, except a
      #                      single record that is larger but within max_message_bytes)
      # max_message_bytes::  largest single record accepted (default max_batch_bytes)
      # max_buffered_records, max_buffered_bytes::  buffer limits; `produce` waits (up to `max_block` seconds,
      #                      then BufferFullError; nil = forever) when they are reached
      # retries::            retries per batch, still bounded by delivery_timeout (default: practically infinite)
      # delivery_timeout::   seconds from the moment a record is buffered until it is acknowledged or failed
      # request_timeout::    seconds the broker may take to acknowledge a request
      # compression::        :none, :gzip or any codec registered in Async::Kafka::Compression
      # partitioner::        see Async::Kafka::Partitioner (default Partitioner::Default.new)
      # max_in_flight::      requests in flight per broker (and, with idempotence, batches per partition)
      # metadata_wait::      seconds `produce` waits for the metadata of a topic it has not seen yet (the refresh
      #                      included; the first attempt always runs, so 0 means a single attempt)
      def initialize(bootstrap_servers: nil, cluster: nil, client_id: "async-kafka-producer", acks: ACKS_UNSET,
        idempotent: nil, linger: 0.01, max_batch_bytes: 1_000_000, max_message_bytes: nil,
        max_buffered_records: 50_000, max_buffered_bytes: 64 * 1024 * 1024, max_request_bytes: 8_000_000,
        retries: INT32_MAX, delivery_timeout: 120, request_timeout: 30, compression: :none, partitioner: nil,
        max_in_flight: 5, retry_backoff: 0.1, retry_backoff_max: 1.0, retry_ambiguous: true, max_block: nil,
        metadata_wait: 60, clock: MONOTONIC_CLOCK, random: Random, logger: Console, owner_check_interval: 1.0,
        **cluster_options)
        raise ReactorRequiredError, "Async::Kafka::Producer must be created inside an Async reactor (Sync { ... })" unless
          Async::Task.current?
        raise ArgumentError, "pass bootstrap_servers: or cluster:" if bootstrap_servers.nil? && cluster.nil?
        raise ArgumentError, "pass either bootstrap_servers: or cluster:, not both" if bootstrap_servers && cluster

        @logger = logger
        acks_given = !ACKS_UNSET.equal?(acks)
        acks = :all unless acks_given
        @acks = ACKS.fetch(acks) {raise ConfigError, "acks must be :all, 1 or 0 (got #{acks.inspect})"}
        positive!(:linger, linger, allow_zero: true)
        positive!(:max_batch_bytes, max_batch_bytes)
        positive!(:max_buffered_records, max_buffered_records)
        positive!(:max_buffered_bytes, max_buffered_bytes)
        positive!(:max_request_bytes, max_request_bytes)
        positive!(:delivery_timeout, delivery_timeout)
        positive!(:request_timeout, request_timeout)
        positive!(:max_in_flight, max_in_flight)
        positive!(:retry_backoff, retry_backoff)
        positive!(:retry_backoff_max, retry_backoff_max)
        positive!(:metadata_wait, metadata_wait, allow_zero: true)
        unless owner_check_interval.is_a?(Numeric) && owner_check_interval.positive?
          raise ArgumentError, "owner_check_interval must be a positive number (got #{owner_check_interval.inspect})"
        end
        positive!(:retries, retries, allow_zero: true)
        positive!(:max_block, max_block, allow_zero: true) unless max_block.nil?
        @max_message_bytes = max_message_bytes || max_batch_bytes
        @max_buffered_bytes = max_buffered_bytes
        positive!(:max_message_bytes, @max_message_bytes)
        if delivery_timeout < linger + request_timeout
          raise ArgumentError, "delivery_timeout (#{delivery_timeout}) must be at least linger + request_timeout " \
            "(#{linger + request_timeout})"
        end
        begin
          Compression.default.id_for(compression)
        rescue ArgumentError, KeyError, Protocol::Error => e
          raise ArgumentError, "unknown compression #{compression.inspect}: #{e.message}"
        end
        @idempotent = resolve_idempotence(idempotent, retries, max_in_flight, acks_given)

        @retries = retries
        @request_timeout = request_timeout
        @delivery_timeout = delivery_timeout
        @max_in_flight = max_in_flight
        @max_request_bytes = max_request_bytes
        @max_block = max_block
        @metadata_wait = metadata_wait
        @retry_backoff = retry_backoff
        @retry_backoff_max = retry_backoff_max
        @retry_ambiguous = retry_ambiguous
        @partition_limit = @idempotent ? max_in_flight : 1
        @clock = clock
        @random = random
        @partitioner = partitioner || Partitioner::Default.new
        raise ArgumentError, "partitioner must respond to call" unless @partitioner.respond_to?(:call)

        @parent = Async::Task.current
        @owns_cluster = cluster.nil?
        @cluster = cluster || Cluster.new(bootstrap_servers: bootstrap_servers, client_id: client_id,
          max_in_flight: max_in_flight, **cluster_options)
        @idempotence = Idempotence.new(@idempotent)
        @wakeup = Wakeup.new
        @accumulator = Accumulator.new(max_batch_bytes: max_batch_bytes, linger: linger,
          max_records: max_buffered_records, max_bytes: max_buffered_bytes, delivery_timeout: delivery_timeout,
          compression: compression, clock: clock, wake: -> {@wakeup.set}, leader_lookup: method(:leader_of),
          on_batch_sealed: @partitioner.respond_to?(:batch_sealed) ? @partitioner.method(:batch_sealed) : nil,
          on_settled: method(:entry_settled), logger: @logger)
        @senders = {}
        @known_topics = Set.new
        @refresh_topics = Set.new
        @partition_cache = {}
        @snapshot = nil
        @refresh_task = nil
        @init_task = nil
        @refresh_started = {} # topic => when the latest refresh that covered it began
        @refresh_inflight = Set.new # topics of the refresh being fetched right now
        @refresh_coalesced = Set.new # of those, the topics whose failures were left to that refresh
        @refresh_deferred = Set.new # topics to ask for again once the failed refresh's retry backoff is over
        @leaderless_attempts = 0
        @leaderless_refresh_at = 0
        @refresh_failures = 0
        @refresh_retry_at = 0
        @closing = false
        @closer_task = nil
        @closed = false
        @close_done = false
        @close_signal = Async::Condition.new
        @fatal = nil
        @callbacks = Async::Queue.new
        @callback_task = @parent.async(transient: true, annotation: "kafka producer callbacks") {run_callbacks}
        @root = @parent.async(transient: true, annotation: "kafka producer") {dispatch_loop}
        # The task that created the producer ended or was stopped without close: stop everything (async would
        # otherwise leave these transient fibers and the sockets running).
        @watch = OwnerWatch.start(@parent, interval: owner_check_interval, annotation: "kafka producer owner") do
          close(flush: false, wait_callbacks: false) unless @closing
        end
      end

      def idempotent? = @idempotent
      def closed? = @closed
      def buffered_records = @accumulator.buffered_records
      def buffered_bytes = @accumulator.buffered_bytes

      # Buffers one record and returns its DeliveryHandle. `value` and `key` are Strings or nil; `headers` is a
      # Hash or an Array of [key, value] pairs; `timestamp` is milliseconds since the epoch or a Time
      # (default: now; between 0 and 2**63 - 1); `partition` bypasses the partitioner. A block, if given, is called with the handle
      # once the record is delivered or failed (in a separate fiber, so it may call `close`).
      #
      # Blocks the calling fiber (not the reactor) while the buffer is full or the metadata of a new topic is
      # fetched. Raises ArgumentError for bad input, MessageTooLargeError, BufferFullError, ProducerClosedError,
      # and the topic's own error (e.g. Errors::UnknownTopicOrPartition) when it does not exist within
      # `metadata_wait` seconds.
      def produce(topic, value, key: nil, partition: nil, headers: nil, timestamp: nil, &callback)
        raise ReactorRequiredError, "Producer#produce must be called inside an Async reactor" unless Async::Task.current?
        check_open!
        validate_topic!(topic)
        topic = topic.dup.freeze unless topic.frozen? # the caller may mutate its String after produce returns
        key = bytes_arg(:key, key)
        value = bytes_arg(:value, value)
        pairs = normalize_headers(headers)
        timestamp = normalize_timestamp(timestamp)
        partition = validate_partition_arg(partition)
        size = Accumulator.record_size(key, value, pairs)
        if size + Batch::OVERHEAD > @max_message_bytes
          raise MessageTooLargeError, "record for topic #{topic.inspect} needs up to #{size + Batch::OVERHEAD} bytes " \
            "in a batch, more than the limit of #{@max_message_bytes} (max_message_bytes)"
        end

        if size > @max_buffered_bytes
          raise MessageTooLargeError, "record for topic #{topic.inspect} needs up to #{size} bytes, more than " \
            "max_buffered_bytes (#{@max_buffered_bytes})"
        end

        info = topic_info(topic)
        @accumulator.reserve(size, max_block: @max_block) {check_open!}
        begin
          partition = choose_partition(topic, key, value, info, partition)
          # A partitioner may suspend this fiber while the producer is closed and its buffer failed: appending
          # now would leave a handle that never settles. Nothing suspends between this check and the append.
          check_open!
          handle = DeliveryHandle.new(topic, partition)
          record = Record.new(key: key, value: value, headers: pairs, timestamp: timestamp)
          @accumulator.append(Entry.new(nil, topic, partition, record, size, handle, callback))
        rescue Exception # rubocop:disable Lint/RescueException
          @accumulator.release(size)
          raise
        end
        # Outside the rescue above: the record is registered by now, so a cancellation while a custom partitioner's
        # batch_sealed hook is suspended must not release its reservation again (settlement does).
        @accumulator.deliver_sealed
        handle
      end

      # produce + wait: returns the DeliveryReport or raises the delivery error.
      def produce_sync(topic, value, timeout: nil, **options)
        produce(topic, value, **options).wait(timeout: timeout)
      end

      # Sends everything buffered so far and waits until each of those records is delivered or failed (failed
      # records do not raise here: look at their handles). Raises WaitTimeoutError after `timeout` seconds;
      # the records stay in flight.
      def flush(timeout: nil)
        # The records to wait for are those appended now: the hook delivery below may suspend this fiber while
        # newer records (which nothing seals) arrive.
        target = @accumulator.last_serial
        @accumulator.seal_all
        @accumulator.deliver_sealed
        @accumulator.wait_settled(timeout: timeout, upto: target)
        nil
      end

      # Idempotent, and callable from any fiber (including a delivery callback, where it returns at once when
      # another fiber is already closing). Flushes first (waiting at
      # most `timeout` seconds if given), then stops every producer fiber and closes the connections it opened.
      # `flush: false`, or a flush that timed out, fails what is left with ProducerClosedError.
      # (`wait_callbacks:` is @api private: the owner watch passes false to abandon a callback that never returns.)
      def close(flush: true, timeout: nil, wait_callbacks: true)
        if @closing
          # The closer waits for the callback fiber to finish (see #shutdown), so a callback must not wait for it.
          return self if @callback_task.equal?(Async::Task.current?)
          # A reentrant call on the task that is shutting down (e.g. from a partitioner's batch_sealed hook that
          # runs while the outer close flushes) must not wait for the shutdown it is itself suspending.
          current = Async::Task.current?
          return self if current && @closer_task.equal?(current)
          @close_signal.wait until @close_done
          return self
        end
        @closing = true
        @closer_task = Async::Task.current?
        @watch&.stop unless @watch&.equal?(Async::Task.current?)
        @accumulator.wake_waiters
        begin
          if flush && Async::Task.current? && !@fatal
            begin
              self.flush(timeout: timeout)
            rescue WaitTimeoutError
              nil
            end
          end
        ensure
          # Also when this fiber is cancelled (task stop, an outer timeout) while flushing: other closers wait
          # for the shutdown, so it must always happen once `@closing` is set.
          run_shutdown(wait_callbacks: wait_callbacks)
        end
        self
      end

      # ---- internals used by Sender ----

      # @api private
      def wake = @wakeup.set

      # @api private -- the metadata of `topics` should be fetched again soon. A failure of a request sent
      # before a refresh that covered the topic started is covered by that refresh (per topic: a refresh of
      # another topic does not count).
      def request_refresh(topics, sent_at: nil)
        stale = topics.reject do |topic|
          covered = sent_at && (started = @refresh_started[topic]) && sent_at < started
          # Remembered while that refresh is in flight: if it fails, nothing covered this request after all.
          @refresh_coalesced << topic if covered && @refresh_inflight.include?(topic)
          covered
        end
        return if stale.empty?
        stale.each {|topic| @refresh_topics << topic}
        @wakeup.set
      end

      # @api private -- the error for a batch that used up its delivery_timeout.
      def delivery_timeout_error(batch)
        last = batch.last_error
        message = "delivery timeout of #{@delivery_timeout}s exceeded for #{batch} (#{batch.size} records, " \
          "#{batch.attempts} retries)"
        message += "; last error: #{last.class}: #{last.message}" if last
        message += "; no leader is known for the partition" if last.nil? && leader_of(batch.topic, batch.partition).nil?
        DeliveryTimeoutError.new(message, last_error: last)
      end

      # @api private -- the producer id can no longer be trusted (see #init_producer_id).
      def reset_producer_id(error)
        return unless @idempotent
        return @wakeup.set if @idempotence.request_reset
        fatal!(self.class.fatal_error("idempotent producer could not recover its sequence state after " \
          "#{Idempotence::MAX_RESETS_WITHOUT_PROGRESS} producer id resets without progress; last error: " \
          "#{error.class}: #{error.message}", error))
      end

      # @api private -- an unrecoverable failure: everything pending fails, the producer refuses new records.
      def fatal!(error)
        return if @fatal
        @fatal = error.is_a?(ProducerFatalError) ? error : self.class.fatal_error("producer failed: #{error.class}: #{error.message}", error)
        Console.warn(self, "producer failed", @fatal)
        @accumulator.fail_all(@fatal)
        @wakeup.set
      end

      def self.fatal_error(message, cause)
        raise ProducerFatalError, message, cause: cause
      rescue ProducerFatalError => e
        e
      end

      private

      # ---- configuration ----

      def positive!(name, value, allow_zero: false)
        ok = value.is_a?(Numeric) && (allow_zero ? value >= 0 : value.positive?)
        raise ArgumentError, "#{name} must be #{allow_zero ? "zero or " : ""}a positive number (got #{value.inspect})" unless ok
      end

      # Mirrors ProducerConfig of Apache Kafka 4.0.0. `idempotent: false` is never checked. Otherwise, in this
      # order: retries 0 and an acks other than :all disable idempotence when `idempotent:` was not given (one
      # info log line each) and raise ConfigError when it was true; then max_in_flight above 5 raises in both
      # cases, even if a conflict above already disabled idempotence. A default acks never conflicts.
      def resolve_idempotence(requested, retries, max_in_flight, acks_given)
        return false if requested == false
        disable = false
        unless retries.positive?
          raise ConfigError, "retries must be greater than 0 when using the idempotent producer" if requested
          @logger.info(self, "Idempotence will be disabled because retries is set to 0")
          disable = true
        end
        if acks_given && @acks != -1
          raise ConfigError, "acks must be :all in order to use the idempotent producer (got #{@acks}); " \
            "pass idempotent: false to use it without idempotence" if requested
          @logger.info(self, "Idempotence will be disabled because acks is set to #{@acks}, not set to 'all'")
          disable = true
        end
        if max_in_flight > MAX_IDEMPOTENT_IN_FLIGHT
          raise ConfigError, "to use the idempotent producer, max_in_flight must be at most " \
            "#{MAX_IDEMPOTENT_IN_FLIGHT} (got #{max_in_flight}); lower it or pass idempotent: false"
        end
        !disable
      end

      # ---- produce helpers ----

      def check_open!
        raise ProducerClosedError, "the producer is #{@closed ? "closed" : "closing"}" if @closing || @closed
        raise @fatal if @fatal
      end

      def validate_topic!(topic)
        unless topic.is_a?(String) && TOPIC_NAME.match?(topic) && topic != "." && topic != ".."
          raise ArgumentError, "invalid topic name #{topic.inspect} (1-249 characters of a-z A-Z 0-9 . _ -)"
        end
      end

      def bytes_arg(name, value)
        return nil if value.nil?
        raise ArgumentError, "#{name} must be a String or nil (got #{value.class})" unless value.is_a?(String)
        value.frozen? ? value : value.dup.freeze
      end

      def normalize_headers(headers)
        return [].freeze if headers.nil?
        pairs = case headers
        when Hash then headers.to_a
        when Array then headers
        else raise ArgumentError, "headers must be a Hash or an Array of [key, value] pairs (got #{headers.class})"
        end
        pairs.map do |pair|
          key, value = pair
          unless pair.is_a?(Array) && pair.size == 2 && (key.is_a?(String) || key.is_a?(Symbol))
            raise ArgumentError, "invalid header #{pair.inspect}: expected [String key, String or nil value]"
          end
          [header_key(key), bytes_arg("header #{key}", value)].freeze
        end.freeze
      end

      # Header keys go out as UTF-8 (the Java client's Strings are), so transcode here: the size estimate then
      # counts the real bytes and a key that cannot be converted fails this call instead of the sender fiber.
      def header_key(key)
        key = key.to_s
        return key.dup.freeze if key.encoding == Encoding::UTF_8 || key.encoding == Encoding::BINARY
        key.encode(Encoding::UTF_8).freeze
      rescue EncodingError => e
        raise ArgumentError, "header key #{key.inspect} cannot be converted to UTF-8: #{e.message}"
      end

      def normalize_timestamp(timestamp)
        ms = case timestamp
        when nil then return Process.clock_gettime(Process::CLOCK_REALTIME, :millisecond)
        when Integer then timestamp
        when Time then (timestamp.to_r * 1000).floor
        else raise ArgumentError, "timestamp must be an Integer (ms), a Time or nil (got #{timestamp.class})"
        end
        # Java's ProducerRecord rejects negative timestamps; the protocol field is a signed 64-bit integer.
        raise ArgumentError, "timestamp must be between 0 and #{INT64_MAX} milliseconds (got #{ms})" unless ms.between?(0, INT64_MAX)
        ms
      end

      def validate_partition_arg(partition)
        return nil if partition.nil?
        unless partition.is_a?(Integer) && partition >= 0
          raise ArgumentError, "partition must be a non-negative Integer or nil (got #{partition.inspect})"
        end
        partition
      end

      def choose_partition(topic, key, value, info, explicit)
        count, available = partitions_of(info)
        if explicit
          return explicit if explicit < count
          raise ArgumentError, "partition #{explicit} is out of range for topic #{topic.inspect} (it has #{count}: 0...#{count})"
        end
        chosen = @partitioner.call(topic: topic, key: key, value: value, partition_count: count,
          available_partitions: available)
        unless chosen.is_a?(Integer) && chosen >= 0 && chosen < count
          raise ArgumentError, "partitioner #{@partitioner.class} chose #{chosen.inspect} for topic #{topic.inspect}, " \
            "which has partitions 0...#{count}"
        end
        chosen
      end

      # [total partition count, partitions that have a leader], cached per metadata snapshot of the topic.
      def partitions_of(info)
        cached = @partition_cache[info.name]
        return cached[1] if cached && cached[0].equal?(info)
        value = [info.partitions.size, info.partitions.select(&:leader?).map(&:partition).freeze]
        @partition_cache[info.name] = [info, value]
        value
      end

      def usable?(info) = info && info.error_code.zero? && !info.partitions.empty?

      def topic_info(topic)
        info = @cluster.cached_metadata&.topics&.[](topic)
        if usable?(info)
          @known_topics << topic # also topics served from (shared) cached metadata get renewed periodically
          return info
        end
        wait_for_topic(topic)
      end

      # Auto-creation is off, so a topic that does not exist yet may appear (created by someone else): keep
      # asking, with backoff, for up to `metadata_wait` seconds. The wait covers the refresh itself too: it
      # runs in its own task (other callers may share the cluster's refresh, so it is not cancelled) and we
      # stop waiting for it when the budget is gone.
      def wait_for_topic(topic)
        deadline = @clock.call + @metadata_wait
        attempt = 0
        last_error = nil
        loop do
          check_open!
          begin
            snapshot = refresh_topic(topic, deadline, first: attempt.zero?)
            info = snapshot.topics[topic]
            if usable?(info)
              @known_topics << topic
              return info
            end
            code = info ? info.error_code : 3
            last_error = Errors.exception_for(code.zero? ? 5 : code, "topic #{topic.inspect} is not available")
            raise last_error unless last_error.retriable?
          rescue ConnectionError, NoBrokerAvailableError => e
            last_error = e
          rescue MetadataWaitExceeded
            raise unavailable_error(topic, last_error)
          end
          attempt += 1
          delay = Retry.backoff(attempt, @retry_backoff, @retry_backoff_max, 2, 0.2, @random)
          raise unavailable_error(topic, last_error) if @clock.call + delay > deadline
          sleep(delay)
        end
      end

      class MetadataWaitExceeded < StandardError; end
      private_constant :MetadataWaitExceeded

      # Refreshes the metadata of `topic`, giving up (MetadataWaitExceeded) when `deadline` passes. The first
      # attempt always runs, even with `metadata_wait: 0`, bounded by the request timeout only.
      def refresh_topic(topic, deadline, first:)
        remaining = deadline - @clock.call
        refresh = -> {@cluster.refresh_metadata!(topics: [topic], force: true)}
        return refresh.call if first && remaining <= 0
        task = @root.async(annotation: "kafka metadata wait") do
          [:ok, refresh.call]
        rescue StandardError => e
          [:error, e] # nobody may be waiting any more when it fails
        end
        kind, value = Async::Task.current.with_timeout(remaining, MetadataWaitExceeded) {task.wait}
        check_open! if kind.nil? # the task was stopped: the producer is shutting down
        raise value if kind == :error
        value
      end

      def unavailable_error(topic, last_error)
        if last_error.is_a?(KafkaError)
          Errors.exception_for(last_error.code, "topic #{topic.inspect} did not become available within " \
            "#{@metadata_wait}s (does it exist? the producer never auto-creates topics)")
        else
          last_error || RequestTimeoutError.new("the Metadata request for topic #{topic.inspect} was not answered " \
            "within metadata_wait (#{@metadata_wait}s)", request_sent: true)
        end
      end

      def leader_of(topic, partition)
        info = @cluster.cached_metadata&.topics&.[](topic) or return nil
        found = info.partition(partition) or return nil
        found.leader? ? found.leader : nil
      end

      def entry_settled(entry)
        # Only the callback and the handle are queued: a slow callback must not keep record payloads alive.
        @callbacks.enqueue([entry.callback, entry.handle]) if entry.callback
      end

      def run_callbacks
        while (item = @callbacks.dequeue)
          callback, handle = item
          begin
            callback.call(handle)
          rescue StandardError => e
            Console.warn(self, "delivery callback raised", e)
          end
        end
      end

      # ---- the dispatcher fiber: timers, metadata, leaders, sender fibers, producer id ----

      def dispatch_loop
        until @fatal
          deadline = schedule
          @wakeup.wait(deadline && deadline - @clock.call)
        end
      rescue StandardError => e
        fatal!(e)
      ensure
        @senders.each_value(&:stop)
        @accumulator.fail_all(@fatal || ProducerClosedError.new("the producer was stopped before the record was delivered"))
        # Stopped from outside (the reactor ended) rather than by #close or a fatal error: nothing will ever send
        # again, so refuse new records and release later closers instead of handing out handles that never settle.
        unless @closed || @fatal
          @closing = @closed = @close_done = true
          @accumulator.wake_waiters
          @close_signal.signal
        end
      end

      def schedule
        now = @clock.call
        refresh_leaders
        expire_batches(now)
        deadline = start_refresh(now)
        start_init_producer_id
        ensure_senders
        @senders.each_value(&:wake)
        [@accumulator.next_deadline(now), deadline].compact.min
      end

      def refresh_leaders
        snapshot = @cluster.cached_metadata
        return if snapshot.nil? || snapshot.equal?(@snapshot)
        @snapshot = snapshot
        @accumulator.assign_leaders
      end

      def ensure_senders
        @accumulator.leaders.each do |node_id|
          @senders[node_id] ||= Sender.new(self, node_id).start(@root)
        end
      end

      def expire_batches(now)
        @accumulator.expire(now) do |batch|
          error = delivery_timeout_error(batch)
          reset_producer_id(error) if batch.sequenced? # it may have reached the broker: its sequence is unclear
          @accumulator.settle_batch(batch, error: error)
        end
      end

      # Starts at most one background metadata refresh for the topics that asked for one. Returns the time the
      # dispatcher should look again (leaderless partitions are polled with backoff, old metadata is renewed).
      def start_refresh(now)
        deadline = nil
        leaderless = @accumulator.leaderless_topics
        if leaderless.empty?
          @leaderless_attempts = 0
        elsif now >= @leaderless_refresh_at
          leaderless.each {|topic| @refresh_topics << topic}
          @leaderless_attempts += 1
          @leaderless_refresh_at = now + Retry.backoff(@leaderless_attempts, @retry_backoff, @retry_backoff_max, 2, 0.2, @random)
        end
        deadline = @leaderless_refresh_at unless leaderless.empty?

        age = @known_topics.filter_map {|topic| @cluster.topic_age(topic)}.max # the oldest known topic
        if age && age >= @cluster.metadata_max_age
          # A failed refresh leaves the metadata old, so without a gate the next pass would redial at once: wait
          # for the (jittered) retry backoff before an age-triggered refresh is allowed again.
          if now >= @refresh_retry_at
            @known_topics.each {|topic| @refresh_topics << topic}
          elsif !@known_topics.empty?
            deadline = [deadline, @refresh_retry_at].compact.min
          end
        elsif age && !@known_topics.empty?
          renew = now + (@cluster.metadata_max_age - age)
          deadline = [deadline, renew].compact.min
        end

        unless @refresh_deferred.empty?
          # Requests a failed refresh had swallowed: asked for again, but not before its retry backoff is over.
          if now >= @refresh_retry_at
            @refresh_topics.merge(@refresh_deferred)
            @refresh_deferred.clear
          else
            deadline = [deadline, @refresh_retry_at].compact.min
          end
        end

        return deadline if @refresh_task || @refresh_topics.empty?
        topics = @refresh_topics.to_a
        @refresh_topics.clear
        previous = topics.to_h {|topic| [topic, @refresh_started[topic]]}
        topics.each {|topic| @refresh_started[topic] = now}
        @refresh_inflight.replace(topics)
        task = @root.async(annotation: "kafka metadata refresh") do
          fail_topics_with_errors(@cluster.refresh_metadata!(topics: topics, force: true), topics)
          @refresh_failures = 0
          @refresh_retry_at = 0
        rescue StandardError => e
          # No metadata came of this attempt, so it covers no failure: the topics are as they were before it
          # started, and the requests that were folded into it are made again once the backoff has passed.
          previous.each {|topic, started| started ? @refresh_started[topic] = started : @refresh_started.delete(topic)}
          @refresh_deferred.merge(@refresh_coalesced)
          @refresh_failures += 1
          @refresh_retry_at = @clock.call + Retry.backoff(@refresh_failures, @retry_backoff, @retry_backoff_max, 2, 0.2, @random)
          Console.debug(self, "metadata refresh failed", e)
          fail_leaderless(topics, e) unless transient?(e)
        ensure
          @refresh_inflight.clear
          @refresh_coalesced.clear
          @refresh_task = nil
          @wakeup.set
        end
        @refresh_task = task if task.alive? # it may be over already (see the consumer's fetcher)
        deadline
      end

      # Errors a later refresh may get past: broker trouble and anything marked retriable. The rest
      # (authentication, TLS, authorization) would only repeat.
      def transient?(error)
        error.is_a?(ConnectionError) || error.is_a?(NoBrokerAvailableError) || Retry.retriable_error?(error)
      end

      # A refresh that succeeded can still say that a topic is not usable: its batches that wait for a leader fail
      # with that error (TOPIC_AUTHORIZATION_FAILED, INVALID_TOPIC_EXCEPTION, ...) instead of timing out. Retriable
      # codes (UNKNOWN_TOPIC_OR_PARTITION, LEADER_NOT_AVAILABLE) keep waiting for the topic to appear.
      def fail_topics_with_errors(snapshot, topics)
        topics.each do |topic|
          code = snapshot.topics[topic]&.error_code
          next if code.nil? || code.zero? || Errors.for_code(code).retriable?
          fail_leaderless([topic], Errors.exception_for(code, "metadata for topic #{topic.inspect}"))
        end
      end

      # Batches that wait for a leader whose metadata cannot be fetched fail with the reason instead of
      # timing out as "no leader is known".
      def fail_leaderless(topics, error)
        @accumulator.expire_leaderless(topics) do |batch|
          reset_producer_id(error) if batch.sequenced?
          @accumulator.settle_batch(batch, error: error)
        end
        wake
      end

      # ---- idempotence: acquiring and renewing the producer id ----
      #
      # The producer id is acquired lazily (first record) with InitProducerId (v4, no transactional id). It is
      # renewed only after a sequence error that retrying cannot fix: UNKNOWN_PRODUCER_ID, INVALID_PRODUCER_EPOCH,
      # PRODUCER_FENCED, OUT_OF_ORDER_SEQUENCE_NUMBER for a batch that should have been next, a batch that failed
      # or timed out after it may have reached the broker, or one that failed while later batches already carry
      # sequences. Then: nothing new is sent; once no request is in flight a fresh producer id is obtained, every
      # partition's sequence restarts at 0, and every queued batch is encoded again under the new id in its old
      # order. Records the broker may already have stored under the old id can be delivered a second time (the
      # new id knows nothing of them) but ordering per partition is kept. After MAX_RESETS_WITHOUT_PROGRESS
      # consecutive resets without an acknowledged batch the producer fails with ProducerFatalError.

      def start_init_producer_id
        return unless @idempotence.needs_init? && @init_task.nil?
        return unless @accumulator.pending? && @accumulator.inflight_batches.zero?
        task = @root.async(annotation: "kafka init producer id") do
          init_producer_id
        rescue StandardError => e
          fatal!(e)
        ensure
          @init_task = nil
          @wakeup.set
        end
        @init_task = task if task.alive? # a child that finished eagerly has already cleared the slot
      end

      def init_producer_id
        attempt = 0
        loop do
          # Every buffered record may have failed (delivery timeout) while this kept retrying: nobody needs an id
          # then. Stop; the next produce starts initialization again (start_init_producer_id).
          return unless @accumulator.pending?
          error = nil
          begin
            response = init_producer_id_request(attempt)
            if response.error_code.zero?
              @idempotence.install(response.producer_id, response.producer_epoch)
              @accumulator.reset_sequences
              return
            end
            error = Errors.exception_for(response.error_code, "InitProducerId")
          rescue ConnectionError, NoBrokerAvailableError => e
            error = e
            # The cached broker list may be stale (every advertised address unreachable): nothing else asks for
            # metadata while the leaders are cached, so ask here; a refresh falls back to the bootstrap addresses.
            request_refresh(@known_topics.to_a)
          rescue UnsupportedVersionError => e
            return fatal!(self.class.fatal_error("the broker cannot give out producer ids: #{e.message} " \
              "(pass idempotent: false)", e))
          end
          unless error.retriable? || error.is_a?(ConnectionError)
            hint = error.respond_to?(:code) && error.code == 31 ? " (idempotence needs the IdempotentWrite permission; " \
              "pass idempotent: false to go without)" : ""
            return fatal!(self.class.fatal_error("InitProducerId failed: #{error.message}#{hint}", error))
          end
          attempt += 1
          sleep(Retry.backoff(attempt, @retry_backoff, @retry_backoff_max, 2, 0.2, @random))
        end
      end

      def init_producer_id_request(attempt)
        brokers = @cluster.brokers
        raise NoBrokerAvailableError.new([]) if brokers.empty?
        node = brokers[attempt % brokers.size]
        request = Protocol::Messages::InitProducerIdRequest.new(transactional_id: nil,
          transaction_timeout_ms: INT32_MAX, producer_id: -1, producer_epoch: -1)
        @cluster.request(node.node_id, request, purpose: :normal, owner: self)
      end

      # ---- shutdown ----

      # A closer that is one of the producer's own fibers (a batch_sealed hook runs on one) would cancel itself
      # at `@root.stop` and leave the rest of the shutdown undone: a fiber outside the tree does it, and the
      # closer just waits to be stopped (or to see it done).
      def run_shutdown(wait_callbacks: true)
        if (current = Async::Task.current?) && owned_task?(current)
          @parent.async(annotation: "kafka producer shutdown") {shutdown(wait_callbacks: wait_callbacks)}
          @close_signal.wait until @close_done
        else
          shutdown(wait_callbacks: wait_callbacks)
        end
      end

      def owned_task?(task)
        while task
          return true if task.equal?(@root)
          task = task.respond_to?(:parent) ? task.parent : nil
        end
        false
      end

      # `wait_callbacks: false` (the owner is gone: nobody can be waiting for the callbacks) stops the callback
      # fiber instead of waiting for it, so a callback that never returns cannot keep the sockets open.
      def shutdown(wait_callbacks: true)
        @closed = true
        @root.stop
        @accumulator.fail_all(@fatal || ProducerClosedError.new("the producer was closed before the record was delivered"))
        @callbacks.close
        unless @callback_task.equal?(Async::Task.current?)
          wait_callbacks ? @callback_task.wait : @callback_task.stop
        end
      ensure
        # The owned connections are released even when the closer was cancelled while the callback fiber was
        # still draining (otherwise the sockets would leak: later close calls return as soon as @close_done is set).
        begin
          # Produce (and InitProducerId) connections are the producer's own: cancelling a request closes its
          # connection, which must never take down another client's request on a shared cluster.
          @cluster.close_owner_connections(self)
          @cluster.close if @owns_cluster
        ensure
          @close_done = true
          @close_signal.signal
        end
      end
    end
  end
end
