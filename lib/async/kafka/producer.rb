# frozen_string_literal: true

require "set"
require "async"
require "async/condition"
require "async/queue"
require "console"

require_relative "errors"
require_relative "topic_partition"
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
      TOPIC_NAME = TopicPartition::TOPIC_NAME
      ACKS = {all: -1, "all" => -1, -1 => -1, 1 => 1, 0 => 0}.freeze
      MAX_IDEMPOTENT_IN_FLIGHT = 5
      # Default of `acks:`, so an explicit `acks: :all` and an omitted one can be told apart.
      ACKS_UNSET = Object.new.freeze
      private_constant :ACKS_UNSET

      # @api private -- read by the sender fibers.
      attr_reader :cluster, :accumulator, :idempotence, :clock, :backoff, :acks, :retries, :request_timeout,
        :retry_ambiguous, :max_in_flight, :max_request_bytes, :partition_limit,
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
      # value_serializer, key_serializer::  callables turning the `value:` / `key:` given to `produce` into a String
      #                      (e.g. `->(v) {JSON.generate(v)}`); not called for nil (a tombstone stays nil). Default
      #                      none: values and keys must already be Strings (or nil). An error from the serializer
      #                      or a non-String result raises ArgumentError naming the serializer.
      # metadata_wait::      seconds `produce` waits for the metadata of a topic it has not seen yet (the refresh
      #                      included; the first attempt always runs, so 0 means a single attempt)
      def initialize(bootstrap_servers: nil, cluster: nil, client_id: "async-kafka-producer", acks: ACKS_UNSET,
        idempotent: nil, linger: 0.01, max_batch_bytes: 1_000_000, max_message_bytes: nil,
        max_buffered_records: 50_000, max_buffered_bytes: 64 * 1024 * 1024, max_request_bytes: 8_000_000,
        retries: INT32_MAX, delivery_timeout: 120, request_timeout: 30, compression: :none, partitioner: nil,
        max_in_flight: 5, retry_backoff: 0.1, retry_backoff_max: 1.0, retry_ambiguous: true, max_block: nil,
        metadata_wait: 60, clock: MONOTONIC_CLOCK, random: Random, logger: Console, owner_check_interval: 1.0,
        value_serializer: nil, key_serializer: nil, **cluster_options)
        raise ReactorRequiredError, "Async::Kafka::Producer must be created inside an Async reactor (Sync { ... })" unless
          Async::Task.current?
        raise ConfigError, "pass bootstrap_servers: or cluster:" if bootstrap_servers.nil? && cluster.nil?
        raise ConfigError, "pass either bootstrap_servers: or cluster:, not both" if bootstrap_servers && cluster

        {value_serializer: value_serializer, key_serializer: key_serializer}.each do |name, callable|
          raise ConfigError, "#{name} must respond to #call (got #{callable.inspect})" unless callable.nil? || callable.respond_to?(:call)
        end
        @value_serializer = value_serializer
        @key_serializer = key_serializer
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
          raise ConfigError, "owner_check_interval must be a positive number (got #{owner_check_interval.inspect})"
        end
        positive!(:retries, retries, allow_zero: true)
        positive!(:max_block, max_block, allow_zero: true) unless max_block.nil?
        @max_message_bytes = max_message_bytes || max_batch_bytes
        @max_buffered_bytes = max_buffered_bytes
        positive!(:max_message_bytes, @max_message_bytes)
        if delivery_timeout < linger + request_timeout
          raise ConfigError, "delivery_timeout (#{delivery_timeout}) must be at least linger + request_timeout " \
            "(#{linger + request_timeout})"
        end
        begin
          Compression.default.id_for(compression)
        rescue ArgumentError, KeyError, Protocol::Error => e
          raise ConfigError, "unknown compression #{compression.inspect}: #{e.message}"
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
        @backoff = Retry::Backoff.new(initial: retry_backoff, maximum: retry_backoff_max, random: random)
        @partitioner = partitioner || Partitioner::Default.new
        raise ConfigError, "partitioner must respond to call" unless @partitioner.respond_to?(:call)

        @parent = Async::Task.current
        @owns_cluster = cluster.nil?
        @cluster = cluster || Cluster.new(bootstrap_servers: bootstrap_servers, client_id: client_id,
          max_in_flight: max_in_flight, clock: clock, **cluster_options)
        @idempotence = Idempotence.new(@idempotent)
        @wakeup = Wakeup.new
        @accumulator = Accumulator.new(max_batch_bytes: max_batch_bytes, linger: linger,
          max_records: max_buffered_records, max_bytes: max_buffered_bytes, delivery_timeout: delivery_timeout,
          compression: compression, clock: clock, wake: -> {@wakeup.set}, leader_lookup: method(:leader_of),
          on_batch_sealed: (@partitioner.method(:batch_sealed) if @partitioner.is_a?(Partitioner::Default)),
          on_settled: method(:entry_settled), logger: @logger)
        @senders = {}
        @known_topics = Set.new
        @partition_cache = {}
        @snapshot = nil
        @init_task = nil
        @leaderless_attempts = 0
        @leaderless_refresh_at = 0
        @closing = false
        @closed = false
        @close_done = false
        @close_signal = Async::Condition.new
        @fatal = nil
        @callbacks = Async::Queue.new
        @tracker = @cluster.metadata_tracker
        @tracker_round = @tracker.subscribe {|topics, error| metadata_round(topics, error)}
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

      # Buffers one record and returns its DeliveryHandle. `value` and `key` are Strings or nil (or
      # whatever the serializers accept, see `value_serializer:`); `headers` is a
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
        prepared = prepare_record(topic, value, key: key, partition: partition, headers: headers, timestamp: timestamp)
        enqueue(topic, prepared, callback)
      end

      RECORD_KEYS = %i[value key headers timestamp partition].freeze
      private_constant :RECORD_KEYS

      # Buffers several records for one topic and returns their DeliveryHandles, in order. Each record is a Hash
      # with `value:` (required, may be nil) and optionally `key:`, `headers:`, `timestamp:` and `partition:`, with
      # the meaning they have in `produce`; the serializers apply. Everything that can be checked without the
      # broker is checked before the first record is buffered: a bad record (an unknown or missing key, a bad
      # value, an oversized record, a bad partition or timestamp, a partition that does not exist in the topic)
      # raises ArgumentError / MessageTooLargeError and nothing is buffered. After that the records are buffered one
      # by one, waiting for room like `produce` does (backpressure), so a failure that depends on the state of the
      # producer (it was closed meanwhile, BufferFullError with `max_block:`) can still leave the earlier records
      # buffered; look at the handles of `flush`ed records or close the producer. A block is called with each
      # record's handle once it is delivered or failed, like in `produce`.
      def produce_many(topic, records, &callback)
        raise ReactorRequiredError, "Producer#produce_many must be called inside an Async reactor" unless Async::Task.current?
        check_open!
        validate_topic!(topic)
        unless records.is_a?(Array) && records.all?(Hash)
          raise ArgumentError, "records must be an Array of Hashes with value:, key:, headers:, timestamp:, partition:"
        end
        topic = topic.dup.freeze unless topic.frozen?
        prepared = records.each_with_index.map do |record, index|
          unknown = record.keys - RECORD_KEYS
          raise ArgumentError, "record #{index}: unknown key #{unknown.first.inspect} (expected #{RECORD_KEYS.join(", ")})" unless unknown.empty?
          raise ArgumentError, "record #{index}: value: is required (pass value: nil for a tombstone)" unless record.key?(:value)
          begin
            prepare_record(topic, record[:value], key: record[:key], partition: record[:partition],
              headers: record[:headers], timestamp: record[:timestamp])
          rescue ArgumentError, MessageTooLargeError => e
            raise e.class, "record #{index}: #{e.message}"
          end
        end
        check_partitions!(topic, prepared)
        prepared.map {|record| enqueue(topic, record, callback)}
      end

      # produce + wait: returns the DeliveryReport or raises the delivery error.
      def produce_sync(topic, value, timeout: nil, **options)
        produce(topic, value, **options).wait(timeout: timeout)
      end

      # Sends everything buffered so far and waits until each of those records is delivered or failed (failed
      # records do not raise here: look at their handles). Raises WaitTimeoutError after `timeout` seconds;
      # the records stay in flight.
      def flush(timeout: nil)
        target = @accumulator.last_serial
        @accumulator.seal_all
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
          @close_signal.wait until @close_done
          return self
        end
        @closing = true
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
          shutdown(wait_callbacks: wait_callbacks)
        end
        self
      end

      # ---- internals used by Sender ----

      # @api private
      def wake = @wakeup.set

      # @api private -- the metadata of `topics` is out of date (a request to them failed). A failure of a request sent
      # before a refresh that covered the topic began is covered by that refresh; see MetadataTracker#stale!.
      def stale_metadata(topics, sent_at: nil)
        @tracker.stale!(topics, sent_at: sent_at)
      rescue ClosedError
        nil # the cluster was closed under us: nothing to refresh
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
        raise ConfigError, "#{name} must be #{allow_zero ? "zero or " : ""}a positive number (got #{value.inspect})" unless ok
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

      Prepared = Struct.new(:key, :value, :pairs, :timestamp, :partition, :size)
      private_constant :Prepared

      # Validates and serializes one record's arguments; touches neither the buffer nor the broker.
      def prepare_record(topic, value, key:, partition:, headers:, timestamp:)
        key = bytes_arg(:key, serialize(:key, @key_serializer, key))
        value = bytes_arg(:value, serialize(:value, @value_serializer, value))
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
        Prepared.new(key, value, pairs, timestamp, partition, size)
      end

      # Up-front check of the explicit partitions of produce_many against the topic's partition count.
      def check_partitions!(topic, prepared)
        explicit = prepared.each_with_index.select {|record, _| record.partition}
        return if explicit.empty?
        count, = partitions_of(topic_info(topic))
        explicit.each do |record, index|
          next if record.partition < count
          raise ArgumentError, "record #{index}: partition #{record.partition} is out of range for topic " \
            "#{topic.inspect} (it has #{count}: 0...#{count})"
        end
      end

      # Reserves buffer room (waiting while it is full), picks the partition and appends; returns the handle.
      def enqueue(topic, prepared, callback)
        size = prepared.size
        info = topic_info(topic)
        @accumulator.reserve(size, max_block: @max_block) {check_open!}
        begin
          partition = choose_partition(topic, prepared.key, prepared.value, info, prepared.partition)
          # A partitioner may suspend this fiber while the producer is closed and its buffer failed: appending
          # now would leave a handle that never settles. Nothing suspends between this check and the append.
          check_open!
          handle = DeliveryHandle.new(topic, partition)
          record = Record.new(key: prepared.key, value: prepared.value, headers: prepared.pairs,
            timestamp: prepared.timestamp)
          @accumulator.append(Entry.new(nil, topic, partition, record, size, handle, callback))
        rescue Exception # rubocop:disable Lint/RescueException
          @accumulator.release(size)
          raise
        end
        handle
      end

      def check_open!
        raise ProducerClosedError, "the producer is #{@closed ? "closed" : "closing"}" if @closing || @closed
        raise @fatal if @fatal
      end

      def validate_topic!(topic)
        unless topic.is_a?(String) && TOPIC_NAME.match?(topic) && topic != "." && topic != ".."
          raise ArgumentError, "invalid topic name #{topic.inspect} (1-249 characters of a-z A-Z 0-9 . _ -)"
        end
      end

      def serialize(name, serializer, value)
        return value if serializer.nil? || value.nil?
        serializer.call(value)
      rescue StandardError => e
        raise ArgumentError, "#{name}_serializer raised #{e.class}: #{e.message}"
      end

      def bytes_arg(name, value)
        return nil if value.nil?
        unless value.is_a?(String)
          hint = name == :key || name == :value ? "; pass #{name}_serializer: to produce other objects" : ""
          raise ArgumentError, "#{name} must be a String or nil (got #{value.class})#{hint}"
        end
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
          known(topic)
          return info
        end
        wait_for_topic(topic)
      end

      # Also topics served from (shared) cached metadata get renewed periodically.
      def known(topic)
        @tracker.watch([topic]) if @known_topics.add?(topic)
      end

      # Auto-creation is off, so a topic that does not exist yet may appear (created by someone else): keep
      # asking, with backoff, for up to `metadata_wait` seconds. The tracker's refresher does the fetching (the wait
      # is cancellable without cancelling the request, which other clients of the cluster may share).
      def wait_for_topic(topic)
        deadline = @clock.call + @metadata_wait
        # Not `rescue Error` + transient?: a KafkaError raised by the refresh (even a retriable one) must propagate,
        # only transport failures are waited out here.
        classify = lambda do |error, _attempt|
          case error
          when ConnectionError, NoBrokerAvailableError then :retry
          when MetadataWaitExceeded then :timeout
          else :raise
          end
        end
        Retry.until_deadline(deadline, backoff: @backoff, classify: classify, clock: @clock,
          timeout: ->(last_error) {unavailable_error(topic, @tracker.last_error || last_error)}) do |attempt|
          check_open!
          await_fetch(topic, deadline, first: attempt == 1)
          info = @cluster.cached_metadata&.topics&.[](topic)
          if usable?(info)
            known(topic)
            next info
          end
          code = info ? info.error_code : Errors::Code::UNKNOWN_TOPIC_OR_PARTITION
          error = Errors.exception_for(code.zero? ? Errors::Code::LEADER_NOT_AVAILABLE : code, "topic #{topic.inspect} is not available")
          raise error unless error.retriable?
          raise Retry::Again.new(error)
        end
      end

      class MetadataWaitExceeded < StandardError; end
      private_constant :MetadataWaitExceeded

      # Has the tracker fetch `topic`, giving up (MetadataWaitExceeded) when `deadline` passes. The first attempt
      # always runs, even with `metadata_wait: 0`: then one round is awaited, bounded by the request timeout only.
      def await_fetch(topic, deadline, first:)
        remaining = deadline - @clock.call
        once = first && remaining <= 0
        reached = @tracker.wait(@tracker.stale!([topic]), timeout: once ? nil : remaining, until_failure: once)
        return if reached
        check_open!
        raise(once && @tracker.last_error || MetadataWaitExceeded)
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
        return false unless entry.callback
        # Only the callback, the handle and the size are queued: a slow callback must not keep record payloads
        # alive. The record's buffer room stays reserved until the callback fiber takes the item off the queue, so
        # a slow callback blocks `produce` (backpressure) and the queue holds at most max_buffered_records items.
        # Never blocks: the dispatcher and sender fibers call this.
        @callbacks.enqueue([entry.callback, entry.handle, entry.size])
        true
      end

      def run_callbacks
        while (item = @callbacks.dequeue)
          callback, handle, size = item
          @accumulator.release(size)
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
        deadline = refresh_leaderless(now)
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

      # Asks the tracker to refresh the topics that have batches waiting for a leader, paced with backoff. Returns the
      # time the dispatcher should look again (nil when nothing is leaderless).
      def refresh_leaderless(now)
        leaderless = @accumulator.leaderless_topics
        if leaderless.empty?
          @leaderless_attempts = 0
          return nil
        end
        if now >= @leaderless_refresh_at
          stale_metadata(leaderless)
          @leaderless_attempts += 1
          @leaderless_refresh_at = now + @backoff.delay(@leaderless_attempts)
        end
        @leaderless_refresh_at
      end

      # Called by the tracker after every round of the cluster. Errors a later round may get past are left to the
      # tracker's retries; the rest (authentication, TLS, authorization) would only repeat, so batches that wait for a
      # leader fail with them.
      def metadata_round(topics, error)
        if error
          fail_leaderless(topics, error) unless transient?(error)
        else
          fail_topics_with_errors(@cluster.cached_metadata, topics)
        end
        wake
      end

      # Errors a later refresh may get past: broker trouble and anything marked retriable.
      def transient?(error)
        error.is_a?(Error) && error.transient?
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

      # Asks for a producer id until it gets one: no deadline of its own (the delivery timeout of the buffered records
      # ends it, see below). Retries transport failures (after a metadata refresh) and retriable answers.
      def init_producer_id
        Retry.until_deadline(nil, backoff: @backoff, classify: Retry::TRANSIENT) do |attempt|
          # Every buffered record may have failed (delivery timeout) while this kept retrying: nobody needs an id
          # then. Stop; the next produce starts initialization again (start_init_producer_id).
          next unless @accumulator.pending?
          error = nil
          begin
            response = init_producer_id_request(attempt - 1)
            if response.error_code.zero?
              @idempotence.install(response.producer_id, response.producer_epoch)
              @accumulator.reset_sequences
              next
            end
            error = Errors.exception_for(response.error_code, "InitProducerId")
          rescue UnsupportedVersionError => e
            next fatal!(self.class.fatal_error("the broker cannot give out producer ids: #{e.message} " \
              "(pass idempotent: false)", e))
          rescue Error => e
            raise unless e.transient?
            # The cached broker list may be stale (every advertised address unreachable): nothing else asks for
            # metadata while the leaders are cached, so ask here; a refresh falls back to the bootstrap addresses.
            stale_metadata(@known_topics.to_a)
            raise # transient: the loop sleeps and asks again
          end
          unless error.transient?
            hint = error.respond_to?(:code) && error.code == Errors::Code::CLUSTER_AUTHORIZATION_FAILED ? " (idempotence needs the IdempotentWrite permission; " \
              "pass idempotent: false to go without)" : ""
            next fatal!(self.class.fatal_error("InitProducerId failed: #{error.message}#{hint}", error))
          end
          raise Retry::Again.new(error)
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

      # `wait_callbacks: false` (the owner is gone: nobody can be waiting for the callbacks) stops the callback
      # fiber instead of waiting for it, so a callback that never returns cannot keep the sockets open.
      def shutdown(wait_callbacks: true)
        @closed = true
        @tracker.unsubscribe(@tracker_round)
        @tracker.unwatch(@known_topics.to_a) # one release per watch: other clients of the cluster keep theirs
        @known_topics.clear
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
