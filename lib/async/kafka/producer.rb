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
require_relative "producer/config"
require_relative "producer/record_input"
require_relative "producer/idempotence"
require_relative "producer/lifecycle"
require_relative "producer/sender"
require_relative "producer/dispatcher"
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
      TOPIC_NAME = TopicPartition::TOPIC_NAME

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

        @config = Config.build(acks: acks, idempotent: idempotent, linger: linger, max_batch_bytes: max_batch_bytes,
          max_message_bytes: max_message_bytes, max_buffered_records: max_buffered_records,
          max_buffered_bytes: max_buffered_bytes, max_request_bytes: max_request_bytes, retries: retries,
          delivery_timeout: delivery_timeout, request_timeout: request_timeout, compression: compression,
          partitioner: partitioner, max_in_flight: max_in_flight, retry_backoff: retry_backoff,
          retry_backoff_max: retry_backoff_max, retry_ambiguous: retry_ambiguous, max_block: max_block,
          metadata_wait: metadata_wait, clock: clock, random: random, owner_check_interval: owner_check_interval,
          value_serializer: value_serializer, key_serializer: key_serializer, logger: logger)
        @logger = logger
        @parent = Async::Task.current
        @owns_cluster = cluster.nil?
        @cluster = cluster || Cluster.new(bootstrap_servers: bootstrap_servers, client_id: client_id,
          max_in_flight: max_in_flight, clock: clock, **cluster_options)
        @tracker = @cluster.metadata_tracker
        @lifecycle = Lifecycle.new
        @known_topics = Set.new
        @partition_cache = {}
        partitioner = @config.partitioner
        @accumulator = Accumulator.new(max_batch_bytes: max_batch_bytes, linger: linger,
          max_records: max_buffered_records, max_bytes: max_buffered_bytes, delivery_timeout: delivery_timeout,
          compression: compression, clock: clock, wake: -> {@dispatcher.wake}, leader_lookup: method(:leader_of),
          on_batch_sealed: (partitioner.method(:batch_sealed) if partitioner.is_a?(Partitioner::Default)),
          on_settled: method(:entry_settled), logger: @logger)
        @idempotence = Idempotence.new(@config.idempotent).bind(accumulator: @accumulator, cluster: @cluster,
          owner: self, backoff: @config.backoff, on_refresh: ->(topics) {@dispatcher.stale_metadata(topics)},
          known_topics: -> {@known_topics.to_a}, on_fatal: method(:fatal!), wake: -> {@dispatcher.wake})
        @dispatcher = Dispatcher.new(config: @config, cluster: @cluster, tracker: @tracker,
          accumulator: @accumulator, idempotence: @idempotence, owner: self, fatal: -> {@lifecycle.error},
          on_fatal: method(:fatal!), on_stop: method(:stopped_from_outside))
        @callbacks = Async::Queue.new
        @callback_task = @parent.async(transient: true, annotation: "kafka producer callbacks") {run_callbacks}
        @dispatcher.start(@parent)
        # The task that created the producer ended or was stopped without close: stop everything (async would
        # otherwise leave these transient fibers and the sockets running).
        @watch = OwnerWatch.start(@parent, interval: owner_check_interval, annotation: "kafka producer owner") do
          close(flush: false, wait_callbacks: false) unless @lifecycle.shutting_down?
        end
      end

      def idempotent? = @config.idempotent
      def closed? = @lifecycle.closed?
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
        RecordInput.validate_topic!(topic)
        topic = topic.dup.freeze unless topic.frozen? # the caller may mutate its String after produce returns
        input = RecordInput.build(@config, topic, value, key: key, partition: partition, headers: headers,
          timestamp: timestamp)
        enqueue(input, callback)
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
        RecordInput.validate_topic!(topic)
        unless records.is_a?(Array) && records.all?(Hash)
          raise ArgumentError, "records must be an Array of Hashes with value:, key:, headers:, timestamp:, partition:"
        end
        topic = topic.dup.freeze unless topic.frozen?
        inputs = records.each_with_index.map do |record, index|
          unknown = record.keys - RECORD_KEYS
          raise ArgumentError, "record #{index}: unknown key #{unknown.first.inspect} (expected #{RECORD_KEYS.join(", ")})" unless unknown.empty?
          raise ArgumentError, "record #{index}: value: is required (pass value: nil for a tombstone)" unless record.key?(:value)
          begin
            RecordInput.build(@config, topic, record[:value], key: record[:key], partition: record[:partition],
              headers: record[:headers], timestamp: record[:timestamp])
          rescue ArgumentError, MessageTooLargeError => e
            raise e.class, "record #{index}: #{e.message}"
          end
        end
        check_partitions!(topic, inputs)
        inputs.map {|input| enqueue(input, callback)}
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
        if @lifecycle.shutting_down?
          # The closer waits for the callback fiber to finish (see #shutdown), so a callback must not wait for it.
          return self if @callback_task.equal?(Async::Task.current?)
          @lifecycle.wait_done
          return self
        end
        @lifecycle.transition!(:closing)
        @watch&.stop unless @watch&.equal?(Async::Task.current?)
        @accumulator.wake_waiters
        begin
          if flush && Async::Task.current? && !@lifecycle.error
            begin
              self.flush(timeout: timeout)
            rescue WaitTimeoutError
              nil
            end
          end
        ensure
          # Also when this fiber is cancelled (task stop, an outer timeout) while flushing: other closers wait
          # for the shutdown, so it must always happen once the producer is :closing.
          shutdown(wait_callbacks: wait_callbacks)
        end
        self
      end

      def self.fatal_error(message, cause)
        raise ProducerFatalError, message, cause: cause
      rescue ProducerFatalError => e
        e
      end

      private

      # An unrecoverable failure: everything pending fails, the producer refuses new records.
      def fatal!(error)
        return unless @lifecycle.fail!(error.is_a?(ProducerFatalError) ? error : self.class.fatal_error("producer failed: #{error.class}: #{error.message}", error))
        Console.warn(self, "producer failed", @lifecycle.error)
        @accumulator.fail_all(@lifecycle.error)
        @dispatcher.wake
      end

      # The dispatcher fiber ended without close or a fatal error (the reactor ended): nothing will ever send
      # again, so refuse new records and release later closers instead of handing out handles that never settle.
      def stopped_from_outside
        return if @lifecycle.closed? || @lifecycle.error
        @lifecycle.transition!(:closed)
        @lifecycle.done!
        @accumulator.wake_waiters
      end

      # Up-front check of the explicit partitions of produce_many against the topic's partition count.
      def check_partitions!(topic, inputs)
        explicit = inputs.each_with_index.select {|input, _| input.partition}
        return if explicit.empty?
        count, = partitions_of(topic_info(topic))
        explicit.each do |input, index|
          next if input.partition < count
          raise ArgumentError, "record #{index}: partition #{input.partition} is out of range for topic " \
            "#{topic.inspect} (it has #{count}: 0...#{count})"
        end
      end

      # Reserves buffer room (waiting while it is full), picks the partition and appends; returns the handle.
      def enqueue(input, callback)
        topic = input.topic
        size = input.size
        info = topic_info(topic)
        @accumulator.reserve(size, max_block: @config.max_block) {check_open!}
        begin
          partition = choose_partition(topic, input.key, input.value, info, input.partition)
          # A partitioner may suspend this fiber while the producer is closed and its buffer failed: appending
          # now would leave a handle that never settles. Nothing suspends between this check and the append.
          check_open!
          handle = DeliveryHandle.new(topic, partition)
          record = Record.new(key: input.key, value: input.value, headers: input.headers, timestamp: input.timestamp)
          @accumulator.append(Entry.new(nil, topic, partition, record, size, handle, callback))
        rescue Exception # rubocop:disable Lint/RescueException
          @accumulator.release(size)
          raise
        end
        handle
      end

      def check_open!
        raise ProducerClosedError, "the producer is #{@lifecycle.closed? ? "closed" : "closing"}" if @lifecycle.shutting_down?
        raise @lifecycle.error if @lifecycle.error
      end

      def choose_partition(topic, key, value, info, explicit)
        count, available = partitions_of(info)
        if explicit
          return explicit if explicit < count
          raise ArgumentError, "partition #{explicit} is out of range for topic #{topic.inspect} (it has #{count}: 0...#{count})"
        end
        chosen = @config.partitioner.call(topic: topic, key: key, value: value, partition_count: count,
          available_partitions: available)
        unless chosen.is_a?(Integer) && chosen >= 0 && chosen < count
          raise ArgumentError, "partitioner #{@config.partitioner.class} chose #{chosen.inspect} for topic #{topic.inspect}, " \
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
        deadline = @config.clock.call + @config.metadata_wait
        # Not `rescue Error` + transient?: a KafkaError raised by the refresh (even a retriable one) must propagate,
        # only transport failures are waited out here.
        classify = lambda do |error, _attempt|
          case error
          when ConnectionError, NoBrokerAvailableError then :retry
          when MetadataWaitExceeded then :timeout
          else :raise
          end
        end
        Retry.until_deadline(deadline, backoff: @config.backoff, classify: classify, clock: @config.clock,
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
        remaining = deadline - @config.clock.call
        once = first && remaining <= 0
        reached = @tracker.wait(@tracker.stale!([topic]), timeout: once ? nil : remaining, until_failure: once)
        return if reached
        check_open!
        raise(once && @tracker.last_error || MetadataWaitExceeded)
      end

      def unavailable_error(topic, last_error)
        if last_error.is_a?(KafkaError)
          Errors.exception_for(last_error.code, "topic #{topic.inspect} did not become available within " \
            "#{@config.metadata_wait}s (does it exist? the producer never auto-creates topics: create it first, " \
            "e.g. with Async::Kafka::Admin#create_topic)")
        else
          last_error || RequestTimeoutError.new("the Metadata request for topic #{topic.inspect} was not answered " \
            "within metadata_wait (#{@config.metadata_wait}s)", request_sent: true)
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

      # ---- shutdown ----

      # `wait_callbacks: false` (the owner is gone: nobody can be waiting for the callbacks) stops the callback
      # fiber instead of waiting for it, so a callback that never returns cannot keep the sockets open.
      def shutdown(wait_callbacks: true)
        @lifecycle.transition!(:closed)
        @tracker.unwatch(@known_topics.to_a) # one release per watch: other clients of the cluster keep theirs
        @known_topics.clear
        @dispatcher.stop
        @accumulator.fail_all(@lifecycle.error || ProducerClosedError.new("the producer was closed before the record was delivered"))
        @callbacks.close
        unless @callback_task.equal?(Async::Task.current?)
          wait_callbacks ? @callback_task.wait : @callback_task.stop
        end
      ensure
        # The owned connections are released even when the closer was cancelled while the callback fiber was
        # still draining (otherwise the sockets would leak: later close calls return as soon as the shutdown is done).
        begin
          # Produce (and InitProducerId) connections are the producer's own: cancelling a request closes its
          # connection, which must never take down another client's request on a shared cluster.
          @cluster.close_owner_connections(self)
          @cluster.close if @owns_cluster
        ensure
          @lifecycle.done!
        end
      end
    end
  end
end
