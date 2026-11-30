# frozen_string_literal: true

require "async"
require "async/condition"
require "async/semaphore"

require_relative "errors"
require_relative "options"
require_relative "runtime"
require_relative "validate"
require_relative "wakeup"
require_relative "waiting"
require_relative "consumer"
require_relative "processing/offset_tracker"
require_relative "processing/commit_policy"

module Async
  module Kafka
    # Added to an exception a handler raised that ended a Processor (the exception itself is raised unchanged, so
    # `rescue MyError` and `rescue_from MyError` keep working): says which message it was about.
    module MessageFailure
      attr_accessor :kafka_record

      def kafka_topic = kafka_record&.topic
      def kafka_partition = kafka_record&.partition
      def kafka_offset = kafka_record&.offset
    end

    # What Processor#stats returns. Offsets are "next offset to read" (what a commit stores). `committed_offsets` and
    # `watermarks` are keyed by TopicPartition; `paused` and `assigned` are Arrays of TopicPartition. `lag` is
    # {TopicPartition => offsets behind} from `Consumer#fetched_lag` (no I/O, as old as the partition's last fetch).
    ProcessorStats = Data.define(:delivered, :processed, :failed, :skipped, :in_flight, :queued, :commits,
      :stale_commits, :committed_offsets, :watermarks, :paused, :assigned, :lag)

    # The message-processing layer on top of a group Consumer: it polls, runs your handler for every message under
    # an ordering rule and a concurrency limit, tracks which offsets are finished, and commits them.
    #
    #   processor = Async::Kafka::Processor.new(["orders"], bootstrap_servers: "localhost:9092", group_id: "billing",
    #     commit: :batch, ordering: :partition)
    #   processor.run {|message| handle(message)}      # returns after #stop, raises when a handler failed
    #
    # `Async::Kafka.consume` is the same in one call. The processor owns the commit policy: its consumer is created
    # with `enable_auto_commit: false` (a consumer passed in with `consumer:` must have it off) and every commit goes
    # through `Consumer#commit(offsets)` with the processor's own watermarks. The consumer is closed by `run`.
    #
    # Commit modes (`commit:`; the committed offset is always the last finished message + 1):
    # * `:batch` (default): finished offsets are resolved in memory and committed every `commit_interval` seconds or
    #   `commit_threshold` finished messages, whichever comes first, and always on revoke, on shutdown and after a
    #   handler error. A crash re-delivers at most what finished since the last commit (plus what was running).
    # * `:message`: a commit is started as soon as a message finished. One commit request is in flight at a time;
    #   messages that finish meanwhile are covered by the next request (latest watermark wins), so under load one
    #   request covers many messages, but nothing waits on a timer. A crash re-delivers at most the running messages.
    # With `ordering: :key` or `:none` both modes also re-deliver the finished messages that sit behind an unfinished
    # one in their partition: the committed watermark stops at the oldest unfinished message, so after a crash
    # everything that finished after it is replayed (at most `max_outstanding_records` of them per partition).
    #
    # Ordering (`ordering:`):
    # * `:partition` (default): one message at a time per partition, in offset order; partitions run concurrently.
    # * `:key`: messages of one partition with the same key run one at a time in order, other keys concurrently.
    #   Messages without a key are one more serial lane per partition. Same key in different partitions is not ordered.
    # * `:none`: every message is a concurrent task. Unsafe for order-sensitive work.
    # For `:key` and `:none` (and always) only the contiguous prefix of finished offsets is committed: the watermark of
    # a partition never passes a message that has not finished or has failed.
    #
    # Concurrency: at most `concurrency` handlers run at once (an Async::Semaphore), or whatever the `spawn:` hook
    # allows: `spawn` is called with a block that must run as a concurrent task, and may block its caller while its
    # own limit is reached (the async-runner integration passes the job's `--jobs` semaphore this way).
    #
    # Backpressure: the dispatcher polls only while fewer than `max_queued_records` (default 2 x concurrency) messages are
    # queued or running; a partition with `max_lane_records` messages queued is paused (and resumed when its queue
    # drained to half) while another partition has fetched records waiting for room, so one slow partition cannot
    # take the whole budget. With `:key` and `:none`, finished messages behind one that is still running cannot be
    # committed yet and the tracker remembers each of them: a partition with `max_outstanding_records` (default
    # 10_000, at least 2 x max_queued_records) delivered offsets past its watermark is paused until the watermark
    # catches up to half of that, so one stuck handler cannot grow memory without bound (`:partition` ordering never
    # gets near the limit). While nothing is polled the dispatcher calls
    # `Consumer#keepalive!` every `keepalive_interval` seconds, so `max_poll_interval` is never hit by a busy handler;
    # the heartbeat is independent anyway (see Consumer). The consumer's own fetch buffer is capped too
    # (`max_buffered_records`, default 4 x max_queued_records).
    #
    # Handler contract: the handler is called as `handler.call(message)` with exactly one argument, a ConsumerRecord
    # (also named Async::Kafka::Message); it never receives the processor. Code that needs it (`stop`, `stats`,
    # `commit_now`) creates the Processor itself and calls `run`: `processor = Processor.new(...);
    # processor.run {|message| ... processor.stop ...}`.
    #
    # Deserializers (`key_deserializer:`, `value_deserializer:`, callables taking the bytes of a non-nil key / value):
    # applied in the handler's task right before the handler runs, so the handler gets `message.value` deserialized
    # (`raw_value` keeps the bytes) and a deserializer that raises (DeserializationError, with the original error as
    # `cause`) fails that one message like a failing handler would: it goes to `on_error` with the undeserialized
    # message and the other messages are not affected. (Not applied to the Consumer you pass as `consumer:`; give that
    # one its own deserializers, then a failure is raised from its `poll` and fails the processor.)
    #
    # Errors (`on_error:`): a StandardError from the handler is passed to `on_error`.
    # * `:raise` (default): unhandled. The processor stops dispatching, lets the running handlers finish (bounded by
    #   `shutdown_timeout`), commits what finished below the failed message, leaves the group, closes, and `run`
    #   raises the original error (with MessageFailure, see `failure`).
    # * `:skip`: logged at error level; the message counts as finished.
    # * a callable `->(error, message) {}`: handled when it returns, unhandled when it raises.
    # Cancellation (Async::Cancel/Stop, Interrupt, Terminate) is not an error: `run` shuts down gracefully, then the
    # exception continues on its way. Handlers that did not finish are never marked as done.
    #
    # Rebalances (the group callbacks run in the member's fiber): on revoke, queued messages of the revoked
    # partitions are dropped, their running handlers are awaited (at most `revoke_timeout`, default 80% of the
    # consumer's rebalance_timeout; then cancelled), their watermarks committed synchronously, and only then the
    # callback returns, so the rejoin waits for it. Nothing below the committed watermark is repeated; with
    # `ordering: :key` the queued messages of the other lanes are dropped too, so a message that already finished
    # beyond a dropped queued offset is delivered again to the next owner (at-least-once, as everywhere).
    # On lost membership nothing is committed: the handlers are
    # cancelled and their results discarded (a handler that cannot be cancelled may still finish, harmlessly).
    # `on_assigned` / `on_revoked` / `on_lost` of the user run after the processor's own work.
    class Processor
      Failure = Struct.new(:error, :record)
      COMMIT_MODES = %i[batch message].freeze
      ORDERINGS = %i[partition key none].freeze
      NO_KEY = :no_key
      CANCEL_GRACE = 2
      # Default for `max_outstanding_records`, raised to 2 x max_queued_records when that is larger.
      DEFAULT_MAX_OUTSTANDING = 10_000

      # The options of a Processor; every other option goes to the Consumer it builds (Consumer::OPTIONS and
      # Cluster::OPTIONS), except `enable_auto_commit`, which the processor owns.
      OPTIONS = Options::Schema.new("Processor").tap do |schema|
        schema.option :commit, default: :batch, unit: ":batch or :message",
          doc: "when offsets are committed: :batch (after commit_threshold messages or commit_interval) or :message (every finished message, in order)",
          check: ->(name, value) do
            mode = value.respond_to?(:to_sym) ? value.to_sym : value
            raise ConfigError, "commit must be :batch or :message (got #{value.inspect})" unless COMMIT_MODES.include?(mode)
          end
        schema.option :ordering, default: :partition, unit: ":partition, :key or :none",
          doc: "which messages may run concurrently: one per partition, one per key within a partition, or all",
          check: ->(name, value) do
            mode = value.respond_to?(:to_sym) ? value.to_sym : value
            raise ConfigError, "ordering must be :partition, :key or :none (got #{value.inspect})" unless ORDERINGS.include?(mode)
          end
        schema.option :concurrency, default: 100, check: Validate::POSITIVE_INTEGER, unit: "handlers",
          doc: "handlers running at once"
        schema.option :commit_interval, default: 5, check: Validate::POSITIVE, unit: "seconds",
          doc: "with commit: :batch, the longest a finished message waits for its commit"
        schema.option :commit_threshold, default: 1000, check: Validate::POSITIVE_INTEGER, unit: "messages",
          doc: "with commit: :batch, finished messages that trigger a commit"
        schema.option :shutdown_timeout, default: 30, check: Validate::NON_NEGATIVE, unit: "seconds",
          doc: "how long running handlers get to finish when the processor stops"
        schema.option :on_error, default: :raise, unit: ":raise, :skip or a callable (error, message)",
          doc: "what a failing handler does: stop the processor, skip the message, or ask the callable",
          check: ->(_name, value) do
            unless value == :raise || value == :skip || value.respond_to?(:call)
              raise ConfigError, "on_error must be :raise, :skip or a callable taking (error, message) (got #{value.inspect})"
            end
          end
        schema.option :spawn, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "runs a handler as a task of your choosing (a block runs as a concurrent task)"
        schema.option :max_queued_records, nullable: true, default_label: "2 x concurrency", check: Validate::POSITIVE_INTEGER,
          unit: "messages", doc: "polled messages waiting for a free handler"
        schema.option :max_lane_records, nullable: true, default_label: "max_queued_records / 2", check: Validate::POSITIVE_INTEGER,
          unit: "messages", doc: "queued messages of one lane (partition or key)"
        schema.option :max_outstanding_records, nullable: true, default_label: "max(#{DEFAULT_MAX_OUTSTANDING}, 2 x max_queued_records)",
          check: Validate::POSITIVE_INTEGER, unit: "messages", doc: "queued plus running plus finished-but-uncommitted messages"
        schema.option :revoke_timeout, nullable: true, default_label: "80% of the consumer's rebalance_timeout",
          check: Validate::POSITIVE, unit: "seconds", doc: "how long the handlers of revoked partitions get to finish"
        schema.option :poll_timeout, default: 0.5, check: Validate::POSITIVE, unit: "seconds",
          doc: "longest a poll waits (capped to a quarter of max_poll_interval)"
        schema.option :keepalive_interval, default: 1.0, check: Validate::POSITIVE, unit: "seconds",
          doc: "how often the group is told the processor is alive while every handler is busy (capped like poll_timeout)"
        schema.option :on_assigned, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "called with the assigned partitions, after the processor's own work"
        schema.option :on_revoked, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "called with the revoked partitions, after the processor's own work"
        schema.option :on_lost, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "called when the membership was lost, after the processor's own work"
        schema.option :key_deserializer, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "applied to message keys (see Consumer)"
        schema.option :value_deserializer, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "applied to message values (see Consumer)"
        schema.import Options::COMMON, :logger, :clock, :random, :instrumentation
      end

      # Everything the processor knows about one assigned partition.
      class PartitionState
        attr_reader :tp, :tracker, :lanes
        attr_accessor :queued, :running, :paused, :closed, :lost

        def initialize(tp)
          @tp = tp
          @tracker = Processing::OffsetTracker.new(tp)
          @lanes = {}
          @queued = 0
          @running = 0
          @paused = false
          @closed = false
          @lost = false # membership of the partition is gone: whatever a handler still does is discarded
        end
      end

      # A queue of messages that must run one after the other (`serial`) or may overlap (`:none`).
      class Lane
        attr_reader :partition, :key, :queue, :serial
        attr_accessor :running, :ready

        def initialize(partition, key, serial:)
          @partition = partition
          @key = key
          @serial = serial
          @queue = []
          @running = 0
          @ready = false
        end
      end
      private_constant :Lane

      # What the processor calls on its consumer: a Consumer, or a double such as Testing::Consumer, must have these.
      PROCESSOR_CONSUMER_API = %i[subscribe poll commit pause resume keepalive! buffered_besides? fetched_lag close
        group_state auto_commit? max_poll_interval rebalance_timeout].freeze
      private_constant :PROCESSOR_CONSUMER_API

      attr_reader :consumer, :failure, :commit_mode, :ordering

      # `topics` (names or Regexps, see Consumer#subscribe) are subscribed by `run`. Options not listed in OPTIONS (bootstrap_servers:, group_id:, client_id:,
      # group_instance_id:, session_timeout:, ... see Consumer) go to the Consumer. Must be called inside a reactor.
      # An unknown option raises ConfigError (with a "did you mean" hint).
      def initialize(topics, consumer: nil, **options)
        # bootstrap_servers: and cluster: are arguments of Consumer.new, not options of its schema
        own, consumer_options = Options.partition(options.except(:bootstrap_servers, :cluster), own: OPTIONS,
          rest: [Consumer::OPTIONS, Cluster::OPTIONS])
        consumer_options.merge!(options.slice(:bootstrap_servers, :cluster))
        resolved = OPTIONS.resolve(own)
        @commit_mode = resolved[:commit].to_sym
        @ordering = resolved[:ordering].to_sym
        concurrency = resolved[:concurrency]
        @max_queued = resolved[:max_queued_records] || 2 * concurrency
        # small polls: `poll` serves partitions round-robin per call, so the queue fills evenly instead of one lane at a time
        @poll_batch = [[@max_queued / 8, 1].max, 500].min
        @max_lane = resolved[:max_lane_records] || [@max_queued / 2, 1].max
        @max_outstanding = resolved[:max_outstanding_records] || [DEFAULT_MAX_OUTSTANDING, 2 * @max_queued].max
        @callbacks = resolved.slice(:on_assigned, :on_revoked, :on_lost)
        @topics = topics
        @on_error = resolved[:on_error]
        @key_deserializer = resolved[:key_deserializer]
        @value_deserializer = resolved[:value_deserializer]
        @spawn = resolved[:spawn]
        @concurrency = concurrency
        @shutdown_timeout = resolved[:shutdown_timeout]
        @poll_timeout = resolved[:poll_timeout]
        @keepalive_interval = resolved[:keepalive_interval]
        @runtime = Runtime.from(resolved)
        @logger = @runtime.logger
        @instrumenter = @runtime.instrumenter
        @policy = Processing::CommitPolicy.build(@commit_mode, interval: resolved[:commit_interval],
          threshold: resolved[:commit_threshold], clock: @runtime.clock)
        # the runtime the processor was given reaches the consumer it builds (a consumer: passed in keeps its own)
        @consumer = build_consumer(consumer, consumer_options, own.slice(:logger, :clock, :random, :instrumentation))
        # a poll that waits longer than max_poll_interval would itself make the member leave
        if (interval = @consumer.max_poll_interval)
          @poll_timeout = [@poll_timeout, interval / 4.0].min
          @keepalive_interval = [@keepalive_interval, interval / 4.0].min
        end
        @revoke_timeout = resolved[:revoke_timeout] || (rebalance = @consumer.rebalance_timeout || 300
                                             [rebalance * 0.8, rebalance - 5].max)
        init_state
      end

      # Subscribes and processes messages with the block (called with a ConsumerRecord) until `stop`, a failure or
      # cancellation; then shuts down (see `shutdown`). Returns the stats; raises the failure, if any.
      def run(&handler)
        raise ArgumentError, "run needs a block that takes the message" unless handler
        raise StateError, "this processor was already started" if @started
        raise ReactorRequiredError, "Processor#run must be called inside an Async reactor" unless Async::Task.current?
        @started = true
        @handler = handler
        begin
          start
          @stop_wakeup.wait until @stop_requested
        ensure
          shutdown
        end
        raise @failure.error if @failure
        stats
      end

      # Asks the processor to shut down: nothing new is dispatched, running handlers finish, offsets are committed,
      # the group is left and the consumer closed, all by the fiber that is in `run`. Idempotent; never blocks
      # unless `wait: true` (ignored when called from a handler, which would wait for itself).
      def stop(wait: false)
        request_stop
        self.wait if wait && @started && !@running.key?(Async::Task.current?)
        self
      end

      # Blocks until `run` finished its shutdown.
      def wait
        @finished_condition.wait until @finished
        self
      end

      def stopped? = @stop_requested
      def finished? = @finished

      # Commits every watermark now and waits for the broker. Returns the offsets stored. A commit refused because
      # the member left its generation is dropped (counted in stats) and returns {}.
      def commit_now = commit_offsets

      def in_flight = @in_flight
      def queued = @queued
      def committed_offsets = @committed.dup
      def watermarks = @partitions.each_with_object({}) {|(tp, part), acc| acc[tp] = part.tracker.watermark if part.tracker.watermark}

      def stats
        ProcessorStats.new(delivered: @delivered, processed: @processed, failed: @failed, skipped: @skipped,
          in_flight: @in_flight, queued: @queued, commits: @commits, stale_commits: @stale_commits,
          committed_offsets: committed_offsets, watermarks: watermarks,
          paused: @partitions.values.select(&:paused).map(&:tp), assigned: @partitions.keys,
          lag: @consumer.fetched_lag)
      end

      private

      def init_state
        @partitions = {}
        @topic_partitions = {} # {topic => {partition => TopicPartition}}, see topic_partition_of
        @ready = []
        @running = {}
        @cancelled = {}.compare_by_identity # handler tasks stopped by us: whatever they report afterwards is void
        @committed = {}
        @queued = 0
        @in_flight = 0
        @delivered = 0
        @processed = 0
        @failed = 0
        @skipped = 0
        @commits = 0
        @stale_commits = 0
        @started = false
        @stop_requested = false
        @stopping = false
        @shut_down = false
        @finished = false
        @failure = nil
        @commit_error = nil
        @stop_wakeup = Wakeup.new
        @work = Wakeup.new
        @capacity = Wakeup.new
        @commit_wakeup = Wakeup.new
        @idle = Async::Condition.new
        @finished_condition = Async::Condition.new
        @commit_lock = Async::Semaphore.new(1)
      end

      def build_consumer(consumer, options, runtime_options)
        if consumer
          raise ConfigError, "pass either consumer: or consumer options, not both (got #{options.keys.inspect})" unless options.empty?
          unless consumer.is_a?(Consumer) || (PROCESSOR_CONSUMER_API - consumer.methods).empty?
            raise ConfigError, "consumer must be an Async::Kafka::Consumer (or an Async::Kafka::Testing::Consumer)"
          end
          raise ConfigError, "the consumer needs a group_id" if consumer.group_state.nil?
          if consumer.auto_commit?
            raise ConfigError, "the processor commits offsets itself: create the consumer with enable_auto_commit: false"
          end
          return consumer
        end
        raise ConfigError, "a processor needs a group_id: (or a consumer:)" unless options[:group_id]
        if options.fetch(:enable_auto_commit, false)
          raise ConfigError, "the processor commits offsets itself: enable_auto_commit cannot be turned on (use commit: :batch or :message)"
        end
        options = {max_buffered_records: [4 * @max_queued, 1000].max}.merge(runtime_options).merge(options)
        Consumer.new(**options, enable_auto_commit: false)
      end

      # ---- start and stop ----

      def start
        @semaphore = Async::Semaphore.new(@concurrency, parent: Async::Task.current) unless @spawn
        @spawn ||= ->(&block) {@semaphore.async {block.call}}
        parent = Async::Task.current
        @committer = parent.async(transient: true, annotation: "kafka processor commits") {guarded(:commit_loop)}
        @scheduler = parent.async(transient: true, annotation: "kafka processor scheduler") {guarded(:schedule_loop)}
        @dispatcher = parent.async(transient: true, annotation: "kafka processor dispatcher") {guarded(:dispatch_loop)}
        @consumer.subscribe(@topics, on_assigned: method(:on_assigned), on_revoked: method(:on_revoked),
          on_lost: method(:on_lost))
      end

      def guarded(name)
        send(name)
      rescue StandardError => e
        fail_processor(e) unless @stopping
      end

      def request_stop
        return if @stop_requested
        @stop_requested = true
        @stop_wakeup.set
      end

      def fail_processor(error)
        @failure ||= Failure.new(error, nil)
        request_stop
      end

      # Graceful shutdown, run by the fiber in `run` (also when it was cancelled): stop polling and dispatching, let
      # the running handlers finish (shutdown_timeout, then cancel them), commit the watermarks, leave the group and
      # close. Nothing in here raises: a problem is logged, or kept to be raised once `run` is not being cancelled.
      def shutdown
        return if @shut_down
        @shut_down = true
        @stopping = true
        @stop_requested = true
        step("stopping the dispatcher") {@dispatcher&.stop}
        step("dropping queued messages") {@partitions.each_value {|part| discard(part)}}
        # The scheduler stays until the handlers are done: a spawn hook may make its tasks children of the caller.
        @work.set
        step("waiting for running handlers") {drain}
        step("stopping the scheduler") {@scheduler&.stop}
        step("the final commit") do
          commit_offsets
        rescue StandardError => e
          @commit_error ||= e
          log_error("final commit failed", e)
        end
        step("stopping the commit loop") {@committer&.stop}
        step("closing the consumer") do
          @partitions.each_value {|part| part.closed = true}
          @partitions.clear
          @consumer.close(commit: false)
        rescue ConsumerFatalError => e
          @failure ||= Failure.new(e, nil)
        end
        @failure ||= Failure.new(@commit_error, nil) if @commit_error
      ensure
        @finished = true
        @finished_condition.signal
      end

      def step(what)
        yield
      rescue StandardError => e
        log_error("shutdown failed while #{what}", e)
      end

      # Waits for the running handlers (at most shutdown_timeout) and keeps the group member alive meanwhile: the
      # dispatcher, which does that while running, is already stopped, and a member that stays silent for
      # max_poll_interval leaves the group and revokes (with revoke_timeout, not shutdown_timeout) under the handlers.
      def drain
        deadline = @runtime.now + @shutdown_timeout
        until @in_flight.zero?
          left = deadline - @runtime.now
          break if left <= 0
          begin
            @consumer.keepalive!
          rescue StandardError
            nil # a closed or failed consumer has nothing to keep alive; the final steps report it
          end
          wait_until([left, @keepalive_interval].min) {@in_flight.zero?}
        end
        return if @in_flight.zero?
        @logger.warn(self, "#{@in_flight} handler(s) did not finish within shutdown_timeout (#{@shutdown_timeout}s); " \
          "cancelling them (their offsets stay uncommitted)")
        cancel_tasks(@running.keys)
      end

      # Stops `tasks` and waits (at most CANCEL_GRACE) until they are gone: those of `parts` (PartitionStates), or
      # all running handlers when no partitions are given. The handlers of other partitions are not waited for.
      def cancel_tasks(tasks, parts = nil)
        tasks.each do |task|
          next if task.equal?(Async::Task.current?)
          @cancelled[task] = true # before the stop: a failing `ensure` must not look like an ordinary handler error
          task.stop
        end
        wait_until(CANCEL_GRACE) {parts ? parts.all? {|part| part.running.zero?} : @in_flight.zero?}
      end

      # Waits until the block is true, signalled by every completion. True, or false after `timeout` seconds.
      def wait_until(timeout)
        Waiting.wait(@idle, timeout) {yield}
      end

      # ---- dispatcher ----

      def dispatch_loop
        until @stop_requested
          free = @max_queued - (@queued + @in_flight)
          if free <= 0
            @partitions.each_value {|part| pause_if_full(part)}
            @consumer.keepalive!
            @capacity.wait(@keepalive_interval)
            next
          end
          records = @consumer.poll(timeout: @poll_timeout, max_records: [free, @poll_batch].min)
          unless records.empty?
            route(records)
            instrument_queue
          end
        end
      rescue ConsumerClosedError
        raise unless @stopping
      end

      # The record's TopicPartition, one shared instance per partition (no allocation or validation per record).
      def topic_partition_of(record)
        by_partition = (@topic_partitions[record.topic] ||= {})
        by_partition[record.partition] ||= TopicPartition.new(record.topic, record.partition)
      end

      # No yielding in here: revocation (another fiber) never sees a half-routed batch.
      def route(records)
        touched = {}
        records.each do |record|
          tp = topic_partition_of(record)
          part = (@partitions[tp] ||= PartitionState.new(tp))
          next if part.closed
          part.tracker.delivered(record.offset)
          lane = lane_for(part, record)
          lane.queue << record
          part.queued += 1
          @queued += 1
          @delivered += 1
          touched[part] = true
          ready(lane)
        end
        touched.each_key {|part| pause_if_full(part)}
        @work.set
      end

      def lane_for(part, record)
        key = @ordering == :key ? (record.key || NO_KEY) : nil
        part.lanes[key] ||= Lane.new(part, key, serial: @ordering != :none)
      end

      def ready(lane)
        return if lane.ready || lane.queue.empty? || lane.partition.closed || (lane.serial && lane.running.positive?)
        lane.ready = true
        @ready << lane
        @work.set
      end

      def pause_if_full(part)
        return if part.paused || part.closed
        unless part.tracker.outstanding >= @max_outstanding
          return if part.queued < @max_lane
          # pausing drops the partition's fetch buffer and refetching costs a round trip: only worth it when another
          # partition has fetched records that wait for room in the queue
          return unless @consumer.buffered_besides?(part.tp)
        end
        part.paused = true
        @consumer.pause(part.tp)
      rescue NotAssignedError
        part.paused = false
      end

      def resume_if_drained(part)
        return unless part.paused && part.queued <= @max_lane / 2 && part.tracker.outstanding <= @max_outstanding / 2
        part.paused = false
        @consumer.resume(part.tp) unless part.closed
      rescue NotAssignedError
        nil
      end

      # ---- scheduler: one message at a time out of the ready lanes, a slot per message ----

      def schedule_loop
        until @stop_requested
          lane = @ready.shift
          unless lane
            @work.wait
            next
          end
          lane.ready = false
          next if lane.queue.empty? || lane.partition.closed || (lane.serial && lane.running.positive?)
          record = claim(lane)
          ready(lane)
          launch(lane, record)
        end
      end

      def claim(lane)
        part = lane.partition
        record = lane.queue.shift
        part.queued -= 1
        part.running += 1
        lane.running += 1
        @queued -= 1
        @in_flight += 1
        resume_if_drained(part)
        record
      end

      # The claim is released by `execute` once the block ran. When the spawn hook fails before it handed the block
      # over, nothing will ever run it, so the claim is given back here. A hook that merely schedules the block and
      # returns keeps the claim until the block has run (a hook that drops a block on the floor is a hook bug).
      def launch(lane, record)
        started = false
        @spawn.call do
          started = true
          execute(lane, record)
        end
      rescue Exception # rubocop:disable Lint/RescueException
        release(lane) unless started
        raise
      end

      # Runs in the task the spawn hook provides.
      def execute(lane, record)
        part = lane.partition
        task = Async::Task.current
        @running[task] = part
        return if part.closed || @stop_requested
        resolved = false
        handled = false
        started = @instrumenter && @runtime.now
        begin
          @handler.call(record.deserialize(key_deserializer: @key_deserializer, value_deserializer: @value_deserializer))
          handled = true
          resolved = true
          instrument_handler(record, started, nil) if started
        rescue StandardError => e
          instrument_handler(record, started, e) if started
          # A failure after the partition was lost (a cleanup that raises while the handler is cancelled, a handler
          # that could not be cancelled) is part of the discarded result: no on_error, no stop.
          return if part.lost || @cancelled.key?(task)
          resolved = handler_failed(e, record, part, task)
        end
        # the result of a lost partition, or of a handler we cancelled, is discarded whatever it was: the offset stays
        # uncommitted
        return if part.lost || @cancelled.key?(task)
        @processed += 1 if handled
        if resolved
          part.tracker.done(record.offset)
          resume_if_drained(part)
          @policy.resolved
          @commit_wakeup.set
        else
          part.tracker.fail(record.offset)
        end
      ensure
        @running.delete(task) if task
        @cancelled.delete(task) if task
        release(lane)
      end

      def release(lane)
        part = lane.partition
        part.running -= 1
        lane.running -= 1
        @in_flight -= 1
        part.lanes.delete(lane.key) if @ordering == :key && lane.running.zero? && lane.queue.empty? && !lane.ready
        ready(lane)
        @capacity.set
        @idle.signal
      end

      def discard(part)
        part.closed = true
        part.lanes.each_value {|lane| lane.queue.clear}
        @queued -= part.queued
        part.queued = 0
        @capacity.set
      end

      # ---- handler errors ----

      # True when the message counts as finished.
      # `part` (and whether `task` was cancelled by us) is looked at again after a callable on_error ran, and in its
      # rescue: the partition may have been lost, or the callback cut short by a shutdown/revoke timeout (whatever it
      # reports then, even swallowing the cancellation or raising from its cleanup, is void), and then nothing is
      # recorded (no counter, no stop of the healthy partitions).
      def handler_failed(error, record, part, task)
        case @on_error
        when :skip
          log_error("handler failed for #{describe(record)}; skipping the message (on_error: :skip)", error)
          @skipped += 1
          true
        when :raise
          unhandled(error, record)
        else
          begin
            @on_error.call(error, record)
            return false if part.lost || @cancelled.key?(task)
            @skipped += 1
            true
          rescue StandardError => e
            return false if part.lost || @cancelled.key?(task)
            log_error("on_error raised #{e.class} for #{describe(record)}", e) unless e.equal?(error)
            unhandled(error, record)
          end
        end
      end

      def unhandled(error, record)
        @failed += 1
        log_error("handler failed for #{describe(record)}; stopping (its offset stays uncommitted)", error)
        unless @failure
          begin
            error.extend(MessageFailure)
            error.kafka_record = record
          rescue FrozenError
            nil
          end
          @failure = Failure.new(error, record)
        end
        request_stop
        false
      end

      def describe(record) = "#{record.topic}-#{record.partition} offset #{record.offset}"

      # `processor.handler`: the outcome is :ok, or :error when the handler raised (what on_error then decides is
      # not part of it).
      def instrument_handler(record, started, error)
        @instrumenter.call(Instrumentation::Events::PROCESSOR_HANDLER, {
          topic: record.topic, partition: record.partition, offset: record.offset, duration: @runtime.now - started,
          outcome: error ? :error : :ok, error: error&.class&.name
        })
      end

      # `processor.queue`: the depth of the work queue, after every polled batch was routed to it.
      def instrument_queue
        @runtime.instrument(Instrumentation::Events::PROCESSOR_QUEUE) do
          {queued: @queued, in_flight: @in_flight, capacity: @max_queued, concurrency: @concurrency,
           delivered: @delivered, processed: @processed}
        end
      end

      def log_error(message, error) = @logger.error(self, message, error)

      # ---- commits ----

      def commit_loop
        loop do
          @commit_wakeup.wait(@policy.wait_time)
          commit_offsets if @policy.due?
        end
      end

      # {tp => watermark} of the partitions (all by default) that moved since they were committed.
      def collect_offsets(tps)
        @partitions.each_with_object({}) do |(tp, part), acc|
          next if tps && !tps.include?(tp)
          tracker = part.tracker
          acc[tp] = tracker.watermark if tracker.advanced? && @committed[tp] != tracker.watermark
        end
      end

      # Serialised: one request in flight, offsets read at the moment it is sent (latest watermark wins).
      def commit_offsets(tps = nil)
        @commit_lock.acquire do
          @policy.committed!
          offsets = collect_offsets(tps)
          next {} if offsets.empty?
          # the partition objects the offsets were read from: the response can arrive after the partition was lost and
          # assigned again (on_assigned cleared @committed), and must not repopulate it for the new assignment
          issued = @partitions.slice(*offsets.keys)
          begin
            stored = @consumer.commit(offsets)
            stored.each do |tp, offset|
              part = issued[tp]
              @committed[tp] = offset if part && !part.lost && @partitions[tp].equal?(part)
            end
            @commits += 1
            stored
          rescue CommitFailedError => e
            @stale_commits += 1
            @logger.warn(self, "dropping a commit the group refused (the messages are redelivered): #{e.message}")
            {}
          end
        end
      end

      # ---- rebalance callbacks (run in the member's fiber) ----

      def on_assigned(partitions)
        partitions.each do |tp|
          stale = @partitions.delete(tp)
          discard(stale) if stale
          # what this processor committed in an earlier assignment says nothing about the group's offset now: another
          # owner may have lowered it meanwhile, and reaching the same watermark again must be committed
          @committed.delete(tp)
        end
        @callbacks[:on_assigned]&.call(partitions)
      end

      def on_revoked(partitions)
        revoke(partitions)
        @callbacks[:on_revoked]&.call(partitions)
      end

      def on_lost(partitions)
        parts = partitions.filter_map {|tp| @partitions.delete(tp)}
        parts.each do |part|
          part.lost = true # before the handlers are cancelled: what they do from now on is discarded
          discard(part)
        end
        # all of them at once: cancelling one partition after the other would wait out CANCEL_GRACE for the handlers
        # that are not cancelled yet
        cancel_tasks(@running.select {|_, owner| parts.include?(owner)}.keys, parts) unless parts.empty?
        @callbacks[:on_lost]&.call(partitions)
      end

      def revoke(partitions)
        parts = partitions.filter_map {|tp| @partitions[tp]}
        return if parts.empty?
        parts.each {|part| discard(part)}
        begin
          unless wait_until(@revoke_timeout) {parts.all? {|part| part.running.zero?}}
            @logger.warn(self, "handlers of revoked partitions did not finish within #{@revoke_timeout}s; cancelling them")
            cancel_tasks(@running.select {|_, owner| parts.include?(owner)}.keys, parts)
          end
          begin
            commit_offsets(parts.map(&:tp))
          rescue StandardError => e
            log_error("commit before the rebalance failed (messages may be processed again)", e)
          end
        ensure
          # also when the member abandons the revoke (its rebalance timer fired): the partitions are gone either
          # way, so their state must not stay eligible for commits, and late results are void
          parts.each do |part|
            part.lost = true
            @partitions.delete(part.tp) if @partitions[part.tp].equal?(part)
          end
        end
      end
    end

    # Subscribes to `topics` (names or Regexps) as a group member and runs the block for every message; see Processor for the options.
    # The block is called with exactly one argument, the message (a ConsumerRecord). To stop the processor from
    # inside, or to read its stats, create it yourself: `processor = Async::Kafka::Processor.new(topics, **options)`
    # and `processor.run {|message| ...}`. `consume` runs until the surrounding task is stopped (it then shuts down
    # gracefully and re-raises the cancellation) and raises when a handler failed (`on_error: :raise`) or the
    # consumer failed.
    #
    # Called outside a reactor, it runs one itself (`Sync`), so the smallest script needs nothing else; Ctrl-C then
    # shuts the consumer down gracefully (handlers finish, offsets are committed, the group is left) and `consume`
    # returns nil instead of raising Interrupt. Inside a reactor it runs in the caller's task and Interrupt (and any
    # other exception) is the caller's to handle.
    def self.consume(topics, **options, &handler)
      raise ArgumentError, "consume needs a block taking the message" unless handler
      return Processor.new(topics, **options).run(&handler) if Async::Task.current?

      begin
        Sync {Processor.new(topics, **options).run(&handler)}
      rescue Interrupt
        nil
      end
    end
  end
end
