# frozen_string_literal: true

require "async"

require_relative "errors"
require_relative "topic_partition"
require_relative "owner_watch"
require_relative "cluster"
require_relative "record_batch"
require_relative "consumer/record"
require_relative "consumer/fetcher"
require_relative "consumer/assignors"
require_relative "consumer/group"

module Async
  module Kafka
    # A fiber-based Kafka consumer: manual partition assignment (`assign`) or consumer groups (`subscribe`). It must
    # be created and used inside an Async reactor (`Sync { ... }`).
    #
    #   Sync do
    #     consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092", auto_offset_reset: :earliest)
    #     consumer.assign([TopicPartition["orders", 0], TopicPartition["orders", 1]])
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
    #
    # Consumer groups (`group_id:` + `subscribe`): the classic protocol with eager rebalancing, range and roundrobin
    # assignors, static membership, offset commit/fetch (see Consumer::Group). Membership runs in fibers of its own
    # (a member fiber and a heartbeat fiber), never in `poll`:
    #
    #   consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092", group_id: "billing")
    #   consumer.subscribe(["orders"], on_revoked: ->(partitions) {flush(partitions)})
    #   consumer.each_record {|record| handle(record)}
    #
    # The heartbeat keeps the session alive while a handler runs, however long it takes, as long as the process is
    # healthy. That differs from the Java client, where the application thread must call `poll` within
    # max.poll.interval.ms or the member is dropped: here a member only leaves on its own when `poll` was not
    # called at all for `max_poll_interval` seconds (and rejoins with the next `poll`).
    #
    # Commits store "the next offset to read". Automatic commits (enable_auto_commit) store the positions the
    # application has been handed (polled records or a seek), every auto_commit_interval, before every rebalance and
    # on close: a record returned by `poll` counts as consumed even while it is still being processed. Use
    # `commit(offsets)` to commit what is really done. A commit made after the member lost its partitions raises
    # CommitFailedError; records returned by earlier polls and not yet committed are then processed again by the new
    # owner.
    class Consumer
      MONOTONIC_CLOCK = -> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}
      ISOLATION_LEVELS = %i[read_uncommitted read_committed].freeze
      OFFSET_RESETS = %i[earliest latest none].freeze
      MIB = 1024 * 1024
      MAX_OFFSET = 2**63 - 1 # offsets travel as signed int64

      OffsetAndTimestamp = Offsets::OffsetAndTimestamp
      DEFAULT_ASSIGNORS = %i[range roundrobin].freeze

      # @api private -- for the group coordinator of milestone 6b (assign/revoke hooks, committable offsets).
      attr_reader :fetcher, :cluster, :coordinator, :committer, :member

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
      #
      # Groups:
      # group_id::                  enables `subscribe`, and `commit` / `committed` (also with `assign`)
      # group_instance_id::         static membership: restarting with the same id within session_timeout keeps the
      #                             partitions without a rebalance (and the member does not send LeaveGroup on close
      #                             unless leave_on_close is true)
      # session_timeout::           seconds without a heartbeat after which the broker drops the member
      # heartbeat_interval::        seconds between heartbeats (must be below session_timeout)
      # rebalance_timeout::         most seconds the member may take, after a rebalance started, to finish its
      #                             on_revoked callback and rejoin (like Java's max.poll.interval.ms for that purpose);
      #                             also bounds every callback
      # max_poll_interval::         seconds without any `poll` call after which the member leaves the group on its own
      #                             (default: rebalance_timeout; nil turns it off)
      # partition_assignors::       :range, :roundrobin or objects with #name and #assign, in order of preference
      #                             (see Consumer::Assignors)
      # enable_auto_commit, auto_commit_interval::  see above
      # leave_on_close::            send LeaveGroup on close (default: true, false for static members)
      # close_timeout::             seconds `close` may spend on callbacks, the final commit and LeaveGroup
      # key_deserializer, value_deserializer::  callables taking the bytes of a (non-nil) key / value; what they return
      #                             is the record's `key` / `value`, the bytes stay in `raw_key` / `raw_value`. Default
      #                             none: records carry binary Strings. When one raises, `poll` returns the records
      #                             before it and then raises DeserializationError (naming topic, partition, offset) without
      #                             consuming the failing record: the position of its partition (and of every partition with
      #                             records after it in that batch) is rewound to the first undelivered record, so the
      #                             error repeats until the caller `seek`s past it. (A Processor handles it per record, see
      #                             its on_error.)
      # owner_check_interval::      seconds between checks that the task that created the consumer is still alive; when
      #                             it was stopped (or ended) without `close` the consumer stops all its fibers and
      #                             connections by itself (a group member without LeaveGroup)
      def initialize(bootstrap_servers: nil, cluster: nil, client_id: "async-kafka-consumer",
        isolation_level: :read_uncommitted, auto_offset_reset: :latest, fetch_min_bytes: 1, fetch_max_wait: 0.5,
        fetch_max_bytes: 50 * MIB, max_partition_fetch_bytes: MIB, max_buffered_bytes: 64 * MIB,
        max_buffered_records: 50_000, request_timeout: 30, api_timeout: 30, retry_backoff: 0.1,
        retry_backoff_max: 1.0, metadata_wait: 60, clock: MONOTONIC_CLOCK, random: Random, group_id: nil,
        group_instance_id: nil, session_timeout: 45, heartbeat_interval: 3, rebalance_timeout: 300,
        max_poll_interval: :default, partition_assignors: DEFAULT_ASSIGNORS, enable_auto_commit: true,
        auto_commit_interval: 5, leave_on_close: nil, close_timeout: 10, owner_check_interval: 1.0,
        key_deserializer: nil, value_deserializer: nil, **cluster_options)
        unless Async::Task.current?
          raise ReactorRequiredError, "Async::Kafka::Consumer must be created inside an Async reactor (Sync { ... })"
        end
        {key_deserializer: key_deserializer, value_deserializer: value_deserializer}.each do |name, callable|
          raise ConfigError, "#{name} must respond to #call (got #{callable.inspect})" unless callable.nil? || callable.respond_to?(:call)
        end
        @key_deserializer = key_deserializer
        @value_deserializer = value_deserializer
        raise ConfigError, "pass bootstrap_servers: or cluster:" if bootstrap_servers.nil? && cluster.nil?
        raise ConfigError, "pass either bootstrap_servers: or cluster:, not both" if bootstrap_servers && cluster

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
        positive!(:owner_check_interval, owner_check_interval)
        if fetch_max_wait >= request_timeout
          raise ConfigError, "fetch_max_wait (#{fetch_max_wait}) must be shorter than request_timeout (#{request_timeout})"
        end

        settings = Settings.new(read_committed: isolation_level == :read_committed,
          auto_offset_reset: auto_offset_reset, fetch_min_bytes: fetch_min_bytes, fetch_max_wait: fetch_max_wait,
          fetch_max_bytes: fetch_max_bytes, max_partition_fetch_bytes: max_partition_fetch_bytes,
          max_buffered_bytes: max_buffered_bytes, max_buffered_records: max_buffered_records,
          request_timeout: request_timeout, retry_backoff: retry_backoff, retry_backoff_max: retry_backoff_max,
          metadata_wait: metadata_wait, api_timeout: api_timeout, clock: clock, random: random)

        group = build_group_settings(group_id: group_id, group_instance_id: group_instance_id,
          session_timeout: session_timeout, heartbeat_interval: heartbeat_interval,
          rebalance_timeout: rebalance_timeout, max_poll_interval: max_poll_interval,
          partition_assignors: partition_assignors, enable_auto_commit: enable_auto_commit,
          auto_commit_interval: auto_commit_interval, leave_on_close: leave_on_close, close_timeout: close_timeout,
          metadata_check_interval: cluster ? cluster.metadata_max_age : cluster_options.fetch(:metadata_max_age, 300))

        @owns_cluster = cluster.nil?
        @cluster = cluster || Cluster.new(bootstrap_servers: bootstrap_servers, client_id: client_id, **cluster_options)
        @closed = false
        @closing = false # close is running its revoke callback and final commit: only `commit` still works
        @async_commits = {} # running task => CommitHandle of the commits made with commit_async
        @parent = Async::Task.current
        @mode = nil
        @group = group
        @settings = settings
        @fetcher = Fetcher.new(cluster: @cluster, settings: settings, parent: @parent)
        @watch = OwnerWatch.start(@parent, interval: owner_check_interval, annotation: "kafka consumer owner") do
          @member ? @member.orphaned! : abandon
        end
        if group
          @coordinator = Group::Coordinator.new(cluster: @cluster, group_id: group.group_id, settings: settings)
          @committer = Group::Committer.new(coordinator: @coordinator, settings: settings,
            identity: -> {@member ? @member.commit_identity : Group::ANONYMOUS},
            on_membership_error: ->(code, identity) {@member&.membership_error(code, identity)},
            closed: -> {@closed})
        end
      end

      # True from the moment `close` starts.
      def closed? = @closed || @closing

      # Replaces the assignment with `partitions` (an Array of TopicPartition, or of ["topic", 0] pairs). Partitions
      # that stay keep their position and buffered records; new ones start at their entry in `offsets:`
      # ({TopicPartition["topic", 0] => 42}) or where
      # auto_offset_reset says (resolved lazily); removed ones are dropped. Callable at any time, from any fiber.
      # Not allowed on a consumer that subscribed (StateError): the group decides the assignment then.
      def assign(partitions, offsets: nil)
        check_open!
        if @mode == :subscribed
          raise StateError, "assign cannot be used on a consumer that subscribed to topics (group #{@group.group_id.inspect}): " \
            "the group assigns the partitions; use a separate consumer for manual assignment"
        end
        tps = normalize_all(partitions)
        offsets = (offsets || {}).to_h do |tp, offset|
          tp = TopicPartition.wrap(tp)
          raise ArgumentError, "offset for #{tp} is not in the assignment" unless tps.include?(tp)
          [tp, validate_offset(offset)]
        end
        @mode = :manual
        group_member.manual! if @group && !@member&.mode.equal?(:manual)
        @fetcher.assign(tps, offsets)
        self
      end

      # Joins the consumer group (`group_id:` is required) for `topics`, an Array of names; the broker-chosen
      # leader assigns the partitions. Can be called again to change the topics (a rebalance follows).
      # The callbacks receive an Array of TopicPartition.
      # Callbacks run in the group's member fiber, one at a time, each bounded by rebalance_timeout; an exception
      # is logged and does not stop the member:
      #   on_revoked(partitions)   before the partitions are given up for a rebalance (and on close); the delivered
      #                            positions are committed right after it
      #   on_assigned(partitions)  after the new assignment (positions known), before fetching starts
      #   on_lost(partitions)      the membership was lost (session expired, unknown member): nothing is committed
      # `poll` returns [] whenever the assignment changes, so loops notice. Not allowed after `assign` (StateError).
      def subscribe(topics, on_assigned: nil, on_revoked: nil, on_lost: nil)
        check_open!
        raise ConfigError, "subscribe needs a group_id (Consumer.new(group_id: ...))" unless @group
        if @mode == :manual
          raise StateError, "subscribe cannot be used on a consumer with manually assigned partitions (assign was called)"
        end
        topics = Array(topics)
        raise ArgumentError, "subscribe needs at least one topic" if topics.empty?
        topics = topics.map {|topic| TopicPartition.check_topic!(topic).dup.freeze}.uniq.freeze
        callbacks = {on_assigned: on_assigned, on_revoked: on_revoked, on_lost: on_lost}.compact
        callbacks.each do |name, callback|
          raise ArgumentError, "#{name} must respond to #call" unless callback.respond_to?(:call)
        end
        @mode = :subscribed
        group_member.subscribe(topics, callbacks)
        self
      end

      # Gives the assignment up and goes back to having none: a group member runs on_revoked, commits (with
      # enable_auto_commit) and sends LeaveGroup (by the rules of `close`: not for a static member unless
      # leave_on_close is true); a consumer with manual assignment just drops its partitions. Buffered records are
      # discarded, so `poll` returns [] until the next `subscribe` or `assign`. Idempotent. Not callable from a
      # rebalance callback (StateError).
      def unsubscribe
        check_open!
        @member&.unsubscribe
        @fetcher.revoke(@fetcher.positions.assignment)
        @mode = nil
        self
      end

      # Stores offsets for the group and waits for the broker; returns the stored offsets ({TopicPartition => next
      # offset to read}). `what` is
      #
      # * a ConsumerRecord, or an Array of them: stores `record.offset + 1` for each record's partition (the highest
      #   offset wins when several records share a partition), so the caller never computes the off-by-one;
      # * a Hash {TopicPartition => next offset to read} (keys may also be ["topic", 0] pairs);
      # * nil (default): the positions the application has been handed (what auto-commit stores).
      #
      # Offsets equal to what this consumer already committed are skipped. Retriable coordinator errors are retried
      # for up to api_timeout seconds; CommitFailedError says the member is no longer in the generation (or not in
      # the group right now). Works with `subscribe` and with `assign` (then without a membership, like Java). For a
      # commit that does not block the caller see `commit_async`.
      def commit(what = nil)
        check_open!(closing_ok: true)
        require_group!("commit")
        @committer.commit(commit_offsets_for(what))
      end

      # Like `commit`, but returns a CommitHandle at once; the commit runs in a fiber of its own and never raises
      # into the caller: `handle.wait(timeout: nil)` returns the stored offsets or raises the commit's error.
      # Invalid arguments still raise here, before anything is started. `close` waits up to close_timeout for
      # commits that are still running.
      def commit_async(what = nil)
        check_open!(closing_ok: true)
        require_group!("commit_async")
        offsets = commit_offsets_for(what)
        handle = Group::CommitHandle.new
        task = @parent.async(transient: true, annotation: "kafka async commit") do
          handle.finish(offsets: @committer.commit(offsets))
        rescue StandardError => e
          Console.debug(self, "asynchronous commit failed: #{e.class}: #{e.message}")
          handle.finish(error: e)
        ensure
          @async_commits.delete(Async::Task.current)
        end
        @async_commits[task] = handle unless handle.done?
        handle
      end

      # {TopicPartition => committed offset, or nil when the group has none}, read from the coordinator.
      # `partitions` is an Array of TopicPartition (or ["topic", 0] pairs). Look the result up with a TopicPartition.
      def committed(partitions)
        check_open!
        require_group!("committed")
        @committer.fetch(normalize_all(partitions))
      end

      # Tells the group member that the application is alive without fetching anything: what a processing layer
      # that stops polling while all its handlers are busy calls instead of `poll` (it resets the clock of
      # max_poll_interval, like a poll would). A no-op without a group.
      def keepalive!
        check_open!
        @member&.polled!
        self
      end

      # Whether automatic offset commits are on (nil without a group_id).
      def auto_commit? = @group&.enable_auto_commit

      # Seconds the group allows a rebalance callback and the rejoin (nil without a group_id).
      def rebalance_timeout = @group&.rebalance_timeout

      # Seconds without a `poll` (or `keepalive!`) after which the member leaves the group (nil: never, or no group).
      def max_poll_interval = @group&.max_poll_interval

      # The group generation the member belongs to (-1 when it is not in one).
      def generation = @member ? @member.generation : -1

      # The member id the coordinator gave this consumer (nil when it has none).
      def member_id
        id = @member&.member_id
        id.nil? || id.empty? ? nil : id
      end

      # :unjoined, :joining, :syncing, :stable, :rebalancing, :failed or :closed; nil without a group_id.
      def group_state
        return nil unless @group
        @member ? @member.state : :unjoined
      end

      def group_leader? = @member ? @member.leader? : false

      # The assigned TopicPartitions, in assignment order.
      def assignment = @fetcher.positions.assignment

      # Makes `offset` the next offset `poll` returns for the partition `tp` (a TopicPartition or a ["topic", 0]
      # pair); buffered and in-flight data is discarded.
      def seek(tp, offset)
        check_open!
        @fetcher.seek(TopicPartition.wrap(tp), validate_offset(offset))
        self
      end

      # Lazily (resolved by the next fetch or `position`) moves partitions to the first / next-to-be-written offset.
      # Without arguments: every assigned partition (like Java).
      def seek_to_beginning(*partitions) = reset(partitions, :earliest)
      def seek_to_end(*partitions) = reset(partitions, :latest)

      # The offset of the next record `poll` will return. Looks it up (blocking only the calling fiber) when the
      # partition has no position yet. Raises NoOffsetError for that case with auto_offset_reset: :none.
      def position(tp)
        check_open!
        @fetcher.position(TopicPartition.wrap(tp))
      end

      # {TopicPartition => position} for the partitions whose position is known (no I/O).
      def positions = @fetcher.snapshot

      # Stops fetching the partitions and drops what is buffered for them; `resume` refetches from the position.
      # `pause(tp1, tp2)`: each argument a TopicPartition or a ["topic", 0] pair.
      def pause(*partitions)
        check_open!
        @fetcher.pause(wrap_all(partitions))
        self
      end

      def resume(*partitions)
        check_open!
        @fetcher.resume(wrap_all(partitions))
        self
      end

      def paused = @fetcher.paused

      # The partitions that have fetched records waiting for `poll` (no I/O).
      def buffered_partitions = @fetcher.positions.states.reject {|state| state.buffer.empty?}.map(&:tp)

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
        @member&.polled!
        records = @fetcher.poll(timeout, max_records)
        @key_deserializer || @value_deserializer ? deserialize_records(records) : records
      end

      # Yields each non-empty poll result (an Array of records) until the consumer is closed.
      def each_batch(timeout: 1.0, max_records: 500)
        return enum_for(:each_batch, timeout: timeout, max_records: max_records) unless block_given?
        until closed?
          records = begin
            poll(timeout: timeout, max_records: max_records)
          rescue ConsumerClosedError
            break if closed?
            raise
          end
          yield records unless records.empty?
        end
        self
      end

      # Yields each record of each non-empty poll result until the consumer is closed; `timeout:` and `max_records:`
      # are those of `poll`. Without a block returns an Enumerator.
      def each_record(timeout: 1.0, max_records: 500)
        return enum_for(:each_record, timeout: timeout, max_records: max_records) unless block_given?
        each_batch(timeout: timeout, max_records: max_records) do |records|
          records.each do |record|
            break if closed?
            yield record
          end
        end
      end

      # {TopicPartition => offset} of the first available offset / the offset after the last record (the
      # last stable offset under :read_committed). Leader-routed, retried like fetches; raises when a partition
      # stays unavailable for `api_timeout` seconds.
      def beginning_offsets(partitions) = lookup_offsets(partitions, Offsets::EARLIEST).transform_values(&:offset)
      def end_offsets(partitions) = lookup_offsets(partitions, Offsets::LATEST).transform_values(&:offset)

      # {TopicPartition => timestamp (a Time or Integer ms)} -> {TopicPartition => OffsetAndTimestamp(offset:, timestamp:, leader_epoch:)}: the earliest
      # offset whose timestamp is at or after the given one, nil when there is none.
      def offsets_for_times(timestamps)
        check_open!
        wanted = timestamps.to_h do |tp, ts|
          ms = ts.is_a?(Integer) || ts.is_a?(Time) ? ConsumerRecord.milliseconds(ts) : nil
          raise ArgumentError, "timestamp for #{tp.inspect} must be a Time or a non-negative Integer (ms)" unless ms && ms >= 0
          [TopicPartition.wrap(tp), ms]
        end
        found = @fetcher.offsets.lookup(wanted)
        found.transform_values do |result|
          result.offset.negative? ? nil : OffsetAndTimestamp.new(result.offset, result.timestamp, result.leader_epoch)
        end
      end

      # Idempotent; callable from any fiber (also from inside each_record or a rebalance callback). A group member
      # runs on_revoked, commits (`commit: true`; nil, the default, commits when enable_auto_commit is on) and
      # leaves the group (see leave_on_close), all within close_timeout; then every consumer fiber stops, `poll`
      # callers wake with ConsumerClosedError and the connections it opened are closed. Raises the
      # ConsumerFatalError of a group failure (a fenced instance id, ...) that `poll` never reported. `closed?` is
      # true as soon as close starts; only `commit` (from on_revoked) still works until the revoke step is over.
      def close(commit: nil)
        return self if closed?
        @closing = true
        @watch&.stop
        begin
          # Like Java, give the commits that are still running a chance to finish (they carry what the application
          # asked for, and must not land after the final commit); whatever is left is cancelled.
          # One absolute deadline for both steps: close_timeout is the bound of the whole close, like Java's close(Timer).
          deadline = MONOTONIC_CLOCK.call + @group.close_timeout if @group
          settle_async_commits(wait: true, deadline: deadline)
          @member&.close(commit: commit, deadline: deadline)
        ensure
          @closed = true
          @closing = false
          # A close that was cut short (its task was cancelled while it settled the commits) must still stop
          # the membership; after a graceful member close this does nothing.
          @member&.abandon!
          settle_async_commits(wait: false)
          @fetcher.close
          @coordinator&.drop_connection!
          @cluster.close if @owns_cluster
        end
        failure = @fetcher.fatal
        raise failure if failure && !@fetcher.fatal_surfaced?
        self
      end

      private

      # The task that owns the consumer ended without close (see Group::Member#orphaned!): no group traffic any more.
      def abandon
        return if closed?
        @closed = true
        @watch&.stop unless @watch&.equal?(Async::Task.current?)
        settle_async_commits(wait: false)
        @fetcher.close
        @coordinator&.drop_connection!
        @cluster.close if @owns_cluster
      end

      # Waits (until `deadline`, a MONOTONIC_CLOCK reading; default close_timeout from now, when `wait`) for the
      # asynchronous commits that are still running, then stops the rest and finishes their handles with
      # ConsumerClosedError, so nothing of a closed consumer keeps retrying or writes offsets later.
      def settle_async_commits(wait:, deadline: nil)
        return if @async_commits.empty?
        pending = @async_commits.dup
        if wait
          deadline ||= MONOTONIC_CLOCK.call + @group.close_timeout
          pending.each_value do |handle|
            left = deadline - MONOTONIC_CLOCK.call
            break if left <= 0
            begin
              handle.wait(timeout: left)
            rescue StandardError
              nil # the failure is in the handle for whoever holds it
            end
          end
        end
        pending.each do |task, handle|
          next if handle.done?
          task.stop
          handle.finish(error: ConsumerClosedError.new("the consumer was closed before the commit finished"))
        end
        @async_commits.clear
      end

      def require_group!(what)
        raise ConfigError, "#{what} needs a group_id (Consumer.new(group_id: ...))" unless @group
      end

      def group_member
        @member ||= Group::Member.new(fetcher: @fetcher, cluster: @cluster, coordinator: @coordinator,
          committer: @committer, settings: @settings, group: @group, parent: @parent, on_abandon: method(:abandon))
      end

      # The Hash {TopicPartition => next offset} a `commit` argument stands for.
      def commit_offsets_for(what)
        case what
        when nil then @fetcher.committable_positions
        when ConsumerRecord then record_offsets([what])
        when Array
          unless what.all?(ConsumerRecord)
            raise ArgumentError, "commit takes a ConsumerRecord, an Array of ConsumerRecords, a Hash of " \
              "TopicPartition => offset, or nil (got an Array with #{what.reject {|e| e.is_a?(ConsumerRecord)}.first.inspect})"
          end
          record_offsets(what)
        when Hash then normalize_offsets(what)
        else
          raise ArgumentError, "commit takes a ConsumerRecord, an Array of ConsumerRecords, a Hash of " \
            "TopicPartition => offset, or nil (got #{what.class})"
        end
      end

      def record_offsets(records)
        records.each_with_object({}) do |record, offsets|
          tp = record.topic_partition
          next_offset = record.offset + 1
          offsets[tp] = next_offset if !offsets.key?(tp) || offsets[tp] < next_offset
        end
      end

      def normalize_offsets(offsets)
        raise ArgumentError, "offsets must be a Hash of TopicPartition => offset" unless offsets.is_a?(Hash)
        offsets.to_h do |tp, offset|
          [TopicPartition.wrap(tp), validate_offset(offset)]
        end
      end

      def build_group_settings(group_id:, group_instance_id:, session_timeout:, heartbeat_interval:,
        rebalance_timeout:, max_poll_interval:, partition_assignors:, enable_auto_commit:, auto_commit_interval:,
        leave_on_close:, close_timeout:, metadata_check_interval:)
        if group_id.nil?
          raise ConfigError, "group_instance_id needs a group_id" unless group_instance_id.nil?
          return nil
        end
        unless group_id.is_a?(String) && !group_id.empty?
          raise ConfigError, "group_id must be a non-empty String (got #{group_id.inspect})"
        end
        unless group_instance_id.nil? || (group_instance_id.is_a?(String) && !group_instance_id.empty?)
          raise ConfigError, "group_instance_id must be a non-empty String or nil (got #{group_instance_id.inspect})"
        end
        positive!(:session_timeout, session_timeout)
        positive!(:heartbeat_interval, heartbeat_interval)
        positive!(:rebalance_timeout, rebalance_timeout)
        positive!(:auto_commit_interval, auto_commit_interval)
        positive!(:close_timeout, close_timeout)
        if heartbeat_interval >= session_timeout
          raise ConfigError, "heartbeat_interval (#{heartbeat_interval}) must be shorter than session_timeout (#{session_timeout})"
        end
        max_poll_interval = rebalance_timeout if max_poll_interval == :default
        max_poll_interval = nil if max_poll_interval == false
        positive!(:max_poll_interval, max_poll_interval) unless max_poll_interval.nil?
        unless [true, false].include?(enable_auto_commit)
          raise ConfigError, "enable_auto_commit must be true or false (got #{enable_auto_commit.inspect})"
        end
        specs = Array(partition_assignors)
        raise ConfigError, "partition_assignors must not be empty" if specs.empty?
        assignors = specs.map {|spec| Assignors.resolve(spec)}
        names = assignors.map(&:name)
        raise ConfigError, "partition_assignors has duplicate names #{names.inspect}" if names.uniq.size != names.size
        leave_on_close = group_instance_id.nil? if leave_on_close.nil?
        Group::Settings.new(group_id: group_id.dup.freeze, group_instance_id: group_instance_id&.dup&.freeze,
          session_timeout: session_timeout, heartbeat_interval: heartbeat_interval,
          rebalance_timeout: rebalance_timeout, max_poll_interval: max_poll_interval, assignors: assignors.freeze,
          enable_auto_commit: enable_auto_commit, auto_commit_interval: auto_commit_interval,
          leave_on_close: leave_on_close, close_timeout: close_timeout,
          metadata_check_interval: [metadata_check_interval, 0.01].max)
      end

      # `closing_ok`: `commit` is still allowed while `close` runs on_revoked and the final commit.
      def check_open!(closing_ok: false)
        raise ConsumerClosedError, "the consumer is closed" if @closed || (@closing && !closing_ok)
        @fetcher.check_open!
      end

      def reset(partitions, strategy)
        check_open!
        tps = partitions.empty? ? @fetcher.positions.assignment : wrap_all(partitions)
        @fetcher.reset(tps, strategy)
        self
      end

      # The records with the deserializers applied. On a failure the records from the failing one on are given back
      # to the fetcher (their partitions are rewound with `seek`), so nothing is lost and nothing is skipped silently.
      def deserialize_records(records)
        result = []
        records.each_with_index do |record, index|
          result << record.deserialize(key_deserializer: @key_deserializer, value_deserializer: @value_deserializer)
        rescue DeserializationError => e
          first = {}
          records.drop(index).each {|r| first[r.topic_partition] ||= r.offset}
          first.each {|tp, offset| @fetcher.seek(tp, offset)}
          raise e if result.empty?
          return result
        end
        result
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

      # The partitions of a call like `pause(tp, tp)`: each a TopicPartition or a ["topic", 0] pair.
      def wrap_all(partitions)
        partitions.map {|tp| TopicPartition.wrap(tp)}.uniq
      end

      # `partitions` as one Array argument (`assign`, `committed`, `beginning_offsets`, ...).
      def normalize_all(partitions)
        unless partitions.is_a?(Array)
          raise ArgumentError, "partitions must be an Array of TopicPartition (got #{partitions.class})"
        end
        wrap_all(partitions)
      end
    end
  end
end
