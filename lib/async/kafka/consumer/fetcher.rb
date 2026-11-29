# frozen_string_literal: true

require "set"
require "async"
require "console"

require_relative "../errors"
require_relative "../retry"
require_relative "../wakeup"
require_relative "positions"
require_relative "fetch_parser"
require_relative "offsets"
require_relative "broker_fetcher"

module Async
  module Kafka
    class Consumer
      # Tunables of the fetch/buffer layer (the Consumer facade validates and builds it).
      Settings = Data.define(:read_committed, :auto_offset_reset, :fetch_min_bytes, :fetch_max_wait,
        :fetch_max_bytes, :max_partition_fetch_bytes, :max_buffered_bytes, :max_buffered_records, :request_timeout,
        :retry_backoff, :retry_backoff_max, :metadata_wait, :api_timeout, :clock, :random) do
        def isolation_level = read_committed ? 1 : 0
        # Largest per-partition fetch size the consumer will grow to for a batch that did not fit.
        def fetch_size_cap = [fetch_max_bytes, max_partition_fetch_bytes].max
      end

      # The fetch and buffer layer behind the Consumer facade.
      #
      # Fibers, all children of one root task:
      # * the manager (this class's `run`): routes partitions to their leaders from the cached metadata, runs
      #   (single-flight, coalesced) metadata refreshes, starts offset lookups for partitions without a position,
      #   and surfaces "topic does not exist" after `metadata_wait`;
      # * one BrokerFetcher per leader broker that has ever led an assigned partition: at most one Fetch request
      #   outstanding, only for partitions that are ready and below the buffering limits;
      # * short children for metadata refreshes and offset lookups.
      #
      # The facade talks to it through `assign`, `revoke`, `seek`, `reset`, `pause`, `resume`, `position`,
      # `snapshot` and `poll`. `revoke` and `snapshot` are also the hooks for a group coordinator (6b): revoke
      # drops buffers and stops fetching, snapshot gives the next offsets to commit.
      class Fetcher
        # Errors for which the leader (or topic) may have changed.
        attr_reader :positions, :settings, :cluster, :offsets

        def initialize(cluster:, settings:, parent:)
          @cluster = cluster
          @settings = settings
          @clock = settings.clock
          @positions = Positions.new(fetch_size: settings.max_partition_fetch_bytes,
            default_reset: settings.auto_offset_reset)
          @offsets = Offsets.new(cluster, isolation_level: settings.isolation_level,
            request_timeout: settings.request_timeout, retry_backoff: settings.retry_backoff,
            retry_backoff_max: settings.retry_backoff_max, api_timeout: settings.api_timeout, clock: @clock,
            random: settings.random)
          @events = Notifier.new
          @assignment_version = 0
          @wakeup = Wakeup.new
          @brokers = {}
          @refresh_topics = Set.new
          @started_seq = 0
          @completed_seq = 0
          @last_refresh_started = nil
          @last_refresh_topics = []
          @refresh_task = nil
          @refresh_failures = 0
          @refresh_not_before = 0
          @unavailable_attempts = 0
          @unavailable_refresh_at = 0
          @closed = false
          @fatal = nil
          @reported = []
          @root = parent.async(transient: true, annotation: "kafka consumer") {run}
        end

        def closed? = @closed
        def clock = @clock.call

        # ---- assignment and positions (called from any fiber) ----

        # `hold: true` keeps the newly added partitions from being fetched until `release` (the group member runs
        # its on_assigned callback in between, which may seek).
        def assign(tps, offsets = {}, hold: false)
          added, = @positions.assign(tps, offsets)
          added.each {|state| state.held = true} if hold
          assignment_changed
          kick
        end

        # Stops fetching the partitions and drops what is buffered (late answers are ignored); positions stay.
        def hold(tps)
          tps.each do |tp|
            state = @positions[tp] or next
            state.held = true
            state.discard_buffer
          end
          kick
        end

        def release(tps)
          tps.each {|tp| @positions[tp]&.held = false}
          kick
        end

        def revoke(tps)
          dropped = @positions.revoke(tps)
          assignment_changed
          kick
          dropped
        end

        def seek(tp, offset)
          state = state_for(tp)
          state.seek(offset)
          state.committable = true
          kick
        end

        # seek_to_beginning / seek_to_end: lazy, resolved by the next fetch (strategy :earliest / :latest).
        # Every partition is resolved before any is changed: a call that raises for an unassigned one touches none.
        def reset(tps, strategy)
          states = tps.map {|tp| state_for(tp)}
          states.each do |state|
            state.reset_to(strategy)
            state.committable = true
          end
          kick
        end

        # {tp => position} of the partitions an automatic commit may store (see PartitionState#committable).
        def committable_positions
          @positions.states.each_with_object({}) {|s, acc| acc[s.tp] = s.position if s.committable && s.position}
        end

        # Wakes (and ends) the polls that were waiting before the assignment changed.
        def assignment_changed
          @assignment_version += 1
          @events.notify
        end

        def pause(tps)
          states = tps.map {|tp| state_for(tp)}
          states.each do |state|
            state.paused = true
            state.discard_buffer
          end
          kick
        end

        def resume(tps)
          states = tps.map {|tp| state_for(tp)}
          states.each do |state|
            next unless state.paused
            state.paused = false
            state.invalidate!
          end
          kick
        end

        def paused = @positions.states.select(&:paused).map(&:tp)

        # {tp => next offset to be delivered} for partitions whose position is known.
        def snapshot = @positions.snapshot

        # The position, resolving it (ListOffsets per auto_offset_reset) when it is not known yet.
        def position(tp)
          state = state_for(tp)
          return state.position if state.position
          strategy = state.reset_strategy
          raise NoOffsetError.new(state.topic, state.partition) unless %i[earliest latest].include?(strategy)
          token = state.token
          result = @offsets.lookup({tp => strategy == :earliest ? Offsets::EARLIEST : Offsets::LATEST}).fetch(tp)
          if state.position.nil? && state.current?(token)
            state.position = state.fetch_offset = result.offset
            kick
          end
          state.position or raise Error, "the position of #{state} was changed while it was being looked up"
        end

        # ---- poll ----

        # Returns [] early when the assignment changes while it waits (a rebalance); the caller just polls again.
        def poll(timeout, max_records)
          deadline = clock + timeout
          assignment = @assignment_version
          loop do
            check_open!
            seen = @events.version
            error = @reported.shift || @positions.pop_error
            raise error if error
            records = take(max_records)
            return records unless records.empty?
            return records if @assignment_version != assignment
            remaining = deadline - clock
            if remaining <= 0
              Async::Task.current.yield
              return records
            end
            @events.wait(seen, remaining)
          end
        end

        def check_open!
          raise ConsumerClosedError, "the consumer is closed" if @closed
          raise surface_fatal if @fatal
        end

        # Makes the next `poll` raise `error` once (a problem that belongs to no partition, e.g. a subscribed topic
        # the consumer may not read); the consumer stays usable. The same error is not queued twice.
        def report_error(error)
          return if @reported.any? {|e| e.class == error.class && e.message == error.message}
          @reported << error
          @events.notify
        end

        # The fatal error (if any) and whether it was ever raised to the application.
        attr_reader :fatal
        def fatal_surfaced? = @fatal_surfaced

        def close
          return if @closed
          @closed = true
          @root.stop
          # Nothing can drain the buffers any more; do not keep the payloads alive with the closed consumer.
          @positions.states.each {|state| state.buffer.clear}
          @offsets.close
          @cluster.close_owner_connections(self) # the Fetch connections (see BrokerFetcher)
          @events.notify
        end

        # ---- used by BrokerFetcher ----

        # Partitions `node_id` should fetch now, rotated by `rotation` so that none is always last.
        def fetchable(node_id, now, rotation)
          return [] if @positions.over_limits?(@settings.max_buffered_bytes, @settings.max_buffered_records)
          cap = @settings.max_partition_fetch_bytes
          list = @positions.states.select do |s|
            s.leader == node_id && s.fetchable?(now) && s.buffer.bytes < cap
          end
          list.rotate(rotation % [list.size, 1].max)
        end

        # Seconds until a partition of `node_id` that is waiting out a backoff may fetch again (nil: nothing is).
        def idle_timeout(node_id, now)
          soonest = nil
          @positions.states.each do |s|
            next unless s.leader == node_id && s.fetchable?(Float::INFINITY) && s.backoff_until > now
            wait = s.backoff_until - now
            soonest = wait if soonest.nil? || wait < soonest
          end
          soonest
        end

        # The request to `node_id` failed as a whole (connection trouble, broker gone from the metadata, ...).
        def fetch_failed(entries, error, sent_at)
          entries.each {|entry| fail_partition(entry.state, entry.token, error, sent_at)}
        end

        def fetch_halted(entries, error)
          entries.each {|entry| halt_partition(entry.state, entry.token, error)}
        end

        # Handles a Fetch response for `entries` (BrokerFetcher::Entry).
        def fetch_completed(node_id, entries, response, sent_at)
          unless response.error_code.zero?
            error = Errors.exception_for(response.error_code, "Fetch from node #{node_id}")
            return fetch_failed(entries, error, sent_at)
          end
          index = {}
          response.responses.each do |topic|
            topic.partitions.each {|data| index[[topic.topic, data.partition_index]] = data}
          end
          entries.each do |entry|
            data = index[entry.state.tp] or next
            partition_completed(node_id, entry, data, sent_at)
          end
        end

        def wake_brokers = @brokers.each_value(&:wake)

        def fatal!(error, message: nil)
          return if @fatal || @closed
          begin
            raise ConsumerFatalError, message || "consumer failed: #{error.class}: #{error.message}", cause: error
          rescue ConsumerFatalError => e
            @fatal = e
          end
          Console.warn(self, "consumer failed", error)
          @events.notify
        end

        private

        def surface_fatal
          @fatal_surfaced = true
          @fatal
        end

        def state_for(tp)
          @positions[tp] or raise NotAssignedError.new(*tp)
        end

        # Something changed that the fibers must look at.
        def kick
          @wakeup.set
          wake_brokers
        end

        def take(max_records)
          records, touched = @positions.take(max_records)
          touched.each {|state| apply_deferred(state) if state.deferred && state.buffer.empty?}
          wake_brokers unless touched.empty?
          records
        end

        # ---- responses ----

        def partition_completed(node_id, entry, data, sent_at)
          state = entry.state
          return unless state.current?(entry.token) && state.fetch_offset == entry.offset
          code = data.error_code
          if code.zero?
            accept(state, entry, data)
          elsif code == Errors::Code::OFFSET_OUT_OF_RANGE
            out_of_range(state, data)
          else
            error = Errors.exception_for(code,
              "fetching #{state} at offset #{entry.offset} from node #{node_id}")
            fail_partition(state, entry.token, error, sent_at)
          end
        end

        def accept(state, entry, data)
          parsed = FetchParser.parse(topic: state.topic, partition: state.partition, fetch_offset: entry.offset,
            data: data.records, read_committed: @settings.read_committed, aborted: data.aborted_transactions,
            registry: Compression.default)
          state.high_watermark = data.high_watermark
          if parsed.batches.zero? && parsed.partial
            return grow_fetch_size(state, entry, parsed)
          end
          state.error_count = 0
          state.reset_fetch_size if parsed.batches.positive?
          if parsed.next_offset > state.fetch_offset
            state.buffer.push(PartitionBuffer::Chunk.new(parsed.records, parsed.next_offset, parsed.bytes))
            state.fetch_offset = parsed.next_offset
            @events.notify
          end
          if parsed.error
            state.deferred = [:error, parsed.error]
            apply_deferred(state) if state.buffer.empty?
          end
        end

        # The first batch did not fit: ask for more for this partition, up to the cap, never in a hot loop.
        def grow_fetch_size(state, entry, parsed)
          cap = @settings.fetch_size_cap
          needed = parsed.needed_bytes
          if needed && needed > cap || needed.nil? && state.fetch_size >= cap
            return halt_partition(state, entry.token, RecordTooLargeError.new(
              "the record batch #{needed ? "needs #{needed} bytes" : "does not fit"}, more than the largest " \
              "fetch size of #{cap} bytes (raise fetch_max_bytes or max_partition_fetch_bytes)",
              topic: state.topic, partition: state.partition, offset: entry.offset
            ))
          end
          state.fetch_size = [[needed || 0, state.fetch_size * 2].max, cap].min
          state.error_count += 1
          state.backoff_until = clock + backoff(state)
        end

        def out_of_range(state, data)
          state.error_count = 0
          state.deferred = [:out_of_range,
            "log start offset #{data.log_start_offset}, high watermark #{data.high_watermark}"]
          apply_deferred(state) if state.buffer.empty?
        end

        # Runs a deferred action once everything buffered before it was delivered.
        def apply_deferred(state)
          kind, payload = state.deferred
          state.deferred = nil
          case kind
          when :error
            state.halt!(payload)
            @events.notify
          when :out_of_range
            strategy = @settings.auto_offset_reset
            if strategy == :none
              state.halt!(OffsetOutOfRangeError.new(topic: state.topic, partition: state.partition,
                offset: state.fetch_offset, detail: payload))
              @events.notify
            else
              Console.warn(self, "offset #{state.fetch_offset} of #{state} is out of range (#{payload}); " \
                "resetting to #{strategy}")
              state.reset_to(strategy)
              kick
            end
          end
        end

        def halt_partition(state, token, error)
          return unless state.current?(token)
          state.halt!(error)
          @events.notify
        end

        def backoff(state)
          Retry.backoff(state.error_count, @settings.retry_backoff, @settings.retry_backoff_max, 2, 0.2,
            @settings.random)
        end

        # A request for `state` failed. Errors that may mean the leader moved (every retriable one, and
        # connection trouble) unroute the partition and ask for fresh metadata; others go to poll. Either way
        # the next attempt waits out a jittered, growing backoff.
        def fail_partition(state, token, error, sent_at)
          return unless state.current?(token)
          state.error_count += 1
          state.backoff_until = clock + backoff(state)
          if error.is_a?(Error) && error.transient?
            mark_stale(state, sent_at)
            Console.debug(self, "#{state}: #{error.class}: #{error.message}")
          else
            state.error = error
            @events.notify
          end
        end

        # The partition lost its leader: route it again once metadata at least as new as the failed request is
        # in. A refresh that started after the request was sent (and covers the topic) already counts.
        def mark_stale(state, sent_at)
          state.leader = nil
          state.invalidate!
          covered = sent_at && @last_refresh_started && sent_at < @last_refresh_started &&
            @last_refresh_topics.include?(state.topic)
          needed = covered ? @started_seq : @started_seq + 1
          if needed > @completed_seq
            state.await_seq = needed
            @refresh_topics << state.topic if needed > @started_seq
          else
            state.await_seq = nil
          end
          @wakeup.set
        end

        # ---- the manager fiber ----

        def run
          until @closed
            deadline = schedule
            @wakeup.wait(deadline && deadline - clock)
          end
        rescue StandardError => e
          fatal!(e)
        end

        def schedule
          now = clock
          deadlines = [route(now), start_resets(now)]
          deadlines << refresh_schedule(now)
          deadlines << start_refresh(now)
          ensure_brokers
          wake_brokers
          deadlines.compact.min
        end

        # Gives every unrouted partition its leader from the cached metadata. Partitions whose topic or leader
        # is missing make the manager poll the metadata with backoff and, after `metadata_wait`, report it.
        def route(now)
          snapshot = @cluster.cached_metadata
          missing = Set.new
          @positions.states.each do |state|
            next if state.leader || state.await_seq || state.halted
            info = snapshot&.topics&.[](state.topic)
            part = info && info.error_code.zero? ? info.partition(state.partition) : nil
            if part&.leader? && snapshot.brokers.key?(part.leader)
              state.leader = part.leader
              state.leader_epoch = part.leader_epoch
              state.unavailable_since = nil
            else
              state.unavailable_since ||= now
              missing << state.topic
              report_unavailable(state, info, part, now)
            end
          end
          if missing.empty?
            @unavailable_attempts = 0
            return nil
          end
          if now >= @unavailable_refresh_at
            @refresh_topics.merge(missing)
            @unavailable_attempts += 1
            @unavailable_refresh_at = now + Retry.backoff(@unavailable_attempts, @settings.retry_backoff,
              @settings.retry_backoff_max, 2, 0.2, @settings.random)
          end
          @unavailable_refresh_at
        end

        def report_unavailable(state, info, part, now)
          return if now - state.unavailable_since < @settings.metadata_wait || state.error
          code = if info.nil? || !info.error_code.zero? then (info && info.error_code) || Errors::Code::UNKNOWN_TOPIC_OR_PARTITION
          elsif part.nil? then Errors::Code::UNKNOWN_TOPIC_OR_PARTITION
          else Errors::Code::LEADER_NOT_AVAILABLE
          end
          code = Errors::Code::UNKNOWN_TOPIC_OR_PARTITION if code.zero?
          state.error = Errors.exception_for(code, "#{state} is not available (no leader after " \
            "#{@settings.metadata_wait}s; does the topic exist? the consumer never auto-creates topics)")
          state.unavailable_since = now
          @events.notify
        end

        # Renews old metadata for the assigned topics; returns when to look again.
        def refresh_schedule(now)
          age = @cluster.metadata_age
          return nil if age.nil? || @positions.size.zero?
          if age >= @cluster.metadata_max_age
            @refresh_topics.merge(@positions.states.map(&:topic))
            nil
          else
            now + (@cluster.metadata_max_age - age)
          end
        end

        def start_refresh(now)
          return nil if @refresh_task || @refresh_topics.empty?
          return @refresh_not_before if now < @refresh_not_before
          topics = @refresh_topics.to_a
          @refresh_topics.clear
          @started_seq += 1
          seq = @started_seq
          @last_refresh_started = now
          @last_refresh_topics = topics
          task = @root.async(annotation: "kafka consumer metadata refresh") do
            @cluster.refresh_metadata!(topics: topics, force: true)
            refresh_done(seq, topics)
          rescue StandardError => e
            Console.debug(self, "metadata refresh failed", e)
            surface_refresh_failure(topics, e)
            @refresh_failures += 1
            @refresh_not_before = clock + Retry.backoff(@refresh_failures, @settings.retry_backoff,
              @settings.retry_backoff_max, 2, 0.2, @settings.random)
            @refresh_topics.merge(topics)
          ensure
            @refresh_task = nil
            @wakeup.set
          end
          # The task runs at once and may already be over (a factory that raises before any I/O): its ensure has
          # cleared the field, so the finished task must not be stored again or no refresh would ever start.
          @refresh_task = task if task.alive?
          nil
        end

        # Broker trouble is retried quietly; anything else (authentication, TLS, authorization) is handed to
        # poll through the partitions that were waiting for the metadata, and the refresh is retried with backoff.
        def surface_refresh_failure(topics, error)
          return if error.is_a?(Error) && error.transient?
          @positions.states.each do |state|
            state.error ||= error if topics.include?(state.topic)
          end
          @events.notify
        end

        def refresh_done(seq, _topics)
          @completed_seq = seq
          @refresh_failures = 0
          @positions.states.each do |state|
            state.await_seq = nil if state.await_seq && state.await_seq <= seq
          end
        end

        def ensure_brokers
          @positions.states.each do |state|
            node = state.leader or next
            @brokers[node] ||= BrokerFetcher.new(self, node).start(@root)
          end
        end

        # ---- offset resets (a partition without a position) ----

        def start_resets(now)
          groups = Hash.new {|h, k| h[k] = []}
          soonest = nil
          @positions.states.each do |state|
            next unless state.position.nil? && %i[earliest latest].include?(state.reset_strategy)
            next if state.halted || state.paused || state.held || state.reset_inflight || state.leader.nil? || state.await_seq
            if state.backoff_until > now
              soonest = state.backoff_until if soonest.nil? || state.backoff_until < soonest
              next
            end
            state.reset_inflight = true
            groups[state.leader] << [state, state.token, state.reset_strategy]
          end
          groups.each do |node_id, entries|
            @root.async(annotation: "kafka offset reset #{node_id}") {reset_offsets(node_id, entries)}
          end
          soonest
        end

        def reset_offsets(node_id, entries)
          sent_at = clock
          targets = entries.to_h do |state, _, strategy|
            [state.tp, [strategy == :earliest ? Offsets::EARLIEST : Offsets::LATEST, state.leader_epoch]]
          end
          begin
            answers = @offsets.request(node_id, targets)
          rescue UnsupportedVersionError => e
            entries.each {|state, token, _| halt_partition(state, token, e)}
            return
          rescue Error => e
            entries.each {|state, token, _| fail_partition(state, token, e, sent_at)}
            return
          end
          entries.each do |state, token, _|
            # A position() lookup may have resolved the partition while this reset was on the wire: keep its answer.
            next unless state.current?(token) && state.position.nil?
            answer = answers[state.tp]
            code = answer ? answer.error_code : Errors::Code::UNKNOWN_TOPIC_OR_PARTITION
            if code.zero? && answer.offset >= 0
              state.position = state.fetch_offset = answer.offset
              state.error_count = 0
              state.backoff_until = 0
            else
              error = Errors.exception_for(code.zero? ? Errors::Code::OFFSET_NOT_AVAILABLE : code, "ListOffsets (offset reset) for #{state}")
              fail_partition(state, token, error, sent_at)
            end
          end
        ensure
          entries.each {|state, _, _| state.reset_inflight = false}
          @wakeup.set
          wake_brokers
        end
      end
    end
  end
end
