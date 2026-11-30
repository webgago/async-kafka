# frozen_string_literal: true

require "set"
require "async"

require_relative "../errors"
require_relative "../retry"
require_relative "../instrumentation"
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
        :retry_backoff, :retry_backoff_max, :metadata_wait, :api_timeout, :runtime, :connections_max_idle,
        :compression_registry, :client_rack, :fetch_sessions) do
        def clock = runtime.clock
        def random = runtime.random
        def logger = runtime.logger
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
        attr_reader :positions, :settings, :cluster, :offsets

        def initialize(cluster:, settings:, parent:)
          @cluster = cluster
          @settings = settings
          @backoff = Retry::Backoff.from(settings)
          @clock = settings.clock
          @logger = settings.logger
          @instrumenter = settings.runtime.instrumenter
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
          @unused_since = {} # node => since when no assigned partition is led by it (a candidate for eviction)
          @tracker = cluster.metadata_tracker
          @watching = Set.new # the topics this fetcher holds a watch of in the tracker
          @tracker_round = @tracker.subscribe {|topics, error| metadata_round(topics, error)}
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

        # {tp => max(high watermark of the last Fetch response - position, 0)} for the partitions that have both (no I/O).
        def fetched_lag
          @positions.states.each_with_object({}) do |state, acc|
            next unless state.position && state.high_watermark
            acc[state.tp] = [state.high_watermark - state.position, 0].max
          end
        end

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
            state.position_epoch = state.fetch_epoch = epoch_of(result.leader_epoch)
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
          @tracker.unsubscribe(@tracker_round)
          @tracker.unwatch(@watching.to_a) # one release per watch: other clients of the cluster keep theirs
          @watching.clear
          @brokers.each_value(&:close_sessions)
          @root.stop
          # Nothing can drain the buffers any more; do not keep the payloads alive with the closed consumer.
          @positions.states.each {|state| state.buffer.clear}
          @offsets.close
          @cluster.close_owner_connections(self) # the Fetch connections (see BrokerFetcher)
          @brokers.each_value {|broker| @cluster.close_owner_connections(broker.side_owner)}
          @events.notify
        end

        # ---- used by BrokerFetcher ----

        # Partitions `node_id` should fetch now, rotated by `rotation` so that none is always last.
        def fetchable(node_id, now, rotation)
          return [] if @positions.over_limits?(@settings.max_buffered_bytes, @settings.max_buffered_records)
          cap = @settings.max_partition_fetch_bytes
          list = @positions.led_by(node_id).select {|s| s.fetchable?(now) && s.buffer.bytes < cap}
          list.rotate(rotation % [list.size, 1].max)
        end

        # Seconds until a partition of `node_id` that is waiting out a backoff may fetch again (nil: nothing is).
        def idle_timeout(node_id, now)
          soonest = nil
          @positions.led_by(node_id).each do |s|
            next unless s.fetchable?(Float::INFINITY) && s.backoff_until > now
            wait = s.backoff_until - now
            soonest = wait if soonest.nil? || wait < soonest
          end
          soonest
        end

        # The request to `node_id` failed as a whole (connection trouble, broker gone from the metadata, ...).
        def fetch_failed(entries, error, sent_at, node_id: nil)
          entries.each {|entry| fail_partition(entry.state, entry.token, error, sent_at, node_id: node_id)}
        end

        def fetch_halted(entries, error)
          entries.each {|entry| halt_partition(entry.state, entry.token, error)}
        end

        # Handles a Fetch response for `entries` (BrokerFetcher::Entry).
        def fetch_completed(node_id, entries, response, sent_at)
          unless response.error_code.zero?
            error = Errors.exception_for(response.error_code, "Fetch from node #{node_id}")
            return fetch_failed(entries, error, sent_at, node_id: node_id)
          end
          index = {} # {topic => {partition => data}}: no TopicPartition built per partition of a hot response
          names = nil # Fetch v13+ answers carry the topic id (KIP-516) where older ones carry the name
          entries.each {|entry| (names ||= {})[entry.topic_id] = entry.state.topic if entry.topic_id}
          response.responses.each do |topic|
            by_partition = (index[(names && names[topic.topic_id]) || topic.topic] ||= {})
            topic.partitions.each {|data| by_partition[data.partition_index] = data}
          end
          tally = @fetch_tally = [0, 0, 0] if @instrumenter # partitions with records, records, bytes (see #accept)
          entries.each do |entry|
            data = index.dig(entry.state.topic, entry.state.partition) or next
            partition_completed(node_id, entry, data, sent_at, response)
          end
          return unless tally
          @fetch_tally = nil
          instrument_fetch(node_id, entries, tally, sent_at, response.throttle_time_ms)
        end

        # A fetch event for the answered Fetch request, and the lag of the partitions it covered (the high watermark
        # each answer reported minus the position `poll` has reached, like `fetched_lag`).
        def instrument_fetch(node_id, entries, tally, sent_at, throttle_ms)
          now = clock
          @instrumenter.call(Instrumentation::Events::CONSUMER_FETCH, {
            node_id: node_id, partitions: entries.size, partitions_with_records: tally[0], records: tally[1],
            bytes: tally[2], latency: now - sent_at, throttle_time: throttle_ms / 1000.0
          })
          lag = {}
          total = 0
          entries.each do |entry|
            state = entry.state
            next unless state.position && state.high_watermark
            lag[state.tp] = behind = [state.high_watermark - state.position, 0].max
            total += behind
          end
          @instrumenter.call(Instrumentation::Events::CONSUMER_LAG, {node_id: node_id, lag: lag, total: total}) unless lag.empty?
        end

        def wake_brokers = @brokers.each_value(&:wake)
        def broker_nodes = @brokers.keys

        def fatal!(error, message: nil)
          return if @fatal || @closed
          begin
            raise ConsumerFatalError, message || "consumer failed: #{error.class}: #{error.message}", cause: error
          rescue ConsumerFatalError => e
            @fatal = e
          end
          @logger.warn(self, "consumer failed", error)
          @events.notify
        end

        private

        def surface_fatal
          @fatal_surfaced = true
          @fatal
        end

        def state_for(tp)
          @positions[tp] or raise NotAssignedError.new(tp.topic, tp.partition)
        end

        # Something changed that the fibers must look at.
        def kick
          @wakeup.set
          wake_brokers
        end

        def take(max_records)
          was_over = over_limits?
          records, touched = @positions.take(max_records)
          touched.each {|state| apply_deferred(state) if state.deferred && state.buffer.empty?}
          wake_after_take(touched, was_over) unless touched.empty?
          records
        end

        def over_limits? = @positions.over_limits?(@settings.max_buffered_bytes, @settings.max_buffered_records)

        # Room was freed. A broker that stopped because of the global buffer limits is told when they are no longer
        # hit; otherwise only the brokers of the partitions that were drained can have something new to fetch.
        def wake_after_take(touched, was_over)
          return wake_brokers if was_over && !over_limits?
          nodes = {}
          touched.each {|state| nodes[state.fetch_node] = true if state.fetch_node}
          nodes.each_key {|node| @brokers[node]&.wake}
        end

        # ---- responses ----

        def partition_completed(node_id, entry, data, sent_at, response = nil)
          state = entry.state
          return unless state.current?(entry.token) && state.fetch_offset == entry.offset
          code = data.error_code
          if code.zero?
            divergence = data.diverging_epoch
            if divergence && divergence.epoch >= 0 && divergence.end_offset >= 0
              diverged(state, divergence.end_offset, divergence.epoch, "node #{node_id} reported a diverging epoch")
            else
              accept(state, entry, data)
            end
            follow_preferred_replica(state, data.preferred_read_replica)
          elsif code == Errors::Code::OFFSET_OUT_OF_RANGE
            if from_replica?(state, node_id)
              # A follower may lag behind or have been truncated differently: the leader decides (like the Java
              # client, which drops the preferred replica and fetches from the leader again). The position is also
              # checked against the leader's log (KIP-320) when its epoch is known.
              back_to_leader(state, "offset #{entry.offset} is out of range on the replica")
              state.await_validation
            else
              out_of_range(state, data)
            end
          elsif LEADER_HINT_CODES.include?(code) && leader_hinted?(state, data.current_leader, response)
            nil # rerouted from the hint (see #leader_hinted?)
          else
            error = Errors.exception_for(code,
              "fetching #{state} at offset #{entry.offset} from node #{node_id}")
            fail_partition(state, entry.token, error, sent_at, node_id: node_id)
          end
        end

        # ---- leader hints (KIP-951) ----

        # Answers that may carry `current_leader` (Fetch v12+; the endpoints of brokers it names come with v16+).
        LEADER_HINT_CODES = [Errors::Code::NOT_LEADER_OR_FOLLOWER, Errors::Code::FENCED_LEADER_EPOCH].freeze

        # The broker named the partition's current leader and epoch. When that is newer than the cached leader (and the
        # leader is a known broker or among the answer's endpoints) the cache is updated at once and the partition is
        # routed to the new leader's fetcher without a Metadata round; the position is validated against the new epoch
        # (KIP-320) by `route` like for any epoch change, and a preferred read replica is dropped with the old leader.
        # Returns whether it did; otherwise the caller takes the usual path (refresh, or back to the leader when the
        # failed request went to a preferred replica).
        def leader_hinted?(state, hint, response)
          return false if hint.nil? || hint.leader_id.negative? || hint.leader_epoch.negative?
          endpoints = (response&.node_endpoints || []).map do |node|
            Broker.new(node_id: node.node_id, host: node.host, port: node.port, rack: node.rack)
          end
          return false unless @cluster.apply_leader_hint(state.topic, state.partition,
            leader_id: hint.leader_id, leader_epoch: hint.leader_epoch, endpoints: endpoints)
          state.leader = nil
          state.invalidate!
          @logger.debug(self, "#{state}: leader #{hint.leader_id} at epoch #{hint.leader_epoch} from the broker's hint")
          @wakeup.set
          true
        end

        # ---- follower fetching (KIP-392) ----

        def from_replica?(state, node_id) = state.preferred_replica && state.preferred_replica == node_id

        # The leader of a partition named a replica to read from (Fetch v11+, only when the request carried a
        # rack_id). Ignored when that broker is not in the metadata; renewed by every answer that names it and
        # dropped after `metadata_max_age`.
        def follow_preferred_replica(state, replica)
          return if replica.nil? || replica.negative?
          return unless state.leader
          snapshot = @cluster.cached_metadata
          return unless snapshot&.brokers&.key?(replica)
          state.prefer_replica(replica, clock + @cluster.metadata_max_age)
          kick
        end

        def back_to_leader(state, reason)
          @logger.debug(self, "#{state}: #{reason}; fetching from the leader #{state.leader} instead of replica #{state.preferred_replica}")
          state.error_count += 1
          state.backoff_until = clock + backoff(state)
          state.clear_preferred_replica
          kick
        end

        # Drops the preferred replicas that expired or left the metadata. Returns when the next one expires.
        def expire_replicas(now)
          snapshot = @cluster.cached_metadata
          soonest = nil
          @positions.states.each do |state|
            next unless state.preferred_replica
            if now >= state.preferred_until || snapshot && !snapshot.brokers.key?(state.preferred_replica)
              state.clear_preferred_replica
            elsif soonest.nil? || state.preferred_until < soonest
              soonest = state.preferred_until
            end
          end
          soonest
        end

        def accept(state, entry, data)
          parsed = FetchParser.parse(topic: state.topic, partition: state.partition, fetch_offset: entry.offset,
            data: data.records, read_committed: @settings.read_committed, aborted: data.aborted_transactions,
            registry: @settings.compression_registry)
          state.high_watermark = data.high_watermark
          if @fetch_tally && !parsed.records.empty?
            @fetch_tally[0] += 1
            @fetch_tally[1] += parsed.records.size
            @fetch_tally[2] += data.records.bytesize
          end
          if parsed.batches.zero? && parsed.partial
            return grow_fetch_size(state, entry, parsed)
          end
          state.error_count = 0
          state.reset_fetch_size if parsed.batches.positive?
          if parsed.next_offset > state.fetch_offset
            epoch = epoch_of(parsed.epoch)
            state.buffer.push(PartitionBuffer::Chunk.new(parsed.records, parsed.next_offset, parsed.bytes, nil, epoch))
            state.fetch_offset = parsed.next_offset
            state.fetch_epoch = epoch if epoch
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

        # ---- log truncation (KIP-320) ----

        def epoch_of(epoch) = epoch && epoch >= 0 ? epoch : nil

        # The leader says the log below the fetch offset is not the one this consumer read: the log of the position's
        # epoch ends at `end_offset` (Fetch v12 `diverging_epoch`; same epoch as what an OffsetsForLeaderEpoch asked).
        # Anything buffered ahead of the position is dropped. When the position itself is beyond that end, records
        # the application already got no longer exist: the position moves back to `end_offset` (the records from there
        # on are read again from the new leader); with auto_offset_reset :none the partition raises LogTruncationError.
        def diverged(state, end_offset, epoch, reason)
          if state.position > end_offset
            truncated(state, end_offset, epoch, reason)
          else
            state.discard_buffer
            state.error_count += 1
            state.backoff_until = clock + backoff(state)
          end
          kick
        end

        def truncated(state, end_offset, epoch, reason)
          position = state.position
          if @settings.auto_offset_reset == :none
            state.discard_buffer
            state.halt!(LogTruncationError.new(topic: state.topic, partition: state.partition, offset: position,
              divergent_offset: end_offset, detail: reason))
            @events.notify
            return
          end
          @logger.warn(self, "the log of #{state} was truncated (#{reason}): the position #{position} is beyond " \
            "the end offset #{end_offset} of leader epoch #{epoch}; moving back to #{end_offset}. Up to " \
            "#{position - end_offset} records already delivered may no longer exist in the log, and the records " \
            "from #{end_offset} on are read again")
          state.seek(end_offset, epoch_of(epoch))
          state.error_count = 0
        end

        # The leader (or the broker) does not know the epoch of the position at all: apply auto_offset_reset like for
        # an offset out of range.
        def truncation_unknown(state, reason)
          strategy = @settings.auto_offset_reset
          if strategy == :none
            state.discard_buffer
            state.halt!(LogTruncationError.new(topic: state.topic, partition: state.partition,
              offset: state.position, detail: reason))
            @events.notify
          else
            @logger.warn(self, "the leader no longer knows the epoch #{state.position_epoch} of #{state} at position " \
              "#{state.position} (#{reason}); resetting to #{strategy}")
            state.reset_to(strategy)
          end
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
              @logger.warn(self, "offset #{state.fetch_offset} of #{state} is out of range (#{payload}); " \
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
          @backoff.delay(state.error_count)
        end

        # A request for `state` failed. Errors that may mean the leader moved (every retriable one, and
        # connection trouble) unroute the partition and ask for fresh metadata; others go to poll. Either way
        # the next attempt waits out a jittered, growing backoff.
        #
        # A failure of a request to the preferred read replica (`node_id`) only drops the replica: the leader is
        # asked next, after the backoff.
        def fail_partition(state, token, error, sent_at, node_id: nil)
          return unless state.current?(token)
          if from_replica?(state, node_id) && error.is_a?(Error) && error.transient?
            return back_to_leader(state, "the replica failed (#{error.class}: #{error.message})")
          end
          # KIP-320: UNKNOWN_LEADER_EPOCH says the broker is behind our (newer) metadata: more metadata cannot help, so
          # the same leader is asked again after the backoff (the Java client does the same). FENCED_LEADER_EPOCH, the
          # opposite, falls through: our metadata is the old one and must be refreshed. A broker that stays behind (or
          # a topic that was created again and whose epochs started over) is given a few tries before the partition is
          # rerouted from fresh metadata like every other stale-leader error.
          if unknown_leader_epoch?(error) && state.error_count < UNKNOWN_EPOCH_TRIES
            state.error_count += 1
            state.backoff_until = clock + backoff(state)
            @logger.debug(self, "#{state}: #{error.message}; retrying the same leader")
            @wakeup.set
            return
          end
          # still UNKNOWN_LEADER_EPOCH after the tries: the cached epoch may be a deleted topic's (no topic ids to tell)
          @cluster.forget_leader_epochs([state.topic]) if unknown_leader_epoch?(error)
          state.error_count += 1
          state.backoff_until = clock + backoff(state)
          if error.is_a?(Error) && error.transient?
            mark_stale(state, sent_at)
            @logger.debug(self, "#{state}: #{error.class}: #{error.message}")
          else
            state.error = error
            @events.notify
          end
        end

        UNKNOWN_EPOCH_TRIES = 3

        def unknown_leader_epoch?(error)
          error.is_a?(KafkaError) && error.code == Errors::Code::UNKNOWN_LEADER_EPOCH
        end

        # The partition lost its leader: route it again once metadata at least as new as the failed request is
        # in. The tracker knows whether a refresh that started after the request was sent (and covers the topic)
        # already counts; otherwise the partition waits for the epoch of the round it asked for.
        def mark_stale(state, sent_at)
          state.leader = nil
          state.invalidate!
          begin
            epoch = @tracker.stale!([state.topic], sent_at: sent_at)
            state.await_epoch = @tracker.epoch_reached?(epoch) ? nil : epoch
          rescue ClosedError
            state.await_epoch = nil # the cluster is closed: nothing will refresh, and the next request fails anyway
          end
          @wakeup.set
        end

        # After every round of the cluster's tracker (it runs in the tracker's fiber): partitions waiting for a round
        # that has succeeded are released to be routed again. A failure that is not transient (authentication, TLS,
        # authorization) is handed to poll through the partitions of the topics of that round; the tracker retries
        # it with backoff, and broker trouble quietly.
        def metadata_round(topics, error)
          return if @closed
          if error.nil?
            done = @tracker.completed_epoch
            @positions.states.each do |state|
              state.await_epoch = nil if state.await_epoch && state.await_epoch <= done
            end
          elsif !(error.is_a?(Error) && error.transient?)
            @positions.states.each do |state|
              state.error ||= error if topics.include?(state.topic)
            end
            @events.notify
          end
          @wakeup.set
        end

        # Keeps this fetcher's watches in the tracker equal to the topics of the assigned partitions.
        def sync_watches
          topics = @positions.states.map(&:topic).to_set
          return if topics == @watching
          added = (topics - @watching).to_a
          removed = (@watching - topics).to_a
          @tracker.watch(added) unless added.empty?
          @tracker.unwatch(removed) unless removed.empty?
          @watching = topics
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
          sync_watches
          deadlines = [route(now), start_resets(now), start_validations(now), expire_replicas(now)]
          ensure_brokers
          deadlines << evict_brokers(now)
          wake_brokers
          deadlines.compact.min
        end

        # Gives every unrouted partition its leader from the cached metadata. Partitions whose topic or leader
        # is missing make the manager poll the metadata with backoff and, after `metadata_wait`, report it.
        def route(now)
          snapshot = @cluster.cached_metadata
          refresh_epochs(snapshot)
          missing = Set.new
          @positions.states.each do |state|
            next if state.leader || state.await_epoch || state.halted
            info = snapshot&.topics&.[](state.topic)
            part = info && info.error_code.zero? ? info.partition(state.partition) : nil
            if part&.leader? && snapshot.brokers.key?(part.leader)
              previous = state.leader_epoch
              state.leader = part.leader
              state.leader_epoch = part.leader_epoch
              state.await_validation if epoch_advanced?(previous, part.leader_epoch)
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
            ask_for_metadata(missing)
            @unavailable_attempts += 1
            @unavailable_refresh_at = now + @backoff.delay(@unavailable_attempts)
          end
          @unavailable_refresh_at
        end

        def epoch_advanced?(previous, epoch) = previous && previous >= 0 && epoch && epoch > previous

        # The metadata's epoch for a different leader counts as newer when either epoch is unknown (old brokers).
        def newer_epoch?(known, epoch) = known.nil? || known.negative? || epoch.nil? || epoch.negative? || epoch > known

        # A routed partition whose leader epoch went up in the metadata (the same broker, a new epoch: a restart or a
        # leader that came back): the log may have been truncated, so the position is validated (KIP-320) before
        # fetching goes on. A partition that moved to another broker is rerouted by the failure of its next request
        # and validated then. Looked at once per metadata snapshot.
        def refresh_epochs(snapshot)
          return if snapshot.nil? || snapshot.equal?(@epochs_snapshot)
          @epochs_snapshot = snapshot
          @positions.states.each do |state|
            info = snapshot.topics[state.topic]
            note_topic_id(state, info)
            next unless state.leader
            part = info && info.error_code.zero? ? info.partition(state.partition) : nil
            next unless part&.leader?
            if part.leader == state.leader
              next unless epoch_advanced?(state.leader_epoch, part.leader_epoch)
              state.leader_epoch = part.leader_epoch
              state.await_validation
            elsif snapshot.brokers.key?(part.leader) && newer_epoch?(state.leader_epoch, part.leader_epoch)
              # Another broker leads it now (a refresh by another client, or a KIP-951 hint): stop fetching from the old
              # one at once instead of when it next fails. `route` follows and validates the position.
              state.leader = nil
              state.invalidate!
            end
          end
        end

        # The id the metadata gives the topic of the partition is remembered the first time it is seen. A different one
        # later means the topic was deleted and created again under its name: the position (and the leader epoch) belong
        # to the old log, which says nothing about the new one (a position beyond its end would be taken for a log
        # truncation and moved to the end, one inside it would silently skip records), so the position is resolved again
        # with auto_offset_reset, or, with :none, the partition raises LogTruncationError.
        def note_topic_id(state, info)
          return unless info && info.error_code.zero?
          id = info.topic_id
          return if id.nil? || id == Protocol::Message::ZERO_UUID || id == state.topic_id
          previous = state.topic_id
          state.topic_id = id
          return if previous.nil? || state.position.nil? && state.reset_strategy
          strategy = @settings.auto_offset_reset
          part = info.partition(state.partition)
          state.leader_epoch = part&.leader_epoch
          if strategy == :none
            state.discard_buffer
            state.halt!(LogTruncationError.new(topic: state.topic, partition: state.partition, offset: state.position,
              detail: "the topic was deleted and created again (its id changed)"))
            @events.notify
          else
            @logger.warn(self, "#{state.topic} was deleted and created again (its id changed): the position of #{state} " \
              "belongs to the old topic; resetting to #{strategy}")
            state.reset_to(strategy)
            kick
          end
        end

        def report_unavailable(state, info, part, now)
          return if now - state.unavailable_since < @settings.metadata_wait || state.error
          code = if info.nil? || !info.error_code.zero? then (info && info.error_code) || Errors::Code::UNKNOWN_TOPIC_OR_PARTITION
          elsif part.nil? then Errors::Code::UNKNOWN_TOPIC_OR_PARTITION
          else Errors::Code::LEADER_NOT_AVAILABLE
          end
          code = Errors::Code::UNKNOWN_TOPIC_OR_PARTITION if code.zero?
          state.error = Errors.exception_for(code, "#{state} is not available (no leader after " \
            "#{@settings.metadata_wait}s; does the topic exist? the consumer never auto-creates topics: create it first, " \
            "e.g. with Async::Kafka::Admin#create_topic)")
          state.unavailable_since = now
          @events.notify
        end

        # Asks the tracker to fetch `topics` (paced by the callers: see `route`); it coalesces with everybody else.
        # A topic that a round in flight already covers (typically the first round of its watch) is not asked for
        # again: that round's result is newer than the snapshot `route` just read, and if it still shows no leader
        # the next pass of `route` asks again.
        def ask_for_metadata(topics)
          topics = topics.reject {|topic| @tracker.refreshing_topic?(topic)}
          @tracker.stale!(topics) unless topics.empty?
        rescue ClosedError
          nil
        end

        def ensure_brokers
          @positions.leader_nodes.each do |node|
            @brokers[node] ||= BrokerFetcher.new(self, node).start(@root)
          end
        end

        # Stops the fetch fiber (and closes the connection) of a broker that led none of the assigned partitions for
        # connections_max_idle seconds, so brokers that came and went do not pile up. Returns when to look again.
        def evict_brokers(now)
          return nil if @brokers.empty?
          ttl = @settings.connections_max_idle
          leaders = @positions.leader_nodes
          next_check = nil
          @brokers.keys.each do |node|
            if leaders.include?(node)
              @unused_since.delete(node)
              next
            end
            since = @unused_since[node] ||= now
            due = since + ttl
            if now >= due && @brokers[node].idle?
              @brokers.delete(node).stop
              @unused_since.delete(node)
              @cluster.close_owner_connection(node, :fetch, self)
            else
              due = now + 1.0 if now >= due # a request is in flight: ask again shortly
              next_check = due if next_check.nil? || due < next_check
            end
          end
          next_check
        end

        # ---- position validation (KIP-320) ----

        # Asks each leader (OffsetsForLeaderEpoch) where the log of the epoch of the position of its partitions ends.
        def start_validations(now)
          groups = Hash.new {|h, k| h[k] = []}
          soonest = nil
          @positions.states.each do |state|
            next unless state.validate && !state.validating
            next if state.halted || state.paused || state.held || state.leader.nil? || state.await_epoch
            if state.backoff_until > now
              soonest = state.backoff_until if soonest.nil? || state.backoff_until < soonest
              next
            end
            state.validating = true
            groups[state.leader] << [state, state.token, state.position, state.position_epoch]
          end
          groups.each do |node_id, entries|
            @root.async(annotation: "kafka epoch validation #{node_id}") {validate_positions(node_id, entries)}
          end
          soonest
        end

        def validate_positions(node_id, entries)
          sent_at = clock
          targets = entries.to_h {|state, _, _, epoch| [state.tp, [epoch, state.leader_epoch]]}
          begin
            answers = @offsets.epoch_ends(node_id, targets)
          rescue UnsupportedVersionError
            # An old broker cannot tell: carry on without validation (it cannot report a divergence either).
            entries.each {|state, token, _, _| state.validate = false if state.current?(token)}
            return
          rescue Error => e
            entries.each {|state, token, _, _| fail_partition(state, token, e, sent_at)}
            return
          end
          entries.each do |state, token, position, _|
            next unless state.current?(token) && state.validate && state.position == position
            answer = answers[state.tp]
            code = answer ? answer.error_code : Errors::Code::UNKNOWN_TOPIC_OR_PARTITION
            if code.zero?
              validated(state, answer)
            else
              error = Errors.exception_for(code, "OffsetsForLeaderEpoch (position validation) for #{state}")
              fail_partition(state, token, error, sent_at)
            end
          end
        ensure
          entries.each {|state, _, _, _| state.validating = false}
          @wakeup.set
          wake_brokers
        end

        def validated(state, answer)
          if answer.end_offset.negative? || answer.leader_epoch.negative?
            state.validate = false
            truncation_unknown(state, "OffsetsForLeaderEpoch had no end offset for it")
          elsif answer.end_offset < state.position
            state.validate = false
            truncated(state, answer.end_offset, answer.leader_epoch, "validating the position after a leader change")
          else
            state.validate = false
            state.error_count = 0
            state.backoff_until = 0
          end
          kick
        end

        # ---- offset resets (a partition without a position) ----

        def start_resets(now)
          groups = Hash.new {|h, k| h[k] = []}
          soonest = nil
          @positions.states.each do |state|
            next unless state.position.nil? && %i[earliest latest].include?(state.reset_strategy)
            next if state.halted || state.paused || state.held || state.reset_inflight || state.leader.nil? || state.await_epoch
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
              state.position_epoch = state.fetch_epoch = epoch_of(answer.leader_epoch)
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
