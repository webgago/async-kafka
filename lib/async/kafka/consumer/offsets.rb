# frozen_string_literal: true

require "async"

require_relative "../errors"
require_relative "../retry"
require_relative "../deadline"

module Async
  module Kafka
    class Consumer
      # ListOffsets: one request to one broker (`request`, used by the fetcher's resets) and leader-routed lookups
      # with retries for the public helpers (`lookup`).
      class Offsets
        LIST = Protocol::Messages::ListOffsetsRequest
        EARLIEST = -2
        LATEST = -1

        # What a broker answered for one partition. `offset` is -1 when no record matches a timestamp.
        Result = Data.define(:offset, :timestamp, :leader_epoch, :error_code)

        EPOCH = Protocol::Messages::OffsetForLeaderEpochRequest
        # What a broker answered to OffsetsForLeaderEpoch for one partition: where the log of `leader_epoch` (the
        # largest epoch the broker has that is not above the one asked about) ends. Both are -1 when it knows none.
        EpochEnd = Data.define(:end_offset, :leader_epoch, :error_code)

        # The answer to Consumer#offsets_for_times for one partition.
        OffsetAndTimestamp = Data.define(:offset, :timestamp, :leader_epoch)

        def initialize(cluster, isolation_level:, request_timeout:, retry_backoff:, retry_backoff_max:, api_timeout:,
          clock:, random:)
          @cluster = cluster
          @isolation_level = isolation_level
          @request_timeout = request_timeout
          @retry_backoff = retry_backoff
          @retry_backoff_max = retry_backoff_max
          @api_timeout = api_timeout
          @clock = clock
          @random = random
          @backoff = Retry::Backoff.new(initial: retry_backoff, maximum: retry_backoff_max, random: random)
        end

        # Closes the connections of this object (see `request`), failing whatever is still in flight on them.
        def close = @cluster.close_owner_connections(self)

        # One ListOffsets request to `node_id`. `targets` is {TopicPartition => [timestamp, leader_epoch]}.
        # Returns {TopicPartition => Result}. Raises ConnectionError and friends. `budget` (seconds) caps the
        # whole call: connection checkout (dial, handshake) and the request, transport overhead included (see
        # Connection#request). The connection is private to this consumer: a caller that is cancelled while it
        # waits for the answer (position() inside a rebalance callback that close interrupts, a stopped
        # beginning_offsets call) closes the connection it is using, which must not fail the unrelated requests
        # that other clients pipelined on a shared one when the cluster was injected.
        def request(node_id, targets, budget: nil)
          limit = budget && @clock.call + budget
          connection = Deadline.within(budget, "ListOffsets to node #{node_id} exceeded its #{budget}s budget connecting") do
            @cluster.connection(node_id, purpose: :normal, owner: self)
          end
          topics = targets.group_by {|tp, _| tp.topic}.map do |name, entries|
            partitions = entries.map do |tp, (timestamp, epoch)|
              LIST::ListOffsetsPartition.new(partition_index: tp.partition, current_leader_epoch: epoch || -1,
                timestamp: timestamp)
            end
            LIST::ListOffsetsTopic.new(name: name, partitions: partitions)
          end
          message = LIST.new(replica_id: -1, isolation_level: @isolation_level, topics: topics, timeout_ms: 0)
          response = connection.request(message, version: connection.version_for(LIST), timeout: @request_timeout,
            budget: limit && limit - @clock.call)
          results = {}
          response.topics.each do |topic|
            topic.partitions.each do |p|
              results[TopicPartition.new(topic.name, p.partition_index)] = Result.new(offset: p.offset, timestamp: p.timestamp,
                leader_epoch: p.leader_epoch, error_code: p.error_code)
            end
          end
          results
        end

        # One OffsetsForLeaderEpoch request (KIP-320) to `node_id`: where does the log of an epoch end? `targets` is
        # {TopicPartition => [epoch asked about, current leader epoch]}. Returns {TopicPartition => EpochEnd}. Raises
        # UnsupportedVersionError when the broker has no usable version (it needs v3: the current leader epoch).
        def epoch_ends(node_id, targets)
          connection = @cluster.connection(node_id, purpose: :normal, owner: self)
          version = connection.version_for(EPOCH)
          raise UnsupportedVersionError, "OffsetsForLeaderEpoch v#{version} cannot carry the current leader epoch" if version < 3
          topics = targets.group_by {|tp, _| tp.topic}.map do |name, entries|
            partitions = entries.map do |tp, (asked, current)|
              EPOCH::OffsetForLeaderPartition.new(partition: tp.partition, current_leader_epoch: current || -1,
                leader_epoch: asked)
            end
            EPOCH::OffsetForLeaderTopic.new(topic: name, partitions: partitions)
          end
          response = connection.request(EPOCH.new(replica_id: -2, topics: topics), version: version,
            timeout: @request_timeout)
          results = {}
          response.topics.each do |topic|
            topic.partitions.each do |p|
              results[TopicPartition.new(topic.topic, p.partition)] = EpochEnd.new(end_offset: p.end_offset,
                leader_epoch: p.leader_epoch, error_code: p.error_code)
            end
          end
          results
        end

        # Looks up {TopicPartition => timestamp} on the partition leaders, retrying retriable failures with
        # backoff (and a metadata refresh) for up to `api_timeout` seconds, one absolute deadline that also covers
        # leader discovery (metadata), the connection checkout and every request. Returns {tp => Result}; raises
        # the broker's error for a non-retriable code, or the last retriable error once time is up.
        def lookup(timestamps)
          pending = timestamps.dup
          results = {}
          deadline = @clock.call + @api_timeout
          unknown_epochs = Hash.new(0) # tp => UNKNOWN_LEADER_EPOCH answers so far
          last_error = nil # kept across attempts: running out of time must not hide the broker's real answer
          # Nothing the attempt raises is retried (every failure it can recover from is handled inside, because the
          # attempt keeps its partial results): it asks for another round with Retry::Again, carrying `last_error`.
          never = ->(_error, _attempt) {:raise}
          on_timeout = ->(error) {error || Error.new("ListOffsets did not complete within #{@api_timeout}s")}
          # a refresh that, with the backoff sleep, fits the deadline
          refresh_first = ->(_error, _attempt, delay) {refresh(pending.keys.map(&:topic).uniq, deadline - @clock.call - delay)}
          Retry.until_deadline(deadline, backoff: @backoff, classify: never, timeout: on_timeout, on_retry: refresh_first,
            clock: @clock) do
            group_by_leader(pending, deadline) do |node_id, targets, error|
              if error
                last_error = error unless error.is_a?(Deadline::Exceeded) && last_error
                next
              end
              # One absolute deadline: a request never outlives what is left of api_timeout.
              remaining = deadline - @clock.call
              if remaining <= 0
                last_error ||= Error.new("ListOffsets did not complete within #{@api_timeout}s")
                next
              end
              begin
                answers = request(node_id, targets.to_h {|tp| [tp, [pending.fetch(tp), cached_leader_epoch(tp)]]}, budget: remaining)
              rescue Error => e
                raise unless e.transient?
                last_error = e unless e.is_a?(Deadline::Exceeded) && last_error
                next
              end
              targets.each do |tp|
                answer = answers[tp]
                if answer.nil?
                  last_error = Errors.exception_for(Errors::Code::UNKNOWN_TOPIC_OR_PARTITION, "ListOffsets for #{tp}: the broker did not answer for it")
                elsif answer.error_code.zero?
                  results[tp] = answer
                  pending.delete(tp)
                else
                  error = Errors.exception_for(answer.error_code, "ListOffsets for #{tp}")
                  raise error unless error.retriable?
                  last_error = error
                  # The broker keeps saying that our cached epoch is newer than its own: it may be a deleted topic's (no
                  # topic ids to tell), so the refresh that follows may take any epoch.
                  if answer.error_code == Errors::Code::UNKNOWN_LEADER_EPOCH && (unknown_epochs[tp] += 1) >= 3
                    @cluster.forget_leader_epochs([tp.topic])
                  end
                end
              end
            end
            next results if pending.empty?
            raise Retry::Again.new(last_error)
          end
        end

        private

        # The leader epoch the cached metadata has for `tp` (nil when unknown), sent as current_leader_epoch (KIP-320) so
        # that a broker that is behind answers UNKNOWN_LEADER_EPOCH and one that is ahead FENCED_LEADER_EPOCH, instead of
        # answering a client whose idea of the leader is stale as if it were current.
        def cached_leader_epoch(tp)
          epoch = @cluster.cached_metadata&.topics&.[](tp.topic)&.partition(tp.partition)&.leader_epoch
          epoch if epoch && epoch >= 0
        end

        # Yields (node_id, [tp, ...], nil) per leader, or (nil, nil, error) for partitions without a known leader.
        def group_by_leader(pending, deadline)
          by_node = Hash.new {|h, k| h[k] = []}
          pending.each_key do |tp|
            leader = Deadline.within(deadline - @clock.call, "ListOffsets leader lookup exceeded #{@api_timeout}s") do
              topic_fresh(tp.topic, deadline)
              @cluster.leader_for(tp.topic, tp.partition)
            end
            by_node[leader.node_id] << tp
          rescue Error => e
            # A broker's non-retriable verdict (authorization failed, ...) will not change by waiting for it.
            raise if e.is_a?(KafkaError) && !e.retriable?
            yield nil, nil, e
          end
          by_node.each {|node_id, tps| yield node_id, tps, nil}
        end

        # Has the tracker fetch `topic` if its metadata is older than `metadata_max_age` (per topic: a refresh of
        # others does not count, and nothing else is fetched). When that does not succeed the cache is used as it is;
        # the cluster then raises the error that matters (no snapshot at all, unknown topic, no leader).
        def topic_fresh(topic, deadline)
          tracker = @cluster.metadata_tracker
          tracker.ensure_fresh([topic], max_age: @cluster.metadata_max_age,
            timeout: [deadline - @clock.call, 0].max, until_failure: true)
        rescue ConnectionError, NoBrokerAvailableError, ClosedError
          nil
        end

        # Has the tracker fetch `topics` again (one request, shared with whoever else asks), after a retriable
        # failure. `remaining` caps the wait so that it, the backoff sleep and the next attempt fit the deadline.
        def refresh(topics, remaining)
          tracker = @cluster.metadata_tracker
          Deadline.within(remaining, "metadata refresh exceeded the ListOffsets deadline") do
            tracker.wait(tracker.stale!(topics), timeout: [remaining, 0].max, until_failure: true)
          end
        # Not `rescue Error` + transient?: the refresh can also raise a retriable KafkaError (a Metadata answer), which
        # must keep failing the lookup as before.
        rescue ConnectionError, NoBrokerAvailableError, ClosedError
          nil
        end
      end
    end
  end
end
