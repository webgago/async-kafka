# frozen_string_literal: true

require_relative "partition_buffer"

module Async
  module Kafka
    class Consumer
      # Everything the consumer knows about one assigned partition. Plain data; only the Fetcher and Positions
      # change it, always from fibers of one reactor and never across a point where the fiber could yield, so no
      # locking is needed.
      #
      # Two offsets: `position` is the next offset the application will receive (it moves only when poll hands
      # records out), `fetch_offset` is the next offset to ask the broker for (it runs ahead of `position` by
      # whatever sits in the buffer). They are equal when the buffer is empty.
      #
      # KIP-320: `position_epoch` is the leader epoch of the last record or batch the application consumed (nil: not
      # known, e.g. after a seek) and `fetch_epoch` the same for `fetch_offset` (the last batch buffered); it is sent as
      # `last_fetched_epoch` so the broker can tell when the log below the offset was truncated. `validate` is set while
      # the position must be checked against the leader with OffsetsForLeaderEpoch before fetching goes on
      # (`validating`: that request is in flight).
      #
      # `token` identifies "this stretch of the partition's life": it changes whenever an answer to a request
      # that is still in flight would no longer be valid (seek, pause, resume, revoke, the leader moved, ...), so
      # a late response is recognised and dropped.
      class PartitionState
        attr_reader :topic, :partition, :buffer, :tp, :leader, :preferred_replica, :preferred_until
        attr_accessor :position, :fetch_offset, :reset_strategy, :token, :paused, :leader_epoch,
          :backoff_until, :error_count, :error, :halted, :deferred, :await_epoch, :fetch_size, :unavailable_since,
          :reset_inflight, :revoked, :high_watermark, :held, :committable, :fetch_epoch, :position_epoch, :validate,
          :validating, :topic_id

        # `on_buffered` is called with (self, true/false) when the buffer starts or stops holding data,
        # `on_leader` with (self, old node, new node) when the node to fetch from changes (see `fetch_node`).
        def initialize(topic, partition, fetch_size:, on_change: nil, on_buffered: nil, on_leader: nil)
          @topic = topic
          @on_leader = on_leader
          @partition = partition
          @tp = TopicPartition.new(topic, partition)
          @buffer = PartitionBuffer.new(on_change: on_change,
            on_empty_change: on_buffered && ->(buffered) {on_buffered.call(self, buffered)})
          @base_fetch_size = fetch_size
          @fetch_size = fetch_size
          @token = 0
          @paused = false
          @backoff_until = 0
          @error_count = 0
          @halted = false
          @revoked = false
          @held = false
          @committable = false
        end

        # The leader broker (node id), or nil when unrouted. A new leader ends any preferred read replica.
        def leader=(node)
          return if @leader == node
          previous = fetch_node
          @leader = node
          @preferred_replica = @preferred_until = nil
          fetch_node_changed(previous, invalidate: false) # as before: routing alone never drops what is in flight
        end

        # The broker to send Fetch requests to: the preferred read replica (KIP-392) while there is one, else the
        # leader; nil when unrouted.
        def fetch_node = @leader && (@preferred_replica || @leader)

        # Reads from `node` (a follower the leader named) until `expires_at` (a clock reading); nil goes back to
        # the leader.
        def prefer_replica(node, expires_at)
          return unless @leader
          previous = fetch_node
          @preferred_replica = node == @leader ? nil : node
          @preferred_until = @preferred_replica && expires_at
          fetch_node_changed(previous, invalidate: true)
        end

        def clear_preferred_replica = prefer_replica(nil, nil)

        def fetch_node_changed(previous, invalidate:)
          current = fetch_node
          return if previous == current
          invalidate! if invalidate # a request in flight to the old node must not be answered into the new routing
          @on_leader&.call(self, previous, current)
        end
        private :fetch_node_changed

        def to_s = "#{topic}-#{partition}"

        # Answers to requests made under `token` are still valid.
        def current?(token) = !@revoked && @token == token

        def invalidate! = (@token += 1)

        def reset_fetch_size = (@fetch_size = @base_fetch_size)

        # Moves both offsets to `offset` and forgets everything buffered or in flight.
        def seek(offset, epoch = nil)
          @buffer.clear
          @position = @fetch_offset = offset
          @position_epoch = @fetch_epoch = epoch
          @validate = false
          @reset_strategy = nil
          clear_stall
          invalidate!
        end

        # The position is unknown: resolve it with ListOffsets (`strategy` :earliest or :latest) before fetching.
        def reset_to(strategy)
          @buffer.clear
          @position = @fetch_offset = nil
          @position_epoch = @fetch_epoch = nil
          @validate = false
          @reset_strategy = strategy
          clear_stall
          invalidate!
        end

        # Drops buffered data and puts the fetch offset back to the position (the next fetch refetches it).
        def discard_buffer
          @buffer.clear
          @fetch_offset = @position
          @fetch_epoch = @position_epoch
          @deferred = nil
          invalidate!
        end

        # Drops what is buffered and holds fetching until the position has been checked against the leader (KIP-320).
        # False (nothing done) when the position or its epoch is not known: there is nothing to check.
        def await_validation
          return false unless @position && @position_epoch && !@halted
          discard_buffer
          @validate = true
        end

        # Stops fetching until the application seeks again.
        def halt!(error)
          @error = error
          @halted = true
        end

        def clear_stall
          @error = nil
          @halted = false
          @deferred = nil
          @error_count = 0
          @backoff_until = 0
          reset_fetch_size
        end

        # `held`: assigned but not fetched yet (a group member's on_assigned callback runs first).
        # `committable`: the position was set by the application (seek) or moved by poll, so an automatic commit may
        # store it; a position that only came from the committed offset or auto_offset_reset is not stored back.
        def fetchable?(now) = !@revoked && !@held && !@paused && !@halted && !@validate && @deferred.nil? && !@position.nil? && !@leader.nil? &&
          @await_epoch.nil? && @backoff_until <= now
      end

      # The assigned partitions with their states, in assignment order, plus the totals the backpressure rules
      # look at. No I/O and no clock: the Fetcher drives it.
      class Positions
        attr_reader :buffered_bytes, :buffered_records

        # `fetch_size` is the initial per-partition fetch size; `default_reset` is auto_offset_reset.
        def initialize(fetch_size:, default_reset:)
          @fetch_size = fetch_size
          @default_reset = default_reset
          @states = {}
          @by_leader = {} # node => {state => true}: the partitions to fetch from that broker: it leads them or is their preferred replica (ordered sets)
          @buffered = {} # the states whose buffer holds data (an ordered set), kept by the buffers' callbacks
          @order = []
          @cursor = 0
          @buffered_bytes = 0
          @buffered_records = 0
        end

        def states = @order
        def size = @order.size
        def [](tp) = @states[tp]
        def assigned?(tp) = @states.key?(tp)
        def assignment = @order.map(&:tp)

        # The states routed to broker `node`, in the order they were routed. No scan of the assignment.
        def led_by(node) = (set = @by_leader[node]) ? set.keys : []
        # The brokers that lead at least one assigned partition.
        def leader_nodes = @by_leader.keys

        # The partitions that have data waiting for `take`, without scanning the assignment.
        def buffered_states = @buffered.keys
        # Is there data waiting in a partition other than `tp`? O(1): the Processor asks it for every partition.
        def buffered_besides?(tp) = @buffered.size > 1 || (@buffered.size == 1 && @buffered.first[0].tp != tp)

        # Replaces the assignment. Partitions that stay keep their state; `offsets` ({tp => offset}) seeks the
        # listed ones. New partitions start without a position (so auto_offset_reset applies) unless listed.
        # Returns [added states, removed states].
        def assign(tps, offsets = {})
          wanted = tps.uniq
          removed = @states.keys - wanted
          removed_states = removed.map {|tp| drop(tp)}
          added = []
          wanted.each do |tp|
            next if @states.key?(tp)
            state = @states[tp] = PartitionState.new(tp.topic, tp.partition, fetch_size: @fetch_size, on_change: method(:adjust),
              on_buffered: method(:track_buffered), on_leader: method(:track_leader))
            added << state
            start_unpositioned(state)
          end
          @order = wanted.map {|tp| @states.fetch(tp)}
          offsets.each {|tp, offset| @states.fetch(tp).seek(offset)}
          [added, removed_states]
        end

        # Stops tracking `tps` (a no-op for unassigned ones). Their buffers are dropped, late responses ignored.
        def revoke(tps)
          dropped = tps.filter_map {|tp| drop(tp) if @states.key?(tp)}
          @order -= dropped
          dropped
        end

        # {tp => position} for partitions whose position is known: what a commit would store (6b).
        def snapshot
          @order.each_with_object({}) {|state, acc| acc[state.tp] = state.position if state.position}
        end

        # Takes up to `max_records` buffered records, partitions in round-robin order. Moves positions (also
        # past gaps). Returns [records, states that were touched].
        def take(max_records)
          out = []
          touched = []
          count = @order.size
          return [out, touched] if count.zero?
          first = @cursor % count
          last_served = nil
          count.times do |i|
            index = (first + i) % count
            state = @order[index]
            next if state.paused || state.buffer.empty?
            records, position = state.buffer.take(max_records - out.size)
            next if position.nil?
            state.position = position
            state.position_epoch = state.buffer.epoch || state.position_epoch
            state.committable = true
            touched << state
            unless records.empty?
              out.concat(records)
              last_served = index
            end
            break if out.size >= max_records
          end
          @cursor = last_served ? last_served + 1 : first
          [out, touched]
        end

        def over_limits?(max_bytes, max_records)
          @buffered_bytes >= max_bytes || @buffered_records >= max_records
        end

        def pop_error
          state = @order.find(&:error)
          return nil unless state
          error = state.error
          state.error = nil
          error
        end

        def pending_error? = @order.any?(&:error)

        private

        def start_unpositioned(state)
          if @default_reset == :none
            state.reset_to(:none)
            state.halt!(NoOffsetError.new(state.topic, state.partition))
          else
            state.reset_to(@default_reset)
          end
        end

        def drop(tp)
          state = @states.delete(tp)
          state.revoked = true
          state.buffer.clear
          @buffered.delete(state)
          unindex_leader(state, state.fetch_node)
          state.invalidate!
          @cursor = 0
          state
        end

        def track_leader(state, previous, node)
          unindex_leader(state, previous)
          (@by_leader[node] ||= {})[state] = true if node
        end

        def unindex_leader(state, node)
          return unless node && (set = @by_leader[node])
          set.delete(state)
          @by_leader.delete(node) if set.empty?
        end

        def track_buffered(state, buffered)
          buffered ? @buffered[state] = true : @buffered.delete(state)
        end

        def adjust(bytes, records)
          @buffered_bytes += bytes
          @buffered_records += records
        end
      end
    end
  end
end
