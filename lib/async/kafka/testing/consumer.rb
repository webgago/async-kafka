# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "../waiting"
require_relative "../errors"
require_relative "../topic_partition"
require_relative "../consumer/record"

module Async
  module Kafka
    module Testing
      # An in-memory stand-in for a group Consumer, for `Processor.new(topics, consumer: consumer)` (and for your own
      # code that takes a consumer). It has no broker, no network and no clock of its own. You feed it records and
      # decide when partitions are assigned and revoked; it keeps the log, the positions and the commits so a test
      # can look at them.
      #
      #   consumer = Async::Kafka::Testing::Consumer.new
      #   processor = Async::Kafka::Processor.new(["orders"], consumer: consumer, commit: :message)
      #   consumer.push("orders", value: "a", key: "k1")            # partition 0, offset 0
      #   consumer.push("orders", value: "b", partition: 1)
      #   Sync do |task|
      #     task.async {processor.run {|message| handle(message)}}
      #     sleep 0.01 until processor.stats.processed == 2
      #     consumer.commits                                         # => [{TP["orders", 0] => 1}, ...]
      #     processor.stop
      #   end
      #
      # Behaviour that follows a real group consumer: once subscribed, a partition that has records is assigned by
      # the next `poll` (`on_assigned` runs there); `poll` serves the assigned partitions round-robin, skips paused
      # ones and waits for `push` when nothing is ready; a (re)assigned partition starts at its committed offset, or
      # at the beginning of the log; commits of partitions that are not assigned raise CommitFailedError. Not
      # modelled: fetch buffers, leaders, transactions, deserializers (records are what you push), time.
      #
      # Everything must be called inside an Async reactor that is not stopped.
      class Consumer
        attr_reader :group_id

        # `max_poll_interval:` and `rebalance_timeout:` (seconds) are what a Processor reads to size its timeouts;
        # nil leaves them at the processor's defaults.
        def initialize(group_id: "testing", max_poll_interval: nil, rebalance_timeout: nil)
          @group_id = group_id
          @max_poll_interval = max_poll_interval
          @rebalance_timeout = rebalance_timeout
          @logs = Hash.new {|hash, tp| hash[tp] = []}
          @assigned = []
          @revoking = []
          @held = []
          @positions = {}
          @paused = {}
          @committed = {}
          @commits = []
          @subscription = nil
          @callbacks = {}
          @closed = false
          @fail_commit = nil
          @arrived = Async::Condition.new
          @round = 0
        end

        # ---- feeding and the rebalance simulation ----

        # Appends a record to the log of `topic`/`partition` (offsets count up from 0 per partition) and returns the
        # ConsumerRecord that `poll` will hand out. `value:` is required (nil is a tombstone); `headers:` is a Hash
        # or an Array of pairs; `timestamp:` a Time or milliseconds (default now).
        def push(topic, value:, partition: 0, key: nil, headers: nil, timestamp: Time.now)
          offset = @logs[TopicPartition.new(topic, partition)].size
          record = ConsumerRecord.build(topic: topic, partition: partition, offset: offset, key: key, value: value,
            headers: headers, timestamp: timestamp)
          @logs[record.topic_partition] << record
          @held.delete(record.topic_partition)
          @arrived.signal
          record
        end

        # Gives the consumer partitions (`TopicPartition`s or ["topic", 0] pairs), as a rebalance would: `on_assigned`
        # runs with the new ones (already assigned ones are ignored) and their positions are set to the committed
        # offset or 0. Returns the newly assigned partitions. Records pushed to a topic the consumer is subscribed to
        # assign their partition by themselves at the next `poll`; call this to assign a partition that has none yet,
        # or to give one back after `revoke`.
        def assign(*partitions)
          check_open!
          tps = wrap_all(partitions).reject {|tp| @assigned.include?(tp)}
          return [] if tps.empty?
          tps.each do |tp|
            @assigned << tp
            @held.delete(tp)
            @positions[tp] = @committed.fetch(tp, 0)
            @paused.delete(tp)
          end
          @callbacks[:on_assigned]&.call(tps)
          @arrived.signal
          tps
        end

        # Takes partitions away (all of them without arguments), as a cooperative or eager rebalance would: they are
        # not assigned again by `poll` until you call `assign` for them or push a new record to them. They are no longer polled, `on_revoked` runs (and may still `commit`; a Processor commits its finished work here and
        # waits for its running handlers first, so this call returns when they are done), then they are unassigned.
        # Returns the revoked partitions.
        def revoke(*partitions)
          check_open!
          tps = partitions.empty? ? @assigned.dup : wrap_all(partitions).select {|tp| @assigned.include?(tp)}
          return [] if tps.empty?
          @revoking.concat(tps)
          begin
            @callbacks[:on_revoked]&.call(tps)
          ensure
            tps.each {|tp| unassign(tp)}
            @held.concat(tps)
          end
          tps
        end

        # The membership is lost (session timeout, fenced): the partitions are gone at once and `on_lost` runs; no
        # commit is possible for them. Returns them (all without arguments).
        def lose(*partitions)
          check_open!
          tps = partitions.empty? ? @assigned.dup : wrap_all(partitions).select {|tp| @assigned.include?(tp)}
          return [] if tps.empty?
          tps.each {|tp| unassign(tp)}
          @held.concat(tps)
          @callbacks[:on_lost]&.call(tps)
          tps
        end

        # The next `commit` raises `error` (default: a CommitFailedError, as for a member that left the group);
        # later commits work again.
        def fail_next_commit(error = CommitFailedError.new("the member is not in the group any more (Testing::Consumer)"))
          @fail_commit = error
          self
        end

        # ---- what a test looks at ----

        # Every successful `commit` in order, each as the {TopicPartition => next offset to read} it stored.
        def commits = @commits.map(&:dup)

        # {TopicPartition => offset} stored by commits so far (the latest wins).
        def committed_offsets = @committed.dup

        # All records pushed to a partition (or to all, in push order per partition), whether polled or not.
        def log(topic = nil, partition = 0)
          topic ? @logs[TopicPartition.new(topic, partition)].dup : @logs.values.flatten(1)
        end

        # ---- the Consumer interface that a Processor and application code use ----

        def closed? = @closed

        def subscribe(topics, on_assigned: nil, on_revoked: nil, on_lost: nil)
          check_open!
          topics = Array(topics)
          old_subscription = @subscription
          raise ArgumentError, "subscribe needs at least one topic or pattern" if topics.empty?
          # a changed subscription takes the partitions of topics that are no longer subscribed (on_revoked runs, with
          # the callbacks of the earlier subscription), as the rebalance of a real consumer does
          @subscription = topics
          gone = @assigned.reject {|tp| subscribed?(tp.topic)}
          @subscription = old_subscription
          revoke(*gone) unless gone.empty?
          @subscription = topics
          @callbacks = {on_assigned: on_assigned, on_revoked: on_revoked, on_lost: on_lost}.compact
          @callbacks.each do |name, callback|
            raise ArgumentError, "#{name} must respond to #call" unless callback.respond_to?(:call)
          end
          @arrived.signal
          self
        end

        def unsubscribe(reason: nil)
          check_open!
          revoke
          @subscription = nil
          self
        end

        def group_state
          return :closed if @closed
          @subscription && !@assigned.empty? ? :stable : :unjoined
        end

        def auto_commit? = false
        def max_poll_interval = @max_poll_interval
        def rebalance_timeout = @rebalance_timeout
        def keepalive! = (check_open!; self)

        def assignment = @assigned.dup
        def paused = @paused.keys
        def positions = @positions.dup

        def position(tp)
          check_open!
          @positions.fetch(assigned!(tp))
        end

        def seek(tp, offset)
          check_open!
          raise ArgumentError, "offset must be a non-negative Integer (got #{offset.inspect})" unless offset.is_a?(Integer) && offset >= 0
          @positions[assigned!(tp)] = offset
          @arrived.signal
          self
        end

        def seek_to_beginning(*partitions) = (check_open!; each_assigned(partitions) {|tp| seek(tp, 0)})
        def seek_to_end(*partitions) = (check_open!; each_assigned(partitions) {|tp| seek(tp, @logs[tp].size)})

        def pause(*partitions)
          check_open!
          each_assigned(partitions) {|tp| @paused[tp] = true}
        end

        def resume(*partitions)
          check_open!
          each_assigned(partitions) {|tp| @paused.delete(tp)}
          @arrived.signal
          self
        end

        # Up to `max_records` records from the partitions that are assigned and not paused, in turn, one
        # partition's records together; waits up to `timeout` seconds for one when there are none (returns [] then).
        # Runs `on_assigned` first for partitions that got records since the last call.
        def poll(timeout: 1.0, max_records: 500)
          check_open!
          Waiting.wait(@arrived, timeout) {check_open!; assign_pending; readable?}
          records = []
          order = pollable
          order = order.rotate(@round % order.size) unless order.empty?
          @round += 1
          order.each do |tp|
            room = max_records - records.size
            break if room <= 0
            batch = @logs[tp][@positions[tp], room] || []
            next if batch.empty?
            @positions[tp] += batch.size
            records.concat(batch)
          end
          records
        end

        # Stores offsets; returns them ({TopicPartition => next offset to read}). `what` is a Hash (keys may be
        # ["topic", 0] pairs), a ConsumerRecord or an Array of them (stores offset + 1), or nil (the current
        # positions). Raises CommitFailedError for a partition that is not assigned, or what `fail_next_commit` set.
        def commit(what = nil)
          check_open!
          if (error = @fail_commit)
            @fail_commit = nil
            raise error
          end
          offsets = offsets_for(what)
          offsets.each_key do |tp|
            next if @assigned.include?(tp)
            raise CommitFailedError.new("cannot commit #{tp}: it is not assigned to this consumer", group_id: @group_id)
          end
          return offsets if offsets.empty?
          @committed.merge!(offsets)
          @commits << offsets.dup
          offsets
        end

        # Same as `commit` (there is no background work to run it in).
        def commit_async(what = nil)
          handle = Object.new
          offsets = commit(what)
          handle.define_singleton_method(:wait) {|timeout: nil| offsets}
          handle
        end

        # {TopicPartition => committed offset, or nil}.
        def committed(partitions) = wrap_all(partitions).to_h {|tp| [tp, @committed[tp]]}

        # {TopicPartition => records behind the end of the log}, for the assigned partitions (or those given).
        def lag(partitions = nil)
          check_open!
          tps = partitions.nil? ? @assigned : wrap_all(partitions)
          tps.to_h {|tp| [tp, [@logs[tp].size - @positions.fetch(assigned!(tp)), 0].max]}
        end

        def total_lag(partitions = nil) = lag(partitions).values.sum

        # Like `lag`; what Processor#stats reports. {} once closed.
        def fetched_lag = @closed ? {} : lag

        # Whether a partition other than `tp` has records that wait to be polled.
        def buffered_besides?(tp) = pollable.any? {|other| other != tp && @positions[other] < @logs[other].size}

        def close(commit: nil, reason: nil)
          return self if @closed
          @closed = true
          @assigned.clear
          @revoking.clear
          @arrived.signal
          self
        end

        private

        def check_open!
          raise ConsumerClosedError, "this consumer is closed" if @closed
        end

        def wrap_all(partitions) = partitions.map {|tp| TopicPartition.wrap(tp)}

        def assigned!(tp)
          tp = TopicPartition.wrap(tp)
          raise NotAssignedError.new(tp.topic, tp.partition) unless @assigned.include?(tp)
          tp
        end

        def each_assigned(partitions, &block)
          tps = partitions.empty? ? @assigned.dup : wrap_all(partitions)
          tps.each {|tp| assigned!(tp)}
          tps.each(&block)
          self
        end

        def unassign(tp)
          @assigned.delete(tp)
          @revoking.delete(tp)
          @positions.delete(tp)
          @paused.delete(tp)
        end

        def pollable = @assigned - @revoking - @paused.keys

        def readable? = @closed || pollable.any? {|tp| @positions[tp] < @logs[tp].size}

        # Partitions with records, of the subscribed topics, that are not assigned yet.
        def assign_pending
          return unless @subscription
          fresh = @logs.select {|tp, log| !log.empty? && subscribed?(tp.topic) && !@assigned.include?(tp) && !@held.include?(tp)}.keys
          assign(*fresh) unless fresh.empty?
        end

        # A Regexp must match the whole topic name, like Consumer#subscribe (Java's Pattern#matches).
        def subscribed?(topic)
          @subscription.any? {|t| t.is_a?(Regexp) ? anchored(t).match?(topic) : t == topic}
        end

        def anchored(pattern)
          tail = (pattern.options & Regexp::EXTENDED).zero? ? "" : "\n"
          Regexp.new("\\A(?:#{pattern.source}#{tail})\\z", pattern.options)
        end

        def offsets_for(what)
          case what
          when nil then @positions.dup
          when ConsumerRecord then {what.topic_partition => what.offset + 1}
          when Array
            what.each_with_object({}) do |record, acc|
              raise ArgumentError, "commit takes a ConsumerRecord, an Array of them or a Hash (got #{record.class})" unless record.is_a?(ConsumerRecord)
              acc[record.topic_partition] = [acc.fetch(record.topic_partition, 0), record.offset + 1].max
            end
          when Hash
            what.to_h do |tp, offset|
              raise ArgumentError, "offset must be a non-negative Integer (got #{offset.inspect})" unless offset.is_a?(Integer) && offset >= 0
              [TopicPartition.wrap(tp), offset]
            end
          else raise ArgumentError, "commit takes a ConsumerRecord, an Array of them, a Hash or nil (got #{what.class})"
          end
        end
      end
    end
  end
end
