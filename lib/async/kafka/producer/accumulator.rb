# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "../waiting"
require_relative "batch"
require_relative "timer_heap"
require_relative "../errors"
require_relative "../instrumentation"

module Async
  module Kafka
    class Producer
      # The producer's buffer: one queue per topic-partition, memory accounting with backpressure, batch
      # sealing, draining for the sender and delivery timeouts. It does no I/O and starts no fibers.
      #
      # Per partition: an `open` batch still taking records, a `ready` list of sealed batches in send order
      # (a retried batch goes back in by `serial`, i.e. to the head) and the `inflight` batches. Batches of a
      # partition leave `ready` strictly from its head, so a failed batch is always resent before a later one.
      class Accumulator
        # State of one topic-partition.
        class Queue
          attr_reader :topic, :partition, :ready, :inflight
          attr_accessor :open, :leader, :next_sequence, :acked_sequence, :last_serial, :last_active, :established
          # The keys this queue has in the Accumulator's heaps (see Accumulator#rekey); nil: no entry.
          attr_accessor :expiry_key, :timer_key

          def initialize(topic, partition)
            @topic = topic
            @partition = partition
            @ready = []
            @inflight = []
            @open = nil
            @leader = nil
            @next_sequence = 0
            # The sequence after the last acknowledged batch: what the broker expects next if nothing is lost.
            @acked_sequence = 0
            @last_serial = 0
            @last_active = 0
            @expiry_key = nil
            @timer_key = nil
            # Whether the broker has acknowledged a batch of this partition under the current producer id, i.e.
            # certainly holds sequence state for it. Until then it would accept any first base sequence (see drain).
            @established = false
          end

          def idle? = @open.nil? && @ready.empty? && @inflight.empty?
        end

        attr_reader :buffered_records, :buffered_bytes, :inflight_batches

        # `leader_lookup` (->(topic, partition) { node_id or nil }) and `on_settled` (->(entry) {}) are
        # collaborators from the producer; `wake` is called when a sender should look again.
        def initialize(max_batch_bytes:, linger:, max_records:, max_bytes:, delivery_timeout:, compression:,
          clock:, wake:, leader_lookup:, on_settled: nil, on_batch_failed: nil, transactional: false,
          instrumenter: nil, availability_timeout: 0)
          @max_batch_bytes = max_batch_bytes
          @availability_timeout = availability_timeout
          @node_stall = {} # node id => since when it has had batches queued that no drain took (availability_timeout only)
          @linger = linger
          @max_records = max_records
          @max_bytes = max_bytes
          @delivery_timeout = delivery_timeout
          @compression = compression
          @clock = clock
          @wake = wake
          @leader_lookup = leader_lookup
          @on_settled = on_settled
          # ->(error) a batch settled with an error (a transactional producer turns it into an abortable error)
          @on_batch_failed = on_batch_failed
          @transactional = transactional
          @instrumenter = instrumenter
          @queues = {}
          # Queues without a leader (an ordered set), so a wakeup does not look at all the others.
          @unled = {}
          @held = [] # batches that wait for a metadata round (see #hold)
          # When a queue has to be looked at again: `@expiry` has the delivery_timeout of its oldest unsent batch,
          # `@timers` the linger of its open batch or the retry backoff of its head. Entries whose time is not the
          # queue's current key any more are stale and dropped when they reach the top.
          @expiry = TimerHeap.new
          @timers = TimerHeap.new
          # [next_sequence, acked_sequence] of evicted queues: the broker still expects the next sequence after
          # them. Forgotten when the producer id changes.
          @retained_sequences = {}
          @topic_queues = Hash.new(0) # topic => number of queues
          # topic => Sticky: the partition keyless records of the topic currently stick to (see #sticky). Dropped
          # with the topic's last queue, so it is bounded like the queues.
          @sticky = {}
          @by_leader = Hash.new {|hash, node| hash[node] = []}
          @buffered_records = 0
          @buffered_bytes = 0
          @inflight_batches = 0
          @entry_serial = 0
          @unsettled = {}
          @space = Async::Condition.new
          @settled = Async::Condition.new
        end

        # Upper bound of the encoded size of one record inside a batch.
        def self.record_size(key, value, headers)
          body = 1 + 10 + 5 + field_size(key) + field_size(value) + varint_size(headers.size)
          headers.each {|k, v| body += varint_size(k.bytesize) + k.bytesize + field_size(v)}
          body + varint_size(body)
        end

        def self.field_size(value) = value.nil? ? 1 : varint_size(value.bytesize) + value.bytesize

        def self.varint_size(value)
          zigzag = (value << 1) ^ (value >> 63)
          [(zigzag.bit_length + 6) / 7, 1].max
        end

        # ---- backpressure ----

        # Claims room for one record, waiting (this fiber only) while the buffer is full. The block is called
        # before every wait and must raise when the producer is no longer accepting records.
        def reserve(size, max_block: nil)
          deadline = max_block && @clock.call + max_block
          if over_limit?(size)
            waited_from = @instrumenter && @clock.call
            admitted = false
            failure = nil
            begin
              # The block runs before every wait: it raises when the producer stopped accepting records.
              admitted = Waiting.wait(@space, deadline && deadline - @clock.call) {yield; !over_limit?(size)}
              raise BufferFullError, buffer_full_message(max_block) unless admitted
            rescue Exception => e # rubocop:disable Lint/RescueException
              failure = e
              raise
            ensure
              instrument_wait(waited_from, admitted, failure) if waited_from
            end
          end
          yield
          @buffered_records += 1
          @buffered_bytes += size
        end

        def instrument_wait(started, admitted, error)
          @instrumenter.call(Instrumentation::Events::PRODUCER_BUFFER_WAIT, {
            wait: @clock.call - started, admitted: admitted, buffered_records: @buffered_records,
            buffered_bytes: @buffered_bytes, error: error&.class&.name
          })
        end
        private :instrument_wait

        # Gives a claim back (the record never made it into the buffer).
        def release(size)
          @buffered_records -= 1
          @buffered_bytes -= size
          @space.signal
        end

        # Wakes fibers blocked in `reserve` so they re-check whether the producer is still open.
        def wake_waiters
          @space.signal
          @settled.signal
        end

        def pending? = !@unsettled.empty?

        # ---- sticky partition ----

        # The sticky partition of a topic: the partition keyless records go to until its batch is sealed.
        # `open` is false once that batch was sealed (the partition then is only where the rotation goes on from).
        Sticky = Struct.new(:partition, :open)

        # The Sticky of `topic`, or nil when none is known (a new topic, or one whose queues were all evicted).
        def sticky(topic) = @sticky[topic]

        # Records that keyless records of `topic` now go to `partition` (an open sticky batch).
        def stick(topic, partition)
          current = @sticky[topic]
          if current && current.partition == partition
            current.open = true
          else
            @sticky[topic] = Sticky.new(partition, true)
          end
        end

        # Adaptive partitioning (KIP-794, the stats the Java client's RecordAccumulator#partitionReady builds): {partition =>
        # batches queued, not yet sent} for the `available` partitions of `topic` (an Array), leaving out those whose broker has
        # not taken a batch for `availability_timeout`. nil when the logic does not apply: fewer than two partitions, no
        # queue yet for some partition (so it could never be picked), none left, or every partition has the same load and
        # none was left out (then the caller's uniform choice is as good).
        def load_of(topic, partition_count, available, now)
          return nil if partition_count < 2 || @topic_queues[topic] < partition_count
          excluded = false
          sizes = {}
          available.each do |partition|
            queue = @queues[[topic, partition]] or return nil
            if stalled?(queue.leader, now)
              excluded = true
              next
            end
            sizes[partition] = queue.ready.size + (queue.open.nil? || queue.open.empty? ? 0 : 1)
          end
          return nil if sizes.empty?
          return nil if !excluded && sizes.size == partition_count && sizes.each_value.uniq.size == 1
          sizes
        end

        # ---- appending ----

        # Adds a record (whose room was reserved) to its partition's open batch.
        def append(entry)
          queue = queue_for(entry.topic, entry.partition)
          batch = queue.open
          if batch && !batch.empty? && batch.bytes + entry.size > @max_batch_bytes
            seal(queue)
            batch = nil
          end
          fresh = batch.nil?
          if fresh
            queue.last_serial += Batch::SERIAL_STEP
            batch = queue.open = Batch.new(entry.topic, entry.partition, queue.last_serial, @clock.call)
            queue.last_active = batch.created_at
            rekey(queue)
          end
          entry.serial = (@entry_serial += 1)
          @unsettled[entry.serial] = entry
          batch.add(entry)
          if batch.bytes >= @max_batch_bytes
            seal(queue)
            @wake.call
          elsif fresh
            @wake.call # arms the linger timer
          end
          queue
        end

        # Seals every open batch so the next drain sends it (flush and close).
        def seal_all
          @queues.values.each {|queue| seal(queue) if queue.open}
          @wake.call
        end

        # ---- leaders ----

        def assign_leaders
          @queues.each_value {|queue| move_to_leader(queue, @leader_lookup.call(queue.topic, queue.partition))}
        end

        def leaders = @by_leader.keys

        # Topics of the partitions that have records waiting but no known leader.
        def leaderless_topics = @unled.each_key.reject(&:idle?).map(&:topic).uniq

        # ---- draining ----

        # Takes the next sendable batch of each partition led by `node_id` (at most `partition_limit` in
        # flight per partition, at most `max_bytes` of encoded batches in total except for a first big batch), encodes it with
        # `identity` (an Idempotence, or nil) and moves it to in-flight. Returns [batch, ...]. `gate`
        # (->(topic, partition) {bool}) holds a partition back (a transactional partition that is not in the transaction yet).
        def drain(node_id, now:, max_bytes:, partition_limit:, identity: nil, gate: nil)
          queues = @by_leader.fetch(node_id) {return []}
          taken = []
          total = 0
          queues.each do |queue|
            next if gate && !gate.call(queue.topic, queue.partition)
            # Until the first batch of a partition is acknowledged the broker has no sequence state for our
            # producer id and accepts whatever base sequence arrives first. With several batches in flight, a
            # transient failure of the first one (e.g. NOT_LEADER_OR_FOLLOWER) would let a later one claim the
            # start of the sequence, and the first batch could then never be stored (OUT_OF_ORDER_SEQUENCE_NUMBER
            # until its delivery timeout). So an idempotent partition starts with a single batch in flight.
            limit = identity && !queue.established ? 1 : partition_limit
            next if queue.inflight.size >= limit
            batch = sendable(queue, now) or next
            next if !taken.empty? && total + (batch.encoded ? batch.encoded.bytesize : batch.bytes) > max_bytes
            fresh = batch.encoded.nil?
            prepare(queue, batch, identity)
            if !taken.empty? && total + batch.encoded.bytesize > max_bytes
              # The estimate let it in but the real encoding (compression can expand) does not fit: leave it for
              # the next request, with the sequence it just took given back.
              if fresh
                queue.next_sequence = batch.base_sequence if batch.sequenced?
                batch.drop_encoding!
              end
              next
            end
            queue.ready.shift
            rekey(queue)
            queue.inflight << batch
            @inflight_batches += 1
            batch.sent_at = now
            total += batch.encoded.bytesize
            taken << batch
          end
          queues.rotate! unless queues.empty? # do not always start with the same partition
          note_drain(node_id, queues, now, !taken.empty?) if @availability_timeout.positive?
          taken
        end

        # The broker is stalled (for adaptive partitioning) once it has had batches queued for `availability_timeout`
        # without a drain taking any (Java: NodeLatencyStats, readyTime - drainTime). The wait begins when a batch is sealed.
        def stalled?(node, now)
          return false unless @availability_timeout.positive? && node
          since = @node_stall[node]
          !since.nil? && now - since > @availability_timeout
        end

        def note_drain(node_id, queues, now, drained)
          if queues.all? {|queue| queue.ready.empty?}
            @node_stall.delete(node_id) # nothing sealed waits (an open batch is only lingering): the wait starts again with the next one
          elsif drained
            @node_stall[node_id] = now
          end
        end
        private :note_drain

        # The batch (just requeued after a stale-leader error) is not sent again before the metadata round `epoch` has
        # completed (see #release_held), or it runs out of its delivery_timeout.
        def hold(batch, epoch)
          batch.await_epoch = epoch
          @held << batch
        end

        # Lets the held batches go whose round has completed (`epoch` is the highest completed one) or whose topic is in
        # `topics` (a round of theirs failed: they are retried, and ask again, instead of waiting for later rounds).
        # Returns whether any was released.
        def release_held(epoch, topics = [])
          released = @held.reject! do |batch|
            wait = batch.await_epoch
            next true if wait.nil?
            next false unless wait <= epoch || topics.include?(batch.topic)
            batch.await_epoch = nil
            true
          end
          !released.nil?
        end

        def queue_of(batch) = @queues.fetch([batch.topic, batch.partition])

        # A batch left the wire (answered, failed to send): it is no longer in flight.
        def inflight_done(batch)
          queue = queue_of(batch)
          return unless queue.inflight.delete(batch)
          @inflight_batches -= 1
          @settled.signal # a transaction waiting for the in-flight requests to end looks again
        end

        # Whether a batch of the same partition that precedes `batch` in send order and carries a sequence is still
        # unacknowledged (in flight or waiting for a resend). The broker then may simply not have seen it yet.
        def earlier_unacknowledged?(batch)
          queue = queue_of(batch)
          queue.inflight.any? {|other| !other.equal?(batch) && other.serial < batch.serial && other.sequenced?} ||
            queue.ready.any? {|other| other.serial < batch.serial && other.sequenced?}
        end

        # Puts a not-yet-delivered batch back in send order (ahead of newer batches).
        def requeue(batch)
          queue = queue_of(batch)
          inflight_done(batch)
          index = queue.ready.index {|other| other.serial > batch.serial} || queue.ready.size
          queue.ready.insert(index, batch)
          rekey(queue)
        end

        # The broker rejected an in-flight batch as too large (MESSAGE_TOO_LARGE): puts its two halves back at its
        # place in send order. Nothing was stored, so with idempotence the halves take over the sequence numbers of
        # the batch (the first its base, the second the rest): later batches keep theirs and `next_sequence` does
        # not move. Returns false for a batch of one record, which cannot be split.
        def split_rejected(batch)
          return false if batch.size < 2
          queue = queue_of(batch)
          inflight_done(batch)
          halves = [batch, halve(batch)]
          if batch.sequenced?
            id, epoch, sequence = batch.producer_id, batch.producer_epoch, batch.base_sequence
            halves.each do |part|
              bytes = RecordBatch.build(part.entries.map(&:record), compression: @compression, producer_id: id,
                producer_epoch: epoch, base_sequence: sequence, transactional: @transactional)
              part.encode!(bytes, id, epoch, sequence)
              sequence = Sequence.add(sequence, part.size)
            end
          else
            halves.each(&:drop_encoding!)
          end
          halves.each {|part| part.written = part.written_before = false}
          index = queue.ready.index {|other| other.serial > batch.serial} || queue.ready.size
          queue.ready.insert(index, *halves)
          rekey(queue)
          true
        end

        # Forgets the sequence numbers after a new producer id was installed: every queued batch is encoded
        # again from sequence 0 in its existing order. Only valid when nothing is in flight.
        def reset_sequences
          @retained_sequences.clear
          @queues.each_value do |queue|
            queue.next_sequence = 0
            queue.acked_sequence = 0
            queue.established = false
            queue.ready.each(&:drop_encoding!)
          end
        end

        # Fails batches that waited longer than delivery_timeout without being sent (in-flight batches are
        # resolved by their request). Yields each expired batch, already removed from its queue. Only looks at
        # the queues whose oldest unsent batch is due.
        def expire(now)
          while (top = valid_top(@expiry, :expiry_key)) && top[0] <= now
            queue = top[1]
            @expiry.pop
            queue.expiry_key = nil
            if (batch = queue.open) && expired?(batch, now)
              queue.open = nil
              rekey(queue)
              yield batch
            end
            while (batch = queue.ready.first) && expired?(batch, now)
              queue.ready.shift
              rekey(queue)
              yield batch
            end
            rekey(queue)
          end
        end

        # Like `expire` for the batches of `topics` that have no leader (and so were never sent): used when the
        # metadata of those topics cannot be fetched for a reason retrying will not fix.
        def expire_leaderless(topics)
          @unled.keys.each do |queue|
            next unless topics.include?(queue.topic)
            if (batch = queue.open)
              queue.open = nil
              rekey(queue)
              yield batch
            end
            until queue.ready.empty?
              batch = queue.ready.shift
              rekey(queue)
              yield batch
            end
          end
        end

        # The next moment something time-driven happens (a linger, a retry backoff, an expiry), or nil. Only
        # moments in the future count for lingers and backoffs: what is already due is handled by the senders
        # right now. The dispatcher calls `expire(now)` first; an expiry that is due and not yet taken by `expire`
        # is reported as it is (in the past), so the dispatcher looks again at once.
        def next_deadline(now)
          while (top = valid_top(@timers, :timer_key)) && top[0] <= now
            @timers.pop
            top[1].timer_key = nil
          end
          timer = top && top[0]
          expiry = (top = valid_top(@expiry, :expiry_key)) && top[0]
          timer && expiry ? [timer, expiry].min : timer || expiry
        end

        # Drops the queues that have been idle (nothing open, queued or in flight) since `ttl` seconds before `now`,
        # so a producer that wrote to many partitions once does not keep their state forever; a partition written
        # again gets a fresh queue. The sequence numbers of an idempotent producer are kept (two integers per
        # partition): the broker still expects the next one. Walks all queues: the caller paces it.
        # Returns the evicted [topic, partition] keys.
        def evict_idle(now, ttl)
          evicted = []
          @queues.delete_if do |key, queue|
            next false unless queue.idle? && now - queue.last_active >= ttl
            if queue.next_sequence.positive? || queue.acked_sequence.positive?
              @retained_sequences[key] = [queue.next_sequence, queue.acked_sequence]
            end
            move_to_leader(queue, nil)
            @unled.delete(queue)
            queue.expiry_key = queue.timer_key = nil
            if (@topic_queues[key[0]] -= 1) <= 0
              @topic_queues.delete(key[0])
              @sticky.delete(key[0])
            end
            evicted << key
            true
          end
          compact_heaps unless evicted.empty?
          evicted
        end

        def queue_count = @queues.size
        # Does `topic` have a queue (whatever is in it)?
        def topic_queued?(topic) = @topic_queues.key?(topic)

        # ---- settling ----

        # Settles every record of `batch` (not in flight any more) and frees its buffer room. `report` maps an
        # entry index to a DeliveryReport; otherwise every record fails with a copy of `error`.
        def settle_batch(batch, error: nil)
          @on_batch_failed&.call(error) if error
          count = 0
          batch.entries.each_with_index do |entry, index|
            report = error ? nil : yield(entry, index)
            settled = entry.handle.settle(report: report, error: error && copy_of(error))
            next unless settled
            count += 1
            entry_settled(entry)
          end
          instrument_delivery(batch, count, error) if @instrumenter
          @space.signal
          @settled.signal
        end

        def instrument_delivery(batch, count, error)
          @instrumenter.call(Instrumentation::Events::PRODUCER_DELIVERY, {
            topic: batch.topic, partition: batch.partition, succeeded: error ? 0 : count, failed: error ? count : 0,
            error: error&.class&.name, error_code: error.respond_to?(:code) ? error.code : nil,
            attempts: batch.sends
          })
        end
        private :instrument_delivery

        # Forgets a settled record. Its buffer room is freed here, unless `on_settled` returns true: the owner
        # then keeps the room reserved and gives it back with `release` (the producer does this for a record
        # with a delivery callback until the callback is taken off its queue: a slow callback must exert
        # backpressure on `reserve`, not let that queue grow without bound).
        def entry_settled(entry)
          @unsettled.delete(entry.serial)
          return if @on_settled&.call(entry)
          @buffered_records -= 1
          @buffered_bytes -= entry.size
        end
        private :entry_settled

        # Settles everything still buffered with `error` (close, fatal error).
        def fail_all(error)
          @queues.each_value do |queue|
            [queue.open, *queue.ready, *queue.inflight].compact.each {|batch| settle_batch(batch, error: error)}
            queue.open = nil
            queue.ready.clear
            queue.inflight.clear
            queue.expiry_key = queue.timer_key = nil
          end
          @expiry = TimerHeap.new
          @timers = TimerHeap.new
          @inflight_batches = 0
          # Records appended but whose batch was already detached (e.g. a request being stopped).
          @unsettled.values.each do |entry|
            next unless entry.handle.settle(error: copy_of(error))
            entry_settled(entry)
          end
          wake_waiters
        end

        # A transaction is being aborted: fails every batch that is not in flight (open or ready, never sent or waiting
        # for a retry) with `error`, without telling `on_batch_failed`. Returns whether one of them already carried a
        # sequence number: the sequences of that partition then have a gap and the producer's epoch must be bumped.
        def discard_unsent(error)
          sequenced = false
          @queues.each_value do |queue|
            [queue.open, *queue.ready].compact.each do |batch|
              sequenced ||= batch.sequenced?
              fail_settling(batch, error)
            end
            queue.open = nil
            queue.ready.clear
            rekey(queue)
          end
          @held.clear
          wake_waiters
          sequenced
        end

        # Does any batch wait to be sent or is in flight?
        def unsent_or_inflight? = @queues.each_value.any? {|queue| !queue.idle?}

        # Blocks the calling fiber until no request carrying a batch is in flight (a retried batch that went back to its
        # queue does not count). `timeout` bounds the wait; returns false when it passed.
        def wait_no_inflight(timeout: nil) = Waiting.wait(@settled, timeout) {@inflight_batches.zero?}

        # Serial of the last record appended so far (see `wait_settled`).
        def last_serial = @entry_serial

        # Blocks the calling fiber until every record appended before this call (or, with `upto`, up to that
        # serial) is settled.
        # `also` (a callable) ends the wait early when it answers true (a transaction that failed meanwhile).
        def wait_settled(timeout: nil, upto: nil, also: nil)
          target = upto || @entry_serial
          done = -> {@unsettled.empty? || @unsettled.first[0] > target || also&.call}
          Waiting.wait(@settled, timeout, &done) or
            raise WaitTimeoutError, "flush timed out after #{timeout}s with #{@unsettled.size} records pending"
        end

        private

        def over_limit?(size)
          @buffered_records >= @max_records || (@buffered_records.positive? && @buffered_bytes + size > @max_bytes)
        end

        def buffer_full_message(max_block)
          "buffer is full (#{@buffered_records} records, #{@buffered_bytes} bytes); waited #{max_block}s for space"
        end

        def copy_of(error) = error.dup

        # settle_batch without the failure notification.
        def fail_settling(batch, error)
          hook, @on_batch_failed = @on_batch_failed, nil
          settle_batch(batch, error: error)
        ensure
          @on_batch_failed = hook
        end

        def expired?(batch, now) = now - batch.created_at >= @delivery_timeout

        def queue_for(topic, partition)
          @queues[[topic, partition]] ||= Queue.new(topic, partition).tap do |queue|
            queue.last_active = @clock.call
            @topic_queues[topic] += 1
            if (sequences = @retained_sequences.delete([topic, partition]))
              queue.next_sequence, queue.acked_sequence = sequences
            end
            move_to_leader(queue, @leader_lookup.call(topic, partition))
          end
        end

        def move_to_leader(queue, leader)
          if queue.leader == leader
            @unled[queue] = true if leader.nil? # a new queue
            return
          end
          retire_from_leader(queue) if queue.leader
          queue.leader = leader
          if leader
            @by_leader[leader] << queue
            @unled.delete(queue)
          else
            @unled[queue] = true
          end
        end

        # Takes the queue off its leader's list; a leader left without partitions is forgotten (so that its sender
        # can be retired, see Dispatcher#retire_senders).
        def retire_from_leader(queue)
          list = @by_leader[queue.leader]
          list.delete(queue)
          @by_leader.delete(queue.leader) if list.empty?
        end

        # Brings the queue's entries in the heaps up to date after its open batch or its head changed.
        def rekey(queue)
          expiry = expiry_time(queue)
          if expiry != queue.expiry_key
            queue.expiry_key = expiry
            @expiry.push(expiry, queue) if expiry
          end
          timer = timer_time(queue)
          if timer != queue.timer_key
            queue.timer_key = timer
            @timers.push(timer, queue) if timer
          end
          compact_heaps if @expiry.size > 2 * @queues.size + 256 || @timers.size > 2 * @queues.size + 256
        end

        # Delivery timeout of the oldest batch that was not sent yet (the head of `ready` is older than `open`).
        def expiry_time(queue)
          batch = queue.ready.first || queue.open
          batch && batch.created_at + @delivery_timeout
        end

        # The retry backoff of the head, or the linger of the open batch when nothing is ready before it.
        def timer_time(queue)
          if (head = queue.ready.first)
            head.retry_at.positive? ? head.retry_at : nil
          elsif (open = queue.open)
            open.created_at + @linger
          end
        end

        # The earliest entry of `heap` that still is its queue's current key (stale ones are dropped on the way).
        def valid_top(heap, key)
          while (top = heap.peek)
            return top if top[1].public_send(key) == top[0]
            heap.pop
          end
          nil
        end

        # Stale entries pile up when the keys change faster than the times pass: rebuild from the queues.
        def compact_heaps
          @expiry.rebuild(@queues.each_value.filter_map {|queue| [queue.expiry_key, queue] if queue.expiry_key})
          @timers.rebuild(@queues.each_value.filter_map {|queue| [queue.timer_key, queue] if queue.timer_key})
        end

        # Moves the open batch to `ready`. A sealed batch ends the topic's sticky run on its partition.
        def seal(queue)
          batch = queue.open or return
          queue.open = nil
          queue.ready << batch
          @node_stall[queue.leader] ||= @clock.call if queue.leader && @availability_timeout.positive?
          rekey(queue)
          sticky = @sticky[batch.topic]
          sticky.open = false if sticky && sticky.partition == batch.partition
        end

        # The batch to send next for `queue`, or nil: the head of `ready` once its retry backoff has passed,
        # else the open batch when its linger is over (it is sealed here).
        def sendable(queue, now)
          if (head = queue.ready.first)
            return head.retry_at <= now && head.await_epoch.nil? ? head : nil
          end
          open = queue.open
          return nil unless open && now - open.created_at >= @linger
          seal(queue)
          queue.ready.first
        end

        # Assigns the sequence and encodes the batch unless it already carries its (retry) encoding. A batch
        # whose real encoding exceeds the limit (compression can expand) is split in half in place.
        def prepare(queue, batch, identity)
          return if batch.encoded
          loop do
            sequence = identity ? queue.next_sequence : nil
            bytes = RecordBatch.build(batch.entries.map(&:record), compression: @compression,
              producer_id: identity ? identity.id : -1, producer_epoch: identity ? identity.epoch : -1,
              base_sequence: sequence || -1, transactional: @transactional)
            if bytes.bytesize > @max_batch_bytes && batch.size > 1
              queue.ready.insert(1, halve(batch))
              next
            end
            batch.encode!(bytes, identity&.id, identity&.epoch, sequence)
            queue.next_sequence = Sequence.add(sequence, batch.size) if sequence
            return
          end
        end

        # Moves the second half of the batch's records into a new batch and returns it.
        def halve(batch)
          half = (batch.size + 1) / 2
          gap = batch.gap / 2
          second = Batch.new(batch.topic, batch.partition, batch.serial + gap, batch.created_at)
          second.gap = batch.gap = gap
          batch.entries[half..].each {|entry| second.add(entry)}
          batch.entries = batch.entries[0, half]
          second
        end
      end
    end
  end
end
