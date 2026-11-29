# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "batch"
require_relative "../errors"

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
          attr_accessor :open, :leader, :next_sequence, :acked_sequence, :last_serial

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
          end

          def idle? = @open.nil? && @ready.empty? && @inflight.empty?
        end

        attr_reader :buffered_records, :buffered_bytes, :inflight_batches

        # `partitioner`, `leader_lookup` (->(topic, partition) { node_id or nil }) and `on_callback`
        # (->(entry) {}) are collaborators from the producer; `wake` is called when a sender should look again.
        def initialize(max_batch_bytes:, linger:, max_records:, max_bytes:, delivery_timeout:, compression:,
          clock:, wake:, leader_lookup:, on_batch_sealed: nil, on_settled: nil, logger: Console)
          @max_batch_bytes = max_batch_bytes
          @linger = linger
          @max_records = max_records
          @max_bytes = max_bytes
          @delivery_timeout = delivery_timeout
          @compression = compression
          @clock = clock
          @wake = wake
          @leader_lookup = leader_lookup
          @on_batch_sealed = on_batch_sealed
          @on_settled = on_settled
          @logger = logger
          @now = 0
          @queues = {}
          @by_leader = Hash.new {|hash, node| hash[node] = []}
          @buffered_records = 0
          @buffered_bytes = 0
          @inflight_batches = 0
          @entry_serial = 0
          @unsettled = {}
          @sealed_notices = []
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

        # Claims room for one record, waiting (this fiber only) while the buffer is full. `closed_check` is
        # called before every wait and must raise when the producer is no longer accepting records.
        def reserve(size, max_block: nil)
          deadline = max_block && @clock.call + max_block
          while over_limit?(size)
            yield
            remaining = deadline && deadline - @clock.call
            if remaining
              raise BufferFullError, buffer_full_message(max_block) if remaining <= 0
              wait_for(@space, remaining) or raise BufferFullError, buffer_full_message(max_block)
            else
              @space.wait
            end
          end
          yield
          @buffered_records += 1
          @buffered_bytes += size
        end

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
        def unsettled_count = @unsettled.size

        # ---- appending ----

        # Adds a record (whose room was reserved) to its partition's open batch.
        #
        # Sealing only queues a `batch_sealed` notification; `deliver_sealed` sends it, and the caller does that
        # outside any critical section: a partitioner hook may suspend the fiber (the producer can be closed
        # meanwhile, the task cancelled), and nothing may suspend between the caller's closed check and the
        # registration of the record.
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

        # Sends the queued `batch_sealed` notifications to the partitioner, one at a time. Call it only where a
        # suspension (or cancellation) of the fiber is harmless: not inside an iteration over the queues, not while
        # batches are taken but not yet handed over, not between registering a record and returning its handle. A
        # notification that was not sent because the fiber was cancelled stays queued for the next call.
        def deliver_sealed
          return unless @on_batch_sealed
          while (topic, partition = @sealed_notices.shift)
            notify_sealed(topic, partition)
          end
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
        def leaderless_topics = @queues.each_value.select {|q| q.leader.nil? && !q.idle?}.map(&:topic).uniq

        # ---- draining ----

        # Takes the next sendable batch of each partition led by `node_id` (at most `partition_limit` in
        # flight per partition, at most `max_bytes` of encoded batches in total except for a first big batch), encodes it with
        # `identity` (an Idempotence, or nil) and moves it to in-flight. Returns [batch, ...].
        def drain(node_id, now:, max_bytes:, partition_limit:, identity: nil)
          queues = @by_leader.fetch(node_id) {return []}
          taken = []
          total = 0
          queues.each do |queue|
            next if queue.inflight.size >= partition_limit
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
            queue.inflight << batch
            @inflight_batches += 1
            batch.sent_at = now
            total += batch.encoded.bytesize
            taken << batch
          end
          queues.rotate! unless queues.empty? # do not always start with the same partition
          taken
        end

        def queue_of(batch) = @queues.fetch([batch.topic, batch.partition])

        # A batch left the wire (answered, failed to send): it is no longer in flight.
        def inflight_done(batch)
          queue = queue_of(batch)
          return unless queue.inflight.delete(batch)
          @inflight_batches -= 1
        end

        # Puts a not-yet-delivered batch back in send order (ahead of newer batches).
        def requeue(batch)
          queue = queue_of(batch)
          inflight_done(batch)
          index = queue.ready.index {|other| other.serial > batch.serial} || queue.ready.size
          queue.ready.insert(index, batch)
        end

        # Forgets the sequence numbers after a new producer id was installed: every queued batch is encoded
        # again from sequence 0 in its existing order. Only valid when nothing is in flight.
        def reset_sequences
          @queues.each_value do |queue|
            queue.next_sequence = 0
            queue.acked_sequence = 0
            queue.ready.each(&:drop_encoding!)
          end
        end

        # Fails batches that waited longer than delivery_timeout without being sent (in-flight batches are
        # resolved by their request). Yields each expired batch, already removed from its queue.
        def expire(now)
          @queues.each_value do |queue|
            if (batch = queue.open) && expired?(batch, now)
              queue.open = nil
              yield batch
            end
            while (batch = queue.ready.first) && expired?(batch, now)
              queue.ready.shift
              yield batch
            end
          end
        end

        # Like `expire` for the batches of `topics` that have no leader (and so were never sent): used when the
        # metadata of those topics cannot be fetched for a reason retrying will not fix.
        def expire_leaderless(topics)
          @queues.each_value do |queue|
            next unless queue.leader.nil? && topics.include?(queue.topic)
            if (batch = queue.open)
              queue.open = nil
              yield batch
            end
            yield queue.ready.shift until queue.ready.empty?
          end
        end

        # The next moment something time-driven happens (a linger, a retry backoff, an expiry), or nil.
        def next_deadline(now)
          @now = now
          best = nil
          @queues.each_value do |queue|
            head = queue.ready.first
            if head
              best = earliest(best, head.retry_at)
              best = earliest(best, head.created_at + @delivery_timeout)
            end
            if (open = queue.open)
              best = earliest(best, open.created_at + @linger) if head.nil?
              best = earliest(best, open.created_at + @delivery_timeout)
            end
          end
          best
        end

        # ---- settling ----

        # Settles every record of `batch` (not in flight any more) and frees its buffer room. `report` maps an
        # entry index to a DeliveryReport; otherwise every record fails with a copy of `error`.
        def settle_batch(batch, error: nil)
          batch.entries.each_with_index do |entry, index|
            report = error ? nil : yield(entry, index)
            settled = entry.handle.settle(report: report, error: error && copy_of(error))
            next unless settled
            @unsettled.delete(entry.serial)
            @buffered_records -= 1
            @buffered_bytes -= entry.size
            @on_settled&.call(entry)
          end
          @space.signal
          @settled.signal
        end

        # Settles everything still buffered with `error` (close, fatal error).
        def fail_all(error)
          @queues.each_value do |queue|
            [queue.open, *queue.ready, *queue.inflight].compact.each {|batch| settle_batch(batch, error: error)}
            queue.open = nil
            queue.ready.clear
            queue.inflight.clear
          end
          @inflight_batches = 0
          # Records appended but whose batch was already detached (e.g. a request being stopped).
          @unsettled.values.each do |entry|
            next unless entry.handle.settle(error: copy_of(error))
            @unsettled.delete(entry.serial)
            @buffered_records -= 1
            @buffered_bytes -= entry.size
            @on_settled&.call(entry)
          end
          wake_waiters
        end

        # Serial of the last record appended so far (see `wait_settled`).
        def last_serial = @entry_serial

        # Blocks the calling fiber until every record appended before this call (or, with `upto`, up to that
        # serial) is settled.
        def wait_settled(timeout: nil, upto: nil)
          target = upto || @entry_serial
          done = -> {@unsettled.empty? || @unsettled.first[0] > target}
          deadline = timeout && @clock.call + timeout
          until done.call
            if deadline
              remaining = deadline - @clock.call
              raise WaitTimeoutError, "flush timed out after #{timeout}s with #{@unsettled.size} records pending" if remaining <= 0
              wait_for(@settled, remaining) or
                raise WaitTimeoutError, "flush timed out after #{timeout}s with #{@unsettled.size} records pending"
            else
              @settled.wait
            end
          end
        end

        private

        class Expired < StandardError; end
        private_constant :Expired

        # Waits on a condition for at most `seconds`; false when the time ran out.
        def wait_for(condition, seconds)
          Async::Task.current.with_timeout(seconds, Expired) {condition.wait}
          true
        rescue Expired
          false
        end

        def over_limit?(size)
          @buffered_records >= @max_records || (@buffered_records.positive? && @buffered_bytes + size > @max_bytes)
        end

        def buffer_full_message(max_block)
          "buffer is full (#{@buffered_records} records, #{@buffered_bytes} bytes); waited #{max_block}s for space"
        end

        def copy_of(error) = error.dup

        # Only moments in the future count: whatever is already due is handled by the senders right now.
        def earliest(best, time) = time <= @now || (best && best <= time) ? best : time

        def expired?(batch, now) = now - batch.created_at >= @delivery_timeout

        def queue_for(topic, partition)
          @queues[[topic, partition]] ||= Queue.new(topic, partition).tap do |queue|
            move_to_leader(queue, @leader_lookup.call(topic, partition))
          end
        end

        def move_to_leader(queue, leader)
          return if queue.leader == leader
          @by_leader[queue.leader].delete(queue) if queue.leader
          queue.leader = leader
          @by_leader[leader] << queue if leader
        end

        # Moves the open batch to `ready` and queues the partitioner's `batch_sealed` notification (see
        # `deliver_sealed`); it never calls the hook itself.
        def seal(queue)
          batch = queue.open or return
          queue.open = nil
          queue.ready << batch
          @sealed_notices << [batch.topic, batch.partition] if @on_batch_sealed
        end

        # Calls the partitioner's `batch_sealed` hook. The batch is already sealed (and its records queued), so a
        # failing hook must not fail the caller: its error is logged and ignored.
        def notify_sealed(topic, partition)
          @on_batch_sealed&.call(topic, partition)
        rescue StandardError => e
          @logger.warn(self, "partitioner batch_sealed hook raised (ignored)", e)
        end

        # The batch to send next for `queue`, or nil: the head of `ready` once its retry backoff has passed,
        # else the open batch when its linger is over (it is sealed here).
        def sendable(queue, now)
          if (head = queue.ready.first)
            return head.retry_at <= now ? head : nil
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
              base_sequence: sequence || -1)
            if bytes.bytesize > @max_batch_bytes && batch.size > 1
              split(queue, batch)
              next
            end
            batch.encode!(bytes, identity&.id, identity&.epoch, sequence)
            queue.next_sequence = Sequence.add(sequence, batch.size) if sequence
            return
          end
        end

        def split(queue, batch)
          half = (batch.size + 1) / 2
          gap = batch.gap / 2
          second = Batch.new(batch.topic, batch.partition, batch.serial + gap, batch.created_at)
          second.gap = batch.gap = gap
          batch.entries[half..].each {|entry| second.add(entry)}
          batch.entries = batch.entries[0, half]
          queue.ready.insert(1, second)
        end
      end
    end
  end
end
