# frozen_string_literal: true

require "async"

require_relative "../errors"
require_relative "../retry"
require_relative "delivery"
require_relative "wakeup"

module Async
  module Kafka
    class Producer
      # One fiber per broker (partition leader): takes the sendable batches of all partitions that broker
      # leads, sends them in one Produce request (up to `max_in_flight` requests at a time, each in its own
      # child fiber) and decides what every answer means for each batch: delivered, retried or failed.
      class Sender
        DUPLICATE_SEQUENCE_NUMBER = 46
        OUT_OF_ORDER_SEQUENCE_NUMBER = 45
        # After these the producer id (or its epoch) is no good any more: reset it (see Producer).
        RESET_CODES = [47, 59, 90].freeze # INVALID_PRODUCER_EPOCH, UNKNOWN_PRODUCER_ID, PRODUCER_FENCED
        # Errors that mean our idea of the partition leader is stale.
        STALE_METADATA_CODES = [3, 5, 6, 8, 9, 74, 75, 100].freeze # UNKNOWN_TOPIC_OR_PARTITION ... UNKNOWN_TOPIC_ID
        # Retriable errors the broker answers after it may already have appended the batch, so resending without
        # idempotence can duplicate it: NOT_ENOUGH_REPLICAS_AFTER_APPEND, REQUEST_TIMED_OUT.
        AMBIGUOUS_CODES = [20, 7].freeze
        UNKNOWN_SERVER_ERROR = -1
        PRODUCE = Protocol::Messages::ProduceRequest

        attr_reader :node_id

        def initialize(producer, node_id)
          @producer = producer
          @node_id = node_id
          @wakeup = Wakeup.new
          @hooks = Wakeup.new
          @requests = 0
          @throttled_until = 0
        end

        def start(parent)
          @task = parent.async(annotation: "kafka sender #{@node_id}") {run}
          # The batch_sealed hooks run on a fiber of their own: a hook may suspend (or call Producer#close, which
          # flushes and so needs this sender to keep sending) and must never hold up the sender loop.
          @notifier = parent.async(annotation: "kafka batch_sealed #{@node_id}") {notify}
          self
        end

        def wake = @wakeup.set
        def stop
          @task&.stop
          @notifier&.stop
        end
        def inflight_requests = @requests

        private

        def run
          loop do
            # A response of another in-flight request can extend the throttle while this sleep is suspended:
            # look at the deadline again after every sleep.
            while (pause = @throttled_until - clock).positive?
              sleep(pause)
            end
            batches = next_batches
            if batches.empty?
              @hooks.set
              @wakeup.wait
              next
            end
            @requests += 1
            Async::Task.current.async(annotation: "kafka produce #{@node_id}") do
              deliver(batches)
            ensure
              @requests -= 1
              @wakeup.set
              @producer.wake
            end
            @hooks.set # batches this drain sealed (linger) are announced by the notifier fiber
          end
        rescue StandardError => e
          @producer.fatal!(e)
        end

        def notify
          loop do
            @hooks.wait
            @producer.accumulator.deliver_sealed
          end
        rescue StandardError => e
          @producer.fatal!(e)
        end

        def next_batches
          return [] if @requests >= @producer.max_in_flight
          return [] if @producer.idempotence.enabled? && !@producer.idempotence.ready?
          @producer.accumulator.drain(@node_id, now: clock, max_bytes: @producer.max_request_bytes,
            partition_limit: @producer.partition_limit, identity: identity)
        end

        def identity = @producer.idempotence.enabled? ? @producer.idempotence : nil
        def clock = @producer.clock.call

        def deliver(batches)
          connection, version = connect_for(batches)
          return unless connection
          request = build_request(batches)
          written = false # set once the connection starts writing the frame: from then on the broker may have it
          on_write = -> {written = true; batches.each {|batch| batch.written = true}}
          if @producer.acks.zero?
            within_delivery_budget(batches) do
              connection.request(request, version: version, response: false, on_write: on_write)
            end
            acknowledge_unconfirmed(batches)
          else
            handle_response(batches, within_delivery_budget(batches) do
              connection.request(request, version: version, on_write: on_write)
            end)
          end
        rescue DeliveryBudgetExceeded
          budget_exhausted(batches, sent: written)
        rescue ConnectionError => e
          connection_failed(batches, e)
        rescue UnsupportedVersionError => e
          batches.each {|batch| fail_batch(batch, e, applied: not_stored_unless_written(batch))}
        rescue Error => e
          if e.retriable? # e.g. the leader vanished from the metadata between draining and sending
            batches.each {|batch| retry_or_fail(batch, e, refresh: true)}
          else # e.g. AuthenticationError or TlsError from dialing the broker: retrying cannot help
            batches.each {|batch| fail_batch(batch, e, applied: not_stored_unless_written(batch))}
          end
        rescue StandardError => e
          @producer.fatal!(e)
        end

        # The leader connection (dial, API versions, SASL), within the delivery budget of the batches. Nothing
        # has been written to the broker yet when this fails, so the failure is never an ambiguous Produce
        # outcome: the batches are retried (or failed) as not sent. Returns nil after handling a failure.
        def connect_for(batches)
          within_delivery_budget(batches) do
            connection = @producer.cluster.connection(@node_id, purpose: :produce, owner: @producer)
            [connection, connection.version_for(PRODUCE)]
          end
        rescue DeliveryBudgetExceeded
          budget_exhausted(batches, sent: false)
          nil
        rescue ConnectionError => e
          connection_failed(batches, e, sent: false)
          nil
        end

        class DeliveryBudgetExceeded < StandardError; end
        private_constant :DeliveryBudgetExceeded

        # delivery_timeout also covers the time in flight: a request is abandoned (which closes the connection,
        # exactly like a request timeout) once the batch that is closest to its deadline has used up its budget.
        def within_delivery_budget(batches)
          budget = batches.map {|batch| batch.created_at + @producer.delivery_timeout}.min - clock
          raise DeliveryBudgetExceeded if budget <= 0
          Async::Task.current.with_timeout(budget, DeliveryBudgetExceeded) {yield}
        end

        # The request was abandoned, so its outcome is unknown. Batches past their delivery_timeout fail with it
        # (and, as for any batch that may have reached the broker, a sequenced one resets the producer id); the
        # rest are handled like the failure of a request whose connection broke.
        # `sent: false` is the budget running out before the request was written (while connecting, or while it
        # was still queued for an in-flight slot or the connection's write lock): the broker cannot have seen it,
        # so expired batches fail as plain delivery timeouts (not ambiguous) and the others are simply retried.
        def budget_exhausted(batches, sent: true)
          now = clock
          expired, alive = batches.partition {|batch| now - batch.created_at >= @producer.delivery_timeout}
          expired.each {|batch| fail_batch(batch, @producer.delivery_timeout_error(batch),
            applied: sent ? :unknown : not_stored_unless_written(batch))}
          return if alive.empty?
          connection_failed(alive, ConnectionClosedError.new("a Produce request to broker #{@node_id} was abandoned " \
            "because a batch in it ran out of delivery_timeout", request_sent: sent), sent: sent)
        end

        # A failure that proves nothing was written *by this attempt* (connection setup) proves nothing about an
        # earlier attempt whose response was lost: that one may have stored the batch, so its sequence number is
        # consumed. Only a batch that never reached the wire may give its sequence back (`applied: false`).
        def not_stored_unless_written(batch) = batch.written? ? :unknown : false

        def build_request(batches)
          topics = batches.group_by(&:topic).map do |name, group|
            data = group.map do |batch|
              PRODUCE::PartitionProduceData.new(index: batch.partition, records: batch.encoded)
            end
            PRODUCE::TopicProduceData.new(name: name, partition_data: data)
          end
          PRODUCE.new(transactional_id: nil, acks: @producer.acks, timeout_ms: (@producer.request_timeout * 1000).to_i,
            topic_data: topics)
        end

        # acks=0: the broker sends no response, so a completed write is all the confirmation there is.
        def acknowledge_unconfirmed(batches)
          batches.each do |batch|
            @producer.accumulator.inflight_done(batch)
            @producer.accumulator.settle_batch(batch) do |entry, _|
              DeliveryReport.new(topic: batch.topic, partition: batch.partition, offset: -1,
                timestamp: entry.record.timestamp)
            end
          end
        end

        def handle_response(batches, response)
          by_partition = {}
          response.responses.each do |topic|
            topic.partition_responses.each {|part| by_partition[[topic.name, part.index]] = part}
          end
          batches.each do |batch|
            result = by_partition[[batch.topic, batch.partition]]
            if result
              handle_partition(batch, result)
            else
              error = Errors.exception_for(UNKNOWN_SERVER_ERROR, "#{batch}: the broker's Produce response omitted the partition")
              # The broker may have stored the batch without reporting it: an unknown outcome, so an idempotent
              # producer renews its producer id instead of reusing the sequence number.
              fail_batch(batch, error, applied: :unknown)
            end
          end
          throttle = response.throttle_time_ms
          # Never shorten a pause another response already asked for: with several requests in flight the answers
          # arrive in any order, and a short throttle must not undo a long one.
          @throttled_until = [@throttled_until, clock + throttle / 1000.0].max if throttle.positive?
        end

        def handle_partition(batch, result)
          code = result.error_code
          return delivered(batch, result.base_offset, result.log_append_time_ms) if code.zero?
          return delivered(batch, result.base_offset, -1) if code == DUPLICATE_SEQUENCE_NUMBER && idempotent?

          error = broker_error(batch, result)
          queue = @producer.accumulator.queue_of(batch)
          if RESET_CODES.include?(code) && idempotent?
            reset_and_retry(batch, error)
          elsif code == OUT_OF_ORDER_SEQUENCE_NUMBER && idempotent?
            # An earlier batch of this partition has not been acknowledged yet (it failed or is being resent):
            # ours simply arrived too early. Otherwise the broker disagrees with us about the sequence.
            if batch.base_sequence == queue.acked_sequence
              reset_and_retry(batch, error)
            else
              retry_or_fail(batch, error)
            end
          elsif AMBIGUOUS_CODES.include?(code) && !idempotent? && !@producer.retry_ambiguous
            fail_batch(batch, error, applied: :unknown) # at most once: do not resend what may be stored
          elsif Errors.for_code(code).retriable?
            retry_or_fail(batch, error, refresh: STALE_METADATA_CODES.include?(code))
          else
            fail_batch(batch, error, applied: false)
          end
        end

        def idempotent? = @producer.idempotence.enabled?

        def broker_error(batch, result)
          detail = "#{batch} (#{batch.size} records)"
          detail += ": #{result.error_message}" if result.error_message && !result.error_message.empty?
          Errors.exception_for(result.error_code, detail)
        end

        # ---- outcomes ----

        # `base_offset` < 0 means the broker did not tell us (duplicate): offsets are reported as -1.
        def delivered(batch, base_offset, log_append_time)
          accumulator = @producer.accumulator
          accumulator.inflight_done(batch)
          if batch.sequenced?
            queue = accumulator.queue_of(batch)
            # Only forward: a duplicate answer for an older retried batch must not lower it.
            queue.acked_sequence = batch.end_sequence if Sequence.later?(batch.end_sequence, queue.acked_sequence)
          end
          @producer.idempotence.progress!
          accumulator.settle_batch(batch) do |entry, index|
            DeliveryReport.new(topic: batch.topic, partition: batch.partition,
              offset: base_offset.negative? ? -1 : base_offset + index,
              timestamp: log_append_time.negative? ? entry.record.timestamp : log_append_time)
          end
        end

        # `applied: false` means the broker definitely did not store the batch, so its sequence numbers were
        # not consumed; any other failure leaves it unknown whether they were.
        def fail_batch(batch, error, applied:)
          accumulator = @producer.accumulator
          accumulator.inflight_done(batch)
          release_sequence(batch, applied, error)
          accumulator.settle_batch(batch, error: error)
          @producer.wake
        end

        def release_sequence(batch, applied, error)
          return unless batch.sequenced?
          queue = @producer.accumulator.queue_of(batch)
          if applied == false && queue.next_sequence == batch.end_sequence
            queue.next_sequence = batch.base_sequence # nothing was sequenced after it: just take it back
          else
            reset_producer_id(error)
          end
        end

        def retry_or_fail(batch, error, refresh: false)
          accumulator = @producer.accumulator
          batch.attempts += 1
          batch.last_error = error
          if batch.attempts > @producer.retries
            fail_batch(batch, error, applied: :unknown)
            return
          end
          batch.retry_at = clock + Retry.backoff(batch.attempts, @producer.retry_backoff, @producer.retry_backoff_max,
            2, 0.2, @producer.random)
          accumulator.requeue(batch)
          @producer.request_refresh([batch.topic], sent_at: batch.sent_at) if refresh
          @producer.wake
        end

        def reset_and_retry(batch, error)
          reset_producer_id(error)
          retry_or_fail(batch, error)
        end

        def reset_producer_id(error)
          @producer.reset_producer_id(error)
        end

        # `sent: false` means the failure happened before any Produce byte was written (connection setup), so
        # it is safe to retry whatever the delivery settings say.
        def connection_failed(batches, error, sent: true)
          @producer.request_refresh(batches.map(&:topic).uniq, sent_at: batches.map(&:sent_at).min)
          batches.each do |batch|
            if !sent || !error.request_sent? || idempotent? || @producer.retry_ambiguous
              retry_or_fail(batch, error)
            else
              fail_batch(batch, error, applied: :unknown)
            end
          end
        end
      end
    end
  end
end
