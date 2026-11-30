# frozen_string_literal: true

require "async"

require_relative "../errors"
require_relative "../instrumentation"
require_relative "../retry"
require_relative "delivery"
require_relative "../wakeup"

module Async
  module Kafka
    class Producer
      # One fiber per broker (partition leader): takes the sendable batches of all partitions that broker
      # leads, sends them in one Produce request (up to `max_in_flight` requests at a time, each in its own
      # child fiber) and decides what every answer means for each batch: delivered, retried or failed.
      class Sender
        Code = Errors::Code
        DUPLICATE_SEQUENCE_NUMBER = Code::DUPLICATE_SEQUENCE_NUMBER
        OUT_OF_ORDER_SEQUENCE_NUMBER = Code::OUT_OF_ORDER_SEQUENCE_NUMBER
        # After these the producer id (or its epoch) is no good any more: reset it (see Producer).
        RESET_CODES = [Code::INVALID_PRODUCER_EPOCH, Code::UNKNOWN_PRODUCER_ID, Code::PRODUCER_FENCED].freeze
        # Errors that mean our idea of the partition leader is stale.
        STALE_METADATA_CODES = [
          Code::UNKNOWN_TOPIC_OR_PARTITION, Code::LEADER_NOT_AVAILABLE, Code::NOT_LEADER_OR_FOLLOWER,
          Code::BROKER_NOT_AVAILABLE, Code::REPLICA_NOT_AVAILABLE, Code::FENCED_LEADER_EPOCH,
          Code::UNKNOWN_LEADER_EPOCH, Code::UNKNOWN_TOPIC_ID, Code::KAFKA_STORAGE_ERROR
        ].freeze
        # Retriable errors the broker answers after it may already have appended the batch, so resending without
        # idempotence can duplicate it.
        AMBIGUOUS_CODES = [Code::NOT_ENOUGH_REPLICAS_AFTER_APPEND, Code::REQUEST_TIMED_OUT].freeze
        UNKNOWN_SERVER_ERROR = Code::UNKNOWN_SERVER_ERROR
        MESSAGE_TOO_LARGE = Code::MESSAGE_TOO_LARGE
        PRODUCE = Protocol::Messages::ProduceRequest

        # What a Sender may use of its producer, and nothing else.
        #
        # config::        Producer::Config
        # accumulator::   the buffer it drains and settles
        # idempotence::   Idempotence (producer id, sequence resets)
        # cluster::       connections, used as `owner` (the producer's own connections)
        # on_refresh::    ->(topics, sent_at: nil) the metadata of these topics is stale
        # on_fatal::      ->(error) the producer cannot go on
        # wake::          -> the dispatcher should look again
        # timeout_error:: ->(batch) the DeliveryTimeoutError for a batch that used up its delivery_timeout
        # transaction::   the Transaction of a transactional producer (nil otherwise): which partitions may be sent to,
        #                 and what a fencing answer means
        Context = Data.define(:config, :accumulator, :idempotence, :cluster, :owner, :on_refresh, :on_fatal,
          :wake, :timeout_error, :transaction) do
          def initialize(transaction: nil, **rest) = super(transaction: transaction, **rest)
        end

        attr_reader :node_id

        def initialize(context, node_id)
          @context = context
          @config = context.config
          @runtime = @config.runtime
          @accumulator = context.accumulator
          @idempotence = context.idempotence
          @transaction = context.transaction
          @gate = @transaction&.method(:partition_ready?)
          @node_id = node_id
          @wakeup = Wakeup.new
          @requests = 0
          @throttled_until = 0
        end

        def start(parent)
          @task = parent.async(annotation: "kafka sender #{@node_id}") {run}
          self
        end

        def wake = @wakeup.set
        def stop = @task&.stop
        def inflight_requests = @requests
        def idle? = @requests.zero?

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
              @wakeup.wait
              next
            end
            @requests += 1
            Async::Task.current.async(annotation: "kafka produce #{@node_id}") do
              deliver(batches)
            ensure
              @requests -= 1
              @wakeup.set
              @context.wake.call
            end
          end
        rescue StandardError => e
          @context.on_fatal.call(e)
        end

        def next_batches
          return [] if @requests >= @config.max_in_flight
          return [] if @idempotence.enabled? && !@idempotence.ready?
          @accumulator.drain(@node_id, now: clock, max_bytes: @config.max_request_bytes,
            partition_limit: @config.partition_limit, identity: identity, gate: @gate)
        end

        def identity = @idempotence.enabled? ? @idempotence : nil
        def clock = @config.clock.call

        def deliver(batches)
          connection, version = connect_for(batches)
          return unless connection
          request = build_request(batches)
          started = @runtime.instrumenter && clock
          written = false # set once the connection starts writing the frame: from then on the broker may have it
          on_write = -> {written = true; batches.each {|batch| batch.written = true; batch.sends += 1}}
          if @config.acks.zero?
            within_delivery_budget(batches) do
              connection.request(request, version: version, response: false, on_write: on_write)
            end
            instrument_sent(batches, node_id, started) if started
            acknowledge_unconfirmed(batches)
          else
            response = within_delivery_budget(batches) do
              connection.request(request, version: version, on_write: on_write)
            end
            instrument_sent(batches, node_id, started) if started
            handle_response(batches, response)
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
          @context.on_fatal.call(e)
        end

        # One batch_sent event per batch of a Produce request that was answered (or, with acks=0, written).
        # `compression_ratio` is the encoded size over the estimated size of the records (an upper bound), so it is a
        # little pessimistic; 1.0 and above means compression did not help.
        def instrument_sent(batches, node_id, started)
          duration = clock - started
          batches.each do |batch|
            bytes = batch.encoded.bytesize
            @runtime.instrumenter.call(Instrumentation::Events::PRODUCER_BATCH_SENT, {
              topic: batch.topic, partition: batch.partition, node_id: node_id, records: batch.size, bytes: bytes,
              uncompressed_bytes: batch.bytes, compression_ratio: bytes.fdiv(batch.bytes),
              compression: @config.compression, attempt: batch.sends, acks: @config.acks, duration: duration
            })
          end
        end

        # The leader connection (dial, API versions, SASL), within the delivery budget of the batches. Nothing
        # has been written to the broker yet when this fails, so the failure is never an ambiguous Produce
        # outcome: the batches are retried (or failed) as not sent. Returns nil after handling a failure.
        def connect_for(batches)
          within_delivery_budget(batches) do
            connection = @context.cluster.connection(@node_id, purpose: :produce, owner: @context.owner)
            # Produce v12 inside a transaction means "transaction protocol v2: add the partition yourself"; it is only
            # allowed when the transaction coordinator runs v2, so everything else stays at v11.
            [connection, connection.version_for(PRODUCE, cap: @transaction&.protocol_v2? ? nil : 11)]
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
          budget = batches.map {|batch| batch.created_at + @config.delivery_timeout}.min - clock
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
          expired, alive = batches.partition {|batch| now - batch.created_at >= @config.delivery_timeout}
          expired.each {|batch| fail_batch(batch, @context.timeout_error.call(batch),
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
          PRODUCE.new(transactional_id: @config.transactional_id, acks: @config.acks, timeout_ms: (@config.request_timeout * 1000).to_i,
            topic_data: topics)
        end

        # acks=0: the broker sends no response, so a completed write is all the confirmation there is.
        def acknowledge_unconfirmed(batches)
          batches.each do |batch|
            @accumulator.inflight_done(batch)
            @accumulator.settle_batch(batch) do |entry, _|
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
              handle_partition(batch, result, response)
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

        def handle_partition(batch, result, response = nil)
          code = result.error_code
          return delivered(batch, result.base_offset, result.log_append_time_ms) if code.zero?
          return delivered(batch, result.base_offset, -1) if code == DUPLICATE_SEQUENCE_NUMBER && idempotent?

          error = broker_error(batch, result)
          queue = @accumulator.queue_of(batch)
          if @transaction && Transaction::FENCED_CODES.include?(code)
            # Another producer took over the transactional id: nothing this producer sends can be accepted again.
            @transaction.batch_failed(error)
            fail_batch(batch, error, applied: :unknown)
          elsif @transaction && RESET_CODES.include?(code)
            # The producer id is gone (the transaction cannot go on): fail the batch now, the transaction is aborted
            # and the epoch bumped (Transaction#sequence_error!, called through the idempotence state).
            fail_batch(batch, error, applied: :unknown)
          elsif RESET_CODES.include?(code) && idempotent?
            reset_and_retry(batch, error)
          elsif code == OUT_OF_ORDER_SEQUENCE_NUMBER && idempotent?
            out_of_order(batch, error, queue)
          elsif code == MESSAGE_TOO_LARGE && @accumulator.split_rejected(batch)
            @context.wake.call # the halves are sent as soon as the sender looks again
          elsif AMBIGUOUS_CODES.include?(code) && !idempotent? && !@config.retry_ambiguous
            fail_batch(batch, error, applied: :unknown) # at most once: do not resend what may be stored
          elsif Errors.for_code(code).retriable?
            retry_or_fail(batch, error, refresh: STALE_METADATA_CODES.include?(code) && !leader_hinted?(batch, code, result, response))
          else
            fail_batch(batch, error, applied: false)
          end
        end

        def idempotent? = @idempotence.enabled?

        # OUT_OF_ORDER_SEQUENCE_NUMBER for an idempotent batch: the broker expects another sequence than the batch has.
        #
        # * An earlier batch of the partition is still unacknowledged (failed, or being resent) and the batch is not
        #   the next one we expect to be stored: it simply arrived too early. Retried unchanged; the earlier batch's
        #   own outcome (acknowledged, or an error that renews the producer state) settles it.
        # * Otherwise nothing can explain the difference (the batch is the next one we expect, or it is behind or
        #   ahead of what we think the broker holds with nothing in front of it): the sequence state of this partition
        #   is lost, and resending the same bytes can only repeat the answer until delivery_timeout, with every later
        #   batch of the partition queued behind it. The producer epoch is bumped (KIP-360): all partitions restart
        #   at sequence 0 and every batch still queued is resent in its old order under the new epoch.
        #
        # Which records are resent. The answer says this attempt was rejected before anything was appended. So a
        # batch that was never written by an earlier attempt is certainly not stored and is resent with its new
        # sequence. A batch an earlier attempt had started to write may be stored already (its answer was lost, and
        # the broker's duplicate window no longer remembers it): it is failed with the broker's error instead of being
        # resent, because resending could store it twice. Other batches keep the rule of every producer id renewal:
        # resent in order, a batch whose earlier attempt's outcome is unknown can be stored a second time.
        # A broker without InitProducerId v3 cannot bump: the producer id is renewed instead (as it always was for
        # the next-batch case) and the same batch rule applies.
        def out_of_order(batch, error, queue)
          next_expected = batch.base_sequence == queue.acked_sequence
          return retry_or_fail(batch, error) if !next_expected && @accumulator.earlier_unacknowledged?(batch)
          @idempotence.bump_epoch!(error) # first: failing the batch below must not count as a reset of its own
          return retry_or_fail(batch, error) unless batch.written_before
          @accumulator.inflight_done(batch)
          @accumulator.settle_batch(batch, error: error)
          @context.wake.call
        end

        # KIP-951 (Produce v10+): NOT_LEADER_OR_FOLLOWER may carry the new leader and its epoch, and the endpoints of
        # brokers we may not know. When that is newer than the cached leader the cache is updated at once and the
        # batches of the partition are routed to the new leader, so no metadata round is needed. Returns whether it did.
        def leader_hinted?(batch, code, result, response)
          return false unless code == Code::NOT_LEADER_OR_FOLLOWER && response
          hint = result.current_leader or return false
          return false if hint.leader_id.negative? || hint.leader_epoch.negative?
          endpoints = (response.node_endpoints || []).map do |node|
            Broker.new(node_id: node.node_id, host: node.host, port: node.port, rack: node.rack)
          end
          return false unless @context.cluster.apply_leader_hint(batch.topic, batch.partition,
            leader_id: hint.leader_id, leader_epoch: hint.leader_epoch, endpoints: endpoints)
          @accumulator.assign_leaders # route the partition now, before the retry backoff ends
          true
        end

        def broker_error(batch, result)
          detail = "#{batch} (#{batch.size} records)"
          detail += ": #{result.error_message}" if result.error_message && !result.error_message.empty?
          Errors.exception_for(result.error_code, detail)
        end

        # ---- outcomes ----

        # `base_offset` < 0 means the broker did not tell us (duplicate): offsets are reported as -1.
        def delivered(batch, base_offset, log_append_time)
          @accumulator.inflight_done(batch)
          if batch.sequenced?
            queue = @accumulator.queue_of(batch)
            queue.established = true
            # Only forward: a duplicate answer for an older retried batch must not lower it.
            queue.acked_sequence = batch.end_sequence if Sequence.later?(batch.end_sequence, queue.acked_sequence)
          end
          @idempotence.progress!
          @accumulator.settle_batch(batch) do |entry, index|
            DeliveryReport.new(topic: batch.topic, partition: batch.partition,
              offset: base_offset.negative? ? -1 : base_offset + index,
              timestamp: log_append_time.negative? ? entry.record.timestamp : log_append_time)
          end
        end

        # `applied: false` means the broker definitely did not store the batch, so its sequence numbers were
        # not consumed; any other failure leaves it unknown whether they were.
        def fail_batch(batch, error, applied:)
          @accumulator.inflight_done(batch)
          release_sequence(batch, applied, error)
          @accumulator.settle_batch(batch, error: error)
          @context.wake.call
        end

        def release_sequence(batch, applied, error)
          return unless batch.sequenced?
          queue = @accumulator.queue_of(batch)
          if applied == false && queue.next_sequence == batch.end_sequence
            queue.next_sequence = batch.base_sequence # nothing was sequenced after it: just take it back
          else
            @idempotence.reset!(error)
          end
        end

        def retry_or_fail(batch, error, refresh: false)
          batch.attempts += 1
          batch.last_error = error
          batch.written_before = batch.written?
          if batch.attempts > @config.retries
            fail_batch(batch, error, applied: :unknown)
            return
          end
          delay = @config.backoff.delay(batch.attempts)
          batch.retry_at = clock + delay
          @runtime.instrument(Instrumentation::Events::PRODUCER_RETRY) do
            {topic: batch.topic, partition: batch.partition, node_id: @node_id, attempt: batch.attempts,
             reason: error.class.name, error_code: error.respond_to?(:code) ? error.code : nil, backoff: delay,
             refresh: refresh}
          end
          @accumulator.requeue(batch)
          if refresh
            # Hold the batch until the metadata round it asked for has completed: sent sooner, it would reach the old
            # leader again and spend another retry. The dispatcher releases it (after routing it to the leader of the
            # new metadata), or the delivery_timeout ends it.
            epoch = @context.on_refresh.call([batch.topic], sent_at: batch.sent_at)
            @accumulator.hold(batch, epoch) if epoch.is_a?(Integer)
          end
          @context.wake.call
        end

        def reset_and_retry(batch, error)
          @idempotence.reset!(error)
          retry_or_fail(batch, error)
        end

        # `sent: false` means the failure happened before any Produce byte was written (connection setup), so
        # it is safe to retry whatever the delivery settings say.
        def connection_failed(batches, error, sent: true)
          @context.on_refresh.call(batches.map(&:topic).uniq, sent_at: batches.map(&:sent_at).min)
          batches.each do |batch|
            if !sent || !error.request_sent? || idempotent? || @config.retry_ambiguous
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
