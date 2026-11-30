# frozen_string_literal: true

require_relative "../errors"
require_relative "../retry"

module Async
  module Kafka
    class Producer
      # The producer id/epoch of an idempotent producer and the state machine around it:
      #
      #   :uninitialized -> (InitProducerId) -> :ready -> (sequence error) -> :resetting -> :ready ...
      #
      # While not :ready nothing is sent. A reset is only carried out once no request is in flight, because
      # in-flight batches still carry the old id.
      #
      # It is also the manager of the producer id: acquired lazily (first record) with InitProducerId (v4, no
      # transactional id), renewed only after a sequence error that retrying cannot fix: UNKNOWN_PRODUCER_ID,
      # INVALID_PRODUCER_EPOCH, PRODUCER_FENCED, OUT_OF_ORDER_SEQUENCE_NUMBER for a batch that should have been
      # next, a batch that failed or timed out after it may have reached the broker, or one that failed while
      # later batches already carry sequences. Then: nothing new is sent; once no request is in flight a fresh
      # producer id is obtained, every partition's sequence restarts at 0, and every queued batch is encoded
      # again under the new id in its old order. Records the broker may already have stored under the old id can
      # be delivered a second time (the new id knows nothing of them) but ordering per partition is kept. After
      # MAX_RESETS_WITHOUT_PROGRESS consecutive resets without an acknowledged batch the producer fails with
      # ProducerFatalError.
      #
      # An epoch bump (KIP-360) is the same renewal done with InitProducerId v3+ carrying the current producer
      # id and epoch, which a broker answers with a higher epoch (or, like Kafka 4.0 for a producer without a
      # transactional id, with a new id): whatever comes back is installed. It is asked for (`bump_epoch!`) when
      # the broker's sequence state for one partition cannot be reconciled with ours (see Sender#out_of_order).
      # A broker that only speaks InitProducerId v0 to v2 cannot bump: the request then degrades to the plain
      # renewal above (`epoch_bump_supported?` tells the sender which of the two applies).
      #
      # The state machine works standalone; `bind` gives it what it needs to talk to the broker.
      class Idempotence
        # Consecutive resets without a single acknowledged batch before the producer gives up.
        MAX_RESETS_WITHOUT_PROGRESS = 5
        # InitProducerId version that carries producer_id and producer_epoch (KIP-360).
        EPOCH_BUMP_VERSION = 3

        attr_reader :producer_id, :producer_epoch, :resets

        def initialize(enabled)
          @enabled = enabled
          @state = enabled ? :uninitialized : :disabled
          @resets = 0
          @resets_total = 0
          @init_task = nil
          @bump_wanted = false
          @init_version = nil
        end

        # accumulator::   buffer asked whether records wait and told to restart sequences
        # cluster::       sends InitProducerId (as `owner`, so the producer's connections are its own)
        # backoff::       Retry::Backoff between InitProducerId attempts
        # on_refresh::    ->(topics) the metadata of these topics may be stale
        # known_topics::  -> Array of the topics the producer writes to
        # on_fatal::      ->(error) the producer cannot go on
        # wake::          -> the dispatcher should look again
        # transaction::   the Transaction of a transactional producer, or nil. Then the producer id comes from
        #                 InitProducerId of the transaction coordinator (`install`, called by it) and a sequence
        #                 problem aborts the transaction (see Transaction#sequence_error!) instead of renewing the id
        def bind(accumulator:, cluster:, owner:, backoff:, on_refresh:, known_topics:, on_fatal:, wake:, transaction: nil)
          @transaction = transaction
          @accumulator = accumulator
          @cluster = cluster
          @owner = owner
          @backoff = backoff
          @on_refresh = on_refresh
          @known_topics = known_topics
          @on_fatal = on_fatal
          @wake = wake
          self
        end

        def enabled? = @enabled
        def ready? = @state == :ready
        def needs_init? = @state == :uninitialized || @state == :resetting
        def resetting? = @state == :resetting
        def resets_total = @resets_total

        # What the accumulator needs to encode a batch: self when ready (it answers id/epoch), else nil.
        def id = @producer_id
        def epoch = @producer_epoch

        def install(producer_id, producer_epoch)
          @producer_id = producer_id
          @producer_epoch = producer_epoch
          @state = :ready
        end

        # Marks the id as unusable. Returns false when too many resets happened without progress. `bump:` says the
        # current id is still good and only its epoch needs raising; any plain reset requested while the renewal is
        # pending cancels that (the id itself is then unusable).
        def request_reset(bump: false)
          return true unless @enabled
          if @state == :resetting
            @bump_wanted &&= bump
          else
            @state = :resetting
            @bump_wanted = bump && !@producer_id.nil?
            @resets += 1
            @resets_total += 1
          end
          @resets <= MAX_RESETS_WITHOUT_PROGRESS
        end

        # Whether the broker speaks InitProducerId v3+ (known from the last acquisition: an id was obtained before
        # anything could go out of sequence), i.e. whether `bump_epoch!` really bumps instead of renewing the id.
        def epoch_bump_supported? = !@init_version.nil? && @init_version >= EPOCH_BUMP_VERSION

        # A batch was acknowledged: the current id works.
        def progress!
          @resets = 0
        end

        # ---- the producer id ----

        # Starts (as a child of `parent`) the acquisition of a producer id when one is needed and records wait.
        def start(parent)
          return if @transaction
          return unless needs_init? && @init_task.nil?
          return unless @accumulator.pending? && @accumulator.inflight_batches.zero?
          task = parent.async(annotation: "kafka init producer id") do
            acquire
          rescue StandardError => e
            @on_fatal.call(e)
          ensure
            @init_task = nil
            @wake.call
          end
          @init_task = task if task.alive? # a child that finished eagerly has already cleared the slot
        end

        # The producer id can no longer be trusted: have it renewed, or fail the producer after too many resets.
        def reset!(error, bump: false)
          return unless @enabled
          return @transaction.sequence_error!(error) if @transaction
          return @wake.call if request_reset(bump: bump)
          @on_fatal.call(Producer.fatal_error("idempotent producer could not recover its sequence state after " \
            "#{MAX_RESETS_WITHOUT_PROGRESS} producer id resets without progress; last error: " \
            "#{error.class}: #{error.message}", error))
        end

        # Like `reset!` for a sequence state that is lost for good (OUT_OF_ORDER_SEQUENCE_NUMBER): bump the epoch of
        # the current producer id when the broker can, else renew the id.
        def bump_epoch!(error) = reset!(error, bump: true)

        private

        # Asks for a producer id until it gets one: no deadline of its own (the delivery timeout of the buffered
        # records ends it, see below). Retries transport failures (after a metadata refresh) and retriable answers.
        def acquire
          Retry.until_deadline(nil, backoff: @backoff, classify: Retry::TRANSIENT) do |attempt|
            # Every buffered record may have failed (delivery timeout) while this kept retrying: nobody needs an id
            # then. Stop; the next produce starts initialization again (`start`).
            next unless @accumulator.pending?
            error = nil
            begin
              bump = @bump_wanted
              response = request_id(attempt - 1, bump)
              if response.error_code.zero?
                @bump_wanted = false
                install(response.producer_id, response.producer_epoch)
                @accumulator.reset_sequences
                next
              end
              error = Errors.exception_for(response.error_code, "InitProducerId")
              # The broker does not accept our epoch (it moved on, or forgot the id): ask for a fresh id instead.
              if @bump_wanted && BUMP_REFUSED.include?(response.error_code)
                @bump_wanted = false
                raise Retry::Again.new(error)
              end
            rescue UnsupportedVersionError => e
              next @on_fatal.call(Producer.fatal_error("the broker cannot give out producer ids: #{e.message} " \
                "(pass idempotent: false)", e))
            rescue Error => e
              raise unless e.transient?
              # The cached broker list may be stale (every advertised address unreachable): nothing else asks for
              # metadata while the leaders are cached, so ask here; a refresh falls back to the bootstrap addresses.
              @on_refresh.call(@known_topics.call)
              raise # transient: the loop sleeps and asks again
            end
            unless error.transient?
              hint = error.respond_to?(:code) && error.code == Errors::Code::CLUSTER_AUTHORIZATION_FAILED ? " (idempotence needs the IdempotentWrite permission; " \
                "pass idempotent: false to go without)" : ""
              next @on_fatal.call(Producer.fatal_error("InitProducerId failed: #{error.message}#{hint}", error))
            end
            raise Retry::Again.new(error)
          end
        end

        # The broker's answers to a bump that mean "ask for a new id instead".
        BUMP_REFUSED = [Errors::Code::INVALID_PRODUCER_EPOCH, Errors::Code::PRODUCER_FENCED,
          Errors::Code::UNKNOWN_PRODUCER_ID].freeze
        private_constant :BUMP_REFUSED

        # `bump`: carry the current id and epoch (v3+) when the broker understands them; otherwise (or when not
        # bumping) ask for a new id, which is all that v0 to v2 can express.
        def request_id(attempt, bump = false)
          brokers = @cluster.brokers
          raise NoBrokerAvailableError.new([]) if brokers.empty?
          node = brokers[attempt % brokers.size]
          connection = @cluster.connection(node.node_id, purpose: :normal, owner: @owner)
          version = connection.version_for(Protocol::Messages::InitProducerIdRequest)
          @init_version = version
          bump &&= version >= EPOCH_BUMP_VERSION
          request = Protocol::Messages::InitProducerIdRequest.new(transactional_id: nil,
            transaction_timeout_ms: Producer::INT32_MAX, producer_id: bump ? @producer_id : -1,
            producer_epoch: bump ? @producer_epoch : -1)
          @cluster.request(node.node_id, request, purpose: :normal, owner: @owner, version: version)
        end
      end
    end
  end
end
