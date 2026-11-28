# frozen_string_literal: true

module Async
  module Kafka
    class Producer
      # The producer id/epoch of an idempotent producer and the state machine around it:
      #
      #   :uninitialized -> (InitProducerId) -> :ready -> (sequence error) -> :resetting -> :ready ...
      #
      # While not :ready nothing is sent. A reset is only carried out once no request is in flight, because
      # in-flight batches still carry the old id (see Producer for the full recovery procedure).
      class Idempotence
        # Consecutive resets without a single acknowledged batch before the producer gives up.
        MAX_RESETS_WITHOUT_PROGRESS = 5

        attr_reader :producer_id, :producer_epoch, :resets

        def initialize(enabled)
          @enabled = enabled
          @state = enabled ? :uninitialized : :disabled
          @resets = 0
          @resets_total = 0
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

        # Marks the id as unusable. Returns false when too many resets happened without progress.
        def request_reset
          return true unless @enabled
          unless @state == :resetting
            @state = :resetting
            @resets += 1
            @resets_total += 1
          end
          @resets <= MAX_RESETS_WITHOUT_PROGRESS
        end

        # A batch was acknowledged: the current id works.
        def progress!
          @resets = 0
        end
      end
    end
  end
end
