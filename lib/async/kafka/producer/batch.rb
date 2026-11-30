# frozen_string_literal: true

require_relative "../record_batch"

module Async
  module Kafka
    class Producer
      # A record queued for sending. `size` is the upper bound of its encoded size inside a batch.
      Entry = Struct.new(:serial, :topic, :partition, :record, :size, :handle, :callback)

      # Sequence numbers are int32 and wrap from 2**31 - 1 back to 0.
      module Sequence
        MODULUS = 2**31

        def self.add(sequence, count) = (sequence + count) % MODULUS

        # Whether `sequence` is ahead of `other` (within half the sequence space, as sequences wrap around).
        def self.later?(sequence, other)
          distance = (sequence - other) % MODULUS
          distance.positive? && distance < MODULUS / 2
        end
      end

      # Records for one partition that travel in one RecordBatch.
      #
      # Once encoded for sending a batch keeps its bytes, producer id/epoch and base sequence for every retry;
      # only an idempotence reset (new producer id) drops them so the batch is encoded again.
      class Batch
        OVERHEAD = RecordBatch::HEADER_SIZE
        # Gap between the serials of consecutive batches; leaves room to split a batch in place.
        SERIAL_STEP = 2**32

        attr_reader :topic, :partition, :created_at, :bytes, :entries
        # Produce requests that started to write this batch (what `producer.delivery` reports as attempts).
        attr_writer :sends
        def sends = @sends || 0
        attr_accessor :serial, :gap, :attempts, :retry_at, :last_error, :sent_at, :encoded, :producer_id,
          :producer_epoch, :base_sequence,
          :await_epoch
        # Whether an attempt *before the latest one* had started writing the batch to a broker (set when a failed
        # attempt is retried): that earlier attempt may have stored it, which the latest attempt having been
        # rejected cannot rule out. See Sender#out_of_order.
        attr_accessor :written_before
        # The metadata round (MetadataTracker epoch) a failed attempt asked for: the batch is not sent again before it
        # has completed (nil: not waiting).
        # Set once a Produce request holding this batch started to be written: from then on the broker may have
        # stored it (with the sequence it carries) even if no answer ever came back.
        attr_writer :written

        def initialize(topic, partition, serial, created_at)
          @topic = topic
          @partition = partition
          @serial = serial
          @gap = SERIAL_STEP
          @created_at = created_at
          @entries = []
          @bytes = OVERHEAD
          @attempts = 0
          @retry_at = 0
        end

        def add(entry)
          @entries << entry
          @bytes += entry.size
        end

        # Replaces the records (used when splitting) and recomputes the size estimate.
        def entries=(list)
          @entries = list
          @bytes = OVERHEAD + list.sum(&:size)
        end

        def size = @entries.size
        def empty? = @entries.empty?
        def written? = @written == true
        def sequenced? = !@base_sequence.nil?
        def end_sequence = Sequence.add(@base_sequence, size)
        def to_s = "#{@topic}-#{@partition}"

        def encode!(bytes, producer_id, producer_epoch, base_sequence)
          @encoded = bytes
          @producer_id = producer_id
          @producer_epoch = producer_epoch
          @base_sequence = base_sequence
        end

        def drop_encoding!
          @encoded = @producer_id = @producer_epoch = @base_sequence = @written = @written_before = nil
        end
      end
    end
  end
end
