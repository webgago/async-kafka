# frozen_string_literal: true

require_relative "../errors"
require_relative "../record_batch"
require_relative "record"
require_relative "partition_buffer"

module Async
  module Kafka
    class Consumer
      # Turns the RECORDS bytes of one partition of a Fetch response into what the consumer buffers.
      #
      # Rules (the classic position bugs live here):
      # * Records below `fetch_offset` are skipped (a batch may start before the requested offset).
      # * `next_offset` is the offset after the last complete batch, whatever it contained: control batches,
      #   batches of aborted transactions (read_committed) and compacted-away or empty batches advance it too, so
      #   the next fetch never asks for the same offset again.
      # * A trailing incomplete batch (the broker cut it at the size limit) is dropped; `partial` says so, and
      #   `needed_bytes` is the size of the first incomplete batch when its length is known.
      # * Control records are never returned. With `read_committed`, data batches of a producer whose aborted
      #   transaction is active are skipped (the algorithm of the Java client's CompletedFetch: transactions are
      #   activated in first_offset order up to each batch's last offset and deactivated by their ABORT marker;
      #   COMMIT markers need no tracking because only aborted transactions are listed).
      # * A batch that cannot be decoded ends the parse: the batches before it are returned and `error` holds
      #   the RecordDecodeError, to be raised once those have been delivered.
      module FetchParser
        # Rough size of what a ConsumerRecord keeps alive besides its key, value and headers.
        RECORD_OVERHEAD = 128
        EMPTY = "".b.freeze

        Parsed = Struct.new(:records, :next_offset, :bytes, :batches, :partial, :needed_bytes, :error)

        module_function

        # `aborted` is the response's aborted_transactions (objects with producer_id and first_offset, or nil).
        def parse(topic:, partition:, fetch_offset:, data:, read_committed: false, aborted: nil,
          registry: Compression.default)
          data ||= EMPTY
          parsed = Parsed.new([], fetch_offset, 0, 0, false, nil, nil)
          queue = read_committed && aborted ? aborted.sort_by(&:first_offset) : []
          queue_index = 0
          active = {}
          pos = 0
          size = data.bytesize
          while pos < size
            avail = size - pos
            if avail < RecordBatch::PREFIX_SIZE
              parsed.partial = true
              break
            end
            length = data.unpack1("l>", offset: pos + 8)
            if length < RecordBatch::HEADER_SIZE - RecordBatch::PREFIX_SIZE
              parsed.error = decode_error(topic, partition, parsed.next_offset, "invalid record batch length #{length}")
              break
            end
            total = RecordBatch::PREFIX_SIZE + length
            if avail < total
              parsed.partial = true
              parsed.needed_bytes = total
              break
            end
            begin
              batch = RecordBatch.decode(data.byteslice(pos, total), registry: registry)
              markers = read_committed && batch.control? && batch.producer_id >= 0 ? batch.control_records : nil
            rescue StandardError => e
              parsed.error = decode_error(topic, partition, parsed.next_offset, "#{e.class}: #{e.message}", e)
              break
            end
            pos += total
            parsed.batches += 1
            skip = false
            if read_committed && batch.producer_id >= 0
              while queue_index < queue.size && queue[queue_index].first_offset <= batch.last_offset
                active[queue[queue_index].producer_id] = true
                queue_index += 1
              end
              if markers
                active.delete(batch.producer_id) if markers.any?(&:abort?)
              elsif batch.transactional? && active[batch.producer_id]
                skip = true
              end
            end
            collect(parsed, topic, partition, batch, fetch_offset) unless skip || batch.control?
            parsed.next_offset = batch.next_offset if batch.next_offset > parsed.next_offset
          end
          parsed
        end

        def collect(parsed, topic, partition, batch, fetch_offset)
          epoch = batch.partition_leader_epoch
          type = batch.timestamp_type
          batch.records.each do |r|
            next if r.offset < fetch_offset
            parsed.records << ConsumerRecord.new(topic: topic, partition: partition, offset: r.offset,
              timestamp: r.timestamp, timestamp_type: type, key: r.key, value: r.value, headers: r.headers,
              leader_epoch: epoch)
            parsed.bytes += RECORD_OVERHEAD + (r.key&.bytesize || 0) + (r.value&.bytesize || 0) +
              r.headers.sum {|k, v| k.bytesize + (v&.bytesize || 0)}
          end
        end

        def decode_error(topic, partition, offset, message, cause = nil)
          raise RecordDecodeError.new(message, topic: topic, partition: partition, offset: offset), cause: cause
        rescue RecordDecodeError => e
          e
        end
        private_class_method :collect, :decode_error
      end
    end
  end
end
