# frozen_string_literal: true

module Async
  module Kafka
    class Consumer
      # The decoded, not yet delivered records of one partition, in offset order.
      #
      # A fetch response becomes one Chunk: its records plus `next_offset`, the offset after the last batch it
      # covered. The two differ when the response ended in batches that carry no data records (transaction
      # markers, aborted transactions, compacted-away records): consuming a chunk moves the partition's position
      # to `next_offset` even though no record was handed out for the gap, so the consumer never fetches the same
      # offset twice. An empty chunk is such a gap on its own.
      class PartitionBuffer
        Chunk = Struct.new(:records, :next_offset, :bytes, :index, :epoch)

        # `epoch`: the leader epoch of the last thing `take` consumed (the last record taken, or the whole chunk once it
        # was used up); nil until something was taken. KIP-320.
        attr_reader :bytes, :record_count, :epoch

        # `on_change` is called with (delta_bytes, delta_records) whenever the contents change, so a registry can
        # keep totals over all partitions.
        # `on_empty_change` is called with true when the buffer goes from empty to holding something (a gap counts)
        # and with false when it goes back to empty.
        def initialize(on_change: nil, on_empty_change: nil)
          @chunks = []
          @bytes = 0
          @record_count = 0
          @on_change = on_change
          @on_empty_change = on_empty_change
        end

        def empty? = @chunks.empty?

        def push(chunk)
          last = @chunks.last
          if chunk.records.empty? && last && last.records.empty?
            # Consecutive gaps are one gap: keep only the latest next_offset, so a partition that sees nothing but
            # control batches while nobody polls does not grow its buffer by one chunk per fetch response.
            last.next_offset = chunk.next_offset
            last.epoch = chunk.epoch || last.epoch
            return self
          end
          chunk.index = 0
          was_empty = @chunks.empty?
          @chunks << chunk
          @on_empty_change&.call(true) if was_empty
          adjust(chunk.bytes, chunk.records.size)
          self
        end

        # Takes up to `limit` records. Returns [records, position]: `position` is the offset after what was
        # consumed (including gaps), or nil when nothing was consumed.
        def take(limit)
          out = []
          position = nil
          until @chunks.empty?
            chunk = @chunks.first
            available = chunk.records.size - chunk.index
            if available.zero?
              position = chunk.next_offset
              note_epoch(chunk.epoch)
              @chunks.shift
              next
            end
            break if out.size >= limit
            n = [limit - out.size, available].min
            slice = chunk.records.slice(chunk.index, n)
            chunk.records.fill(nil, chunk.index, n) # do not keep delivered records alive until the chunk is used up
            chunk.index += n
            out.concat(slice)
            done = chunk.index == chunk.records.size
            # The chunk's whole byte charge is held until its last record is taken, never prorated by record count:
            # the undelivered records may be the large ones, and releasing their share early would let the byte
            # limits admit more data while the retained data is still over them.
            adjust(done ? -chunk.bytes : 0, -n)
            position = slice.last.offset + 1
            note_epoch(slice.last.leader_epoch)
            if done
              position = chunk.next_offset
              note_epoch(chunk.epoch)
              @chunks.shift
            end
          end
          @on_empty_change&.call(false) if @chunks.empty? && position
          [out, position]
        end

        def clear
          adjust(-@bytes, -@record_count)
          was_empty = @chunks.empty?
          @chunks.clear
          @epoch = nil
          @on_empty_change&.call(false) unless was_empty
          self
        end

        private

        def note_epoch(epoch) = (@epoch = epoch if epoch && epoch >= 0)

        def adjust(bytes, records)
          @bytes += bytes
          @record_count += records
          @on_change&.call(bytes, records)
        end
      end
    end
  end
end
