# frozen_string_literal: true

module Async
  module Kafka
    class Producer
      # A binary min-heap of [time, owner] pairs, ordered by time alone (owners are never compared). The Accumulator
      # keeps one entry per queue and key in it, and treats an entry whose time no longer equals the owner's current
      # key as stale, so changing a key is one `push` and the stale entry is dropped when it reaches the top.
      class TimerHeap
        def initialize
          @items = []
        end

        def size = @items.size
        def empty? = @items.empty?

        # The earliest [time, owner] or nil.
        def peek = @items.first

        def push(time, owner)
          items = @items
          index = items.size
          entry = [time, owner]
          items << entry
          while index.positive?
            parent = (index - 1) / 2
            break if items[parent][0] <= time
            items[index] = items[parent]
            index = parent
          end
          items[index] = entry
          self
        end

        # Removes and returns the earliest [time, owner] (nil when empty).
        def pop
          items = @items
          top = items.first or return nil
          last = items.pop
          unless items.empty?
            index = 0
            half = items.size / 2
            time = last[0]
            while index < half
              child = 2 * index + 1
              child += 1 if child + 1 < items.size && items[child + 1][0] < items[child][0]
              break if time <= items[child][0]
              items[index] = items[child]
              index = child
            end
            items[index] = last
          end
          top
        end

        # Replaces the contents with `pairs` (an Array of [time, owner]) and restores the heap order.
        def rebuild(pairs)
          @items = pairs
          (@items.size / 2 - 1).downto(0) {|index| sift_down(index)}
          self
        end

        private

        def sift_down(index)
          items = @items
          item = items[index]
          half = items.size / 2
          while index < half
            child = 2 * index + 1
            child += 1 if child + 1 < items.size && items[child + 1][0] < items[child][0]
            break if item[0] <= items[child][0]
            items[index] = items[child]
            index = child
          end
          items[index] = item
        end
      end
    end
  end
end
