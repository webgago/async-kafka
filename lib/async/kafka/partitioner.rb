# frozen_string_literal: true

module Async
  module Kafka
    # Chooses the partition of a record. A partitioner is any callable taking
    #
    #   call(topic:, key:, value:, partition_count:, available_partitions:) -> Integer
    #
    # `partition_count` is the TOTAL number of partitions of the topic; `available_partitions` lists the
    # partitions that currently have a leader. An explicit `partition:` given to Producer#produce always wins
    # and bypasses the partitioner.
    #
    # There is no "batch sealed" hook (as in the Java client's public Partitioner interface): a custom
    # partitioner is a plain callable and is never told about batches. The built-in Default is stateless; the
    # producer's accumulator, which knows when a batch is sealed, remembers the sticky partition per topic and
    # hands it to Default (and its subclasses) as `sticky:` / `after:`.
    module Partitioner
      # Java-compatible murmur2 hashing of the key bytes (org.apache.kafka.common.utils.Utils.murmur2).
      module Murmur2
        SEED = 0x9747b28c
        MULTIPLIER = 0x5bd1e995
        MASK = 0xffff_ffff

        # The signed 32-bit hash, exactly what Java's Utils.murmur2(byte[]) returns. Strings are hashed as
        # their raw bytes (UTF-8 for UTF-8 strings, like Java's StringSerializer).
        def self.digest(data)
          data = data.b
          length = data.bytesize
          h = (SEED ^ length) & MASK
          data.unpack("V#{length / 4}").each do |k|
            k = (k * MULTIPLIER) & MASK
            k ^= k >> 24
            k = (k * MULTIPLIER) & MASK
            h = ((h * MULTIPLIER) & MASK) ^ k
          end
          tail = length & ~3
          remainder = length & 3
          if remainder.positive?
            h ^= data.getbyte(tail + 2) << 16 if remainder == 3
            h ^= data.getbyte(tail + 1) << 8 if remainder >= 2
            h ^= data.getbyte(tail)
            h = (h * MULTIPLIER) & MASK
          end
          h ^= h >> 13
          h = (h * MULTIPLIER) & MASK
          h ^= h >> 15
          h >= 0x8000_0000 ? h - 0x1_0000_0000 : h
        end

        # Utils.toPositive(murmur2(key)) % partition_count, as the Java producer does for keyed records.
        def self.partition(key, partition_count)
          (digest(key) & 0x7fff_ffff) % partition_count
        end
      end

      # Keyed records go to Murmur2.partition (so they land where the Java client would put them); keyless
      # records stick to one partition until its batch is sealed (or it loses its leader), then move to the
      # next available one. Stateless: the producer passes the state in.
      #
      # sticky:: the partition the topic's keyless records currently stick to (its batch is still open), or nil
      # after:: the partition they stuck to last (open or sealed), where the rotation goes on from; nil: start over
      # load::   adaptive partitioning (KIP-794): {partition => number of batches queued for it} of the partitions that
      #          may be chosen (those with a leader and, with an availability timeout, whose broker is not stalled), or
      #          nil when the producer has no stats to go by (see Accumulator#load_of). The next partition is then drawn
      #          at random, the more likely the fewer batches are queued
      # random:: where the draw comes from: an object answering `rand(n)` (the producer's `random:`)
      class Default
        def call(topic:, key:, value: nil, partition_count:, available_partitions:, sticky: nil, after: nil, load: nil, random: nil)
          return Murmur2.partition(key, partition_count) unless key.nil?

          # A partition that lost its leader is abandoned (unless none has one: then there is nothing better).
          if sticky && sticky < partition_count && (available_partitions.empty? || available_partitions.include?(sticky))
            return sticky
          end
          return weighted(load, random) if load && !load.empty? && random
          pool = available_partitions.empty? ? (0...partition_count).to_a : available_partitions.sort
          (after && pool.find {|partition| partition > after}) || pool.first
        end

        # The partition of the Java client's BuiltInPartitioner (KIP-794): each partition's weight is the largest queue
        # size plus one minus its own, so an empty queue is the likeliest; the draw is a uniform number below the sum of
        # the weights, and the partition is the first whose running total is above it. `load` is {partition => queue size}.
        def weighted(load, random)
          partitions = load.keys.sort
          largest = load.values.max + 1
          total = 0
          totals = partitions.map {|partition| total += largest - load[partition]}
          draw = random.rand(total)
          partitions[totals.index {|upto| upto > draw} || partitions.size - 1]
        end
        private :weighted
      end

      # Every record to the next available partition, ignoring keys.
      class RoundRobin
        def initialize
          @cursor = Hash.new(-1)
        end

        def call(topic:, partition_count:, available_partitions:, key: nil, value: nil)
          pool = available_partitions.empty? ? (0...partition_count).to_a : available_partitions.sort
          @cursor[topic] += 1
          pool[@cursor[topic] % pool.size]
        end
      end

      # For callers that always pass `partition:` themselves; refuses to guess.
      class Manual
        def call(topic:, **)
          raise ArgumentError, "no partition given for topic #{topic.inspect} and the Manual partitioner " \
            "never chooses one: pass partition:"
        end
      end
    end
  end
end
