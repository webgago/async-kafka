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
    # There is no "batch sealed" hook: a `batch_sealed` method defined on a custom partitioner was removed from
    # the contract and is never called (it is ignored silently), as in the Java client, whose public
    # Partitioner interface has none. Only the built-in Default keeps its sticky rotation, through an
    # internal callback the producer wires to it (and to its subclasses).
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
      # next available one.
      class Default
        def initialize
          @sticky = {}
          @cursor = Hash.new(-1)
        end

        def call(topic:, key:, value: nil, partition_count:, available_partitions:)
          return Murmur2.partition(key, partition_count) unless key.nil?

          sticky = @sticky[topic]
          # A partition that lost its leader is abandoned (unless none has one: then there is nothing better).
          sticky = nil if sticky && !available_partitions.empty? && !available_partitions.include?(sticky)
          @sticky[topic] = sticky || next_partition(topic, partition_count, available_partitions)
        end

        def batch_sealed(topic, partition)
          @sticky.delete(topic) if @sticky[topic] == partition
        end

        private

        # Cycles through the partitions that have a leader (all of them when none has).
        def next_partition(topic, partition_count, available)
          pool = available.empty? ? (0...partition_count).to_a : available.sort
          @cursor[topic] += 1
          pool[@cursor[topic] % pool.size]
        end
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
