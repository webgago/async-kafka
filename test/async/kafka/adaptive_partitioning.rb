# frozen_string_literal: true

require_relative "producer_support"

ACC = Async::Kafka::Producer::Accumulator unless defined?(ACC)
PART = Async::Kafka::Partitioner unless defined?(PART)

def acc_build(leaders: {["t", 0] => 1, ["t", 1] => 1, ["t", 2] => 2}, **options)
  now = options.delete(:now) || [0.0]
  accumulator = ACC.new(max_batch_bytes: 1000, linger: 0.5, max_records: 100, max_bytes: 100_000,
    delivery_timeout: 10, compression: :none, clock: -> {now[0]}, wake: -> {}, leader_lookup: ->(t, p) {leaders[[t, p]]},
    **options)
  [accumulator, now, leaders]
end

def acc_add(accumulator, topic, partition, value = "v")
  record = Async::Kafka::Record.new(key: nil, value: value, headers: [], timestamp: 1)
  size = ACC.record_size(nil, value, [])
  entry = Async::Kafka::Producer::Entry.new(nil, topic, partition, record, size, Async::Kafka::DeliveryHandle.new(topic, partition), nil)
  accumulator.reserve(size) {}
  accumulator.append(entry)
  entry
end

def acc_drain(accumulator, node, now, **options)
  accumulator.drain(node, now: now, max_bytes: 1_000_000, partition_limit: 1, **options)
end

# A random source for the Default partitioner: answers rand(n) from a script (then 0), Float rand as 0.5.
class ScriptedRandom
  attr_reader :asked

  def initialize(*script) = (@script = script; @asked = [])

  def rand(limit = nil)
    return 0.5 unless limit.is_a?(Integer)
    @asked << limit
    @script.shift || 0
  end
end

describe "adaptive partitioning (KIP-794)" do
  describe "Partitioner::Default" do
    def pick(load, draw, **options)
      PART::Default.new.call(topic: "t", key: nil, partition_count: 3, available_partitions: [0, 1, 2],
        load: load, random: ScriptedRandom.new(draw), **options)
    end

    it "maps the draw onto weights of (largest queue + 1 - queue), like the Java cumulative frequency table" do
      # The example of BuiltInPartitioner: queue sizes 0 3 1 -> weights 4 1 3 -> table 4 5 8.
      load = {0 => 0, 1 => 3, 2 => 1}
      expect((0..7).map {|draw| pick(load, draw)}).to be == [0, 0, 0, 0, 1, 2, 2, 2]
    end

    it "asks the random source for a number below the sum of the weights" do
      random = ScriptedRandom.new(5)
      PART::Default.new.call(topic: "t", key: nil, partition_count: 3, available_partitions: [0, 1, 2],
        load: {0 => 0, 1 => 3, 2 => 1}, random: random)
      expect(random.asked).to be == [8]
    end

    it "draws from the partitions named in the load only (an unavailable one is left out)" do
      expect((0..1).map {|draw| pick({0 => 2, 2 => 2}, draw)}).to be == [0, 2]
    end

    it "keeps rotating from `after` without load statistics" do
      default = PART::Default.new
      call = ->(**o) {default.call(topic: "t", key: nil, partition_count: 3, available_partitions: [0, 1, 2], **o)}
      expect(call.call(after: 0)).to be == 1
      expect(call.call(after: 2)).to be == 0
      expect(call.call(after: 0, load: nil, random: ScriptedRandom.new)).to be == 1
    end

    it "keeps the sticky partition while its batch is open, whatever the load" do
      expect(pick({0 => 0, 1 => 9, 2 => 9}, 0, sticky: 1)).to be == 1
    end

    it "never lets the load touch a keyed record" do
      random = ScriptedRandom.new(3)
      chosen = PART::Default.new.call(topic: "t", key: "k", partition_count: 3, available_partitions: [0, 1, 2],
        load: {0 => 0, 1 => 3, 2 => 1}, random: random)
      expect(chosen).to be == PART::Murmur2.partition("k", 3)
      expect(random.asked).to be == []
    end

    it "picks each partition about in proportion to its weight with a real random source" do
      random = Random.new(7)
      default = PART::Default.new
      counts = Hash.new(0)
      8000.times do
        counts[default.call(topic: "t", key: nil, partition_count: 3, available_partitions: [0, 1, 2],
          load: {0 => 0, 1 => 3, 2 => 1}, random: random)] += 1
      end
      expect((counts[0] / 8000.0 - 0.5).abs).to be < 0.03
      expect((counts[1] / 8000.0 - 0.125).abs).to be < 0.03
      expect((counts[2] / 8000.0 - 0.375).abs).to be < 0.03
    end
  end

  describe "Accumulator#load_of" do
    def queued(accumulator, partition, count)
      count.times {acc_add(accumulator, "t", partition, "x" * 400)} # max_batch_bytes 1000: 2 records per batch
    end

    it "counts the batches queued per partition" do
      accumulator, = acc_build
      acc_add(accumulator, "t", 2) # a queue for every partition, partition 2 with an open batch
      acc_add(accumulator, "t", 0)
      acc_add(accumulator, "t", 1)
      queued(accumulator, 1, 6) # partition 1: a sealed batch (2 records) + sealed + sealed + open: 4 in all with its first record
      sizes = accumulator.load_of("t", 3, [0, 1, 2], 0.0)
      expect(sizes[0]).to be == 1
      expect(sizes[2]).to be == 1
      expect(sizes[1]).to be > 1
    end

    it "is nil when the loads are equal, with fewer than two partitions, or before every partition has a queue" do
      accumulator, = acc_build
      acc_add(accumulator, "t", 0)
      expect(accumulator.load_of("t", 3, [0, 1, 2], 0.0)).to be == nil # no queue for 1 and 2 yet
      acc_add(accumulator, "t", 1)
      acc_add(accumulator, "t", 2)
      expect(accumulator.load_of("t", 3, [0, 1, 2], 0.0)).to be == nil # equal
      expect(accumulator.load_of("t", 1, [0], 0.0)).to be == nil
      acc_add(accumulator, "t", 2)
      acc_add(accumulator, "t", 2, "y" * 900)
      expect(accumulator.load_of("t", 3, [0, 1, 2], 0.0)).to be == {0 => 1, 1 => 1, 2 => 2}
    end

    it "leaves out partitions without a leader (they are not in `available`)" do
      accumulator, = acc_build
      3.times {|i| acc_add(accumulator, "t", i)}
      acc_add(accumulator, "t", 0, "z" * 900)
      expect(accumulator.load_of("t", 3, [0, 1], 0.0)).to be == {0 => 2, 1 => 1}
      # equal loads, but a partition is missing: the weights are still built (uniform among the available ones)
      expect(accumulator.load_of("t", 3, [1, 2], 0.0)).to be == {1 => 1, 2 => 1}
    end
  end

  describe "partition availability (partitioner_availability_timeout)" do
    it "treats a broker that took no batch for the timeout as unavailable, and again as available after a drain" do
      accumulator, now = acc_build(availability_timeout: 1.0)
      3.times {|i| acc_add(accumulator, "t", i)}
      accumulator.seal_all
      now[0] = 0.5
      expect(accumulator.load_of("t", 3, [0, 1, 2], now[0])).to be == nil # all equal, none out
      now[0] = 2.0 # leaders: node 1 has partitions 0 and 1, node 2 has partition 2; nobody drained
      expect(accumulator.stalled?(1, now[0])).to be == true
      expect(accumulator.load_of("t", 3, [0, 1, 2], now[0])).to be == nil # every broker is out: no stats, uniform
      expect(acc_drain(accumulator, 2, now[0]).size).to be == 1 # node 2 takes its batch
      acc_add(accumulator, "t", 2)
      expect(accumulator.stalled?(2, now[0])).to be == false
      expect(accumulator.load_of("t", 3, [0, 1, 2], now[0])).to be == {2 => 1}
    end

    it "does not count a lingering open batch as waiting" do
      accumulator, now = acc_build(availability_timeout: 1.0)
      3.times {|i| acc_add(accumulator, "t", i)}
      now[0] = 100.0
      expect(accumulator.stalled?(1, now[0])).to be == false
    end

    it "forgets the wait when a drain leaves nothing sealed behind" do
      accumulator, now = acc_build(availability_timeout: 1.0)
      acc_add(accumulator, "t", 2)
      accumulator.seal_all
      now[0] = 5.0
      expect(accumulator.stalled?(2, now[0])).to be == true
      expect(acc_drain(accumulator, 2, now[0]).size).to be == 1
      expect(accumulator.stalled?(2, now[0])).to be == false
    end

    it "is off with a timeout of 0" do
      accumulator, now = acc_build
      acc_add(accumulator, "t", 2)
      accumulator.seal_all
      now[0] = 1000.0
      expect(accumulator.stalled?(2, now[0])).to be == false
    end
  end

  describe "Producer options" do
    it "has Java's defaults: adaptive on, availability timeout 0, keys used" do
      config = PK::Producer::Config.build
      expect([config.partitioner_adaptive_partitioning, config.partitioner_availability_timeout,
        config.partitioner_ignore_keys]).to be == [true, 0, false]
    end

    it "rejects values of the wrong kind" do
      expect {PK::Producer::Config.build(partitioner_adaptive_partitioning: "yes")}.to raise_exception(PK::ConfigError)
      expect {PK::Producer::Config.build(partitioner_availability_timeout: -1)}.to raise_exception(PK::ConfigError)
      expect {PK::Producer::Config.build(partitioner_ignore_keys: 1)}.to raise_exception(PK::ConfigError)
    end

    def seed(producer)
      3.times {|i| producer.produce("t", "warm", partition: i)} # a queue per partition, metadata loaded
      producer.flush(timeout: 5)
    end

    def add_open(producer, partition, value = "v")
      accumulator = pt_accumulator(producer)
      record = PK::Record.new(key: nil, value: value, headers: [], timestamp: 1)
      size = PK::Producer::Accumulator.record_size(nil, value, [])
      accumulator.reserve(size) {}
      accumulator.append(PK::Producer::Entry.new(nil, "t", partition, record, size, PK::DeliveryHandle.new("t", partition), nil))
    end

    it "chooses the next keyless partition by queue size with the producer's random source" do
      random = ScriptedRandom.new(1)
      pt_run(topics: {"t" => 3}, linger: 30, delivery_timeout: 60, random: random) do |producer, _broker, _task|
        seed(producer)
        add_open(producer, 1)
        add_open(producer, 2)
        # loads {0=>0, 1=>1, 2=>1}: weights 2 1 1, table 2 3 4; the draw 1 lands on partition 0
        info = producer.send(:topic_info, "t")
        expect(producer.send(:choose_partition, "t", nil, "v", info, nil)).to be == 0
        expect(random.asked).to be == [4]
      end
    end

    it "does not use the load with partitioner_adaptive_partitioning: false" do
      random = ScriptedRandom.new(3)
      pt_run(topics: {"t" => 3}, linger: 30, delivery_timeout: 60, random: random, partitioner_adaptive_partitioning: false) do |producer, _broker, _task|
        seed(producer)
        add_open(producer, 1)
        add_open(producer, 2)
        info = producer.send(:topic_info, "t")
        chosen = producer.send(:choose_partition, "t", nil, "v", info, nil)
        expect([0, 1, 2]).to be(:include?, chosen)
        expect(random.asked).to be == []
      end
    end

    it "does not use the load for keyed records" do
      random = ScriptedRandom.new(3)
      pt_run(topics: {"t" => 3}, linger: 30, delivery_timeout: 60, random: random) do |producer, _broker, _task|
        seed(producer)
        add_open(producer, 1)
        info = producer.send(:topic_info, "t")
        expect(producer.send(:choose_partition, "t", "key", "v", info, nil)).to be == PART::Murmur2.partition("key", 3)
        expect(random.asked).to be == []
      end
    end

    it "sticks keyed records to one partition with partitioner_ignore_keys, and still sends the key" do
      pt_run(topics: {"t" => 3}, linger: 30, delivery_timeout: 60, partitioner_ignore_keys: true) do |producer, broker, _task|
        handles = 20.times.map {|i| producer.produce("t", "v#{i}", key: "key-#{i}")}
        producer.flush(timeout: 5)
        expect(pt_wait_all(handles).map(&:partition).uniq.size).to be == 1
        keys = 3.times.flat_map {|i| pt_log(broker, "t", i).map(&:key)}
        expect(keys.sort).to be == 20.times.map {|i| "key-#{i}"}.sort
      end
    end

    it "spreads keyed records by hash without it" do
      pt_run(topics: {"t" => 3}, linger: 30, delivery_timeout: 60) do |producer, _broker, _task|
        handles = 20.times.map {|i| producer.produce("t", "v#{i}", key: "key-#{i}")}
        producer.flush(timeout: 5)
        expect(pt_wait_all(handles).map(&:partition).uniq.size).to be > 1
      end
    end
  end
end
