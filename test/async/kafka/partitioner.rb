# frozen_string_literal: true

require "async/kafka"
require "async/kafka/partitioner"

PART = Async::Kafka::Partitioner unless defined?(PART)

describe "Async::Kafka::Partitioner" do
  describe "Murmur2" do
    # Vectors from Apache Kafka 4.0.0 clients/src/test/java/org/apache/kafka/common/utils/UtilsTest.java#testMurmur2.
    java_vectors = {
      "21" => -973_932_308,
      "foobar" => -790_332_482,
      "a-little-bit-long-string" => -985_981_536,
      "a-little-bit-longer-string" => -1_486_304_829,
      "lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8" => -58_897_971,
      "abc" => 479_470_107
    }

    it "matches the Java murmur2 test vectors" do
      java_vectors.each do |input, expected|
        expect(PART::Murmur2.digest(input)).to be == expected
      end
    end

    # Computed with an independent hand-written Python port of Utils.murmur2 (which reproduces every Java
    # vector above); partitions are toPositive(h) % n.
    it "matches an independent reimplementation for more keys and partition counts" do
      cross_checked = {
        "" => [275_646_681, [0, 3, 9]],
        "a" => [-1_563_381_124, [1, 4, 4]],
        "key-0" => [29_210_041, [1, 1, 1]],
        "key-1" => [193_331_640, [0, 0, 0]],
        "key-2" => [852_269_702, [2, 2, 2]],
        "key-3" => [-1_839_136_101, [2, 5, 11]],
        "key-4" => [647_367_033, [0, 3, 9]],
        "user-42" => [1_459_644_460, [1, 4, 4]],
        "h\u00e9llo" => [614_509_002, [0, 0, 6]],
        "order-1000" => [1_995_156_302, [2, 2, 2]]
      }
      cross_checked.each do |key, (digest, partitions)|
        expect(PART::Murmur2.digest(key)).to be == digest
        expect([3, 6, 12].map {|n| PART::Murmur2.partition(key, n)}).to be == partitions
      end
    end

    it "hashes bytes, whatever the string encoding label" do
      expect(PART::Murmur2.digest("abc".b)).to be == 479_470_107
      expect(PART::Murmur2.digest("h\u00e9llo")).to be == PART::Murmur2.digest("h\u00e9llo".b)
    end
  end

  describe "Default" do
    def choose(partitioner, key: nil, count: 3, available: [0, 1, 2], topic: "t")
      partitioner.call(topic: topic, key: key, value: "v", partition_count: count, available_partitions: available)
    end

    it "is deterministic for keyed records and uses the total partition count" do
      partitioner = PART::Default.new
      expect(choose(partitioner, key: "key-3", count: 12, available: [0])).to be == 11
      expect(choose(partitioner, key: "key-3", count: 12, available: [0])).to be == 11
      expect(choose(partitioner, key: "key-1")).to be == 0
    end

    it "is stateless: it keeps no sticky partition of its own" do
      partitioner = PART::Default.new
      expect(partitioner.instance_variables).to be == []
      expect(choose(partitioner)).to be == choose(partitioner)
      expect(partitioner).not.to be(:respond_to?, :batch_sealed)
    end

    def stick(partitioner, sticky: nil, after: nil, **options)
      partitioner.call(topic: "t", key: nil, value: "v", partition_count: options.fetch(:count, 3),
        available_partitions: options.fetch(:available, [0, 1, 2]), sticky: sticky, after: after)
    end

    it "starts at the first available partition and returns an open sticky partition" do
      partitioner = PART::Default.new
      expect(stick(partitioner)).to be == 0
      expect(stick(partitioner, sticky: 2, after: 2)).to be == 2
    end

    it "rotates to the next available partition after the last one once the sticky batch is sealed" do
      partitioner = PART::Default.new
      expect(stick(partitioner, after: 0)).to be == 1
      expect(stick(partitioner, after: 1)).to be == 2
      expect(stick(partitioner, after: 2)).to be == 0
    end

    it "rotates over the available partitions only" do
      partitioner = PART::Default.new
      seen = []
      after = nil
      6.times {seen << (after = stick(partitioner, after: after, available: [0, 2]))}
      expect(seen).to be == [0, 2, 0, 2, 0, 2]
      expect(stick(PART::Default.new, available: [])).to be(:between?, 0, 2)
    end

    it "abandons a sticky partition that lost its leader" do
      partitioner = PART::Default.new
      expect(stick(partitioner, sticky: 0, after: 0, count: 2, available: [1])).to be == 1
      # partition 0 is back, but 1 is the sticky one until its batch is sealed
      expect(stick(partitioner, sticky: 1, after: 1, count: 2, available: [0, 1])).to be == 1
    end

    it "keeps the sticky partition while no partition at all has a leader" do
      expect(stick(PART::Default.new, sticky: 1, after: 1, count: 2, available: [])).to be == 1
    end

    it "ignores a sticky partition beyond the (shrunk) partition count" do
      expect(stick(PART::Default.new, sticky: 5, after: 5, count: 2, available: [0, 1])).to be == 0
    end

    it "works with a single partition" do
      partitioner = PART::Default.new
      expect(stick(partitioner, count: 1, available: [0])).to be == 0
      expect(stick(partitioner, after: 0, count: 1, available: [0])).to be == 0
    end

    it "does not take sticky/after into account for keyed records" do
      partitioner = PART::Default.new
      expect(partitioner.call(topic: "t", key: "key-3", partition_count: 12, available_partitions: [0], sticky: 4, after: 4)).to be == 11
    end
  end

  describe "RoundRobin" do
    it "cycles over the available partitions ignoring the key" do
      partitioner = PART::RoundRobin.new
      picks = 6.times.map {partitioner.call(topic: "t", key: "same", partition_count: 4, available_partitions: [0, 1, 3])}
      expect(picks).to be == [0, 1, 3, 0, 1, 3]
    end
  end

  describe "Manual" do
    it "refuses to choose" do
      expect {PART::Manual.new.call(topic: "t", key: nil, value: nil, partition_count: 3, available_partitions: [0])}
        .to raise_exception(ArgumentError, message: be(:include?, "pass partition:"))
    end
  end
end
