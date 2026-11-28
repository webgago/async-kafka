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

    it "keeps keyless records on one partition until the batch is sealed, then rotates" do
      partitioner = PART::Default.new
      first = choose(partitioner)
      5.times {expect(choose(partitioner)).to be == first}
      partitioner.batch_sealed("t", first)
      second = choose(partitioner)
      expect(second).not.to be == first
      partitioner.batch_sealed("t", first) # a stale notification must not rotate
      expect(choose(partitioner)).to be == second
      partitioner.batch_sealed("t", second)
      third = choose(partitioner)
      partitioner.batch_sealed("t", third)
      expect([first, second, third].sort).to be == [0, 1, 2]
      expect(choose(partitioner)).to be == first
    end

    it "keeps sticky state per topic" do
      partitioner = PART::Default.new
      a = choose(partitioner, topic: "a")
      partitioner.batch_sealed("b", a)
      expect(choose(partitioner, topic: "a")).to be == a
    end

    it "avoids partitions without a leader, but still answers when none has one" do
      partitioner = PART::Default.new
      seen = []
      6.times do
        seen << choose(partitioner, available: [0, 2])
        partitioner.batch_sealed("t", seen.last)
      end
      expect(seen.uniq.sort).to be == [0, 2]
      expect(choose(PART::Default.new, available: [])).to be(:between?, 0, 2)
    end

    it "abandons a sticky partition that lost its leader" do
      partitioner = PART::Default.new
      expect(choose(partitioner, count: 2, available: [0, 1])).to be == 0
      expect(choose(partitioner, count: 2, available: [0, 1])).to be == 0
      # partition 0 lost its leader: only 1 can take records, and the choice sticks to it from now on
      expect(choose(partitioner, count: 2, available: [1])).to be == 1
      expect(choose(partitioner, count: 2, available: [1])).to be == 1
      # partition 0 is back, but 1 is still the sticky one until its batch is sealed
      expect(choose(partitioner, count: 2, available: [0, 1])).to be == 1
    end

    it "keeps the sticky partition while no partition at all has a leader" do
      partitioner = PART::Default.new
      sticky = choose(partitioner, count: 2, available: [0, 1])
      expect(choose(partitioner, count: 2, available: [])).to be == sticky
    end

    it "works with a single partition" do
      partitioner = PART::Default.new
      3.times do
        expect(choose(partitioner, count: 1, available: [0])).to be == 0
        partitioner.batch_sealed("t", 0)
      end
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
