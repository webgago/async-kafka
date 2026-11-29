# frozen_string_literal: true

require "async/kafka"

ACC = Async::Kafka::Producer::Accumulator unless defined?(ACC)

def acc_build(leaders: {["t", 0] => 1, ["t", 1] => 1, ["t", 2] => 2}, **options)
  now = options.delete(:now) || [0.0]
  accumulator = ACC.new(max_batch_bytes: 1000, linger: 0.5, max_records: 100, max_bytes: 100_000,
    delivery_timeout: 10, compression: :none, clock: -> {now[0]}, wake: -> {}, leader_lookup: ->(t, p) {leaders[[t, p]]},
    **options)
  [accumulator, now, leaders]
end unless respond_to?(:acc_build, true)

def acc_entry(topic, partition, value = "v", key: nil)
  record = Async::Kafka::Record.new(key: key, value: value, headers: [], timestamp: 1)
  size = ACC.record_size(key, value, [])
  handle = Async::Kafka::DeliveryHandle.new(topic, partition)
  Async::Kafka::Producer::Entry.new(nil, topic, partition, record, size, handle, nil)
end unless respond_to?(:acc_entry, true)

def acc_add(accumulator, topic, partition, value = "v", **options)
  entry = acc_entry(topic, partition, value, **options)
  accumulator.reserve(entry.size) {}
  accumulator.append(entry)
  entry
end unless respond_to?(:acc_add, true)

def acc_drain(accumulator, node, now, **options)
  accumulator.drain(node, now: now, max_bytes: 1_000_000, partition_limit: 1, **options)
end unless respond_to?(:acc_drain, true)

HEAP = Async::Kafka::Producer::TimerHeap unless defined?(HEAP)

# What the Accumulator answered before it kept heaps: a scan over every queue.
def scan_next_deadline(accumulator, now, linger:, delivery_timeout:)
  best = nil
  earliest = ->(time) {best = time if time > now && (best.nil? || time < best)}
  accumulator.instance_variable_get(:@queues).each_value do |queue|
    head = queue.ready.first
    if head
      earliest.call(head.retry_at)
      earliest.call(head.created_at + delivery_timeout)
    end
    if (open = queue.open)
      earliest.call(open.created_at + linger) if head.nil?
      earliest.call(open.created_at + delivery_timeout)
    end
  end
  best
end

def scan_expired(accumulator, now, delivery_timeout:)
  accumulator.instance_variable_get(:@queues).each_value.flat_map do |queue|
    [queue.open, *queue.ready].compact.select {|batch| now - batch.created_at >= delivery_timeout}
  end
end

describe "Async::Kafka::Producer::TimerHeap" do
  it "pops in time order, whatever the push order, and never compares the owners" do
    random = Random.new(7)
    heap = HEAP.new
    times = 200.times.map {random.rand(1000.0)}
    times.each {|time| heap.push(time, Object.new)} # Objects cannot be compared: a tie must not reach them
    heap.push(times.first, Object.new)
    expect(heap.peek[0]).to be == times.min
    popped = []
    popped << heap.pop[0] until heap.empty?
    expect(popped).to be == (times + [times.first]).sort
    expect(heap.pop).to be == nil
  end

  it "rebuilds from arbitrary pairs" do
    heap = HEAP.new
    heap.rebuild([[5.0, :a], [1.0, :b], [3.0, :c], [2.0, :d]])
    expect(5.times.map {heap.pop&.first}).to be == [1.0, 2.0, 3.0, 5.0, nil]
  end
end

describe "Async::Kafka::Producer::Accumulator deadlines and leaderless queues" do
  it "answers expire and next_deadline like a scan over all queues, through random appends, drains, retries and expiries" do
    random = Random.new(2024)
    [1, 2, 3].each do |seed|
      random = Random.new(seed)
      leaders = Hash.new {|hash, key| hash[key] = (key[1] % 5 == 4 ? nil : 1 + key[1] % 2)}
      accumulator, now = acc_build(leaders: leaders, max_batch_bytes: 400, max_records: 10_000, max_bytes: 10**9)
      inflight = []
      time = 0.0
      400.times do
        time += random.rand < 0.3 ? random.rand(0.0..2.0) : random.rand(0.0..0.05)
        now[0] = time
        case random.rand(10)
        when 0..4
          acc_add(accumulator, "t#{random.rand(2)}", random.rand(12), "x" * random.rand(1..150))
        when 5
          accumulator.seal_all
        when 6, 7
          [1, 2].each do |node|
            inflight.concat(accumulator.drain(node, now: time, max_bytes: 1_000, partition_limit: 2))
          end
        when 8
          unless inflight.empty?
            batch = inflight.delete_at(random.rand(inflight.size))
            batch.attempts += 1
            batch.retry_at = time + random.rand(0.0..3.0)
            accumulator.requeue(batch)
          end
        when 9
          unless inflight.empty?
            batch = inflight.delete_at(random.rand(inflight.size))
            accumulator.inflight_done(batch)
            accumulator.settle_batch(batch) {|entry, i| Async::Kafka::DeliveryReport.new(topic: "t", partition: 0, offset: i, timestamp: 1)}
          end
        end
        want = scan_expired(accumulator, time, delivery_timeout: 10)
        got = []
        accumulator.expire(time) do |batch|
          got << batch
          accumulator.settle_batch(batch, error: RuntimeError.new("late"))
        end
        expect(got.sort_by(&:object_id)).to be == want.sort_by(&:object_id)
        expect(accumulator.next_deadline(time)).to be == scan_next_deadline(accumulator, time, linger: 0.5, delivery_timeout: 10)
      end
      expect(accumulator.leaderless_topics.sort).to be == accumulator.instance_variable_get(:@queues).each_value
        .select {|q| q.leader.nil? && !q.idle?}.map(&:topic).uniq.sort
    end
  end

  it "does not let the heaps grow without bound when batches come and go" do
    accumulator, now = acc_build(max_batch_bytes: 300, max_records: 10**9, max_bytes: 10**12)
    500.times do |i|
      now[0] = i * 0.001
      acc_add(accumulator, "t", 0, "x" * 200)
      acc_add(accumulator, "t", 0, "x" * 200) # seals the first one
      batch = acc_drain(accumulator, 1, now[0]).first
      accumulator.inflight_done(batch)
      accumulator.settle_batch(batch) {|entry, index| Async::Kafka::DeliveryReport.new(topic: "t", partition: 0, offset: index, timestamp: 1)}
    end
    expect(accumulator.instance_variable_get(:@expiry).size).to be <= 2 * accumulator.queue_count + 256
    expect(accumulator.instance_variable_get(:@timers).size).to be <= 2 * accumulator.queue_count + 256
  end

  it "reports leaderless topics from a set that follows leader changes and new queues" do
    leaders = {["a", 0] => 1}
    accumulator, = acc_build(leaders: leaders)
    acc_add(accumulator, "a", 0)
    acc_add(accumulator, "b", 0)
    acc_add(accumulator, "c", 3)
    expect(accumulator.leaderless_topics.sort).to be == %w[b c]
    leaders[["b", 0]] = 2
    accumulator.assign_leaders
    expect(accumulator.leaderless_topics).to be == ["c"]
    leaders.delete(["b", 0]) # the leader is gone again
    leaders[["b", 0]] = nil
    accumulator.assign_leaders
    expect(accumulator.leaderless_topics.sort).to be == %w[b c]
    failed = []
    accumulator.expire_leaderless(["b"]) {|batch| failed << batch.topic}
    expect(failed).to be == ["b"]
    expect(accumulator.leaderless_topics).to be == ["c"] # b has nothing waiting any more
  end
end

describe "Async::Kafka::Producer::Accumulator idle queue eviction" do
  it "drops idle queues after the ttl, keeps busy ones, and a partition written again works" do
    accumulator, now = acc_build
    acc_add(accumulator, "t", 0)
    acc_add(accumulator, "t", 1)
    accumulator.seal_all
    batch = acc_drain(accumulator, 1, 1.0).first # t-0 in flight, t-1 sent too: both busy
    expect(accumulator.evict_idle(1000.0, 10)).to be == []
    expect(accumulator.queue_count).to be == 2
    accumulator.inflight_done(batch)
    accumulator.settle_batch(batch) {|entry, index| Async::Kafka::DeliveryReport.new(topic: "t", partition: 0, offset: index, timestamp: 1)}
    now[0] = 5000.0
    expect(accumulator.evict_idle(5000.0, 10)).to be == [["t", batch.partition]] # the other batch is still in flight
    expect(accumulator.queue_count).to be == 1
    entry = acc_add(accumulator, "t", batch.partition, "again")
    accumulator.seal_all
    expect(acc_drain(accumulator, 1, 5001.0).first.entries).to be == [entry]
  end

  it "never evicts a queue that has records open, queued or in flight" do
    accumulator, = acc_build
    acc_add(accumulator, "t", 0) # open
    expect(accumulator.evict_idle(10_000.0, 1)).to be == []
    accumulator.seal_all
    expect(accumulator.evict_idle(20_000.0, 1)).to be == [] # ready
    batch = acc_drain(accumulator, 1, 30_000.0).first
    expect(accumulator.evict_idle(40_000.0, 1)).to be == [] # in flight
    accumulator.inflight_done(batch)
    accumulator.settle_batch(batch) {|entry, index| Async::Kafka::DeliveryReport.new(topic: "t", partition: 0, offset: index, timestamp: 1)}
    expect(accumulator.evict_idle(50_000.0, 1)).to be == [["t", 0]]
  end

  it "keeps the sequence numbers of an evicted partition, and forgets them when the producer id is reset" do
    accumulator, = acc_build
    identity = Struct.new(:id, :epoch).new(7, 0)
    3.times do |i|
      acc_add(accumulator, "t", 0, "v#{i}")
      accumulator.seal_all
      batch = accumulator.drain(1, now: 1.0, max_bytes: 10_000, partition_limit: 1, identity: identity).first
      expect(batch.base_sequence).to be == i
      queue = accumulator.queue_of(batch)
      queue.acked_sequence = batch.end_sequence
      accumulator.inflight_done(batch)
      accumulator.settle_batch(batch) {|entry, index| Async::Kafka::DeliveryReport.new(topic: "t", partition: 0, offset: i, timestamp: 1)}
    end
    expect(accumulator.evict_idle(100_000.0, 1)).to be == [["t", 0]]
    acc_add(accumulator, "t", 0, "next")
    accumulator.seal_all
    batch = accumulator.drain(1, now: 1.0, max_bytes: 10_000, partition_limit: 1, identity: identity).first
    expect(batch.base_sequence).to be == 3 # the broker expects 3 next, not 0
    expect(accumulator.queue_of(batch).acked_sequence).to be == 3

    accumulator.inflight_done(batch)
    accumulator.settle_batch(batch) {|entry, index| Async::Kafka::DeliveryReport.new(topic: "t", partition: 0, offset: 3, timestamp: 1)}
    expect(accumulator.evict_idle(200_000.0, 1)).to be == [["t", 0]]
    accumulator.reset_sequences # a new producer id: everything starts at 0
    acc_add(accumulator, "t", 0, "fresh")
    accumulator.seal_all
    again = accumulator.drain(1, now: 1.0, max_bytes: 10_000, partition_limit: 1, identity: identity).first
    expect(again.base_sequence).to be == 0
  end
end
