# frozen_string_literal: true

require "async/kafka"

ACC = Async::Kafka::Producer::Accumulator unless defined?(ACC)

def acc_build(leaders: {["t", 0] => 1, ["t", 1] => 1, ["t", 2] => 2}, **options)
  now = options.delete(:now) || [0.0]
  accumulator = ACC.new(max_batch_bytes: 1000, linger: 0.5, max_records: 100, max_bytes: 100_000,
    delivery_timeout: 10, compression: :none, clock: -> {now[0]}, wake: -> {}, leader_lookup: ->(t, p) {leaders[[t, p]]},
    **options)
  [accumulator, now, leaders]
end

def acc_entry(topic, partition, value = "v", key: nil)
  record = Async::Kafka::Record.new(key: key, value: value, headers: [], timestamp: 1)
  size = ACC.record_size(key, value, [])
  handle = Async::Kafka::DeliveryHandle.new(topic, partition)
  Async::Kafka::Producer::Entry.new(nil, topic, partition, record, size, handle, nil)
end

def acc_add(accumulator, topic, partition, value = "v", **options)
  entry = acc_entry(topic, partition, value, **options)
  accumulator.reserve(entry.size) {}
  accumulator.append(entry)
  entry
end

def acc_drain(accumulator, node, now, **options)
  accumulator.drain(node, now: now, max_bytes: 1_000_000, partition_limit: 1, **options)
end

describe "Async::Kafka::Producer::Accumulator" do
  it "estimates record sizes as an upper bound of the encoded size" do
    random = Random.new(42)
    200.times do
      key = random.rand < 0.3 ? nil : random.bytes(random.rand(0..300))
      value = random.rand < 0.2 ? nil : random.bytes(random.rand(0..3000))
      headers = random.rand(0..3).times.map {["h" * random.rand(1..40), random.rand < 0.3 ? nil : random.bytes(random.rand(0..100))]}
      record = Async::Kafka::Record.new(key: key, value: value, headers: headers, timestamp: 1_700_000_000_000 + random.rand(10_000))
      size = ACC.record_size(key, value, headers)
      encoded = Async::Kafka::RecordBatch.build([record]).bytesize
      expect(encoded - Async::Kafka::Producer::Batch::OVERHEAD).to be <= size
      # and it is not wildly pessimistic
      expect(size - (encoded - Async::Kafka::Producer::Batch::OVERHEAD)).to be <= 16
    end
  end

  it "seals a batch when the next record would not fit, and drains each partition's head only" do
    accumulator, now = acc_build(max_batch_bytes: 400)
    entries = 5.times.map {|i| acc_add(accumulator, "t", 0, "x" * 100)}
    now[0] = 1.0
    batch = acc_drain(accumulator, 1, now[0]).first
    expect(batch.entries).to be == entries.first(2)
    expect(batch.bytes).to be <= 400
    expect(acc_drain(accumulator, 1, now[0])).to be == [] # one in flight per partition
    accumulator.inflight_done(batch)
    expect(acc_drain(accumulator, 1, now[0]).first.entries).to be == entries[2, 2]
  end

  it "waits for the linger time before sending an open batch but sends sealed ones at once" do
    accumulator, now = acc_build(max_batch_bytes: 300)
    acc_add(accumulator, "t", 0, "x" * 200)
    expect(acc_drain(accumulator, 1, 0.1)).to be == []
    expect(acc_drain(accumulator, 1, 0.5).size).to be == 1
    acc_add(accumulator, "t", 1, "x" * 200)
    acc_add(accumulator, "t", 1, "x" * 200) # seals the first
    expect(acc_drain(accumulator, 1, 0.0).first.entries.size).to be == 1
  end

  it "groups by leader and respects the request byte limit (a first big batch always goes)" do
    accumulator, now = acc_build(max_batch_bytes: 300)
    acc_add(accumulator, "t", 0, "x" * 200)
    acc_add(accumulator, "t", 1, "x" * 200)
    acc_add(accumulator, "t", 2, "x" * 200)
    accumulator.seal_all
    expect(acc_drain(accumulator, 2, 0).map(&:partition)).to be == [2]
    one = accumulator.drain(1, now: 0, max_bytes: 100, partition_limit: 1)
    expect(one.size).to be == 1 # the second would exceed 100 bytes
    expect(accumulator.inflight_batches).to be == 2
  end

  it "puts a requeued batch back ahead of newer ones and holds the partition during its backoff" do
    accumulator, now = acc_build(max_batch_bytes: 300)
    3.times {|i| acc_add(accumulator, "t", 0, "#{i}" * 200)}
    accumulator.seal_all
    first = acc_drain(accumulator, 1, 1.0, ).first
    first.retry_at = 5.0
    accumulator.requeue(first)
    expect(acc_drain(accumulator, 1, 2.0)).to be == [] # backoff holds back the later batches too
    expect(accumulator.next_deadline(2.0)).to be == 5.0
    again = acc_drain(accumulator, 1, 5.0).first
    expect(again).to be_equal(first)
  end

  it "keeps send order when several in-flight batches are requeued in any order" do
    accumulator, = acc_build(max_batch_bytes: 300)
    4.times {|i| acc_add(accumulator, "t", 0, "#{i}" * 200)}
    accumulator.seal_all
    sent = []
    4.times do
      batch = accumulator.drain(1, now: 0, max_bytes: 10_000, partition_limit: 5).first
      sent << batch
    end
    sent.shuffle(random: Random.new(1)).each {|b| accumulator.requeue(b)}
    again = 4.times.map {accumulator.drain(1, now: 0, max_bytes: 10_000, partition_limit: 5).first}
    expect(again).to be == sent
  end

  it "assigns sequences in drain order, never changes them on retry and renumbers after a reset" do
    accumulator, = acc_build(max_batch_bytes: 300)
    identity = Struct.new(:id, :epoch).new(77, 3)
    5.times {|i| acc_add(accumulator, "t", 0, "#{i}" * 200)}
    accumulator.seal_all
    accumulator.send(:queue_for, "t", 0).established = true # allow several batches in flight
    batches = 3.times.map {accumulator.drain(1, now: 0, max_bytes: 10_000, partition_limit: 5, identity: identity).first}
    expect(batches.map(&:base_sequence)).to be == [0, 1, 2]
    expect(batches.map(&:producer_id).uniq).to be == [77]
    bytes = batches.map(&:encoded)
    batches.each {|b| accumulator.requeue(b)}
    again = 3.times.map {accumulator.drain(1, now: 0, max_bytes: 10_000, partition_limit: 5, identity: identity).first}
    expect(again.map(&:encoded)).to be == bytes
    expect(accumulator.queue_of(again.first).next_sequence).to be == 3

    again.each {|b| accumulator.requeue(b)}
    accumulator.reset_sequences
    expect(accumulator.send(:queue_for, "t", 0).established).to be == false
    accumulator.send(:queue_for, "t", 0).established = true
    identity2 = Struct.new(:id, :epoch).new(88, 0)
    renumbered = 5.times.map {accumulator.drain(1, now: 0, max_bytes: 10_000, partition_limit: 5, identity: identity2).first}
    expect(renumbered.map(&:base_sequence)).to be == [0, 1, 2, 3, 4]
    expect(renumbered.map(&:producer_id).uniq).to be == [88]
    expect(renumbered.map(&:serial)).to be == renumbered.map(&:serial).sort
  end

  it "expires unsent batches after the delivery timeout and reports the next time-driven moment" do
    accumulator, now = acc_build
    acc_add(accumulator, "t", 0)
    expect(accumulator.next_deadline(0.0)).to be == 0.5 # the linger
    expect(accumulator.next_deadline(0.5)).to be == 10.0 # only the future counts
    expired = []
    accumulator.expire(9.9) {|b| expired << b}
    expect(expired).to be == []
    accumulator.expire(10.0) {|b| expired << b}
    expect(expired.size).to be == 1
    accumulator.settle_batch(expired.first, error: RuntimeError.new("late"))
    expect(accumulator.buffered_records).to be == 0
    expect(accumulator.next_deadline(10.0)).to be == nil
  end

  it "frees buffer room when records settle, whether delivered or failed" do
    accumulator, = acc_build
    entries = 3.times.map {acc_add(accumulator, "t", 0, "x" * 50)}
    expect(accumulator.buffered_records).to be == 3
    expect(accumulator.buffered_bytes).to be == entries.sum(&:size)
    batch = acc_drain(accumulator, 1, 1.0).first
    accumulator.inflight_done(batch)
    accumulator.settle_batch(batch) do |entry, index|
      Async::Kafka::DeliveryReport.new(topic: "t", partition: 0, offset: index, timestamp: 1)
    end
    expect(accumulator.buffered_records).to be == 0
    expect(accumulator.buffered_bytes).to be == 0
    expect(entries.map {|e| e.handle.report.offset}).to be == [0, 1, 2]
    expect(accumulator.pending?).to be == false
  end

  it "fail_all settles open, ready and in-flight records alike" do
    accumulator, = acc_build(max_batch_bytes: 300)
    entries = 4.times.map {|i| acc_add(accumulator, "t", 0, "#{i}" * 200)}
    acc_drain(accumulator, 1, 1.0) # one in flight, two sealed, one open
    accumulator.fail_all(Async::Kafka::ProducerClosedError.new("bye"))
    expect(entries.map {|e| e.handle.error.class}.uniq).to be == [Async::Kafka::ProducerClosedError]
    expect(entries.map {|e| e.handle.error.object_id}.uniq.size).to be == 4
    expect(accumulator.buffered_records).to be == 0
    expect(accumulator.inflight_batches).to be == 0
  end

  it "moves queues between leaders and ignores leaderless ones when draining" do
    leaders = {["t", 0] => 1}
    accumulator, = acc_build(leaders: leaders)
    acc_add(accumulator, "t", 0, "a")
    acc_add(accumulator, "t", 1, "b")
    accumulator.seal_all
    expect(accumulator.leaderless_topics).to be == ["t"]
    expect(acc_drain(accumulator, 1, 1.0).map(&:partition)).to be == [0]
    leaders[["t", 1]] = 2
    accumulator.assign_leaders
    expect(accumulator.leaderless_topics).to be == []
    expect(acc_drain(accumulator, 2, 1.0).map(&:partition)).to be == [1]
  end
end

describe "Async::Kafka::Producer::Accumulator request size with expanding compression" do
  # Incompressible values: the gzip encoding of each batch is larger than its size estimate.
  def expanding_setup
    random = Random.new(7)
    values = [random.bytes(400).freeze, random.bytes(400).freeze]
    accumulator, = acc_build(compression: :gzip, max_batch_bytes: 100_000)
    values.each_with_index {|value, partition| acc_add(accumulator, "t", partition, value)}
    accumulator.seal_all
    estimate = Async::Kafka::Producer::Batch::OVERHEAD + ACC.record_size(nil, values[0], [])
    encoded = values.map do |value|
      Async::Kafka::RecordBatch.build([Async::Kafka::Record.new(key: nil, value: value, headers: [], timestamp: 1)],
        compression: :gzip).bytesize
    end
    expect(encoded.min).to be > estimate # the precondition of the scenario
    [accumulator, encoded, estimate]
  end

  it "does not send a second batch whose encoded size would exceed max_bytes although its estimate fits" do
    accumulator, encoded, estimate = expanding_setup
    limit = encoded[0] + estimate # the estimate-based admission of the second batch would pass
    batches = accumulator.drain(1, now: 1.0, max_bytes: limit, partition_limit: 1)
    expect(batches.map(&:partition)).to be == [0]
    expect(batches.sum {|b| b.encoded.bytesize}).to be <= limit
    accumulator.inflight_done(batches.first)
    expect(accumulator.drain(1, now: 1.0, max_bytes: limit, partition_limit: 1).map(&:partition)).to be == [1] # deferred, not lost
  end

  it "keeps one batch in flight per idempotent partition until one is acknowledged, then up to partition_limit" do
    accumulator, = acc_build(max_batch_bytes: 300)
    identity = Struct.new(:id, :epoch).new(77, 3)
    5.times {|i| acc_add(accumulator, "t", 0, "#{i}" * 200)}
    accumulator.seal_all
    drain = -> {accumulator.drain(1, now: 0, max_bytes: 10_000, partition_limit: 5, identity: identity)}
    first = drain.call
    expect(first.map(&:base_sequence)).to be == [0]
    expect(drain.call).to be == [] # nothing acknowledged yet: the broker may not know the producer id
    queue = accumulator.queue_of(first.first)
    queue.established = true # what Sender#delivered does
    expect(4.times.flat_map {drain.call}.map(&:base_sequence)).to be == [1, 2, 3, 4]
  end

  it "gives back the sequence of a deferred batch" do
    accumulator, encoded, estimate = expanding_setup
    identity = Async::Kafka::Producer::Idempotence.new(true).tap {|i| i.install(7, 0)}
    first = accumulator.drain(1, now: 1.0, max_bytes: encoded[0] + estimate, partition_limit: 5, identity: identity)
    expect(first.map(&:partition)).to be == [0]
    expect(accumulator.queue_of(first.first).next_sequence).to be == 1
    second = accumulator.drain(1, now: 1.0, max_bytes: 1_000_000, partition_limit: 5, identity: identity)
    expect(second.map(&:partition)).to be == [1]
    expect([second.first.base_sequence, accumulator.queue_of(second.first).next_sequence]).to be == [0, 1]
  end

  it "still sends a first batch that alone exceeds max_bytes" do
    accumulator, = expanding_setup
    expect(accumulator.drain(1, now: 1.0, max_bytes: 10, partition_limit: 1).size).to be == 1
  end
end

describe "Async::Kafka::Producer::Accumulator on_batch_sealed (internal sticky-partitioner callback)" do
  def notifying_accumulator(**options)
    notices = []
    accumulator, now = acc_build(on_batch_sealed: ->(topic, partition) {notices << [topic, partition]}, **options)
    [accumulator, now, notices]
  end

  it "calls the callback inline when a batch is sealed by size or seal_all" do
    accumulator, now, notices = notifying_accumulator(max_batch_bytes: 400)
    4.times {acc_add(accumulator, "t", 0, "x" * 100)} # the fourth record seals the first batch
    expect(notices).to be == [["t", 0]]
    acc_add(accumulator, "t", 1, "y")
    accumulator.seal_all
    expect(notices.sort).to be == [["t", 0], ["t", 0], ["t", 1]]
  end

  it "calls the callback inline for a batch sealed by its linger inside drain" do
    accumulator, now, notices = notifying_accumulator
    acc_add(accumulator, "t", 0, "x")
    now[0] = 1.0 # linger (0.5) is over
    expect(acc_drain(accumulator, 1, now[0]).size).to be == 1
    expect(notices).to be == [["t", 0]]
  end

  it "logs and ignores a raising callback: the batch stays sealed and queued" do
    logged = []
    logger = Object.new
    logger.define_singleton_method(:warn) {|*args| logged << args}
    accumulator, = acc_build(on_batch_sealed: ->(*) {raise "callback failure"}, logger: logger)
    acc_add(accumulator, "t", 0, "x")
    expect {accumulator.seal_all}.not.to raise_exception
    expect(accumulator.pending?).to be == true
    expect(logged.any? {|args| args.last.is_a?(RuntimeError)}).to be == true
  end

  it "works without a callback" do
    accumulator, = acc_build
    acc_add(accumulator, "t", 0, "x")
    expect {accumulator.seal_all}.not.to raise_exception
  end
end

describe "Async::Kafka::Producer::Sender acknowledgements" do
  PartitionResult = Struct.new(:error_code, :base_offset, :log_append_time_ms, :error_message) unless defined?(PartitionResult)

  def sender_setup
    accumulator, now = acc_build(max_batch_bytes: 300)
    identity = Async::Kafka::Producer::Idempotence.new(true).tap {|i| i.install(7, 0)}
    resets = []
    producer = Object.new
    producer.define_singleton_method(:accumulator) {accumulator}
    producer.define_singleton_method(:idempotence) {identity}
    producer.define_singleton_method(:wake) {}
    producer.define_singleton_method(:retries) {1000}
    producer.define_singleton_method(:retry_backoff) {0.01}
    producer.define_singleton_method(:retry_backoff_max) {0.01}
    producer.define_singleton_method(:random) {Random.new(1)}
    producer.define_singleton_method(:clock) {-> {now[0]}}
    producer.define_singleton_method(:reset_producer_id) {|error| resets << error}
    producer.define_singleton_method(:request_refresh) {|*, **| nil}
    [accumulator, identity, Async::Kafka::Producer::Sender.new(producer, 1), resets]
  end

  def sequenced_batches(accumulator, identity, count)
    (count + 1).times {acc_add(accumulator, "t", 0, "x" * 200)} # each record seals the previous batch
    accumulator.seal_all
    accumulator.send(:queue_for, "t", 0).established = true
    count.times.map {accumulator.drain(1, now: 1.0, max_bytes: 1_000_000, partition_limit: 50, identity: identity).first}
  end

  it "does not move acked_sequence backwards when an older retried batch is acknowledged as a duplicate" do
    accumulator, identity, sender, = sender_setup
    older, newer = sequenced_batches(accumulator, identity, 2)
    queue = accumulator.queue_of(older)
    sender.send(:delivered, newer, 10, -1)
    expect(queue.acked_sequence).to be == newer.end_sequence
    sender.send(:handle_partition, older, PartitionResult.new(46, -1, -1, nil)) # DUPLICATE_SEQUENCE_NUMBER
    expect(queue.acked_sequence).to be == newer.end_sequence
  end

  it "still advances acked_sequence for acknowledgements in order, also across the sequence wrap-around" do
    accumulator, identity, sender, = sender_setup
    first, second = sequenced_batches(accumulator, identity, 2)
    queue = accumulator.queue_of(first)
    sender.send(:delivered, first, 0, -1)
    expect(queue.acked_sequence).to be == first.end_sequence
    sender.send(:delivered, second, 1, -1)
    expect(queue.acked_sequence).to be == second.end_sequence
    expect(Async::Kafka::Producer::Sequence.later?(1, 2**31 - 1)).to be == true
    expect(Async::Kafka::Producer::Sequence.later?(2**31 - 1, 1)).to be == false
    expect(Async::Kafka::Producer::Sequence.later?(5, 5)).to be == false
  end

  it "resets the producer id for a genuine out-of-order error after a duplicate ack of an older batch" do
    accumulator, identity, sender, resets = sender_setup
    older, newer, third = sequenced_batches(accumulator, identity, 3)
    queue = accumulator.queue_of(older)
    sender.send(:delivered, newer, 10, -1)
    sender.send(:handle_partition, older, PartitionResult.new(46, -1, -1, nil))
    queue.inflight.delete(older)
    queue.inflight.delete(newer)
    expect(third.base_sequence).to be == newer.end_sequence
    sender.send(:handle_partition, third, PartitionResult.new(45, -1, -1, nil)) # OUT_OF_ORDER_SEQUENCE_NUMBER
    expect(resets.size).to be == 1
  end
end
