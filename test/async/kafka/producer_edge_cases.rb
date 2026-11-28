# frozen_string_literal: true

require_relative "producer_support"

# Two brokers on one directory: node 1 is the bootstrap broker, node 2 leads the only partition, so the
# first ApiVersions handshake on node 2 is the one of the Produce connection.
def pe_two_brokers(**producer_options)
  directory = FakeBroker::Directory.new({"t" => [2]})
  FakeBroker.run(directory: directory, node_id: 1) do |one, task|
    two = FakeBroker.new(node_id: 2, directory: directory).start(task)
    producer = PK::Producer.new(bootstrap_servers: one.address, **pt_options(**producer_options))
    begin
      yield producer, one, two
    ensure
      producer.close(flush: false)
      two.stop
    end
  end
end

describe "Async::Kafka::Producer input edge cases" do
  it "rejects a header key that cannot be transcoded to UTF-8 for this call only" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
      bad = "k\xFF".dup.force_encoding("US-ASCII")
      expect(pt_outcome {producer.produce("t", "bad", headers: {bad => "v"})}).to be_a(ArgumentError)
      expect(pt_outcome {producer.produce("t", "good").wait(timeout: 3)}).to be_a(PK::DeliveryReport)
    end
  end

  it "sends header keys of other encodings as UTF-8" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
      key = "caf\xE9".dup.force_encoding("ISO-8859-1")
      producer.produce("t", "v", headers: {key => "x"}).wait(timeout: 3)
      record = pt_log(broker, "t", 0).first
      expect(record.headers.map {|k, _| k.b}).to be == ["caf".b + "\xC3\xA9".b]
    end
  end

  it "counts a header key at its UTF-8 size, so a key that expands is held to max_message_bytes" do
    pt_run(topics: {"t" => 1}, idempotent: false, max_message_bytes: 1000) do |producer, broker|
      expanding = ("\xE9" * 600).dup.force_encoding("ISO-8859-1") # 600 bytes here, 1200 once sent as UTF-8
      expect(pt_outcome {producer.produce("t", "v", headers: {expanding => "v"})}).to be_a(PK::MessageTooLargeError)
    end
  end

  it "rejects a timestamp outside 0..2**63-1 for this call only" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
      [2**63, -1, Time.at(-5)].each do |timestamp|
        expect(pt_outcome {producer.produce("t", "bad", timestamp: timestamp)}).to be_a(ArgumentError)
      end
      expect(pt_outcome {producer.produce("t", "good").wait(timeout: 3)}).to be_a(PK::DeliveryReport)
      expect(pt_outcome {producer.produce("t", "epoch", timestamp: 0).wait(timeout: 3)}).to be_a(PK::DeliveryReport)
    end
  end

  it "refuses a record larger than max_buffered_bytes instead of exceeding the buffer bound" do
    pt_run(topics: {"t" => 1}, idempotent: false, max_buffered_bytes: 1000) do |producer, broker|
      expect(pt_outcome {producer.produce("t", "x" * 2000)}).to be_a(PK::MessageTooLargeError)
      expect(producer.buffered_bytes).to be == 0
      expect(pt_outcome {producer.produce("t", "x" * 100).wait(timeout: 3)}).to be_a(PK::DeliveryReport)
    end
  end
end

describe "Async::Kafka::Producer close during produce" do
  it "does not append to a producer that was closed while the partitioner was suspended" do
    entered = Async::Condition.new
    gate = Async::Condition.new
    partitioner = lambda do |topic:, key:, value:, partition_count:, available_partitions:|
      entered.signal
      gate.wait
      0
    end
    pt_run(topics: {"t" => 1}, idempotent: false, partitioner: partitioner) do |producer, broker, task|
      late = task.async {pt_outcome {producer.produce("t", "late")}}
      entered.wait
      producer.close(flush: false)
      gate.signal
      result = late.wait
      settled = result.is_a?(StandardError) ? result : pt_outcome {result.wait(timeout: 0.5)}
      expect(settled).to be_a(PK::ProducerClosedError)
      expect(producer.buffered_records).to be == 0
    end
  end

  it "does not leave a record registered on a producer closed while the batch_sealed hook was suspended" do
    gate = Async::Condition.new
    hook_calls = 0
    gated = true
    partitioner = Object.new
    partitioner.define_singleton_method(:call) {|**| 0}
    partitioner.define_singleton_method(:batch_sealed) do |_topic, _partition|
      hook_calls += 1
      gate.wait if gated
    end
    pt_run(topics: {"t" => 1}, idempotent: false, partitioner: partitioner, max_batch_bytes: 300, linger: 10,
      delivery_timeout: 60, request_timeout: 1) do |producer, _broker, task|
      producer.produce("t", "a" * 150)
      second = task.async {pt_outcome {producer.produce("t", "b" * 150)}} # seals the first batch -> hook suspends
      expect(pt_until {hook_calls >= 1}).to be == true
      producer.close(flush: false)
      gated = false
      gate.signal
      result = second.wait
      settled = result.is_a?(StandardError) ? result : pt_outcome {result.wait(timeout: 0.5)}
      expect(hook_calls).to be >= 1
      expect(settled).to be_a(PK::ProducerClosedError)
      expect(producer.buffered_records).to be == 0
    end
  end

  it "logs and ignores a raising batch_sealed hook: produce succeeds, delivers once and releases the reservation once" do
    partitioner = Object.new
    partitioner.define_singleton_method(:call) {|**| 0}
    partitioner.define_singleton_method(:batch_sealed) {|_topic, _partition| raise "hook failure"}
    logged = []
    logger = Object.new
    logger.define_singleton_method(:warn) {|*args| logged << args}
    logger.define_singleton_method(:info) {|*| nil}
    pt_run(topics: {"t" => 1}, idempotent: false, partitioner: partitioner, logger: logger, max_batch_bytes: 300,
      max_message_bytes: 1000, linger: 0.01, delivery_timeout: 5) do |producer, broker|
      handle = producer.produce("t", "x" * 250) # fills the batch -> seal -> hook raises
      expect(handle).to be_a(PK::DeliveryHandle)
      expect(handle.wait(timeout: 3)).to be_a(PK::DeliveryReport)
      expect(pt_values(broker).size).to be == 1
      expect(producer.buffered_records).to be == 0
      expect(producer.buffered_bytes).to be == 0
      expect(logged.any? {|args| args.last.is_a?(RuntimeError)}).to be == true
    end
  end
end

describe "Async::Kafka::Producer delivery callbacks" do
  # White-box: the callback fiber is stuck in the first callback, so the second settled record waits in the queue.
  it "queues only the callback and the handle, not the record payload" do
    gate = Async::Condition.new
    blocked = true
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
      callback = proc {gate.wait while blocked}
      producer.produce("t", "first", &callback).wait(timeout: 3)
      second = producer.produce("t", "second" + ("x" * 100), &callback)
      second.wait(timeout: 3)
      queued = producer.instance_variable_get(:@callbacks).dequeue
      expect(queued).to be == [callback, second]
      blocked = false
      gate.signal
    end
  end

  it "closes the owned cluster even when the closer is cancelled while a callback blocks the drain" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer, _broker, task|
      producer.produce("t", "v") {|_report| sleep}.wait(timeout: 3)
      sleep 0.05 # the callback fiber is now stuck inside the callback
      closer = task.async {producer.close}
      sleep 0.1
      closer.stop # e.g. an outer timeout cancels the closer
      producer.close # later close calls return at once because the shutdown is marked done
      expect(producer.cluster.closed?).to be == true
    end
  end
end

describe "Async::Kafka::Producer connection setup" do
  it "bounds a stalled connection handshake by delivery_timeout" do
    pe_two_brokers(idempotent: false, delivery_timeout: 0.6, request_timeout: 0.3, request_timeout_overhead: 2) do |producer, one, two|
      two.on(18) {FakeBroker::Hang.new} # the Produce connection never completes its handshake
      started = pt_now
      outcome = pt_outcome {producer.produce("t", "stalled").wait(timeout: 8)}
      elapsed = pt_now - started
      expect(outcome).to be_a(PK::DeliveryTimeoutError)
      expect(elapsed).to be < 1.2 # delivery_timeout 0.6; the handshake alone is allowed 2s (request_timeout_overhead)
    end
  end

  it "retries a record whose connection setup failed although no Produce request was sent (at most once)" do
    pe_two_brokers(idempotent: false, retry_ambiguous: false, request_timeout_overhead: 0.3) do |producer, one, two|
      stalled = false
      # The first handshake of the Produce connection is never answered; the next one is.
      two.on(18) {stalled ? FakeBroker::Delay.new(0, nil) : (stalled = true; FakeBroker::Hang.new)}
      outcome = pt_outcome {producer.produce("t", "once").wait(timeout: 5)}
      expect(outcome).to be_a(PK::DeliveryReport)
      expect(two.produce_calls.size).to be == 1
    end
  end
end

describe "Async::Kafka::Producer batch_sealed hook that suspends" do
  def hook_partitioner(state)
    partitioner = Object.new
    partitioner.define_singleton_method(:call) {|**| 0}
    partitioner.define_singleton_method(:batch_sealed) do |_topic, _partition|
      state[:calls] += 1
      state[:gate].wait if state[:gated]
    end
    partitioner
  end

  def release_hook(state)
    state[:gated] = false
    state[:gate].signal
  end

  it "releases the reservation of a record only once when its producer is cancelled inside the hook" do
    state = {calls: 0, gated: true, gate: Async::Condition.new}
    pt_run(topics: {"t" => 1}, idempotent: false, partitioner: hook_partitioner(state), max_batch_bytes: 300,
      linger: 10, delivery_timeout: 60) do |producer, _broker, task|
      first = producer.produce("t", "a" * 150)
      second = task.async {producer.produce("t", "b" * 150)} # seals batch 1 -> hook suspends after registration
      expect(pt_until {state[:calls] >= 1}).to be == true
      second.stop
      release_hook(state)
      producer.flush(timeout: 3)
      expect(first.wait(timeout: 3)).to be_a(PK::DeliveryReport)
      sleep 0.05
      # both records were registered and delivered: the counters are back to exactly zero
      expect(producer.buffered_records).to be == 0
      expect(producer.buffered_bytes).to be == 0
    end
  end

  it "lets a produce to a new partition run while flush's hook is suspended" do
    state = {calls: 0, gated: true, gate: Async::Condition.new}
    pt_run(topics: {"t" => 3}, idempotent: false, partitioner: hook_partitioner(state), linger: 10,
      delivery_timeout: 60) do |producer, _broker, task|
      producer.produce("t", "a", partition: 0)
      flusher = task.async {pt_outcome {producer.flush(timeout: 3)}} # seal_all, then the hook suspends
      expect(pt_until {state[:calls] >= 1}).to be == true
      outcome = pt_outcome {producer.produce("t", "b", partition: 2)} # a new queue while the hook is suspended
      release_hook(state)
      expect(flusher.wait).not.to be_a(StandardError)
      expect(outcome).not.to be_a(StandardError)
    end
  end
end

describe "Async::Kafka::Producer close called from a batch_sealed hook" do
  it "does not deadlock when the outer close flushes another batch and runs the hook again on the same task" do
    producer_ref = nil
    calls = 0
    partitioner = Object.new
    partitioner.define_singleton_method(:call) {|**| 0}
    partitioner.define_singleton_method(:batch_sealed) do |_topic, _partition|
      calls += 1
      producer_ref.close(timeout: 2)
    end
    pt_run(topics: {"t" => 1}, idempotent: false, partitioner: partitioner, max_batch_bytes: 300, linger: 10,
      delivery_timeout: 60) do |producer, _broker, task|
      producer_ref = producer
      producer.produce("t", "a" * 150)
      # Overflows: seals batch 1 (hook -> close), and the close flush seals the open batch 2 (hook -> nested close).
      started = pt_now
      outcome = pt_outcome {task.with_timeout(2) {producer.produce("t", "b" * 150)}}
      expect(outcome).to be_a(PK::DeliveryHandle)
      expect(pt_now - started).to be < 1 # a deadlocked nested close only gives up at the 2 s guard
      expect(calls).to be >= 2
      expect(producer.closed?).to be == true
    end
  end
end

describe "Async::Kafka::Producer background metadata refresh" do
  it "keeps refreshing after an attempt that fails before its first suspension" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer|
      producer.produce_sync("t", "warm", timeout: 3)
      cluster = producer.instance_variable_get(:@cluster)
      calls = 0
      # Raises at once: the child task ends (and runs its ensure) before Task#async returns to start_refresh.
      cluster.define_singleton_method(:refresh_metadata!) do |**|
        calls += 1
        raise PK::ConnectionError, "immediate failure"
      end
      producer.request_refresh(["t"])
      expect(pt_until {calls >= 1}).to be == true
      producer.request_refresh(["t"])
      expect(pt_until {calls >= 2}).to be == true # a finished task must not suppress the next refresh
    end
  end
end

describe "Async::Kafka::Producer InitProducerId retries" do
  it "stops asking once the delivery timeout has failed every buffered record, and recovers on the next produce" do
    pt_run(topics: {"t" => 1}, delivery_timeout: 0.3, request_timeout: 0.1,
      request_timeout_overhead: 0.1) do |producer, broker|
      healthy = false
      broker.on(22) do
        healthy ? PK::Protocol::Messages::InitProducerIdResponse.new(producer_id: 77, producer_epoch: 3) :
          PK::Protocol::Messages::InitProducerIdResponse.new(error_code: 14)
      end
      expect(pt_outcome {producer.produce("t", "doomed").wait(timeout: 3)}).to be_a(PK::DeliveryTimeoutError)
      sleep 0.1 # let an already running request finish
      settled = broker.requests_for(22).size
      expect(settled).to be > 0
      sleep 0.3 # retry_backoff_max is 0.05: an idle producer that kept retrying would add several requests
      expect(broker.requests_for(22).size).to be == settled
      healthy = true
      expect(producer.produce_sync("t", "again", timeout: 3).offset).to be == 0
    end
  end
end

describe "Async::Kafka::Producer close called from a linger-triggered batch_sealed hook" do
  it "delivers a batch the request-size limit left queued for the same broker" do
    producer_ref = nil
    calls = 0
    partitioner = Object.new
    partitioner.define_singleton_method(:call) {|partition: nil, **| partition || 0}
    partitioner.define_singleton_method(:batch_sealed) do |_topic, _partition|
      calls += 1
      producer_ref.close(timeout: 1.5) if calls == 1
    end
    # Both batches expire together, but only one fits into a request: the other waits for the next drain.
    pt_run(topics: {"t" => 2}, idempotent: false, partitioner: partitioner, max_request_bytes: 250, linger: 0.05,
      delivery_timeout: 6, request_timeout: 1) do |producer, _broker|
      producer_ref = producer
      handles = [producer.produce("t", "a" * 200, partition: 0), producer.produce("t", "b" * 200, partition: 1)]
      started = pt_now
      outcomes = handles.map {|handle| pt_outcome {handle.wait(timeout: 4)}}
      expect(outcomes.map(&:class)).to be == [PK::DeliveryReport, PK::DeliveryReport]
      expect(pt_now - started).to be < 1 # a close stuck behind the blocked sender only gives up after its timeout
      expect(pt_until {producer.closed?}).to be == true # the hook's close finishes its shutdown from the notifier fiber
      sleep 0.05
      expect(producer.instance_variable_get(:@callback_task).alive?).not.to be_truthy # the whole shutdown ran
    end
  end
end
