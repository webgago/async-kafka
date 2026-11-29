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

  it "releases the reservation once when a producing task is cancelled while its partitioner is suspended" do
    entered = Async::Condition.new
    gate = Async::Condition.new
    partitioner = lambda do |topic:, key:, value:, partition_count:, available_partitions:|
      entered.signal
      gate.wait
      0
    end
    pt_run(topics: {"t" => 1}, idempotent: false, partitioner: partitioner) do |producer, _broker, task|
      producing = task.async {producer.produce("t", "cancelled")}
      entered.wait
      producing.stop
      sleep 0.05
      expect([producer.buffered_records, producer.buffered_bytes]).to be == [0, 0]
      expect(pt_outcome {producer.flush(timeout: 1)}).not.to be_a(StandardError)
      expect([producer.buffered_records, producer.buffered_bytes]).to be == [0, 0]
    end
  end
end

describe "Async::Kafka::Producer sticky partitioning" do
  def sealed_calls_for(partitioner)
    producer_options = {partitioner: partitioner, max_batch_bytes: 300, linger: 0.01, delivery_timeout: 5}
    pt_run(topics: {"t" => 2}, idempotent: false, **producer_options) do |producer, _broker|
      handles = 6.times.map {producer.produce("t", "x" * 100)}
      handles.each {|handle| handle.wait(timeout: 3)}
      producer.flush
      yield producer, handles
    end
  end

  it "is no longer called on a custom partitioner (the method is ignored, nothing raises)" do
    calls = []
    partitioner = Object.new
    partitioner.define_singleton_method(:call) {|partition_count:, **| 0}
    partitioner.define_singleton_method(:batch_sealed) {|topic, partition| calls << [topic, partition]}
    sealed_calls_for(partitioner) do |_producer, handles|
      expect(handles.map(&:partition).uniq).to be == [0]
      expect(handles.all?(&:succeeded?)).to be == true
    end
    expect(calls).to be == []
  end

  it "still rotates the built-in Default's sticky partition once a batch is sealed" do
    sealed_calls_for(PK::Partitioner::Default.new) do |_producer, handles|
      partitions = handles.map(&:partition)
      expect(partitions.uniq.sort).to be == [0, 1]
      # sticky: records come in runs on one partition (a seal happens every few records), not alternating
      runs = partitions.chunk_while {|a, b| a == b}.map(&:size)
      expect(runs.size).to be < partitions.size
      expect(runs.size).to be > 1
    end
  end

  it "calls a strict custom partitioner with exactly the documented keywords (no sticky:/after:)" do
    strict = ->(topic:, key:, value:, partition_count:, available_partitions:) {partition_count - 1}
    sealed_calls_for(strict) do |_producer, handles|
      expect(handles.map(&:partition).uniq).to be == [1]
      expect(handles.all?(&:succeeded?)).to be == true
    end
  end

  it "works with RoundRobin and Manual (with an explicit partition) partitioners" do
    sealed_calls_for(PK::Partitioner::RoundRobin.new) do |_producer, handles|
      expect(handles.map(&:partition).uniq.sort).to be == [0, 1]
    end
    pt_run(topics: {"t" => 2}, idempotent: false, partitioner: PK::Partitioner::Manual.new) do |producer, _broker|
      expect(producer.produce("t", "x", partition: 1).wait(timeout: 3).partition).to be == 1
    end
  end

  it "treats subclasses of Default like Default" do
    subclass = Class.new(PK::Partitioner::Default)
    sealed_calls_for(subclass.new) do |_producer, handles|
      expect(handles.map(&:partition).uniq.sort).to be == [0, 1]
    end
  end

  it "keeps keyless records on one partition while no batch is sealed" do
    pt_run(topics: {"t" => 3}, idempotent: false, partitioner: PK::Partitioner::Default.new, linger: 10,
      delivery_timeout: 60) do |producer, _broker|
      handles = 5.times.map {producer.produce("t", "x")}
      expect(handles.map(&:partition).uniq.size).to be == 1
      producer.flush # seals the batch: the next keyless record moves on
      expect(producer.produce("t", "y").partition).not.to be == handles.first.partition
    end
  end
end

describe "Async::Kafka::Producer close from a delivery callback with queued work" do
  it "delivers a batch the request-size limit left queued for the same broker" do
    calls = 0
    partitioner = lambda {|partition_count:, **| 0}
    pt_run(topics: {"t" => 2}, idempotent: false, max_request_bytes: 250, linger: 0.05, delivery_timeout: 6,
      request_timeout: 1, partitioner: partitioner) do |producer, _broker|
      closed = false
      first = producer.produce("t", "a" * 200, partition: 0) do |_handle|
        calls += 1
        producer.close(timeout: 1.5)
        closed = true
      end
      second = producer.produce("t", "b" * 200, partition: 1)
      expect(pt_outcome {first.wait(timeout: 4)}).to be_a(PK::DeliveryReport)
      expect(pt_outcome {second.wait(timeout: 4)}).to be_a(PK::DeliveryReport)
      expect(pt_until(3) {closed}).to be == true
      sleep 0.05
      expect(calls).to be == 1
      expect(producer.closed?).to be == true
      expect(producer.instance_variable_get(:@callback_task).alive?).not.to be_truthy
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
      expect(queued.first(2)).to be == [callback, second]
      blocked = false
      gate.signal
    end
  end

  it "applies backpressure while delivery callbacks are not taken: settled records keep their buffer room" do
    gate = Async::Condition.new
    blocked = true
    pt_run(topics: {"t" => 1}, idempotent: false, max_buffered_records: 5, max_block: 0.1) do |producer|
      callback = proc {gate.wait while blocked}
      accepted = 0
      refused = nil
      20.times do
        begin
          producer.produce("t", "v", &callback)
          accepted += 1
          sleep 0.02 # let it settle: its callback then waits behind the stuck one
        rescue PK::BufferFullError => e
          refused = e
          break
        end
      end
      expect(refused).to be_a(PK::BufferFullError)
      expect(accepted).to be <= 6 # 5 buffered + the one the callback fiber is running
      expect(producer.instance_variable_get(:@callbacks).size).to be <= 5
      blocked = false
      gate.signal
      expect(pt_until {producer.buffered_records.zero?}).to be == true
    end
  end

  it "delivers records without callbacks while the callback fiber is stuck and the callback backlog is full" do
    gate = Async::Condition.new
    blocked = true
    pt_run(topics: {"t" => 1}, idempotent: false, max_buffered_records: 5, max_block: 0.1) do |producer|
      callback = proc {gate.wait while blocked}
      6.times do
        producer.produce("t", "v", &callback)
        sleep 0.02
      rescue PK::BufferFullError
        break
      end
      expect(pt_outcome {producer.produce("t", "w", &callback)}).to be_a(PK::BufferFullError)
      blocked = false
      gate.signal
      expect(pt_until {producer.buffered_records.zero?}).to be == true
      expect(producer.produce_sync("t", "after", timeout: 3)).to be_a(PK::DeliveryReport)
    end
  end

  it "wakes a produce that waits for callback room when the producer closes, even with a stuck callback" do
    pt_run(topics: {"t" => 1}, idempotent: false, max_buffered_records: 2) do |producer, _broker, task|
      stuck = proc {sleep}
      3.times do
        producer.produce("t", "v", &stuck)
        sleep 0.02
      end
      waiter = task.async {pt_outcome {producer.produce("t", "w", &stuck)}}
      sleep 0.1
      expect(waiter.alive?).to be == true
      closer = task.async {producer.close(wait_callbacks: false)}
      expect(pt_until(3) {!waiter.alive?}).to be == true
      expect(waiter.wait).to be_a(PK::ProducerClosedError)
      closer.wait
      expect(producer.closed?).to be == true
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
      expect(pt_cluster(producer).closed?).to be == true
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

describe "Async::Kafka::Producer background metadata refresh" do
  it "keeps refreshing after an attempt that fails before its first suspension" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer|
      producer.produce_sync("t", "warm", timeout: 3)
      cluster = pt_cluster(producer)
      calls = 0
      # Raises at once: the child task ends (and runs its ensure) before Task#async returns to start_refresh.
      cluster.define_singleton_method(:refresh_metadata!) do |**|
        calls += 1
        raise PK::ConnectionError, "immediate failure"
      end
      pt_dispatcher(producer).stale_metadata(["t"])
      expect(pt_until {calls >= 1}).to be == true
      pt_dispatcher(producer).stale_metadata(["t"])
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

