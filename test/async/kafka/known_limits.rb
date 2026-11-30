# frozen_string_literal: true

require_relative "group_support"
require_relative "producer_support"

# B-30: the accepted behaviour limits of docs/dev/STATUS.md section 7 that were never re-verified. Every test is named
# after the limit it pins; it states what the code does today, not what would be ideal.

KL_TP = Async::Kafka::TopicPartition unless defined?(KL_TP)

describe "known limit: batches in flight after an unacknowledged one (idempotent producer)" do
  KL_ACC = Async::Kafka::Producer::Accumulator unless defined?(KL_ACC)

  def kl_accumulator(now)
    KL_ACC.new(max_batch_bytes: 300, linger: 0.0, max_records: 100, max_bytes: 100_000, delivery_timeout: 10,
      compression: :none, clock: -> {now[0]}, wake: -> {}, leader_lookup: ->(_t, _p) {1})
  end

  def kl_add(accumulator, value)
    record = Async::Kafka::Record.new(key: nil, value: value, headers: [], timestamp: 1)
    size = KL_ACC.record_size(nil, value, [])
    entry = Async::Kafka::Producer::Entry.new(nil, "t", 0, record, size, Async::Kafka::DeliveryHandle.new("t", 0), nil)
    accumulator.reserve(size) {}
    accumulator.append(entry)
  end

  def kl_drain(accumulator, now, identity) = accumulator.drain(1, now: now[0], max_bytes: 1_000_000, partition_limit: 5, identity: identity)

  it "never holds more than max_in_flight (5) batches of a partition in flight, whatever is unacknowledged or retried" do
    now = [0.0]
    accumulator = kl_accumulator(now)
    identity = Struct.new(:id, :epoch).new(7, 0)
    12.times {|i| kl_add(accumulator, "#{i}" * 200)} # one batch per record: a second record does not fit in 300 bytes
    accumulator.seal_all
    queue = accumulator.send(:queue_for, "t", 0)
    queue.established = true # the first batch was acknowledged: the window is open

    sent = kl_drain(accumulator, now, identity)
    expect(sent.size).to be == 1 # one batch per partition per drain
    sent += kl_drain(accumulator, now, identity) while queue.inflight.size < 5
    expect(queue.inflight.size).to be == 5
    expect(kl_drain(accumulator, now, identity)).to be == [] # the window is full

    # The oldest batch is not acknowledged (its request failed): it goes back, ahead of everything newer, with a retry
    # delay. While it waits for its backoff nothing newer overtakes it, so the window does not refill past it.
    first = sent.first
    first.retry_at = 1.0
    accumulator.requeue(first)
    expect(queue.inflight.size).to be == 4
    expect(kl_drain(accumulator, now, identity)).to be == []
    expect(queue.inflight.size).to be == 4

    # After the backoff the unacknowledged batch is resent first, with its original sequence; the window is five again.
    now[0] = 1.0
    again = kl_drain(accumulator, now, identity)
    expect(again).to be == [first]
    expect(again.first.base_sequence).to be == 0
    expect(queue.inflight.size).to be == 5

    # Acknowledging one batch lets exactly one newer batch in; the in-flight count never passed five.
    accumulator.inflight_done(sent[1])
    expect(kl_drain(accumulator, now, identity).size).to be == 1
    expect(queue.inflight.size).to be == 5
  end

  it "keeps at most five batches of a partition in flight on a running producer when one request fails" do
    peak = 0
    failed = false
    pt_run(topics: {"t" => 1}, idempotent: true, linger: 0.0, max_batch_bytes: 300, delivery_timeout: 10,
      retry_backoff: 0.02) do |producer, broker, task|
      producer.produce_sync("t", "establish", timeout: 3) # the first batch is alone; afterwards the window opens
      queue = pt_accumulator(producer).send(:queue_for, "t", 0)
      sampler = task.async do
        loop do
          peak = [peak, queue.inflight.size].max
          sleep 0.001
        end
      end
      broker.produce_hook = lambda do |_call|
        if failed
          FakeBroker::Delay.new(0.03, nil)
        else # the first request of the burst is answered with a retriable error: that batch stays unacknowledged
          failed = true
          FakeBroker::Fail.new({["t", 0] => 7}) # REQUEST_TIMED_OUT
        end
      end
      values = 30.times.map {|i| "v#{i}" + "x" * 140} # one batch each: two records do not fit in 300 bytes
      handles = values.map {|value| producer.produce("t", value, partition: 0)}
      expect(pt_wait_all(handles).all? {|o| o.is_a?(PK::DeliveryReport)}).to be == true
      sampler.stop
      expect(pt_values(broker)).to be == ["establish"] + values # in order, once each
      expect(broker.requests_for(0).size).to be > 25 # about one request per batch
    end
    expect(peak).to be > 1 # the window was used
    expect(peak).to be <= 5
  end
end

describe "known limit: gzip data followed by trailing bytes" do
  def gzip = Async::Kafka::Compression::Gzip

  it "is tolerated on decode: the data is returned and the trailing bytes are ignored, however long" do
    data = "hello kafka " * 10
    [1, 10, 70_000].each do |extra|
      expect(gzip.decompress(Zlib.gzip(data) + ("x" * extra))).to be == data
    end
    expect(Async::Kafka::Compression.default.decompress(:gzip, Zlib.gzip(data) + "\x00".b * 3)).to be == data
  end

  it "decodes every concatenated gzip member, in order (a second member used to be silently dropped)" do
    expect(gzip.decompress(Zlib.gzip("first") + Zlib.gzip("second") + Zlib.gzip("third"))).to be == "firstsecondthird"
    big = Random.new(3).bytes(150_000) # members that span several 64 KiB chunks
    expect(gzip.decompress(Zlib.gzip(big) + Zlib.gzip("tail") + "trailing")).to be == big + "tail"
    expect(gzip.decompress(Zlib.gzip("a") + Zlib.gzip("b")).encoding).to be == Encoding::BINARY
  end

  it "applies the size limit to all members together and refuses a truncated later member" do
    two = Zlib.gzip("x" * 600) + Zlib.gzip("y" * 600)
    expect {gzip.decompress(two, 1000)}.to raise_exception(Async::Kafka::Protocol::DecompressionSizeError)
    expect(gzip.decompress(two, 1200).bytesize).to be == 1200
    expect {gzip.decompress(Zlib.gzip("first") + Zlib.gzip("second").byteslice(0, 14))}.to raise_exception(Async::Kafka::Protocol::DecodeError)
  end

  it "still refuses a truncated stream" do
    expect {gzip.decompress(Zlib.gzip("hello kafka " * 10).byteslice(0, 12))}.to raise_exception(Async::Kafka::Protocol::DecodeError)
  end
end

describe "known limit: a commit already on the wire is not recalled" do
  def await_commit_on_wire(coordinator)
    expect(ct_until {coordinator.request_count(8) >= 1}).to be == true
  end

  it "is not recalled when the consumer closes before the answer: the handle fails, nothing else is sent (manual assignment)" do
    gt_run do |broker, coordinator, _events, _task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 5, close_timeout: 0.1))
      begin
        consumer.assign([KL_TP["t", 0]])
        coordinator.delay(8, 0.4, times: 1)
        handle = consumer.commit_async({KL_TP["t", 0] => 3})
        await_commit_on_wire(coordinator)
        consumer.close(commit: false)
        expect(handle.error).to be_a(CK::ConsumerClosedError) # the client gave up on it
        sleep 0.5
        # The protocol has no way to recall a request: the client sends nothing more (no second OffsetCommit, no
        # compensating one). Whether the broker applied the bytes it had is its business; the fake drops the pending
        # request together with the closed connection, a real broker has already read it.
        expect(coordinator.request_count(8)).to be == 1
      ensure
        cluster.close
      end
    end
  end

  it "is applied by the coordinator although the member lost its membership before the answer" do
    gt_run(topics: {"t" => 1}) do |broker, coordinator, events, _task|
      consumer = gt_consumer(broker, "c1", enable_auto_commit: false, api_timeout: 5)
      gt_subscribe(consumer, "c1", events)
      begin
        expect(ct_until {consumer.group_state == :stable && !consumer.assignment.empty?}).to be == true
        coordinator.delay(8, 0.4, times: 1)
        handle = consumer.commit_async({KL_TP["t", 0] => 2})
        await_commit_on_wire(coordinator)
        consumer.member.lost!(:test)
        expect(ct_until {events.any? {|e| e[0] == :lost}}).to be == true
        expect(ct_until(2) {coordinator.group("g").offsets[["t", 0]] == 2}).to be == true # not recalled
        handle.wait(timeout: 3) rescue nil
        expect(handle.done?).to be == true
      ensure
        consumer.close
      end
    end
  end
end

describe "known limit: a failing coordinator lookup after the consumer closed (fixed)" do
  it "stops redialling FindCoordinator once the consumer closed, instead of running to api_timeout" do
    gt_run do |broker, coordinator, _events, task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 1.5, close_timeout: 0.3,
        retry_backoff: 0.02, retry_backoff_max: 0.05))
      begin
        consumer.assign([KL_TP["t", 0]])
        coordinator.fail(10, 15, times: 100_000) # COORDINATOR_NOT_AVAILABLE for every lookup
        outcome = nil
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        reader = task.async {outcome = ct_outcome {consumer.committed([KL_TP["t", 0]])}}
        expect(ct_until {broker.requests_for(10).size >= 3}).to be == true
        consumer.close
        at_close = broker.requests_for(10).size
        reader.wait
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 0.8 # api_timeout is 1.5 s
        expect(broker.requests_for(10).size).to be <= at_close + 2
        expect(outcome).to be_a(CK::ConsumerClosedError)
      ensure
        cluster.close
      end
    end
  end

  it "stops a failing lookup of a synchronous commit as well" do
    gt_run do |broker, coordinator, _events, task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 1.5, close_timeout: 0.3,
        retry_backoff: 0.02, retry_backoff_max: 0.05))
      begin
        consumer.assign([KL_TP["t", 0]])
        coordinator.fail(10, 15, times: 100_000)
        outcome = nil
        committer = task.async {outcome = ct_outcome {consumer.commit({KL_TP["t", 0] => 1})}}
        expect(ct_until {broker.requests_for(10).size >= 3}).to be == true
        consumer.close
        at_close = broker.requests_for(10).size
        committer.wait
        expect(broker.requests_for(10).size).to be <= at_close + 2
        expect(outcome).to be_a(CK::ConsumerClosedError)
      ensure
        cluster.close
      end
    end
  end
end
