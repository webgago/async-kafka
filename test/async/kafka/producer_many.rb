# frozen_string_literal: true

require_relative "producer_support"

describe "Async::Kafka::Producer#produce_many and DeliveryHandle.wait_all" do
  describe "produce_many" do
    it "buffers the records in order and returns one handle each, with the keywords of produce" do
      pt_run(topics: {"t" => 1}, idempotent: true) do |producer, broker|
        handles = producer.produce_many("t", [
          {value: "v1", key: "k1", headers: {"h" => "a"}, timestamp: 1_700_000_000_123},
          {value: nil, key: "k2"},
          {value: "v3", partition: 0}
        ])
        expect(handles.size).to be == 3
        expect(handles).to be(:all?, PK::DeliveryHandle)
        reports = PK::DeliveryHandle.wait_all(handles, timeout: 3)
        expect(reports.map(&:offset)).to be == [0, 1, 2]
        expect(reports.first.timestamp).to be == 1_700_000_000_123
        records = pt_log(broker, "t", 0)
        expect(records.map(&:value)).to be == ["v1", nil, "v3"]
        expect(records.map(&:key)).to be == ["k1", "k2", nil]
      end
    end

    it "returns [] for an empty list" do
      pt_run do |producer, _broker|
        expect(producer.produce_many("t", [])).to be == []
      end
    end

    it "applies the serializers" do
      pt_run(topics: {"t" => 1}, value_serializer: ->(v) {v.to_s * 2}, key_serializer: ->(k) {"k#{k}"}) do |producer, broker|
        PK::DeliveryHandle.wait_all(producer.produce_many("t", [{value: 1, key: 7}, {value: 2}]), timeout: 3)
        expect(pt_log(broker, "t", 0).map {|r| [r.key, r.value]}).to be == [["k7", "11"], [nil, "22"]]
      end
    end

    it "calls the block once per record with its handle" do
      pt_run(topics: {"t" => 1}) do |producer, _broker|
        seen = []
        handles = producer.produce_many("t", [{value: "a"}, {value: "b"}]) {|handle| seen << handle}
        PK::DeliveryHandle.wait_all(handles, timeout: 3)
        50.times {break if seen.size == 2; sleep 0.02}
        expect(seen.size).to be == 2
        expect(seen).to be(:all?) {|h| handles.include?(h)}
      end
    end

    [
      ["a non-Hash record", ["v"]],
      ["a missing value:", [{key: "k"}]],
      ["an unknown key", [{value: "v", keey: "k"}]],
      ["a non-String value", [{value: 1}]],
      ["a bad timestamp", [{value: "v", timestamp: -1}]],
      ["a bad partition", [{value: "v", partition: -1}]],
      ["a partition out of range", [{value: "v", partition: 5}]],
      ["bad headers", [{value: "v", headers: 5}]]
    ].each do |name, bad|
      it "buffers nothing when a later record is invalid (#{name})" do
        pt_run(topics: {"t" => 1}) do |producer, broker|
          error = pt_outcome {producer.produce_many("t", [{value: "ok1"}, {value: "ok2"}] + bad)}
          expect(error).to be_a(ArgumentError)
          expect(producer.buffered_records).to be == 0
          producer.flush
          expect(broker.requests_for(0).size).to be == 0
        end
      end
    end

    it "names the index of the bad record" do
      pt_run do |producer, _broker|
        error = pt_outcome {producer.produce_many("t", [{value: "ok"}, {value: 5}])}
        expect(error).to be_a(ArgumentError)
        expect(error.message).to be(:include?, "record 1")
      end
    end

    it "raises MessageTooLargeError up front, buffering nothing" do
      pt_run(topics: {"t" => 1}, max_message_bytes: 200) do |producer, broker|
        error = pt_outcome {producer.produce_many("t", [{value: "ok"}, {value: "x" * 500}])}
        expect(error).to be_a(PK::MessageTooLargeError)
        expect(error.message).to be(:include?, "record 1")
        expect(producer.buffered_records).to be == 0
      end
    end

    it "validates the topic and the records argument" do
      pt_run do |producer, _broker|
        expect(pt_outcome {producer.produce_many("bad topic!", [{value: "v"}])}).to be_a(ArgumentError)
        expect(pt_outcome {producer.produce_many("t", {value: "v"})}).to be_a(ArgumentError)
        expect(pt_outcome {producer.produce_many("t", nil)}).to be_a(ArgumentError)
      end
    end

    it "refuses a closed producer" do
      pt_run do |producer, _broker|
        producer.close
        expect(pt_outcome {producer.produce_many("t", [{value: "v"}])}).to be_a(PK::ProducerClosedError)
      end
    end

    it "applies backpressure like produce: it waits for room, then buffers the rest" do
      pt_run(topics: {"t" => 1}, max_buffered_records: 2, max_block: 5, idempotent: false) do |producer, broker|
        gate = true
        broker.produce_hook = ->(_call) {gate ? FakeBroker::Delay.new(0.2, nil) : nil}
        producer.produce_sync("t", "warm", timeout: 3)
        start = pt_now
        handles = producer.produce_many("t", Array.new(5) {|i| {value: "v#{i}"}})
        gate = false
        expect(handles.size).to be == 5
        expect(PK::DeliveryHandle.wait_all(handles, timeout: 5).map(&:offset)).to be == [1, 2, 3, 4, 5]
        expect(pt_now - start).to be >= 0.15
      end
    end

    it "raises BufferFullError after max_block like produce when there is never room" do
      pt_run(topics: {"t" => 1}, max_buffered_records: 1, max_block: 0.05, idempotent: false) do |producer, broker|
        broker.produce_hook = ->(_call) {FakeBroker::Delay.new(0.3, nil)}
        producer.produce_sync("t", "warm", timeout: 3)
        error = pt_outcome {producer.produce_many("t", [{value: "a"}, {value: "b"}])}
        expect(error).to be_a(PK::BufferFullError)
      end
    end
  end

  describe "DeliveryHandle.wait_all" do
    def settled(report: nil, error: nil)
      handle = PK::DeliveryHandle.new("t", 0)
      handle.settle(report: report, error: error)
      handle
    end

    def report(offset) = PK::DeliveryReport.new("t", 0, offset, 1)

    it "returns the reports in the order of the handles, however they settle" do
      Sync do |task|
        handles = Array.new(3) {PK::DeliveryHandle.new("t", 0)}
        task.async {sleep 0.02; handles[2].settle(report: report(2)); handles[0].settle(report: report(0)); handles[1].settle(report: report(1))}
        expect(PK::DeliveryHandle.wait_all(handles, timeout: 2).map(&:offset)).to be == [0, 1, 2]
      end
    end

    it "returns [] for no handles and takes any Enumerable" do
      Sync do
        expect(PK::DeliveryHandle.wait_all([])).to be == []
        expect(PK::DeliveryHandle.wait_all([settled(report: report(4))].each, timeout: 1).map(&:offset)).to be == [4]
      end
    end

    it "waits for every handle to settle, then raises the first failure in the order given" do
      Sync do |task|
        late = PK::DeliveryHandle.new("t", 0)
        first_error = PK::ProducerClosedError.new("first")
        handles = [settled(report: report(0)), settled(error: first_error), late, settled(error: PK::MessageTooLargeError.new("second"))]
        task.async {sleep 0.05; late.settle(report: report(9))}
        start = pt_now
        error = pt_outcome {PK::DeliveryHandle.wait_all(handles, timeout: 2)}
        expect(error).to be(:equal?, first_error)
        expect(late).to be(:done?) # it did not give up at the first failure
        expect(pt_now - start).to be >= 0.04
        expect(handles.map(&:failed?)).to be == [false, true, false, true]
      end
    end

    it "uses one timeout for the whole wait and raises WaitTimeoutError, leaving the handles pending" do
      Sync do |task|
        handles = Array.new(3) {PK::DeliveryHandle.new("t", 0)}
        task.async {sleep 0.06; handles.each {|h| h.settle(report: report(0))}}
        start = pt_now
        error = pt_outcome {PK::DeliveryHandle.wait_all(handles, timeout: 0.1)}
        expect(error).to be_a(Array) # all settled in time: the budget is shared, not per handle

        pending = Array.new(3) {PK::DeliveryHandle.new("t", 0)}
        start = pt_now
        error = pt_outcome {PK::DeliveryHandle.wait_all(pending, timeout: 0.1)}
        expect(error).to be_a(PK::WaitTimeoutError)
        expect(pt_now - start).to be < 0.25 # not 3 * 0.1
        expect(pending.none?(&:done?)).to be == true
      end
    end

    it "does not mistake a delivery error for a timeout, and a timeout beats a failure while handles are pending" do
      Sync do
        error = pt_outcome {PK::DeliveryHandle.wait_all([settled(error: PK::DeliveryTimeoutError.new("d"))], timeout: 1)}
        expect(error).to be_a(PK::DeliveryTimeoutError)
        mixed = [settled(error: PK::ProducerClosedError.new("x")), PK::DeliveryHandle.new("t", 0)]
        expect(pt_outcome {PK::DeliveryHandle.wait_all(mixed, timeout: 0.02)}).to be_a(PK::WaitTimeoutError)
      end
    end

    it "rejects anything but DeliveryHandles" do
      Sync do
        expect(pt_outcome {PK::DeliveryHandle.wait_all([settled(report: report(0)), "x"])}).to be_a(ArgumentError)
      end
    end
  end
end
