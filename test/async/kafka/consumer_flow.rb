# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer flow control, offsets and shutdown" do
  describe "backpressure" do
    [
      ["max_buffered_records", {max_buffered_records: 8}],
      ["max_buffered_bytes", {max_buffered_bytes: 2000}]
    ].each do |name, limit|
      it "issues no new Fetch while the buffered data is over #{name}, and resumes after poll" do
        ct_run(**limit) do |consumer, broker|
          ct_log(broker).append(Array.new(40) {|i| "value-#{i}-" + "x" * 50})
          consumer.assign([TP["t", 0]])
          expect(ct_until {consumer.fetcher.positions.buffered_records == 40}).to be == true
          calls = broker.fetch_calls.size
          sleep 0.3 # many long polls would have been issued in this time
          expect(broker.fetch_calls.size).to be == calls
          expect(consumer.poll(max_records: 5).size).to be == 5
          sleep 0.1
          expect(broker.fetch_calls.size).to be == calls
          # the bytes of the single chunk stay charged until it is drained completely, so drain all of it
          expect(consumer.poll(max_records: 35).size).to be == 35
          ct_log(broker).append(%w[v-a v-b v-c v-d v-e])
          expect(ct_until {broker.fetch_calls.size > calls}).to be == true
          expect(ct_values(ct_collect(consumer, 5)).size).to be == 5
        end
      end
    end

    it "keeps fetching paused while a chunk with a large last record is only partly drained, and resumes once it is drained" do
      ct_run(max_buffered_bytes: 3000) do |consumer, broker|
        log = ct_log(broker)
        log.append(Array.new(10) {|i| "small-#{i}"} + ["x" * 8000]) # one batch: ten small records, then a large one
        consumer.assign([TP["t", 0]])
        expect(ct_until {consumer.fetcher.positions.buffered_records == 11}).to be == true
        calls = broker.fetch_calls.size
        log.append(%w[more])
        expect(consumer.poll(max_records: 10).size).to be == 10
        sleep 0.3
        # the large record is still buffered, so the bytes are still over the limit: no new Fetch
        expect(consumer.fetcher.positions.buffered_bytes).to be > 3000
        expect(broker.fetch_calls.size).to be == calls
        expect(consumer.poll(max_records: 1).map {|r| r.value.bytesize}).to be == [8000]
        expect(ct_until {broker.fetch_calls.size > calls}).to be == true
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[more]
      end
    end

    it "keeps the buffer bounded with a slow poller and still delivers everything in order" do
      ct_run(max_buffered_records: 20, max_partition_fetch_bytes: 500) do |consumer, broker|
        3.times do |p|
          100.times {|b| ct_log(broker, "t", p).append(Array.new(5) {|i| "p#{p}-#{b * 5 + i}"})}
        end
        consumer.assign([TP["t", 0], TP["t", 1], TP["t", 2]])
        got = []
        peak = 0
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 8
        while got.size < 1500 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
          sleep 0.002
          peak = [peak, consumer.fetcher.positions.buffered_records].max
          got.concat(consumer.poll(timeout: 0.2, max_records: 10))
        end
        expect(got.size).to be == 1500
        3.times do |p|
          expect(got.select {|r| r.partition == p}.map(&:offset)).to be == (0...500).to_a
        end
        expect(peak).to be < 20 + 3 * 25 # the limit plus the response that was already on its way
      end
    end

    it "does not starve a partition whose own buffer is full" do
      ct_run(max_partition_fetch_bytes: 2000, max_buffered_records: 100_000) do |consumer, broker|
        ct_log(broker, "t", 0).append(Array.new(2000) {|i| "a#{i}"})
        ct_log(broker, "t", 1).append(%w[b0 b1])
        consumer.assign([TP["t", 0], TP["t", 1]])
        seen = ct_collect(consumer, 3, max_records: 1)
        expect(seen.map(&:partition)).to be(:include?, 1)
      end
    end
  end

  describe "ListOffsets helpers" do
    it "returns beginning and end offsets (and the last stable offset under read_committed)" do
      ct_run do |consumer, broker|
        log = ct_log(broker, "t", 0)
        log.append(%w[a b c d])
        log.delete_before(2)
        ct_log(broker, "t", 1).append(%w[x])
        log.append(%w[open], producer_id: 3, transactional: true)
        tps = [TP["t", 0], TP["t", 1], TP["t", 2]]
        expect(consumer.beginning_offsets(tps)).to be == {TP["t", 0] => 2, TP["t", 1] => 0, TP["t", 2] => 0}
        expect(consumer.end_offsets(tps)).to be == {TP["t", 0] => 5, TP["t", 1] => 1, TP["t", 2] => 0}
      end
      ct_run(isolation_level: :read_committed) do |consumer, broker|
        log = ct_log(broker, "t", 0)
        log.append(%w[a b c d])
        log.append(%w[open], producer_id: 3, transactional: true)
        expect(consumer.end_offsets([TP["t", 0]])).to be == {TP["t", 0] => 4}
        log.append_control(:commit, producer_id: 3)
        expect(consumer.end_offsets([TP["t", 0]])).to be == {TP["t", 0] => 6}
      end
    end

    it "finds offsets for timestamps, nil when no record is that new" do
      ct_run do |consumer, broker|
        log = ct_log(broker)
        log.append([{value: "a", timestamp: 1000}, {value: "b", timestamp: 2000}, {value: "c", timestamp: 3000}])
        found = consumer.offsets_for_times({TP["t", 0] => 1500, TP["t", 1] => 0})
        expect(found[TP["t", 0]]).to be_a(CK::Consumer::OffsetAndTimestamp)
        expect(found[TP["t", 0]].offset).to be == 1
        expect(found[TP["t", 0]].timestamp).to be == 2000
        expect(found[TP["t", 1]]).to be == nil
        expect(consumer.offsets_for_times({TP["t", 0] => 9999})[TP["t", 0]]).to be == nil
        expect(consumer.offsets_for_times({TP["t", 0] => 0})[TP["t", 0]].offset).to be == 0
      end
    end

    it "routes to the leaders and retries after a leader change with a metadata refresh" do
      directory = FakeBroker::Directory.new({"t" => [1, 2]})
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options)
        begin
          directory.log("t", 0).append(%w[a b])
          directory.log("t", 1).append(%w[x])
          expect(consumer.end_offsets([TP["t", 0], TP["t", 1]])).to be == {TP["t", 0] => 2, TP["t", 1] => 1}
          directory.move_leader("t", 1, 1)
          directory.move_leader("t", 0, 2)
          expect(consumer.end_offsets([TP["t", 0], TP["t", 1]])).to be == {TP["t", 0] => 2, TP["t", 1] => 1}
        ensure
          consumer.close
          two.stop
        end
      end
    end

    it "gives up with the broker's error after api_timeout for a topic that does not exist" do
      ct_run(api_timeout: 0.3) do |consumer|
        error = ct_outcome {consumer.end_offsets([TP["nope", 0]])}
        expect(error).to be_a(CK::Errors::UnknownTopicOrPartition)
      end
    end
  end

  describe "api_timeout" do
    it "bounds beginning_offsets when the broker never answers ListOffsets, transport overhead included" do
      ct_run(api_timeout: 0.1, request_timeout: 0.5, request_timeout_overhead: 0.5) do |consumer, broker|
        broker.on(2) {FakeBroker::Hang.new}
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        error = ct_outcome {consumer.beginning_offsets([TP["t", 0]])}
        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
        expect(error).to be_a(CK::RequestTimeoutError)
        expect(elapsed).to be < 0.6
      end
    end
  end

  describe "api_timeout covers leader discovery" do
    it "bounds an offsets lookup when the cold-cache metadata request hangs" do
      ct_run(api_timeout: 0.1, request_timeout: 0.5, request_timeout_overhead: 0.5) do |consumer, broker|
        broker.on(3) {FakeBroker::Hang.new}
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        error = ct_outcome {consumer.beginning_offsets([TP["t", 0]])}
        expect(error).to be_a(CK::RequestTimeoutError)
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 0.35
      end
    end

    it "bounds an offsets lookup when the leader's connection setup hangs" do
      ct_run(api_timeout: 0.2, request_timeout: 0.5, request_timeout_overhead: 0.5) do |consumer, broker|
        consumer.cluster.refresh_metadata! # the leader is known, its connection is not dialed yet
        broker.on(18) {FakeBroker::Hang.new}
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        error = ct_outcome {consumer.beginning_offsets([TP["t", 0]])}
        expect(error).to be_a(CK::Error)
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 0.45
      end
    end
  end

  describe "close" do
    it "is idempotent, stops the fibers and makes poll raise ConsumerClosedError" do
      ct_run do |consumer, broker|
        ct_log(broker).append(%w[a])
        consumer.assign([TP["t", 0]])
        expect(ct_collect(consumer, 1).size).to be == 1
        consumer.close
        consumer.close
        expect(consumer).to be(:closed?)
        expect(ct_outcome {consumer.poll(timeout: 0)}).to be_a(CK::ConsumerClosedError)
        expect(ct_outcome {consumer.assign([TP["t", 1]])}).to be_a(CK::ConsumerClosedError)
        expect(ct_outcome {consumer.position(TP["t", 0])}).to be_a(CK::ConsumerClosedError)
        calls = broker.fetch_calls.size
        sleep 0.15
        expect(broker.fetch_calls.size).to be == calls
      end
    end

    it "wakes a blocked poll with ConsumerClosedError" do
      ct_run do |consumer, _broker, task|
        consumer.assign([TP["t", 0]])
        result = nil
        poller = task.async {result = ct_outcome {consumer.poll(timeout: 30)}}
        sleep 0.05
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        consumer.close
        poller.wait
        expect(result).to be_a(CK::ConsumerClosedError)
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1
      end
    end

    it "wakes several blocked pollers" do
      ct_run do |consumer, _broker, task|
        consumer.assign([TP["t", 0]])
        results = []
        pollers = 3.times.map {task.async {results << ct_outcome {consumer.poll(timeout: 30)}}}
        sleep 0.05
        consumer.close
        pollers.each(&:wait)
        expect(results.map(&:class)).to be == [CK::ConsumerClosedError] * 3
      end
    end

    it "can be called from inside each_record, which then ends" do
      ct_run do |consumer, broker|
        ct_log(broker).append(Array.new(10) {|i| "v#{i}"})
        consumer.assign([TP["t", 0]])
        seen = []
        consumer.each_record(timeout: 0.1) do |record|
          seen << record.value
          consumer.close if seen.size == 3
        end
        expect(seen).to be == %w[v0 v1 v2]
        expect(consumer).to be(:closed?)
      end
    end

    it "ends each_batch when another fiber closes the consumer" do
      ct_run do |consumer, broker, task|
        ct_log(broker).append(%w[a b])
        consumer.assign([TP["t", 0]])
        task.async {sleep 0.15; consumer.close}
        batches = []
        consumer.each_batch(timeout: 5) {|records| batches << ct_values(records)}
        expect(batches.flatten).to be == %w[a b]
      end
    end

    it "each_record and each_batch take timeout: and max_records:, honour max_records and reject unknown keywords" do
      ct_run do |consumer, broker|
        ct_log(broker).append(%w[a b c d])
        consumer.assign([TP["t", 0]])
        expect {consumer.each_record(timout: 1) {}}.to raise_exception(ArgumentError)
        expect {consumer.each_batch(max_record: 1) {}}.to raise_exception(ArgumentError)
        expect {consumer.each_record(bogus: 1)}.to raise_exception(ArgumentError)
        enum = consumer.each_batch(timeout: 0.1, max_records: 2)
        expect(enum).to be_a(Enumerator)
        expect(ct_values(enum.first)).to be == %w[a b]
        records = consumer.each_record(timeout: 0.1, max_records: 1)
        expect(records).to be_a(Enumerator)
        expect(records.first.value).to be == "c"
      end
    end

    it "closes the connections it opened and leaves no fiber of its own running" do
      FakeBroker.run(topics: {"t" => 1}) do |broker, task|
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
        broker.directory.log("t", 0).append(%w[a])
        consumer.assign([TP["t", 0]])
        ct_collect(consumer, 1)
        consumer.close
        expect(consumer.cluster).to be(:closed?)
        names = []
        task.children.each {|child| names << child.annotation.to_s}
        expect(names.grep(/consumer|fetch|kafka/)).to be == []
      end
    end

    it "stops with the reactor and never leaves unhandled task errors" do
      Sync do |task|
        FakeBroker.run(topics: {"t" => 1}) do |broker|
          consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
          consumer.assign([TP["t", 0]])
          waiter = task.async {consumer.poll(timeout: 30)}
          sleep 0.05
          waiter.stop
          consumer.close
        end
      end
    end

    it "Consumer.open closes at the end of the block" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        kept = nil
        CK::Consumer.open(bootstrap_servers: broker.address, **ct_options) {|consumer| kept = consumer}
        expect(kept).to be(:closed?)
      end
    end
  end

  describe "fetch throttling" do
    def throttle_first_fetch(broker, ms)
      fired = false
      broker.fetch_hook = lambda do |_call|
        next nil if fired
        fired = true
        CK::Protocol::Messages::FetchResponse.new(throttle_time_ms: ms, responses: [])
      end
    end

    it "delays the next Fetch to the same broker by throttle_time_ms" do
      ct_run do |consumer, broker|
        throttle_first_fetch(broker, 300)
        consumer.assign([TP["t", 0]])
        expect(ct_until(3) {broker.fetch_calls.size >= 2}).to be == true
        expect(broker.fetch_calls[1].at - broker.fetch_calls[0].at).to be >= 0.28
      end
    end

    it "does not delay Fetch requests when the broker reports no throttle" do
      ct_run do |consumer, broker|
        consumer.assign([TP["t", 0]])
        expect(ct_until(3) {broker.fetch_calls.size >= 2}).to be == true
        expect(broker.fetch_calls[1].at - broker.fetch_calls[0].at).to be < 0.25
      end
    end

    it "close interrupts a throttle wait promptly" do
      ct_run do |consumer, broker|
        throttle_first_fetch(broker, 30_000)
        consumer.assign([TP["t", 0]])
        expect(ct_until(3) {broker.fetch_calls.size >= 1}).to be == true
        sleep 0.05
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        consumer.close
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 2
      end
    end
  end
end
