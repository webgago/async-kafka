# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

def ce_poll_until_error(consumer, seconds: 3)
  records = []
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
  until Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    begin
      records.concat(consumer.poll(timeout: 0.1))
    rescue StandardError => e
      return [e, records]
    end
  end
  [nil, records]
end

def ce_fault(**codes) = FakeBroker::FetchFault.new(codes: codes.transform_keys {|k| ["t", Integer(k.to_s)]}, cut: {})

describe "Async::Kafka::Consumer error handling" do
  describe "out of range offsets" do
    def with_truncated_log(**options)
      ct_run(**options) do |consumer, broker|
        log = ct_log(broker)
        log.append(Array.new(10) {|i| "v#{i}"})
        log.delete_before(5)
        yield consumer, broker, log
      end
    end

    it "resets to the earliest offset with auto_offset_reset: :earliest" do
      with_truncated_log(auto_offset_reset: :earliest) do |consumer|
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 2})
        expect(ct_values(ct_collect(consumer, 5))).to be == %w[v5 v6 v7 v8 v9]
      end
    end

    it "resets to the end with auto_offset_reset: :latest" do
      with_truncated_log(auto_offset_reset: :latest) do |consumer, _broker, log|
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 2})
        expect(consumer.poll(timeout: 0.2)).to be == []
        expect(consumer.position(TP["t", 0])).to be == 10
        log.append(%w[new])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[new]
      end
    end

    it "raises OffsetOutOfRangeError from poll with :none, and the partition waits for a seek" do
      with_truncated_log(auto_offset_reset: :none) do |consumer, broker, log|
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 2})
        error, = ce_poll_until_error(consumer)
        expect(error).to be_a(CK::OffsetOutOfRangeError)
        expect(error).to be_a(CK::Errors::OffsetOutOfRange)
        expect(error.topic).to be == "t"
        expect(error.partition).to be == 0
        expect(error.offset).to be == 2
        expect(error.message).to be(:include?, "log start offset 5")
        calls = broker.fetch_calls.size
        expect(consumer.poll(timeout: 0.2)).to be == [] # no repeated error, no hot refetching
        expect(broker.fetch_calls.size).to be == calls
        consumer.seek(TP["t", 0], 7)
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[v7 v8 v9]
        expect(log.end_offset).to be == 10
      end
    end

    it "delivers what was already buffered before it applies the reset" do
      ct_run(auto_offset_reset: :latest) do |consumer, broker|
        log = ct_log(broker)
        log.append(Array.new(10) {|i| "v#{i}"})
        calls = 0
        broker.fetch_hook = lambda do |_call|
          calls += 1
          calls == 2 ? ce_fault("0": 1) : nil
        end
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 0})
        expect(ct_until {calls >= 2}).to be == true
        expect(ct_until {consumer.fetcher.positions[TP["t", 0]].deferred.nil? == false}).to be == true
        first = consumer.poll(max_records: 4)
        expect(ct_values(first)).to be == %w[v0 v1 v2 v3]
        rest = consumer.poll(max_records: 100)
        expect(ct_values(rest)).to be == %w[v4 v5 v6 v7 v8 v9]
        expect(consumer.poll(timeout: 0.2)).to be == []
        expect(consumer.position(TP["t", 0])).to be == 10 # then reset to the latest offset
      end
    end
  end

  describe "partition errors" do
    it "raises a non-retriable error from poll for its partition only and keeps the others flowing" do
      ct_run do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a b])
        ct_log(broker, "t", 1).append(%w[x y])
        broker.fetch_hook = ->(_call) {ce_fault("1": 29)} # TOPIC_AUTHORIZATION_FAILED
        consumer.assign([TP["t", 0], TP["t", 1]])
        error, records = ce_poll_until_error(consumer)
        expect(error).to be_a(CK::Errors::TopicAuthorizationFailed)
        expect(error.message).to be(:include?, "t-1")
        records.concat(ct_collect(consumer, 2 - records.size, seconds: 1)) if records.size < 2
        expect(ct_values(records.select {|r| r.partition == 0})).to be == %w[a b]
        broker.fetch_hook = nil
        # it recovers by itself once the error is gone
        got = []
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
        while got.size < 2 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
          got.concat(consumer.poll(timeout: 0.1)) rescue nil
        end
        expect(ct_values(got.select {|r| r.partition == 1})).to be == %w[x y]
      end
    end

    it "retries retriable errors silently with backoff, never in a hot loop" do
      ct_run(retry_backoff: 0.05, retry_backoff_max: 0.1) do |consumer, broker|
        ct_log(broker).append(%w[a b])
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        broker.fetch_hook = lambda do |_call|
          Process.clock_gettime(Process::CLOCK_MONOTONIC) - started < 0.5 ? ce_fault("0": 56) : nil # KAFKA_STORAGE_ERROR
        end
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
        expect(broker.fetch_calls.size).to be < 15
        expect(broker.fetch_calls.size).to be > 2
      end
    end

    it "survives a top-level Fetch error and a dropped connection without loss or duplicates" do
      ct_run do |consumer, broker|
        log = ct_log(broker)
        log.append(Array.new(30) {|i| "v#{i}"})
        script = [CK::Protocol::Messages::FetchResponse.new(error_code: 7), nil, FakeBroker::Disconnect.new, nil,
          FakeBroker::Disconnect.new]
        broker.fetch_hook = ->(_call) {script.empty? ? nil : script.shift}
        consumer.assign([TP["t", 0]])
        got = ct_collect(consumer, 30)
        log.append(Array.new(10) {|i| "w#{i}"})
        got += ct_collect(consumer, 10)
        expect(got.map(&:offset)).to be == (0...40).to_a
        expect(broker.connections_accepted).to be > 2
      end
    end

    it "treats a fetch that never gets an answer as a failed request and recovers" do
      ct_run(request_timeout_overhead: 0.2, fetch_max_wait: 0.05) do |consumer, broker|
        ct_log(broker).append(%w[a b])
        first = true
        broker.fetch_hook = ->(_call) {first ? (first = false; FakeBroker::Hang.new) : nil}
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 2, seconds: 4))).to be == %w[a b]
      end
    end
  end

  describe "missing topics and leaders" do
    it "waits for a topic that does not exist yet, raises after metadata_wait, and picks it up later" do
      ct_run(topics: {}, metadata_wait: 0.3) do |consumer, broker|
        consumer.assign([TP["later", 0]])
        error, = ce_poll_until_error(consumer)
        expect(error).to be_a(CK::Errors::UnknownTopicOrPartition)
        expect(error.message).to be(:include?, "later-0")
        expect(error.message).to be(:include?, "create it first")
        expect(error.message).to be(:include?, "Admin#create_topic")
        broker.directory.topics["later"] = [broker.node_id]
        broker.directory.log("later", 0).append(%w[hello])
        got = []
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3
        while got.empty? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
          got.concat(consumer.poll(timeout: 0.1)) rescue nil
        end
        expect(ct_values(got)).to be == %w[hello]
      end
    end

    it "waits for a partition without a leader until it gets one" do
      directory = FakeBroker::Directory.new({"t" => [-1]})
      ct_run(directory: directory, metadata_wait: 5) do |consumer, broker|
        directory.log("t", 0).append(%w[a])
        consumer.assign([TP["t", 0]])
        expect(consumer.poll(timeout: 0.2)).to be == []
        directory.topics["t"][0] = broker.node_id
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
      end
    end
  end

  describe "leader changes" do
    def two_brokers(leaders, **options)
      directory = FakeBroker::Directory.new({"t" => leaders})
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options(**options))
        begin
          yield consumer, one, two, directory
        ensure
          consumer.close
          two.stop
        end
      end
    end

    it "fetches each partition from its own leader" do
      two_brokers([1, 2, 1]) do |consumer, one, two, directory|
        3.times {|p| directory.log("t", p).append(%w[a b].map {|v| "#{p}#{v}"})}
        consumer.assign([TP["t", 0], TP["t", 1], TP["t", 2]])
        records = ct_collect(consumer, 6)
        expect(ct_values(records).sort).to be == %w[0a 0b 1a 1b 2a 2b]
        expect(one.fetch_calls.flat_map(&:partitions).map(&:partition).uniq.sort).to be == [0, 2]
        expect(two.fetch_calls.flat_map(&:partitions).map(&:partition).uniq).to be == [1]
        # One Metadata request names the topic once for all three partitions (not one per partition). A second one
        # can follow: the tracker's first round (started by the watch on "t") and the fetcher's own "no leader yet"
        # mark race, and when the mark lands while the round is in flight the tracker runs another round for it.
        metadata = one.requests_for(3)
        expect(metadata.map {|r| r.message.topics.map(&:name)}.uniq).to be == [["t"]]
        expect(metadata.size).to be <= 2
      end
    end

    it "reroutes to the new leader with exactly one metadata refresh for all partitions" do
      two_brokers([1, 1, 1]) do |consumer, one, two, directory|
        3.times {|p| directory.log("t", p).append(Array.new(5) {|i| "#{p}-#{i}"})}
        consumer.assign([TP["t", 0], TP["t", 1], TP["t", 2]])
        expect(ct_collect(consumer, 15).size).to be == 15
        before = one.requests_for(3).size + two.requests_for(3).size
        3.times do |p|
          directory.move_leader("t", p, 2)
          directory.log("t", p).append(Array.new(5) {|i| "moved-#{p}-#{i}"})
        end
        records = ct_collect(consumer, 15)
        expect(records.size).to be == 15
        3.times do |p|
          mine = records.select {|r| r.partition == p}
          expect(ct_values(mine)).to be == Array.new(5) {|i| "moved-#{p}-#{i}"}
          expect(mine.first.offset).to be == 5
          expect(mine.first.leader_epoch).to be == 1
        end
        after = one.requests_for(3).size + two.requests_for(3).size
        expect(after - before).to be == 1
        expect(two.fetch_calls.flat_map(&:partitions).map(&:partition).uniq.sort).to be == [0, 1, 2]
        epochs = two.fetch_calls.flat_map(&:partitions).map(&:epoch).uniq
        expect(epochs).to be == [1]
      end
    end

    it "does not hot-loop while the old leader keeps being named by the metadata" do
      two_brokers([1], retry_backoff: 0.05, retry_backoff_max: 0.2) do |consumer, one, two, directory|
        directory.log("t", 0).append(%w[a])
        consumer.assign([TP["t", 0]])
        expect(ct_collect(consumer, 1).size).to be == 1
        # the metadata keeps naming broker 1 but it answers NOT_LEADER_OR_FOLLOWER for 0.4 s
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        one.fetch_hook = lambda do |_call|
          Process.clock_gettime(Process::CLOCK_MONOTONIC) - started < 0.4 ? ce_fault("0": 6) : nil
        end
        metadata_before = one.requests_for(3).size
        directory.log("t", 0).append(%w[b])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
        expect(one.requests_for(3).size - metadata_before).to be < 8
        expect(one.fetch_calls.size).to be < 14
      end
    end

    it "keeps the data it had fetched when the leader moves" do
      two_brokers([1]) do |consumer, one, two, directory|
        directory.log("t", 0).append(Array.new(20) {|i| "v#{i}"})
        consumer.assign([TP["t", 0]])
        expect(ct_until {consumer.fetcher.positions.buffered_records == 20}).to be == true
        directory.move_leader("t", 0, 2)
        directory.log("t", 0).append(%w[w0 w1])
        records = ct_collect(consumer, 22)
        expect(records.map(&:offset)).to be == (0...22).to_a
      end
    end
  end

  describe "metadata refresh failures" do
    it "classifies a Protocol::DecodeError without NoMethodError" do
      ct_run(topics: {"t" => 1}) do |consumer|
        fetcher = consumer.instance_variable_get(:@fetcher)
        error = ct_outcome {fetcher.send(:metadata_round, ["t"], CK::Protocol::DecodeError.new("bad metadata"))}
        expect(error).not.to be_a(NoMethodError)
      end
    end

    it "hands a garbled Metadata response to poll instead of crashing the refresh task" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        broker.on(3) {FakeBroker::GarbageBody.new}
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
        begin
          consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 0})
          failure, = ce_poll_until_error(consumer)
          expect(failure).to be_a(CK::Protocol::DecodeError)
        ensure
          consumer.close
        end
      end
    end
  end

  describe "a garbled Fetch response" do
    it "hands the decode error to poll and resumes after a seek, instead of failing the whole consumer" do
      ct_run(topics: {"t" => 1}) do |consumer, broker|
        ct_log(broker).append(%w[a b c])
        calls = 0
        broker.on(1) do |request|
          calls += 1
          calls == 1 ? FakeBroker::GarbageBody.new : broker.send(:default_response, request)
        end
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 0})
        failure, = ce_poll_until_error(consumer)
        expect(failure).to be_a(CK::Protocol::DecodeError)
        expect(failure).not.to be_a(CK::ConsumerFatalError)
        consumer.seek(TP["t", 0], 0)
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
      end
    end
  end

  describe "a socket_factory that raises a non-Kafka error" do
    it "hands the error to poll and keeps refreshing with backoff instead of killing the refresh task" do
      calls = 0
      factory = lambda do |_host, _port, connect_timeout:|
        calls += 1
        raise "custom factory failure"
      end
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, socket_factory: factory, **ct_options)
        begin
          consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 0})
          failure, = ce_poll_until_error(consumer, seconds: 3)
          expect(failure).to be_a(RuntimeError)
          expect(failure.message).to be(:include?, "custom factory failure")
          seen = calls
          expect(ct_until(3) {ct_outcome {consumer.poll(timeout: 0.01)}; calls > seen}).to be == true # retried after its backoff
        ensure
          consumer.close
        end
      end
    end
  end
end

describe "Async::Kafka::Consumer background metadata refresh" do
  it "keeps refreshing after an attempt that fails before its first suspension" do
    ct_run(topics: {}, metadata_wait: 30) do |consumer, broker|
      real = consumer.cluster.method(:refresh_metadata!)
      failures = 0
      # The first attempt raises at once: its task ends (and runs its ensure) before Task#async returns.
      consumer.cluster.define_singleton_method(:refresh_metadata!) do |**options|
        (failures += 1; raise CK::ConnectionError, "immediate failure") if failures.zero?
        real.call(**options)
      end
      consumer.assign([TP["later", 0]])
      consumer.poll(timeout: 0.1)
      expect(ct_until {failures >= 1}).to be == true
      broker.directory.topics["later"] = [broker.node_id]
      broker.directory.log("later", 0).append(%w[hello])
      got = ct_collect(consumer, 1)
      expect(ct_values(got)).to be == %w[hello] # a dead task left in the slot would block every later refresh
    end
  end
end

describe "Async::Kafka::Consumer offset lookups with a non-retriable metadata error" do
  it "raises TopicAuthorizationFailed at once instead of retrying until api_timeout" do
    FakeBroker.run(topics: {"t" => 1, "denied" => 1}) do |broker, _task|
      metadata_requests = 0
      broker.on(3) do |request|
        metadata_requests += 1
        response = broker.send(:metadata, request)
        response.topics.each do |topic|
          next unless topic.name == "denied"
          topic.error_code = 29
          topic.partitions = []
        end
        response
      end
      consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options(api_timeout: 5))
      begin
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        error = ct_outcome {consumer.beginning_offsets([TP["denied", 0]])}
        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
        expect(error).to be_a(CK::Errors::TopicAuthorizationFailed)
        expect(elapsed).to be < 2.0 # api_timeout is 5: it must not be spent on an error that cannot go away
        expect(metadata_requests).to be <= 2
      ensure
        consumer.close
      end
    end
  end
end
