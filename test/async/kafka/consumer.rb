# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer" do
  describe "configuration" do
    it "must be created inside a reactor" do
      error = ct_outcome {CK::Consumer.new(bootstrap_servers: "127.0.0.1:1")}
      expect(error).to be_a(CK::ReactorRequiredError)
      expect(error.message).to be(:include?, "Async reactor")
    end

    it "refuses poll outside a reactor" do
      consumer = nil
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
      end
      error = ct_outcome {consumer.poll(timeout: 0)}
      expect(error).to be_a(CK::ReactorRequiredError)
      Sync {consumer.close}
    end

    [[:fetch_max_bytes, 1.5], [:fetch_max_bytes, 3_000_000_000], [:max_partition_fetch_bytes, 1.5],
      [:max_partition_fetch_bytes, 3_000_000_000], [:fetch_min_bytes, 1.5], [:fetch_min_bytes, 3_000_000_000],
      [:fetch_max_wait, 3_000_000.0]].each do |option, value|
      it "rejects #{option}: #{value} (not an int32 on the wire) at construction" do
        Sync do
          overrides = {option => value}
          overrides[:request_timeout] = 4_000_000 if option == :fetch_max_wait
          error = ct_outcome {CK::Consumer.new(bootstrap_servers: "127.0.0.1:1", **ct_options(**overrides))}
          expect(error).to be_a(CK::ConfigError)
          expect(error.message).to be(:include?, option.to_s)
        end
      end
    end

    it "accepts the largest int32 byte limits" do
      Sync do
        consumer = CK::Consumer.new(bootstrap_servers: "127.0.0.1:1",
          **ct_options(fetch_max_bytes: 2**31 - 1, max_partition_fetch_bytes: 2**31 - 1, fetch_min_bytes: 0))
        consumer.close
      end
    end

    it "needs bootstrap servers or a cluster, not both" do
      Sync do
        expect {CK::Consumer.new}.to raise_exception(CK::ConfigError, message: be(:include?, "bootstrap_servers"))
        cluster = CK::Cluster.new(bootstrap_servers: "127.0.0.1:1")
        expect {CK::Consumer.new(bootstrap_servers: "a:1", cluster: cluster)}.to raise_exception(CK::ConfigError)
        cluster.close
      end
    end

    it "validates every option" do
      Sync do
        bad = [
          {isolation_level: :serializable}, {auto_offset_reset: :nearest}, {fetch_min_bytes: -1},
          {fetch_max_wait: -1}, {fetch_max_bytes: 0}, {max_partition_fetch_bytes: 0}, {max_buffered_bytes: 0},
          {max_buffered_records: 0}, {request_timeout: 0}, {api_timeout: 0}, {retry_backoff: 0},
          {retry_backoff_max: 0}, {metadata_wait: -1}, {fetch_max_wait: 5, request_timeout: 5}, {fetch_max_bytes: "x"}
        ]
        bad.each do |options|
          error = ct_outcome {CK::Consumer.new(bootstrap_servers: "127.0.0.1:1", **options)}
          expect(error).to be_a(CK::ConfigError)
        end
        [:read_committed, "read_committed", :read_uncommitted].each do |level|
          consumer = CK::Consumer.new(bootstrap_servers: "127.0.0.1:1", isolation_level: level)
          consumer.close
        end
      end
    end

    it "validates partitions, offsets and poll arguments" do
      ct_run do |consumer|
        expect {consumer.assign("t")}.to raise_exception(ArgumentError)
        expect {consumer.assign([["t"]])}.to raise_exception(ArgumentError)
        expect {consumer.assign([["t", -1]])}.to raise_exception(ArgumentError)
        expect {consumer.assign([["bad topic", 0]])}.to raise_exception(ArgumentError)
        expect {consumer.assign([TP["t", 0]], offsets: {TP["t", 1] => 0})}.to raise_exception(ArgumentError, message: be(:include?, "t-1"))
        expect {consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => -1})}.to raise_exception(ArgumentError)
        consumer.assign([TP["t", 0]])
        expect {consumer.seek(TP["t", 1], 0)}.to raise_exception(CK::NotAssignedError, message: be(:include?, "not assigned"))
        expect {consumer.seek(TP["t", 0], -5)}.to raise_exception(ArgumentError)
        expect {consumer.pause(TP["t", 9])}.to raise_exception(CK::NotAssignedError, message: be(:include?, "t-9"))
        expect {consumer.poll(timeout: -1)}.to raise_exception(ArgumentError)
        expect {consumer.poll(max_records: 0)}.to raise_exception(ArgumentError)
        expect {consumer.offsets_for_times({TP["t", 0] => -1})}.to raise_exception(ArgumentError)
      end
    end

    it "does not close a cluster it was given" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        cluster = CK::Cluster.new(bootstrap_servers: [broker.address])
        consumer = CK::Consumer.new(cluster: cluster, **ct_options)
        consumer.assign([TP["t", 0]])
        broker.directory.log("t", 0).append(%w[a])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        consumer.close
        expect(cluster).not.to be(:closed?)
        cluster.close
      end
    end
  end

  describe "fetching" do
    it "returns records with offsets, keys, values, headers, timestamps and partitions" do
      ct_run do |consumer, broker|
        ct_log(broker, "t", 1).append([{key: "k1", value: "v1", headers: [["h", "x"], ["n", nil]], timestamp: 5000},
          {key: nil, value: nil, timestamp: 5001}])
        consumer.assign([TP["t", 1]])
        records = ct_collect(consumer, 2)
        expect(records.size).to be == 2
        first, second = records
        expect(first).to be_a(CK::ConsumerRecord)
        expect(first.topic).to be == "t"
        expect(first.partition).to be == 1
        expect(first.offset).to be == 0
        expect(first.key).to be == "k1"
        expect(first.value).to be == "v1"
        expect(first.headers).to be == [["h", "x"], ["n", nil]]
        expect(first.timestamp).to be == 5000
        expect(first.timestamp_type).to be == :create_time
        expect(first.leader_epoch).to be == 0
        expect(second.key).to be == nil
        expect(second.value).to be == nil
        expect(second.offset).to be == 1
      end
    end

    it "asks for fetch v13 with the configured limits, no session (fetch_sessions: false) and the current position and epoch" do
      ct_run(fetch_sessions: false, fetch_min_bytes: 7, fetch_max_bytes: 123_456, max_partition_fetch_bytes: 4321, fetch_max_wait: 0.05,
        isolation_level: :read_committed) do |consumer, broker|
        ct_log(broker).append(%w[a b])
        consumer.assign([TP["t", 0]])
        ct_collect(consumer, 2, seconds: 0.5)
        sleep 0.1
        call = broker.fetch_calls.last
        request = call.request
        message = request.message
        expect(request.version).to be == 13
        expect(message.max_wait_ms).to be == 50
        expect(message.min_bytes).to be == 7
        expect(message.max_bytes).to be == 123_456
        expect(message.isolation_level).to be == 1
        expect(message.session_id).to be == 0
        expect(message.session_epoch).to be == -1
        expect(message.replica_id).to be == -1
        part = call.partitions.first
        expect([part.topic, part.partition, part.offset, part.max_bytes, part.epoch]).to be == ["t", 0, 2, 4321, 0]
        expect(request.client_id).to be == "async-kafka-consumer"
      end
    end

    it "keeps at most one Fetch outstanding per broker" do
      ct_run do |consumer, broker|
        broker.fetch_hook = ->(_call) {FakeBroker::Delay.new(0.03, nil)}
        3.times {|i| ct_log(broker, "t", i).append(%w[a b c])}
        consumer.assign([TP["t", 0], TP["t", 1], TP["t", 2]])
        expect(ct_collect(consumer, 9).size).to be == 9
        sleep 0.1
        expect(broker.fetch_calls.size).to be > 1
        expect(broker.max_pending).to be == 1
      end
    end

    it "returns each partition's records in offset order, and every record once" do
      ct_run do |consumer, broker|
        expected = Hash.new {|h, k| h[k] = []}
        3.times do |p|
          10.times do |batch|
            values = Array.new(7) {|i| "p#{p}-#{batch}-#{i}"}
            ct_log(broker, "t", p).append(values)
            expected[p].concat(values)
          end
        end
        consumer.assign([TP["t", 0], TP["t", 1], TP["t", 2]])
        records = ct_collect(consumer, 210, max_records: 25)
        expect(records.size).to be == 210
        3.times do |p|
          mine = records.select {|r| r.partition == p}
          expect(mine.map(&:offset)).to be == (0...70).to_a
          expect(ct_values(mine)).to be == expected[p]
        end
      end
    end

    it "interleaves partitions fairly: a busy partition cannot starve the others" do
      ct_run do |consumer, broker|
        3.times {|p| ct_log(broker, "t", p).append(Array.new(300) {|i| "#{p}-#{i}"})}
        consumer.assign([TP["t", 0], TP["t", 1], TP["t", 2]])
        expect(ct_until {consumer.fetcher.positions.buffered_records >= 900}).to be == true
        seen = 9.times.map {consumer.poll(timeout: 0, max_records: 10).map(&:partition).uniq}
        expect(seen.flatten.tally.values).to be == [3, 3, 3]
        expect(seen.each_cons(2).all? {|a, b| a != b}).to be == true
      end
    end

    it "advances positions only for records poll returned" do
      ct_run do |consumer, broker|
        ct_log(broker).append(Array.new(50) {|i| "v#{i}"})
        consumer.assign([TP["t", 0]])
        expect(ct_until {consumer.fetcher.positions.buffered_records == 50}).to be == true
        expect(consumer.positions).to be == {TP["t", 0] => 0}
        expect(consumer.poll(max_records: 20).size).to be == 20
        expect(consumer.position(TP["t", 0])).to be == 20
        expect(consumer.positions).to be == {TP["t", 0] => 20}
        expect(consumer.poll(max_records: 100).size).to be == 30
        expect(consumer.position(TP["t", 0])).to be == 50
      end
    end

    it "returns [] after the timeout and yields to other fibers when the timeout is 0" do
      ct_run do |consumer, broker, task|
        consumer.assign([TP["t", 0]])
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        expect(consumer.poll(timeout: 0.15)).to be == []
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be >= 0.14
        ticks = 0
        ticker = task.async {loop {ticks += 1; sleep 0.001}}
        20.times {consumer.poll(timeout: 0)}
        ticker.stop
        expect(ticks).to be > 0
      end
    end

    it "wakes a waiting poll as soon as data arrives" do
      ct_run(fetch_max_wait: 0.02) do |consumer, broker, task|
        consumer.assign([TP["t", 0]])
        task.async {sleep 0.1; ct_log(broker).append(%w[late])}
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        records = consumer.poll(timeout: 3)
        expect(ct_values(records)).to be == %w[late]
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1
      end
    end

    it "decodes gzip batches and mixed compression" do
      ct_run do |consumer, broker|
        ct_log(broker).append(%w[a b c], compression: :gzip)
        ct_log(broker).append(%w[d])
        ct_log(broker).append(%w[e f], compression: :gzip)
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 6))).to be == %w[a b c d e f]
      end
    end

    it "decodes a codec only the consumer's own compression_registry knows" do
      registry = CK::Compression::Registry.new.register(:custom, id: 7, codec: CK::Compression::None)
      expect(CK::Compression.default.registered?(:custom)).to be == false
      ct_run(compression_registry: registry) do |consumer, broker|
        ct_log(broker).append(%w[a b], compression: :custom, registry: registry)
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
      end
    end

    it "rejects a compression_registry that is not a registry" do
      Sync do
        error = ct_outcome {CK::Consumer.new(bootstrap_servers: "127.0.0.1:1", **ct_options(compression_registry: :lz4))}
        expect(error).to be_a(CK::ConfigError)
        expect(error.message).to be(:include?, "compression_registry")
      end
    end

    it "raises a clear error from poll for an unregistered codec, after the records before it" do
      ct_run do |consumer, broker|
        registry = CK::Compression::Registry.new.register(:custom, id: 7, codec: CK::Compression::None)
        ct_log(broker).append(%w[a b])
        ct_log(broker).append(%w[c], compression: :custom, registry: registry)
        ct_log(broker, "t", 1).append(%w[x y])
        consumer.assign([TP["t", 0], TP["t", 1]])
        records = []
        error = nil
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3
        until error || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
          begin
            records.concat(consumer.poll(timeout: 0.2))
          rescue CK::FetchError => e
            error = e
          end
        end
        expect(error).to be_a(CK::RecordDecodeError)
        expect(error.message).to be(:include?, "t-0 at offset 2")
        expect(error.message).to be(:include?, "codec id 7")
        expect(error.topic).to be == "t"
        expect(error.partition).to be == 0
        records.concat(ct_collect(consumer, 4 - records.size, seconds: 1))
        expect(records.map(&:value).sort).to be == %w[a b x y]
        # the partition waits for a seek; the other one is unaffected
        ct_log(broker, "t", 1).append(%w[z])
        expect(ct_values(ct_collect(consumer, 1, seconds: 1))).to be == %w[z]
        consumer.seek(TP["t", 0], 3)
        ct_log(broker).append(%w[after])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[after]
      end
    end
  end
end

describe "Async::Kafka::Consumer closing" do
  it "releases the partition buffers it still holds" do
    ct_run do |consumer, broker|
      ct_log(broker).append(Array.new(20) {|i| "v" * 1000 + i.to_s})
      consumer.assign([TP["t", 0]])
      expect(ct_until(3) {consumer.fetcher.positions.buffered_bytes > 0}).to be == true
      states = consumer.fetcher.positions.states
      expect(states.sum {|s| s.buffer.bytes}).to be > 0
      consumer.close
      expect(states.sum {|s| s.buffer.bytes}).to be == 0
      expect(states.sum {|s| s.buffer.record_count}).to be == 0
      expect(consumer.fetcher.positions.buffered_bytes).to be == 0
      expect(ct_outcome {consumer.poll(timeout: 0)}).to be_a(CK::ConsumerClosedError)
    end
  end
end
