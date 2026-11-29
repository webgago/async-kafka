# frozen_string_literal: true

require_relative "producer_support"

describe "Async::Kafka::Producer" do
  describe "configuration" do
    it "must be created inside a reactor" do
      error = pt_outcome {PK::Producer.new(bootstrap_servers: "127.0.0.1:1")}
      expect(error).to be_a(PK::ReactorRequiredError)
      expect(error.message).to be(:include?, "Async reactor")
    end

    it "refuses produce outside a reactor" do
      producer = nil
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options)
        producer.close
      end
      error = pt_outcome {producer.produce("t", "v")}
      expect(error).to be_a(PK::ReactorRequiredError)
    end

    it "needs bootstrap servers or a cluster, not both" do
      Sync do
        expect {PK::Producer.new}.to raise_exception(PK::ConfigError, message: be(:include?, "bootstrap_servers"))
        cluster = PK::Cluster.new(bootstrap_servers: "127.0.0.1:1")
        expect {PK::Producer.new(bootstrap_servers: "a:1", cluster: cluster)}.to raise_exception(PK::ConfigError)
        cluster.close
      end
    end

    it "validates acks, limits, timeouts and compression" do
      Sync do
        bad = [
          {acks: 2}, {acks: "some"}, {linger: -1}, {max_batch_bytes: 0}, {max_buffered_records: 0},
          {max_buffered_bytes: 0}, {delivery_timeout: 0}, {request_timeout: 0}, {max_in_flight: 0},
          {retries: -1}, {max_block: -1}, {max_message_bytes: 0}, {compression: :nope}, {partitioner: Object.new},
          {delivery_timeout: 1, linger: 1, request_timeout: 1}
        ]
        bad.each do |options|
          error = pt_outcome {PK::Producer.new(bootstrap_servers: "127.0.0.1:1", **options)}
          expect(error).to be_a(PK::ConfigError)
        end
      end
    end

    it "is idempotent by default, also with an explicit acks: :all" do
      Sync do
        [{}, {acks: :all}, {acks: -1}].each do |options|
          producer = PK::Producer.new(bootstrap_servers: "127.0.0.1:1", **options)
          expect(producer.idempotent?).to be == true
          producer.close(flush: false)
        end
      end
    end

    it "switches idempotence off with an info log when it was not asked for and acks or retries conflict (like Java)" do
      Sync do
        [[{acks: 1}, "acks is set to 1, not set to 'all'"], [{acks: 0}, "acks is set to 0"],
         [{retries: 0}, "retries is set to 0"]].each do |options, text|
          lines = []
          logger = Object.new
          logger.define_singleton_method(:info) {|_subject, message| lines << message}
          producer = PK::Producer.new(bootstrap_servers: "127.0.0.1:1", logger: logger, **options)
          expect(producer.idempotent?).to be == false
          expect(lines.size).to be == 1
          expect(lines.first).to be(:include?, "Idempotence will be disabled because #{text}")
          producer.close(flush: false)
        end
      end
    end

    it "raises ConfigError for acks other than :all or retries: 0 when idempotent: true was explicit" do
      Sync do
        [[{acks: 1}, "acks"], [{acks: 0}, "acks"], [{retries: 0}, "retries"]].each do |options, named|
          error = pt_outcome {PK::Producer.new(bootstrap_servers: "127.0.0.1:1", idempotent: true, **options)}
          expect(error).to be_a(PK::ConfigError)
          expect(error).to be_a(PK::Error)
          expect(error.message).to be(:include?, named)
        end
      end
    end

    it "always raises ConfigError for max_in_flight above 5 unless idempotent: false, even if another conflict disabled idempotence" do
      Sync do
        [{}, {idempotent: true}, {acks: 1}, {retries: 0}, {acks: 1, retries: 0}].each do |options|
          error = pt_outcome {PK::Producer.new(bootstrap_servers: "127.0.0.1:1", max_in_flight: 6, **options)}
          expect(error).to be_a(PK::ConfigError)
          expect(error.message).to be(:include?, "max_in_flight")
        end
        # Java checks retries, then acks, then max in flight: the first explicit conflict raises first.
        error = pt_outcome {PK::Producer.new(bootstrap_servers: "127.0.0.1:1", idempotent: true, acks: 1, max_in_flight: 6)}
        expect(error.message).to be(:include?, "acks")
      end
    end

    it "accepts any acks, retries and max_in_flight with idempotent: false" do
      Sync do
        [{acks: 1}, {acks: 0}, {retries: 0}, {max_in_flight: 10}].each do |options|
          off = PK::Producer.new(bootstrap_servers: "127.0.0.1:1", idempotent: false, **options)
          expect(off.idempotent?).to be == false
          off.close(flush: false)
        end
      end
    end
  end

  describe "#produce input" do
    it "validates topic, key, value, headers, timestamp and partition" do
      pt_run(topics: {"t" => 3}) do |producer|
        ["", "bad topic", "a/b", ".", "..", nil, :sym, "x" * 250].each do |topic|
          expect {producer.produce(topic, "v")}.to raise_exception(ArgumentError, message: be(:include?, "topic"))
        end
        expect {producer.produce("t", "v", key: 1)}.to raise_exception(ArgumentError, message: be(:include?, "key"))
        expect {producer.produce("t", 5)}.to raise_exception(ArgumentError, message: be(:include?, "value"))
        expect {producer.produce("t", "v", headers: 5)}.to raise_exception(ArgumentError, message: be(:include?, "headers"))
        expect {producer.produce("t", "v", headers: [["a"]])}.to raise_exception(ArgumentError)
        expect {producer.produce("t", "v", headers: {"a" => 1})}.to raise_exception(ArgumentError)
        expect {producer.produce("t", "v", timestamp: "now")}.to raise_exception(ArgumentError, message: be(:include?, "timestamp"))
        expect {producer.produce("t", "v", partition: -1)}.to raise_exception(ArgumentError, message: be(:include?, "partition"))
        expect {producer.produce("t", "v", partition: 3)}.to raise_exception(ArgumentError, message: be(:include?, "out of range for topic \"t\""))
        expect(producer.buffered_records).to be == 0
      end
    end

    it "rejects a record larger than the message limit before buffering it" do
      pt_run(topics: {"t" => 1}, max_batch_bytes: 1000) do |producer, broker|
        error = pt_outcome {producer.produce("t", "x" * 1000)}
        expect(error).to be_a(PK::MessageTooLargeError)
        expect(error.message).to be(:include?, "\"t\"")
        expect(producer.buffered_records).to be == 0
        producer.produce("t", "x" * 800).wait(timeout: 2)
        expect(pt_log(broker, "t", 0).size).to be == 1
      end
    end

    it "lets a single record exceed max_batch_bytes up to max_message_bytes (a batch of its own)" do
      pt_run(topics: {"t" => 1}, max_batch_bytes: 1000, max_message_bytes: 5000) do |producer, broker|
        report = producer.produce_sync("t", "x" * 3000, timeout: 2)
        expect(report.offset).to be == 0
        call = broker.produce_calls.first
        expect(call.partitions.first.bytes.bytesize).to be > 3000
      end
    end

    it "copies strings so later mutation by the caller cannot corrupt the buffer" do
      pt_run(topics: {"t" => 1}, linger: 0.05) do |producer, broker|
        value = +"before"
        handle = producer.produce("t", value)
        value << "-after"
        handle.wait(timeout: 2)
        expect(pt_log(broker, "t", 0).first.value).to be == "before"
      end
    end
  end

  describe "what the broker receives" do
    it "carries keys, values, headers, timestamps and the batch fields (decoded with the project's own codec)" do
      pt_run(topics: {"t" => 1}, idempotent: true) do |producer, broker|
        handles = [
          producer.produce("t", "v1", key: "k1", headers: {"h1" => "a", :h2 => nil}, timestamp: 1_700_000_000_123),
          producer.produce("t", nil, key: "k2", headers: [["dup", "1"], ["dup", "2"]], timestamp: Time.at(1_700_000_001, 500, :millisecond)),
          producer.produce("t", "v3")
        ]
        reports = handles.map {|h| h.wait(timeout: 2)}
        expect(reports.map(&:offset)).to be == [0, 1, 2]
        expect(reports.map(&:partition).uniq).to be == [0]
        expect(reports.first.timestamp).to be == 1_700_000_000_123
        expect(reports[1].timestamp).to be == 1_700_000_001_500

        request = broker.requests_for(0).first
        expect(request.version).to be == 11
        expect(request.message.acks).to be == -1
        expect(request.message.transactional_id).to be == nil
        batches = request.message.topic_data.first.partition_data.first.records
        decoded = PK::RecordBatch.decode_all(batches)
        expect(decoded[:partial]).to be == false
        batch = decoded[:batches].first
        expect(batch.compression).to be == :none
        expect(batch.producer_id).to be >= 1000
        expect(batch.producer_epoch).to be == 0
        expect(batch.base_sequence).to be == 0
        expect(batch.transactional?).to be == false
        expect(batch.timestamp_type).to be == :create_time
        expect(batch.records.map(&:key)).to be == ["k1", "k2", nil]
        expect(batch.records.map(&:value)).to be == ["v1", nil, "v3"]
        expect(batch.records[0].headers).to be == [["h1", "a"], ["h2", nil]]
        expect(batch.records[1].headers).to be == [["dup", "1"], ["dup", "2"]]
        expect(batch.records.map(&:timestamp).first(2)).to be == [1_700_000_000_123, 1_700_000_001_500]
        expect(batch.base_timestamp).to be == 1_700_000_000_123
        expect(batch.max_timestamp).to be == batch.records.map(&:timestamp).max
      end
    end

    it "sends non-idempotent batches without a producer id or sequence, and never calls InitProducerId" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        producer.produce_sync("t", "v", timeout: 2)
        batch = broker.directory.batches[["t", 0]].first
        expect([batch.producer_id, batch.producer_epoch, batch.base_sequence]).to be == [-1, -1, -1]
        expect(broker.directory.init_requests).to be == []
      end
    end

    it "compresses batches with gzip and flags them" do
      pt_run(topics: {"t" => 1}, compression: :gzip, idempotent: false) do |producer, broker|
        handles = 20.times.map {|i| producer.produce("t", "value-#{i}" * 20)}
        pt_wait_all(handles)
        batches = broker.directory.batches[["t", 0]]
        expect(batches.map(&:compression).uniq).to be == [:gzip]
        expect(pt_log(broker, "t", 0).size).to be == 20
        expect(pt_log(broker, "t", 0).first.value).to be == "value-0" * 20
      end
    end

    it "sends the Produce request on a dedicated :produce connection" do
      pt_run(topics: {"t" => 1}) do |producer, broker|
        producer.produce_sync("t", "v", timeout: 2)
        # bootstrap (closed), node :normal (InitProducerId), node :produce
        expect(broker.connections_accepted).to be >= 3
        expect(broker.requests_for(0).map(&:connection).uniq.size).to be == 1
        expect(broker.requests_for(22).first.connection).not.to be == broker.requests_for(0).first.connection
        init = broker.directory.init_requests.first.message
        expect([init.transactional_id, init.producer_id, init.producer_epoch]).to be == [nil, -1, -1]
      end
    end
  end

  describe "batching" do
    it "puts records that arrive within the linger time into one batch" do
      pt_run(topics: {"t" => 1}, linger: 0.1, idempotent: false) do |producer, broker|
        handles = 50.times.map {|i| producer.produce("t", "v#{i}")}
        pt_wait_all(handles)
        expect(broker.requests_for(0).size).to be == 1
        expect(broker.directory.batches[["t", 0]].map {|b| b.records.size}).to be == [50]
        expect(pt_log(broker, "t", 0).map(&:value)).to be == 50.times.map {|i| "v#{i}"}
      end
    end

    it "waits for the linger time before sending a small batch" do
      pt_run(topics: {"t" => 1}, linger: 0.15, delivery_timeout: 5) do |producer, broker|
        producer.produce_sync("t", "warm-up", timeout: 3) # metadata, producer id, connections
        start = pt_now
        producer.produce("t", "v").wait(timeout: 2)
        elapsed = pt_now - start
        expect(elapsed).to be >= 0.13
        expect(elapsed).to be < 1.0
      end
    end

    it "seals a batch when it is full and keeps every encoded batch within max_batch_bytes" do
      pt_run(topics: {"t" => 1}, linger: 5, delivery_timeout: 30, max_batch_bytes: 2000, idempotent: false) do |producer, broker|
        handles = 40.times.map {|i| producer.produce("t", "payload-#{i}-" + "x" * 200)}
        producer.flush(timeout: 5)
        expect(handles.all?(&:succeeded?)).to be == true
        sizes = broker.produce_calls.flat_map {|c| c.partitions.map {|p| p.bytes.bytesize}}
        expect(sizes.size).to be > 3
        expect(sizes.max).to be <= 2000
        expect(pt_log(broker, "t", 0).map(&:value)).to be == 40.times.map {|i| "payload-#{i}-" + "x" * 200}
      end
    end

    it "sends everything buffered on flush without waiting for the linger time" do
      pt_run(topics: {"t" => 2}, linger: 20, delivery_timeout: 60, request_timeout: 1) do |producer, broker|
        handles = 5.times.map {|i| producer.produce("t", "v#{i}", partition: i % 2)}
        start = pt_now
        producer.flush(timeout: 5)
        expect(pt_now - start).to be < 2
        expect(handles.all?(&:succeeded?)).to be == true
        expect(pt_log(broker, "t", 0).size + pt_log(broker, "t", 1).size).to be == 5
      end
    end

    it "groups the batches of all partitions of one broker into one request" do
      pt_run(topics: {"t" => 3}, linger: 0.1, idempotent: false) do |producer, broker|
        handles = 6.times.map {|i| producer.produce("t", "v#{i}", partition: i % 3)}
        pt_wait_all(handles)
        expect(broker.requests_for(0).size).to be == 1
        expect(broker.produce_calls.first.partitions.map(&:partition).sort).to be == [0, 1, 2]
      end
    end

    it "splits a batch whose real encoding outgrows the limit (a codec that expands data)" do
      PK::Compression.register(:test_expander, id: 6) do |codec|
        codec.compress {|data| data + ("x" * data.bytesize)}
        codec.decompress {|data| data.byteslice(0, data.bytesize / 2)}
      end
      begin
        pt_run(topics: {"t" => 1}, compression: :test_expander, max_batch_bytes: 1500, linger: 5, delivery_timeout: 30,
          idempotent: true) do |producer, broker|
          handles = 6.times.map {|i| producer.produce("t", "r#{i}" + "y" * 200)}
          producer.flush(timeout: 5)
          expect(handles.all?(&:succeeded?)).to be == true
          sizes = broker.produce_calls.flat_map {|c| c.partitions.map {|p| p.bytes.bytesize}}
          expect(sizes.max).to be <= 1500
          batches = broker.directory.batches[["t", 0]]
          expect(batches.size).to be > 1
          expect(pt_log(broker, "t", 0).map(&:value).map {|v| v[0, 2]}).to be == %w[r0 r1 r2 r3 r4 r5]
          expect(batches.map(&:base_sequence)).to be == batches.each_with_index.map {|b, i| batches.first(i).sum {|x| x.records.size}}
        end
      ensure
        PK::Compression.default.unregister(:test_expander)
      end
    end
  end

  describe "partitioning" do
    it "places keyed records exactly where Murmur2 says (Java compatible) and is deterministic" do
      pt_run(topics: {"t" => 3}, idempotent: false) do |producer, broker|
        keys = (0..20).map {|i| "key-#{i}"}
        handles = keys.map {|k| producer.produce("t", "v-#{k}", key: k)}
        reports = handles.map {|h| h.wait(timeout: 2)}
        reports.zip(keys).each do |report, key|
          expect(report.partition).to be == PK::Partitioner::Murmur2.partition(key, 3)
        end
        3.times do |partition|
          pt_log(broker, "t", partition).each do |stored|
            expect(PK::Partitioner::Murmur2.partition(stored.key, 3)).to be == partition
          end
        end
        again = producer.produce_sync("t", "again", key: "key-3", timeout: 2)
        expect(again.partition).to be == reports[3].partition
      end
    end

    it "hashes with the total partition count even when a partition has no leader" do
      directory = FakeBroker::Directory.new({"t" => [1, -1, 1, 1]})
      pt_run(directory: directory, idempotent: false) do |producer, broker|
        expect(PK::Partitioner::Murmur2.partition("key-0", 4)).to be == 1 # led by nobody
        handle = producer.produce("t", "v", key: "key-0")
        expect(handle.partition).to be == 1
        sleep 0.1
        expect(handle.done?).to be == false # waits for a leader instead of being rerouted
        directory.topics["t"][1] = 1
        expect(handle.wait(timeout: 3).offset).to be == 0
      end
    end

    it "keeps keyless records of a batch together, then moves on to another partition" do
      pt_run(topics: {"t" => 3}, linger: 10, delivery_timeout: 60, idempotent: false) do |producer, broker|
        first = 3.times.map {producer.produce("t", "a")}
        producer.flush(timeout: 5)
        second = 3.times.map {producer.produce("t", "b")}
        producer.flush(timeout: 5)
        expect(first.map(&:partition).uniq.size).to be == 1
        expect(second.map(&:partition).uniq.size).to be == 1
        expect(first.first.partition).not.to be == second.first.partition
      end
    end

    it "avoids partitions without a leader for keyless records" do
      directory = FakeBroker::Directory.new({"t" => [1, -1, 1]})
      pt_run(directory: directory, linger: 10, delivery_timeout: 60, idempotent: false) do |producer|
        used = 6.times.map do
          handle = producer.produce("t", "v")
          producer.flush(timeout: 5)
          handle.partition
        end
        expect(used.uniq.sort).to be == [0, 2]
      end
    end

    it "honours an explicit partition over the key" do
      pt_run(topics: {"t" => 3}, idempotent: false) do |producer, broker|
        report = producer.produce_sync("t", "v", key: "key-1", partition: 2, timeout: 2)
        expect(report.partition).to be == 2
        expect(pt_log(broker, "t", 2).size).to be == 1
      end
    end

    it "accepts a callable partitioner and rejects answers outside the partition range" do
      picks = []
      custom = lambda do |topic:, key:, value:, partition_count:, available_partitions:|
        picks << [topic, key, value, partition_count, available_partitions]
        1
      end
      pt_run(topics: {"t" => 3}, partitioner: custom, idempotent: false) do |producer, broker|
        expect(producer.produce_sync("t", "v", key: "k", timeout: 2).partition).to be == 1
        expect(picks).to be == [["t", "k", "v", 3, [0, 1, 2]]]
      end
      wild = ->(**) {7}
      pt_run(topics: {"t" => 3}, partitioner: wild) do |producer|
        expect {producer.produce("t", "v")}.to raise_exception(ArgumentError, message: be(:include?, "chose 7"))
        expect(producer.buffered_records).to be == 0
      end
    end

    it "supports the RoundRobin and Manual partitioners" do
      pt_run(topics: {"t" => 3}, partitioner: PK::Partitioner::RoundRobin.new, idempotent: false) do |producer|
        expect(6.times.map {producer.produce("t", "v", key: "same").partition}).to be == [0, 1, 2, 0, 1, 2]
      end
      pt_run(topics: {"t" => 3}, partitioner: PK::Partitioner::Manual.new, idempotent: false) do |producer|
        expect {producer.produce("t", "v")}.to raise_exception(ArgumentError, message: be(:include?, "pass partition:"))
        expect(producer.produce("t", "v", partition: 1).partition).to be == 1
      end
    end
  end

  describe "topics and metadata" do
    it "waits for a topic that appears while produce is waiting for its metadata" do
      directory = FakeBroker::Directory.new({})
      pt_run(directory: directory, idempotent: false, metadata_wait: 3) do |producer, broker, task|
        task.async {sleep 0.2; directory.topics["late"] = [1]}
        start = pt_now
        report = producer.produce_sync("late", "v", timeout: 3)
        expect(report.offset).to be == 0
        expect(pt_now - start).to be >= 0.15
      end
    end

    it "fails produce with a clear error when the topic never appears" do
      pt_run(topics: {}, idempotent: false, metadata_wait: 0.3) do |producer|
        error = pt_outcome {producer.produce("ghost", "v")}
        expect(error).to be_a(PK::Errors::UnknownTopicOrPartition)
        expect(error.message).to be(:include?, "\"ghost\"")
        expect(error.message).to be(:include?, "never auto-creates")
        expect(error.message).to be(:include?, "create it first")
        expect(error.message).to be(:include?, "Admin#create_topic")
        expect(producer.buffered_records).to be == 0
      end
    end

    it "fails produce with the topic's own error when it is not retriable" do
      directory = FakeBroker::Directory.new({"t" => 1})
      pt_run(directory: directory, idempotent: false, metadata_wait: 2) do |producer, broker|
        broker.on(3) do |request|
          resp = PK::Protocol::Messages::MetadataResponse
          resp.new(brokers: [resp::MetadataResponseBroker.new(node_id: 1, host: "127.0.0.1", port: broker.port)],
            topics: [resp::MetadataResponseTopic.new(name: "secret", error_code: 29, partitions: [])])
        end
        error = pt_outcome {producer.produce("secret", "v")}
        expect(error).to be_a(PK::Errors::TopicAuthorizationFailed)
      end
    end

    it "fails records of a partition without a leader with a DeliveryTimeoutError that says so" do
      directory = FakeBroker::Directory.new({"t" => [-1]})
      pt_run(directory: directory, idempotent: false, delivery_timeout: 0.4, request_timeout: 0.1) do |producer|
        handle = producer.produce("t", "v", partition: 0)
        error = pt_outcome {handle.wait(timeout: 3)}
        expect(error).to be_a(PK::DeliveryTimeoutError)
        expect(error.message).to be(:include?, "t-0")
        expect(error.message).to be(:include?, "no leader")
      end
    end
  end

  describe "backpressure" do
    it "blocks produce (not the reactor) while the buffer is full, then continues when records complete" do
      pt_run(topics: {"t" => 1}, max_buffered_records: 3, idempotent: false) do |producer, broker, task|
        broker.produce_hook = ->(_call) {FakeBroker::Delay.new(0.15, nil)}
        producer.produce_sync("t", "warm", timeout: 3) # warm connections (delay applies, but nothing is buffered)
        ticks = 0
        ticker = task.async {loop {sleep 0.01; ticks += 1}}
        handles = 3.times.map {|i| producer.produce("t", "v#{i}")}
        expect(producer.buffered_records).to be == 3
        start = pt_now
        blocked = producer.produce("t", "blocked")
        waited = pt_now - start
        expect(waited).to be >= 0.05
        expect(ticks).to be > 3 # the reactor kept running while produce waited
        ticker.stop
        expect(pt_wait_all(handles + [blocked]).all? {|r| r.is_a?(PK::DeliveryReport)}).to be == true
      end
    end

    it "raises BufferFullError after max_block seconds and accepts records again once there is room" do
      pt_run(topics: {"t" => 1}, max_buffered_records: 2, max_block: 0.05, idempotent: false) do |producer, broker|
        gate = true
        broker.produce_hook = ->(_call) {gate ? FakeBroker::Delay.new(0.25, nil) : nil}
        producer.produce_sync("t", "warm", timeout: 3)
        handles = 2.times.map {|i| producer.produce("t", "v#{i}")}
        start = pt_now
        error = pt_outcome {producer.produce("t", "overflow")}
        expect(error).to be_a(PK::BufferFullError)
        expect(pt_now - start).to be >= 0.045
        expect(error.message).to be(:include?, "buffer is full")
        gate = false
        pt_wait_all(handles)
        expect(producer.produce_sync("t", "after", timeout: 2).offset).to be >= 3
      end
    end

    it "limits buffered bytes too, and releases them when records fail" do
      pt_run(topics: {"t" => 1}, max_buffered_bytes: 1000, max_block: 0.05, idempotent: false) do |producer, broker|
        broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => 29})}
        producer.produce_sync("t", "warm", timeout: 3) rescue nil
        first = producer.produce("t", "x" * 600)
        expect(pt_outcome {first.wait(timeout: 2)}).to be_a(PK::Errors::TopicAuthorizationFailed)
        expect(producer.buffered_bytes).to be == 0
        broker.produce_hook = ->(_call) {FakeBroker::Delay.new(0.25, nil)}
        a = producer.produce("t", "x" * 600)
        error = pt_outcome {producer.produce("t", "y" * 600)}
        expect(error).to be_a(PK::BufferFullError)
        expect(a.wait(timeout: 3)).to be_a(PK::DeliveryReport)
      end
    end
  end

  describe "handles, flush and close" do
    it "waits with a timeout without cancelling the record" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        producer.produce_sync("t", "warm", timeout: 3)
        broker.produce_hook = ->(_call) {FakeBroker::Delay.new(0.2, nil)}
        handle = producer.produce("t", "slow")
        error = pt_outcome {handle.wait(timeout: 0.05)}
        expect(error).to be_a(PK::WaitTimeoutError)
        expect(handle.done?).to be == false
        expect(handle.wait(timeout: 3).offset).to be == 1
        expect(handle.succeeded?).to be == true
      end
    end

    it "flush raises WaitTimeoutError when records are still pending" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        producer.produce_sync("t", "warm", timeout: 3)
        broker.produce_hook = ->(_call) {FakeBroker::Delay.new(0.2, nil)}
        handle = producer.produce("t", "slow")
        expect {producer.flush(timeout: 0.05)}.to raise_exception(PK::WaitTimeoutError)
        producer.flush(timeout: 3)
        expect(handle.succeeded?).to be == true
      end
    end

    it "calls the delivery callback in its own fiber and survives a raising callback" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer|
        seen = []
        producer.produce("t", "a") {|handle| raise "callback bug"}
        producer.produce("t", "b") {|handle| seen << handle.report.offset}
        producer.flush(timeout: 3)
        expect(pt_until {seen.size == 1}).to be == true
        expect(seen).to be == [1]
      end
    end

    it "close flushes by default, is idempotent and refuses new records" do
      pt_run(topics: {"t" => 1}, linger: 5, delivery_timeout: 60) do |producer, broker|
        handles = 5.times.map {|i| producer.produce("t", "v#{i}")}
        producer.close
        expect(handles.all?(&:succeeded?)).to be == true
        expect(producer.closed?).to be == true
        producer.close
        expect {producer.produce("t", "late")}.to raise_exception(PK::ProducerClosedError)
        expect(pt_log(broker, "t", 0).size).to be == 5
      end
    end

    it "close(flush: false) fails what is still buffered with ProducerClosedError" do
      pt_run(topics: {"t" => 1}, linger: 5, delivery_timeout: 60) do |producer, broker|
        handles = 3.times.map {|i| producer.produce("t", "v#{i}")}
        producer.close(flush: false)
        errors = pt_wait_all(handles)
        expect(errors.map(&:class).uniq).to be == [PK::ProducerClosedError]
        expect(producer.buffered_records).to be == 0
        expect(broker.requests_for(0)).to be == []
      end
    end

    it "fails records still in flight when close cannot wait for them" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        producer.produce_sync("t", "warm", timeout: 3)
        broker.produce_hook = ->(_call) {FakeBroker::Hang.new}
        handle = producer.produce("t", "stuck")
        expect(pt_until {broker.requests_for(0).size == 2}).to be == true
        producer.close(timeout: 0.1)
        expect(pt_outcome {handle.wait(timeout: 1)}).to be_a(PK::ProducerClosedError)
      end
    end

    it "lets concurrent closers share one shutdown" do
      pt_run(topics: {"t" => 1}) do |producer, broker, task|
        handles = 3.times.map {|i| producer.produce("t", "v#{i}")}
        closers = 3.times.map {task.async {producer.close}}
        closers.each(&:wait)
        expect(handles.all?(&:succeeded?)).to be == true
        expect(producer.closed?).to be == true
      end
    end

    it "may be closed from inside a delivery callback" do
      pt_run(topics: {"t" => 1}) do |producer, broker, task|
        closed = false
        producer.produce("t", "a") {|_handle| producer.close; closed = true}
        pending = producer.produce("t", "b")
        expect(pt_until(3) {closed}).to be == true
        expect(pending.wait(timeout: 1)).to be_a(PK::DeliveryReport)
        expect(producer.closed?).to be == true
      end
    end

    it "does not deadlock when a delivery callback closes while another fiber is already closing" do
      # No pt_run here: its ensure would close again and hang on the very deadlock under test.
      FakeBroker.run(topics: {"t" => 1}) do |broker, task|
        producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options)
        callback_closed = false
        producer.produce("t", "a") {|_handle| producer.close; callback_closed = true}
        closer = task.async {producer.close(timeout: 2)} # already closing when the callback runs
        finished = begin
          task.with_timeout(3) {closer.wait}
          true
        rescue Async::TimeoutError
          false
        ensure
          closer.stop # a stuck closer would otherwise keep the reactor alive
        end
        expect(finished).to be == true
        expect(callback_closed).to be == true
        expect(producer.closed?).to be == true
      end
    end

    it "fails pending records instead of hanging when the reactor ends without close" do
      handle = nil
      Async do |task|
        broker = FakeBroker.new(topics: {"t" => 1}).start(task)
        broker.produce_hook = ->(_call) {FakeBroker::Hang.new}
        producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options)
        handle = producer.produce("t", "v")
        expect(pt_until {broker.requests_for(0).size == 1}).to be == true
        # the block ends here: the reactor stops the producer's (transient) fibers
      end
      expect(handle.done?).to be == true
      expect(handle.error).to be_a(PK::ProducerClosedError)
    end

    it "does not hang handles when a sender crashes: they fail with ProducerFatalError" do
      crash = Module.new do
        def build_request(batches)
          raise "boom in sender"
        end
      end
      PK::Producer::Sender.prepend(crash)
      begin
        pt_run(topics: {"t" => 1}, idempotent: false) do |producer|
          handle = producer.produce("t", "v")
          error = pt_outcome {handle.wait(timeout: 3)}
          expect(error).to be_a(PK::ProducerFatalError)
          expect(error.message).to be(:include?, "boom in sender")
          expect(error.cause).to be_a(RuntimeError)
          expect {producer.produce("t", "again")}.to raise_exception(PK::ProducerFatalError)
          producer.close
          expect(producer.closed?).to be == true
        end
      ensure
        crash.send(:remove_method, :build_request)
      end
    end

    it "uses an existing cluster and leaves it open on close" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        cluster = PK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
        producer = PK::Producer.new(cluster: cluster, **pt_options, idempotent: false)
        expect(producer.produce_sync("t", "v", timeout: 3).offset).to be == 0
        producer.close
        expect(cluster.closed?).to be == false
        expect(cluster.refresh_metadata!(force: true).topics.keys).to be == ["t"]
        cluster.close
      end
    end

    it "produce_sync raises the delivery error" do
      pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
        broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => 29})}
        error = pt_outcome {producer.produce_sync("t", "v", timeout: 3)}
        expect(error).to be_a(PK::Errors::TopicAuthorizationFailed)
      end
    end
  end

  describe "many fibers" do
    it "delivers from many concurrent fibers, keeping each fiber's order per partition" do
      pt_run(topics: {"t" => 3}, linger: 0.02) do |producer, broker, task|
        fibers = 10.times.map do |f|
          task.async do
            50.times.map {|i| producer.produce("t", "f#{f}-#{i}", key: "fiber-#{f}")}
          end
        end
        handles = fibers.flat_map(&:wait)
        results = pt_wait_all(handles)
        expect(results.all? {|r| r.is_a?(PK::DeliveryReport)}).to be == true
        10.times do |f|
          partition = PK::Partitioner::Murmur2.partition("fiber-#{f}", 3)
          mine = pt_log(broker, "t", partition).map(&:value).select {|v| v.start_with?("f#{f}-")}
          expect(mine).to be == 50.times.map {|i| "f#{f}-#{i}"}
        end
        offsets = results.map {|r| [r.partition, r.offset]}
        expect(offsets.uniq.size).to be == 500
      end
    end
  end
end

describe "Async::Kafka::Producer caller-owned input" do
  it "is not affected by a topic String the caller mutates after produce returns" do
    pt_run(topics: {"orders" => 1}, linger: 3600, delivery_timeout: 7200) do |producer, broker|
      topic = +"orders"
      handle = producer.produce(topic, "v")
      topic.replace("ordexs")
      producer.flush(timeout: 5)
      expect(handle.wait(timeout: 5).topic).to be == "orders"
      expect(pt_values(broker, "orders")).to be == ["v"]
    end
  end
end

describe "Async::Kafka::Producer#close when its caller is cancelled" do
  def hanging_broker
    FakeBroker.run(topics: {"t" => 1}) do |broker, task|
      broker.produce_hook = ->(_call) {FakeBroker::Hang.new}
      producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options)
      producer.produce("t", "v")
      yield producer, broker, task
    end
  end

  it "still shuts down, so later closers do not wait forever, when the first closer is stopped while flushing" do
    hanging_broker do |producer, broker, task|
      closer = task.async {producer.close}
      expect(pt_until {broker.requests_for(0).size == 1}).to be == true # the flush is waiting for the answer
      closer.stop
      task.with_timeout(3) {producer.close(flush: false)}
      expect(producer.closed?).to be == true
    end
  end

  it "shuts down when an outer timeout interrupts the flush" do
    hanging_broker do |producer, broker, task|
      expect(pt_until {broker.requests_for(0).size == 1}).to be == true
      expect {task.with_timeout(0.2) {producer.close}}.to raise_exception(Async::TimeoutError)
      expect(producer.closed?).to be == true
      task.with_timeout(3) {producer.close} # returns at once
    end
  end
end

describe "Async::Kafka::Producer refresh requests" do
  class RefreshClock
    attr_accessor :now

    def initialize(now) = @now = now
    def call = @now
  end

  def metadata_topics(broker) = broker.requests_for(3).map {|r| r.message.topics&.map(&:name)}

  it "does not let a refresh of one topic swallow an older failure of another topic" do
    clock = RefreshClock.new(100.0)
    pt_run(topics: {"a" => 1, "b" => 1}, clock: clock) do |producer, broker|
      producer.produce("a", "x")
      producer.produce("b", "y")
      sent_at = clock.now
      clock.now = 101.0
      before = broker.requests_for(3).size # produce fetched the metadata of a and b itself
      pt_dispatcher(producer).stale_metadata(["a"])
      expect(pt_until {broker.requests_for(3).size == before + 1}).to be == true
      expect(metadata_topics(broker).last).to be == ["a"]
      pt_dispatcher(producer).stale_metadata(["b"], sent_at: sent_at) # b's request was sent before a's refresh began
      expect(pt_until {broker.requests_for(3).size == before + 2}).to be == true
      expect(metadata_topics(broker).last).to be == ["b"]
    end
  end

  it "still treats a failure older than a refresh of the same topic as covered by it" do
    clock = RefreshClock.new(100.0)
    pt_run(topics: {"a" => 1}, clock: clock) do |producer, broker|
      producer.produce("a", "x")
      sent_at = clock.now
      clock.now = 101.0
      before = broker.requests_for(3).size
      pt_dispatcher(producer).stale_metadata(["a"])
      expect(pt_until {broker.requests_for(3).size == before + 1}).to be == true
      pt_dispatcher(producer).stale_metadata(["a"], sent_at: sent_at)
      sleep 0.1
      expect(broker.requests_for(3).size).to be == before + 1
    end
  end

  # Makes the producer's forced metadata refreshes fail (after `gate`, when given) and counts them.
  def failing_refreshes(producer, gate: nil)
    state = {calls: 0, failing: true}
    cluster = pt_cluster(producer)
    cluster.singleton_class.prepend(Module.new do
      define_method(:refresh_metadata!) do |*args, **kwargs|
        next super(*args, **kwargs) unless state[:failing]
        state[:calls] += 1
        sleep 0.001 # a real refresh does I/O: it never fails before the dispatcher has stored its task
        gate&.wait
        raise PK::ConnectionError, "refresh failed"
      end
    end)
    state
  end

  it "does not let a failed refresh cover an older failure: a later request for the topic refreshes again" do
    clock = RefreshClock.new(100.0)
    pt_run(topics: {"a" => 1}, clock: clock, retry_backoff: 0.01, retry_backoff_max: 0.01) do |producer, broker|
      producer.produce("a", "x")
      sent_at = clock.now
      clock.now = 101.0
      state = failing_refreshes(producer)
      pt_dispatcher(producer).stale_metadata(["a"])
      expect(pt_until {state[:calls] == 1 && !pt_cluster(producer).metadata_tracker.refreshing?}).to be == true
      state[:failing] = false
      clock.now = 102.0 # the tracker's retry backoff is measured on the (frozen) clock
      before = broker.requests_for(3).size
      pt_dispatcher(producer).stale_metadata(["a"], sent_at: sent_at) # sent before the failed refresh began: no metadata came of it
      expect(pt_until {broker.requests_for(3).size == before + 1}).to be == true
    end
  end

  it "asks again, after the retry backoff, for a request that was folded into a refresh that then failed" do
    clock = RefreshClock.new(100.0)
    pt_run(topics: {"a" => 1}, clock: clock, retry_backoff: 0.01, retry_backoff_max: 0.01) do |producer, broker|
      producer.produce("a", "x")
      sent_at = clock.now
      clock.now = 101.0
      gate = Async::Condition.new
      state = failing_refreshes(producer, gate: gate)
      pt_dispatcher(producer).stale_metadata(["a"])
      expect(pt_until {state[:calls] == 1}).to be == true
      pt_dispatcher(producer).stale_metadata(["a"], sent_at: sent_at) # covered by the refresh in flight, as far as anyone knows
      state[:failing] = false
      before = broker.requests_for(3).size
      gate.signal # the refresh fails; its backoff is measured on the (frozen) producer clock
      expect(pt_until {!pt_cluster(producer).metadata_tracker.refreshing?}).to be == true
      sleep 0.1
      expect(broker.requests_for(3).size).to be == before # gated by the retry backoff
      clock.now = 102.0
      expect(pt_until {broker.requests_for(3).size == before + 1}).to be == true
    end
  end
end

describe "Async::Kafka::Producer after its reactor stopped" do
  it "refuses new records and lets close return instead of accepting handles that never settle" do
    producer = nil
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options)
      producer.produce("t", "first").wait(timeout: 3)
    end
    Sync do |task|
      expect(producer.closed?).to be == true
      expect {producer.produce("t", "second")}.to raise_exception(PK::ProducerClosedError)
      task.with_timeout(2) {producer.close} # must not wait for a shutdown nobody will run
    end
  end

  it "fails the records that were still buffered when the reactor stopped" do
    producer = nil
    handle = nil
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options(linger: 3600, delivery_timeout: 7200))
      handle = producer.produce("t", "pending")
    end
    Sync do
      expect(pt_outcome {handle.wait(timeout: 1)}).to be_a(PK::ProducerClosedError)
    end
  end
end

describe "Async::Kafka::Producer metadata_wait" do
  it "bounds the blocking metadata refresh itself, not just the pauses between attempts" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      broker.on(3) {FakeBroker::Hang.new}
      producer = PK::Producer.new(bootstrap_servers: broker.address,
        **pt_options(metadata_wait: 0.2, request_timeout_overhead: 1.0))
      begin
        started = pt_now
        error = pt_outcome {producer.produce("t", "v")}
        elapsed = pt_now - started
        expect(error).to be_a(PK::RequestTimeoutError)
        expect(error.message).to be(:include?, "metadata_wait")
        expect(elapsed).to be < 0.8 # the Metadata request alone would take its 1.0s deadline
        expect(producer.buffered_records).to be == 0
      ensure
        producer.close(flush: false)
      end
    end
  end

  it "makes one attempt even when metadata_wait is zero" do
    pt_run(topics: {"t" => 1}, metadata_wait: 0) do |producer|
      expect(producer.produce("t", "v").wait(timeout: 3)).to be_a(PK::DeliveryReport)
    end
  end

  it "lets the refresh it stopped waiting for finish, so its answer is cached" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      broker.on(3) {FakeBroker::Delay.new(0.5)} # a slow, but healthy, broker
      producer = PK::Producer.new(bootstrap_servers: broker.address,
        **pt_options(metadata_wait: 0.2, request_timeout_overhead: 5.0))
      begin
        expect(pt_outcome {producer.produce("t", "v")}).to be_a(PK::RequestTimeoutError)
        sleep 0.6 # the abandoned refresh completes on its own
        expect(producer.produce("t", "w").wait(timeout: 3)).to be_a(PK::DeliveryReport)
        expect(broker.requests_for(3).size).to be == 1
      ensure
        producer.close(flush: false)
      end
    end
  end
end
describe "Async::Kafka::Producer metadata refresh failures" do
  MetaMessages = Async::Kafka::Protocol::Messages unless defined?(MetaMessages)

  def topic_error_metadata(broker, topic, code)
    resp = MetaMessages::MetadataResponse
    resp.new(brokers: [resp::MetadataResponseBroker.new(node_id: 1, host: "127.0.0.1", port: broker.port)],
      topics: [resp::MetadataResponseTopic.new(name: topic, error_code: code, partitions: [])])
  end

  # A producer with one batch queued for a partition that has no leader. The block is called once the batch is
  # queued, with a lambda that replaces what the broker answers to Metadata from then on.
  def with_leaderless_batch(delivery_timeout:)
    directory = FakeBroker::Directory.new({"t" => [-1]})
    pt_run(directory: directory, idempotent: false, delivery_timeout: delivery_timeout, request_timeout: 0.1) do |producer, broker|
      mode = :normal
      broker.on(3) do |request|
        case mode
        when :normal then broker.send(:metadata, request)
        when :unauthorized then topic_error_metadata(broker, "t", 29)
        when :unknown then topic_error_metadata(broker, "t", 3)
        when :garbage then FakeBroker::GarbageBody.new
        end
      end
      handle = producer.produce("t", "v", partition: 0)
      yield producer, handle, ->(value) {mode = value}
    end
  end

  it "fails queued leaderless batches with TopicAuthorizationFailed when a successful refresh reports it" do
    with_leaderless_batch(delivery_timeout: 1.5) do |_producer, handle, switch|
      switch.call(:unauthorized)
      started = pt_now
      error = pt_outcome {handle.wait(timeout: 5)}
      expect(error).to be_a(PK::Errors::TopicAuthorizationFailed)
      expect(pt_now - started).to be < 1.0
    end
  end

  it "keeps batches waiting when the refresh only says the topic is unknown (retriable)" do
    with_leaderless_batch(delivery_timeout: 0.6) do |_producer, handle, switch|
      switch.call(:unknown)
      error = pt_outcome {handle.wait(timeout: 5)}
      expect(error).to be_a(PK::DeliveryTimeoutError)
    end
  end

  it "classifies a Protocol::DecodeError as non-retriable instead of raising NoMethodError" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer|
      decode = PK::Protocol::DecodeError.new("bad metadata")
      expect(decode.retriable?).to be == false
      expect(pt_dispatcher(producer).send(:transient?, decode)).to be == false
    end
  end

  it "fails queued leaderless batches with the decode error when the Metadata body is garbled" do
    with_leaderless_batch(delivery_timeout: 1.5) do |_producer, handle, switch|
      switch.call(:garbage)
      started = pt_now
      error = pt_outcome {handle.wait(timeout: 5)}
      expect(error).to be_a(PK::Protocol::DecodeError)
      expect(pt_now - started).to be < 1.0
    end
  end

describe "Async::Kafka::Producer metadata refresh with a failing socket_factory" do
  it "fails the queued leaderless batch with the factory's own error instead of losing it in the refresh task" do
    failing = false
    factory = lambda do |host, port, connect_timeout:|
      raise "custom factory failure" if failing
      PK::Connection::DEFAULT_SOCKET_FACTORY.call(host, port, connect_timeout: connect_timeout)
    end
    directory = FakeBroker::Directory.new({"t" => [-1]})
    pt_run(directory: directory, idempotent: false, delivery_timeout: 3, request_timeout: 0.1, socket_factory: factory) do |producer, _broker|
      handle = producer.produce("t", "v", partition: 0)
      failing = true # every later metadata refresh has to dial again, and the factory raises
      started = pt_now
      error = pt_outcome {handle.wait(timeout: 5)}
      expect(error).to be_a(RuntimeError)
      expect(error.message).to be(:include?, "custom factory failure")
      expect(pt_now - started).to be < 2.0
    end
  end

  it "classifies an error that does not answer retriable? as not transient" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer|
      expect(pt_dispatcher(producer).send(:transient?, RuntimeError.new("x"))).to be == false
      expect(pt_dispatcher(producer).send(:transient?, PK::ConnectFailedError.new("x"))).to be == true
    end
  end
end
end

describe "Async::Kafka::Producer with old metadata" do
  it "sends to a known topic while the periodic metadata refresh is stuck (no stall every metadata_max_age)" do
    pt_run(topics: {"t" => 1}, idempotent: false, metadata_max_age: 0.2, metadata_min_age: 0) do |producer, broker|
      producer.produce("t", "warm").wait(timeout: 3)
      broker.on(3) {FakeBroker::Hang.new}
      sleep 0.4 # the cached metadata is now older than metadata_max_age; its renewal hangs
      started = pt_now
      expect(producer.produce("t", "after").wait(timeout: 3)).to be_a(PK::DeliveryReport)
      expect(pt_now - started).to be < 0.5
    end
  end

  it "watches the topics it uses and stops when it is closed" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options(idempotent: false))
      tracker = pt_cluster(producer).metadata_tracker
      producer.produce("t", "v").wait(timeout: 3)
      expect(tracker.watched).to be == ["t"]
      producer.close(flush: false)
      expect(tracker.watched).to be == []
    end
  end
end

describe "Async::Kafka::Producer background metadata renewal" do
  def partitions_of_a_after(partial_refreshes:)
    result = nil
    pt_run(topics: {"A" => 1, "B" => 1}, idempotent: false, metadata_max_age: 0.3, metadata_min_age: 0) do |producer, broker|
      cluster = pt_cluster(producer)
      producer.produce("A", "a").wait(timeout: 3)
      producer.produce("B", "b").wait(timeout: 3)
      broker.directory.topics["A"] << broker.node_id # A gains a partition
      deadline = pt_now + 1.0
      while pt_now < deadline && cluster.cached_metadata.topics["A"].partitions.size < 2
        cluster.refresh_metadata!(topics: ["B"], force: true) if partial_refreshes
        sleep 0.05
      end
      result = cluster.cached_metadata.topics["A"].partitions.size
    end
    result
  end

  it "renews a known idle topic even while another topic is refreshed partially all the time" do
    expect(partitions_of_a_after(partial_refreshes: true)).to be == 2
  end

  it "renews a known idle topic within metadata_max_age without partial refreshes" do
    expect(partitions_of_a_after(partial_refreshes: false)).to be == 2
  end
end
