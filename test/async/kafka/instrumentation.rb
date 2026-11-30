# frozen_string_literal: true

require_relative "processing_support"
require_relative "producer_support"

# Collects every event of an `instrumentation:` receiver as [name, payload].
class InstrumentLog
  attr_reader :events

  def initialize = @events = []

  def call(name, payload)
    @events << [name, payload]
    nil
  end

  def named(name) = @events.select {|event, _| event == name}.map(&:last)
end

# The ActiveSupport::Notifications shape: only `instrument`.
class InstrumentOnly
  attr_reader :events

  def initialize = @events = []

  def instrument(name, payload = {})
    @events << [name, payload]
  end
end

# Records the lines it is given, at any level.
class InstrumentLogger
  attr_reader :lines

  def initialize = @lines = []

  %i[debug info warn error].each do |level|
    define_method(level) {|*args, &block| @lines << [level, *args, block&.call]}
  end

  def texts(level) = @lines.select {|line| line[0] == level}.map {|line| line.drop(1).compact.map {|part| part.is_a?(Exception) ? part.message : part.to_s}.join(" ")}
end

E = Async::Kafka::Instrumentation::Events unless defined?(E)
INSTRUMENT_TINY = {max_batch_bytes: 250, linger: 0}.freeze

describe "Async::Kafka instrumentation" do
  describe "the option" do
    it "is accepted by every client schema, defaults to nil and rejects what cannot receive events" do
      [PK::Producer::OPTIONS, CK::Consumer::OPTIONS, PK::Processor::OPTIONS, PK::Admin::OPTIONS, PK::Cluster::OPTIONS].each do |schema|
        expect(schema.resolve({})[:instrumentation]).to be_nil
        expect(schema.resolve({instrumentation: InstrumentLog.new})[:instrumentation]).to be_a(InstrumentLog)
        expect {schema.resolve({instrumentation: 42})}.to raise_exception(PK::ConfigError, message: be =~ /instrumentation must respond/)
      end
    end

    it "builds a callable for #call and for #instrument, and none for nil" do
      logger = InstrumentLogger.new
      expect(PK::Instrumentation.build(nil, logger)).to be_nil
      call_log = InstrumentLog.new
      PK::Instrumentation.build(call_log, logger).call("a", {x: 1})
      expect(call_log.events).to be == [["a", {x: 1}]]
      only = InstrumentOnly.new
      PK::Instrumentation.build(only, logger).call("b", {y: 2})
      expect(only.events).to be == [["b", {y: 2}]]
      lam = []
      PK::Instrumentation.build(->(name, payload) {lam << [name, payload]}, logger).call("c", {})
      expect(lam).to be == [["c", {}]]
    end

    it "logs and ignores an exception of the receiver" do
      logger = InstrumentLogger.new
      receiver = PK::Instrumentation.build(->(_name, _payload) {raise "boom"}, logger)
      expect(receiver.call("request.async_kafka", {})).to be_nil
      expect(logger.texts(:warn).first).to be(:include?, "instrumentation raised on request.async_kafka")
    end

    it "passes the receiver to the runtime of every client" do
      log = InstrumentLog.new
      expect(PK::Runtime.from(instrumentation: log, logger: Console).instrumenter).not.to be_nil
      expect(PK::Runtime.from({}).instrumenter).to be_nil
      expect(PK::Producer::Config.build(instrumentation: log).runtime.instrumenter).not.to be_nil
      expect(PK::Producer::Config.build.runtime.instrumenter).to be_nil
    end

    it "costs nothing without a receiver: the payload block never runs and nothing is allocated" do
      runtime = PK::Runtime.default
      ran = false
      runtime.instrument("x") {ran = true; {}}
      expect(ran).to be == false
      runtime.instrument("warm") {{a: 1}}
      before = GC.stat(:total_allocated_objects)
      1000.times {runtime.instrument("x") {{a: 1, b: 2}}}
      expect(GC.stat(:total_allocated_objects) - before).to be <= 5
    end
  end

  describe "requests and connections" do
    it "reports a request with its api, version, node, sizes and duration, and the connection setup" do
      log = InstrumentLog.new
      FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
        producer = PK::Producer.new(bootstrap_servers: broker.address, instrumentation: log, **pt_options)
        producer.produce_sync("t", "hello", partition: 0, timeout: 3)
        producer.close
        requests = log.named(E::REQUEST)
        produce = requests.find {|payload| payload[:api] == "Produce"}
        expect(produce).not.to be_nil
        expect(produce[:api_key]).to be == 0
        expect(produce[:version]).to be_a(Integer)
        expect(produce[:node_id]).to be == 1
        expect(produce[:host]).to be == "127.0.0.1"
        expect(produce[:bytes_out]).to be > 0
        expect(produce[:bytes_in]).to be > 0
        expect(produce[:duration]).to be >= 0
        expect(produce[:error_code]).to be_nil
        expect(produce[:error]).to be_nil
        expect(requests.map {|payload| payload[:api]}).to be(:include?, "ApiVersions")
        expect(requests.map {|payload| payload[:api]}).to be(:include?, "Metadata")
        connect = log.named(E::CONNECTION_CONNECT)
        expect(connect).not.to be(:empty?)
        expect(connect.first[:error]).to be_nil
        expect(connect.first[:duration]).to be >= 0
        disconnect = log.named(E::CONNECTION_DISCONNECT)
        expect(disconnect).not.to be(:empty?)
        expect(disconnect.first[:client_closed]).to be == true
        expect(disconnect.first[:error]).to be == "Async::Kafka::ConnectionClosedError"
      end
    end

    it "reports a failed connect with the error" do
      log = InstrumentLog.new
      Sync do
        runtime = PK::Runtime.new(instrumenter: PK::Instrumentation.build(log, Console))
        connection = PK::Connection.new("127.0.0.1", 1, connect_timeout: 0.5, runtime: runtime,
          socket_factory: ->(*, **) {raise Errno::ECONNREFUSED})
        expect {connection.connect}.to raise_exception(PK::ConnectFailedError)
      end
      payload = log.named(E::CONNECTION_CONNECT).first
      expect(payload[:error]).to be == "Async::Kafka::ConnectFailedError"
      expect(payload[:port]).to be == 1
    end
  end

  describe "admin and a shared cluster" do
    it "reports the requests of an admin" do
      log = InstrumentLog.new
      FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
        admin = PK::Admin.new(bootstrap_servers: broker.address, instrumentation: log)
        admin.topics
        admin.close
        expect(log.named(E::REQUEST).map {|payload| payload[:api]}).to be(:include?, "Metadata")
      end
    end

    it "reports the connection events of a shared cluster to the cluster's receiver, not the client's" do
      cluster_log = InstrumentLog.new
      client_log = InstrumentLog.new
      FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
        cluster = PK::Cluster.new(bootstrap_servers: broker.address, instrumentation: cluster_log)
        producer = PK::Producer.new(cluster: cluster, instrumentation: client_log, **pt_options)
        producer.produce_sync("t", "x", partition: 0, timeout: 3)
        producer.close
        cluster.close
        expect(cluster_log.named(E::REQUEST)).not.to be(:empty?)
        expect(client_log.named(E::REQUEST)).to be(:empty?)
        expect(client_log.named(E::PRODUCER_BATCH_SENT)).not.to be(:empty?)
        expect(cluster_log.named(E::PRODUCER_BATCH_SENT)).to be(:empty?)
      end
    end
  end

  describe "producer" do
    it "reports batches sent, deliveries and no retry on a clean run" do
      log = InstrumentLog.new
      pt_run(topics: {"t" => 1}, instrumentation: log, compression: :gzip) do |producer, _broker|
        handles = 3.times.map {|i| producer.produce("t", "value-#{i}" * 20, partition: 0)}
        pt_wait_all(handles)
        sent = log.named(E::PRODUCER_BATCH_SENT)
        expect(sent.sum {|payload| payload[:records]}).to be == 3
        payload = sent.first
        expect(payload[:topic]).to be == "t"
        expect(payload[:partition]).to be == 0
        expect(payload[:node_id]).to be == 1
        expect(payload[:bytes]).to be > 0
        expect(payload[:uncompressed_bytes]).to be > 0
        expect(payload[:compression_ratio]).to be == payload[:bytes].fdiv(payload[:uncompressed_bytes])
        expect(payload[:compression]).to be == :gzip
        expect(payload[:attempt]).to be == 1
        delivered = log.named(E::PRODUCER_DELIVERY)
        expect(delivered.sum {|d| d[:succeeded]}).to be == 3
        expect(delivered.sum {|d| d[:failed]}).to be == 0
        expect(log.named(E::PRODUCER_RETRY)).to be(:empty?)
      end
    end

    it "reports a retry with its reason and counts failed records of a batch" do
      log = InstrumentLog.new
      pt_run(topics: {"t" => 1}, idempotent: false, instrumentation: log, retries: 1, **INSTRUMENT_TINY) do |producer, broker|
        failures = Array.new(2) {FakeBroker::Fail.new({["t", 0] => 7})}
        broker.produce_hook = ->(_call) {failures.shift}
        result = pt_outcome {producer.produce_sync("t", "x" * 100, partition: 0, timeout: 3)}
        expect(result).to be_a(StandardError)
        retry_event = log.named(E::PRODUCER_RETRY).first
        expect(retry_event[:topic]).to be == "t"
        expect(retry_event[:attempt]).to be == 1
        expect(retry_event[:reason]).to be(:include?, "RequestTimedOut")
        expect(retry_event[:error_code]).to be == 7
        expect(retry_event[:backoff]).to be > 0
        failed = log.named(E::PRODUCER_DELIVERY).find {|d| d[:failed] == 1}
        expect(failed[:succeeded]).to be == 0
        expect(failed[:error_code]).to be == 7
      end
    end

    it "reports how long produce waited for buffer room" do
      log = InstrumentLog.new
      pt_run(topics: {"t" => 1}, instrumentation: log, max_buffered_records: 1, max_block: 0.05, linger: 1) do |producer, _broker|
        producer.produce("t", "one", partition: 0)
        expect {producer.produce("t", "two", partition: 0)}.to raise_exception(PK::BufferFullError)
        waited = log.named(E::PRODUCER_BUFFER_WAIT).first
        expect(waited[:admitted]).to be == false
        expect(waited[:wait]).to be >= 0.04
        expect(waited[:buffered_records]).to be == 1
        expect(waited[:error]).to be == "Async::Kafka::BufferFullError"
      end
    end
  end

  describe "consumer" do
    it "reports fetches with partitions, records, bytes and latency, polls, and the lag" do
      log = InstrumentLog.new
      ct_run(topics: {"t" => 1}, instrumentation: log) do |consumer, broker|
        gt_append(broker, "t", 0, %w[a b c d e])
        consumer.assign([["t", 0]])
        records = ct_collect(consumer, 5)
        expect(records.size).to be == 5
        fetches = log.named(E::CONSUMER_FETCH)
        expect(fetches.sum {|f| f[:records]}).to be == 5
        fetch = fetches.find {|f| f[:records].positive?}
        expect(fetch[:node_id]).to be == 1
        expect(fetch[:partitions]).to be == 1
        expect(fetch[:partitions_with_records]).to be == 1
        expect(fetch[:bytes]).to be > 0
        expect(fetch[:latency]).to be >= 0
        polls = log.named(E::CONSUMER_POLL)
        expect(polls.sum {|p| p[:records]}).to be == 5
        expect(polls.first.keys).to be == [:duration, :timeout, :records, :empty]
        lag = log.named(E::CONSUMER_LAG).first
        expect(lag[:lag]).to be == {PK::TopicPartition["t", 0] => 5}
        expect(lag[:total]).to be == 5
      end
    end

    it "reports commits and rebalance phases of a group member" do
      log = InstrumentLog.new
      gt_run do |broker, coordinator, events|
        gt_append(broker, "t", 0, %w[a b])
        consumer = gt_consumer(broker, "c1", instrumentation: log)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 2).size).to be == 2
        consumer.commit
        commit = log.named(E::CONSUMER_COMMIT).find {|payload| payload[:committed]}
        expect(commit[:group_id]).to be == "g"
        expect(commit[:partitions]).to be == 1
        expect(commit[:offsets]).to be == {PK::TopicPartition["t", 0] => 2}
        expect(commit[:duration]).to be >= 0
        expect(commit[:error]).to be_nil
        phases = log.named(E::CONSUMER_REBALANCE)
        expect(phases.map {|p| p[:phase]}).to be == %i[revoked assigned]
        assigned = phases.last
        expect(assigned[:assigned]).to be == 6
        expect(assigned[:generation]).to be == 1
        expect(assigned[:reason]).to be == :initial
        expect(assigned[:leader]).to be == true
        expect(assigned[:duration]).to be >= 0
        expect(ct_until {coordinator.group("g").offsets.size == 1}).to be == true
        consumer.close
      end
    end
  end

  describe "cooperative rebalancing" do
    it "reports the partitions given up during the join and the partitions owned afterwards" do
      log = InstrumentLog.new
      gt_run do |broker, _coordinator, events|
        c1 = gt_consumer(broker, "c1", partition_assignors: %i[cooperative_sticky], instrumentation: log)
        gt_subscribe(c1, "c1", events)
        expect(gt_stable(c1, count: 6)).to be == true
        log.events.clear
        c2 = gt_consumer(broker, "c2", partition_assignors: %i[cooperative_sticky])
        gt_subscribe(c2, "c2", events)
        expect(ct_until(8) do
          [c1, c2].each {|c| c.poll(timeout: 0.01)}
          [c1, c2].all? {|c| c.group_state == :stable} && c1.assignment.size == 3 && c2.assignment.size == 3
        end).to be == true
        phases = log.named(E::CONSUMER_REBALANCE)
        expect(phases.map {|p| p[:cooperative]}.uniq).to be == [true]
        expect(phases.select {|p| p[:phase] == :revoked}.sum {|p| p[:revoked]}).to be == 3
        expect(phases.select {|p| p[:phase] == :assigned}.last[:assigned]).to be == 3
        [c1, c2].each(&:close)
      end
    end
  end

  describe "commits and attempts" do
    it "sends no commit event when nothing changed" do
      log = InstrumentLog.new
      gt_run do |broker, _coordinator, events|
        gt_append(broker, "t", 0, %w[a])
        consumer = gt_consumer(broker, "c1", instrumentation: log, enable_auto_commit: false)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 1).size).to be == 1
        consumer.commit
        expect(log.named(E::CONSUMER_COMMIT).size).to be == 1
        consumer.commit
        expect(log.named(E::CONSUMER_COMMIT).size).to be == 1
        consumer.close
      end
    end

    it "counts the Produce requests actually made as the attempts of a delivery" do
      log = InstrumentLog.new
      pt_run(topics: {"t" => 1}, idempotent: false, instrumentation: log, retries: 0, **INSTRUMENT_TINY) do |producer, broker|
        failures = [FakeBroker::Fail.new({["t", 0] => 7})]
        broker.produce_hook = ->(_call) {failures.shift}
        expect(pt_outcome {producer.produce_sync("t", "x" * 100, partition: 0, timeout: 3)}).to be_a(StandardError)
        failed = log.named(E::PRODUCER_DELIVERY).find {|d| d[:failed] == 1}
        expect(failed[:attempts]).to be == 1
      end
    end
  end

  describe "processor" do
    it "reports handler durations with their outcome and the queue depth" do
      log = InstrumentLog.new
      gt_run do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 3})
        processor = pt_processor(broker, "p1", instrumentation: log, on_error: :skip, commit: :message)
        seen = 0
        task = pt_start(processor) do |message|
          seen += 1
          raise "bad" if message.offset == 1
        end
        expect(ct_until(5) {seen == 3}).to be == true
        processor.stop(wait: true)
        task.wait
        handled = log.named(E::PROCESSOR_HANDLER)
        expect(handled.map {|h| h[:outcome]}.tally).to be == {ok: 2, error: 1}
        failure = handled.find {|h| h[:outcome] == :error}
        expect(failure[:error]).to be == "RuntimeError"
        expect(failure[:offset]).to be == 1
        expect(failure[:topic]).to be == "t"
        expect(handled.first[:duration]).to be >= 0
        queue = log.named(E::PROCESSOR_QUEUE)
        expect(queue).not.to be(:empty?)
        expect(queue.first.keys).to be(:include?, :queued)
        expect(queue.first[:capacity]).to be > 0
      end
    end
  end

  describe "without a receiver" do
    it "emits nothing and builds no instrumenter in any component" do
      FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
        producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options)
        producer.produce_sync("t", "x", partition: 0, timeout: 3)
        expect(producer.instance_variable_get(:@runtime).instrumenter).to be_nil
        expect(pt_cluster(producer).runtime.instrumenter).to be_nil
        producer.close
      end
    end
  end
end

describe "Async::Kafka::Metrics" do
  it "counts events and sums counters per label" do
    metrics = PK::Metrics.new
    metrics.call(E::REQUEST, {api: "Fetch", bytes_in: 10, bytes_out: 2, duration: 0.5, error: nil})
    metrics.call(E::REQUEST, {api: "Fetch", bytes_in: 5, bytes_out: 1, duration: 1.5, error: "X"})
    metrics.call(E::REQUEST, {api: "Produce", bytes_in: 7, bytes_out: 3, duration: 1.0})
    snapshot = metrics.snapshot
    series = snapshot[E::REQUEST]
    expect(series.size).to be == 2
    fetch = series.find {|s| s[:labels] == {api: "Fetch"}}
    expect(fetch[:count]).to be == 2
    expect(fetch[:errors]).to be == 1
    expect(fetch[:counters]).to be == {bytes_in: 15, bytes_out: 3}
    expect(fetch[:histograms][:duration]).to be == {count: 2, sum: 2.0, min: 0.5, max: 1.5, mean: 1.0, p50: 1.5, p99: 1.5}
    expect(series.find {|s| s[:labels] == {api: "Produce"}}[:count]).to be == 1
  end

  it "keeps gauges at the last value and histograms with exact count, sum, min, max and quantiles" do
    metrics = PK::Metrics.new
    metrics.call(E::PROCESSOR_QUEUE, {queued: 5, in_flight: 2})
    metrics.call(E::PROCESSOR_QUEUE, {queued: 3, in_flight: 4})
    expect(metrics.snapshot[E::PROCESSOR_QUEUE].first[:gauges]).to be == {queued: 3, in_flight: 4}
    100.times {|i| metrics.call(E::CONSUMER_COMMIT, {duration: (i + 1).to_f, partitions: 1})}
    histogram = metrics.snapshot[E::CONSUMER_COMMIT].first[:histograms][:duration]
    expect(histogram[:count]).to be == 100
    expect(histogram[:sum]).to be == 5050.0
    expect([histogram[:min], histogram[:max], histogram[:mean]]).to be == [1.0, 100.0, 50.5]
    expect(histogram[:p50]).to be == 51.0
    expect(histogram[:p99]).to be == 100.0
  end

  it "bounds the memory of a histogram with a reservoir and keeps its quantiles close" do
    metrics = PK::Metrics.new(reservoir_size: 64, random: Random.new(1))
    10_000.times {|i| metrics.call(E::CONSUMER_POLL, {duration: i.to_f, records: 1})}
    histogram = metrics.snapshot[E::CONSUMER_POLL].first[:histograms][:duration]
    expect(histogram[:count]).to be == 10_000
    expect(histogram[:max]).to be == 9999.0
    expect(histogram[:p50]).to be_within(2500).of(5000)
  end

  it "ignores non-numeric values, counts unknown events and can be given another spec" do
    metrics = PK::Metrics.new(spec: {"custom" => {labels: [:kind], counters: [:n]}})
    metrics.call(E::REQUEST, {api: "Fetch", duration: nil, bytes_in: "x"})
    metrics.call("custom", {kind: :a, n: 2})
    metrics.call("custom", {kind: :a, n: 3})
    metrics.call("not.in.the.spec", {n: 1})
    snapshot = metrics.snapshot
    expect(snapshot[E::REQUEST].first[:histograms]).to be == {}
    expect(snapshot[E::REQUEST].first[:counters]).to be == {}
    expect(snapshot["custom"].first).to be == {labels: {kind: :a}, count: 2, errors: 0, counters: {n: 5}, gauges: {}, histograms: {}}
    expect(snapshot["not.in.the.spec"].first[:count]).to be == 1
  end

  it "returns a plain Hash that later events do not change, and resets" do
    metrics = PK::Metrics.new
    metrics.call(E::CONSUMER_LAG, {total: 4})
    taken = metrics.snapshot
    metrics.call(E::CONSUMER_LAG, {total: 9})
    expect(taken[E::CONSUMER_LAG].first[:gauges]).to be == {total: 4}
    expect(taken).to be_a(Hash)
    metrics.reset!
    expect(metrics.snapshot).to be == {}
  end

  it "records the events of a real client" do
    metrics = PK::Metrics.new
    pt_run(topics: {"t" => 1}, instrumentation: metrics) do |producer, _broker|
      producer.produce_sync("t", "x", partition: 0, timeout: 3)
    end
    snapshot = metrics.snapshot
    expect(snapshot.keys).to be(:include?, E::REQUEST)
    expect(snapshot[E::PRODUCER_BATCH_SENT].first[:labels]).to be == {topic: "t"}
    expect(snapshot[E::PRODUCER_BATCH_SENT].first[:counters][:records]).to be == 1
    expect(snapshot[E::PRODUCER_DELIVERY].first[:counters]).to be == {succeeded: 1, failed: 0}
  end
end
