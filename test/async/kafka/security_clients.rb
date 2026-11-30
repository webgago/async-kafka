# frozen_string_literal: true

require_relative "processing_support"
require_relative "security_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# Producer, Consumer, Processor and the high-level consume over TLS + SASL against the fake broker.
describe "Async::Kafka clients over TLS and SASL" do
  def secured_options(mechanism: :scram_sha_256, protocol: :sasl_ssl, **sasl)
    options = {security_protocol: protocol, sasl: sec_sasl(mechanism: mechanism, **sasl)}
    options[:ssl] = TestPki.client_options if protocol == :sasl_ssl
    options
  end

  # `expiry_grace_ms`: the fake judges a request when it processes it, on the reactor the client shares. The client
  # re-authenticates at 85-95% of the lifetime, leaving 15-45 ms of a 300 ms lifetime, which one stalled reactor turn on a
  # loaded runner overruns (B-52). 200 ms stays far below the 1.2 s the test runs: a client that stopped re-authenticating
  # is still cut off.
  def secured_run(topics: {"t" => 3}, lifetime_ms: 0, expiry_grace_ms: 200, &block)
    sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: lifetime_ms, enforce_expiry: lifetime_ms.positive?,
      expiry_grace_ms: expiry_grace_ms)
    FakeBroker.run(topics: topics, tls: TestPki.server_context, sasl: sasl) do |broker, task|
      block.call(broker, task, sasl)
    end
  end

  # What the producer stores is also served by Fetch (the fake keeps two logs).
  def mirror_produced(broker)
    broker.produce_hook = lambda do |call|
      call.partitions.each do |part|
        records = part.batches.flat_map {|batch| batch.records.map {|r| {key: r.key, value: r.value}}}
        broker.directory.log(part.topic, part.partition).append(records)
      end
      nil
    end
  end

  def every_connection_authenticated_first(broker)
    groups = broker.requests.group_by(&:connection)
    expect(groups.size).to be >= 2
    groups.each_value {|requests| expect(requests.first(3).map(&:api_key).first(2)).to be == [18, 17]}
    expect(broker.sasl.authentications.size).to be >= groups.size
  end

  it "produces (idempotent) over sasl_ssl; every connection authenticates before other requests" do
    secured_run do |broker|
      producer = AKS::Producer.new(bootstrap_servers: broker.address, request_timeout_overhead: 2, linger: 0.01,
        **secured_options)
      handles = 30.times.map {|i| producer.produce("t", "value-#{i}", key: "k#{i % 5}")}
      producer.flush
      expect(handles.map {|h| h.wait(timeout: 5).offset}.size).to be == 30
      expect((0..2).sum {|i| broker.directory.records("t", i).size}).to be == 30
      expect(producer.idempotent?).to be == true
      every_connection_authenticated_first(broker)
      producer.close
    end
  end

  it "retries a record whose TLS connection fails on write with an SSLError instead of failing the producer" do
    secured_run do |broker|
      producer = AKS::Producer.new(bootstrap_servers: broker.address, request_timeout_overhead: 2, linger: 0.01,
        **secured_options)
      expect(producer.produce("t", "warm").wait(timeout: 5)).to be_a(AKS::DeliveryReport)
      producer.instance_variable_get(:@cluster).connections.select(&:connected?).each do |conn|
        conn.instance_variable_get(:@io).define_singleton_method(:write) {|*| raise OpenSSL::SSL::SSLError, "SSL_write"}
      end
      report = begin
        producer.produce("t", "after").wait(timeout: 5)
      rescue StandardError => e
        e
      end
      expect(report).to be_a(AKS::DeliveryReport) # redelivered over a new connection; not ProducerFatalError
      producer.close
    end
  end

  it "consumes with manual assignment over ssl and sasl_plaintext" do
    [:sasl_ssl, :sasl_plaintext].each do |protocol|
      sasl = FakeSasl.new(users: sec_users)
      options = protocol == :sasl_ssl ? {tls: TestPki.server_context} : {}
      FakeBroker.run(topics: {"t" => 1}, sasl: sasl, **options) do |broker|
        broker.directory.log("t", 0).append(Array.new(10) {|i| "m#{i}"})
        consumer = AKS::Consumer.new(bootstrap_servers: broker.address, auto_offset_reset: :earliest,
          fetch_max_wait: 0.05, request_timeout: 1, request_timeout_overhead: 2, **secured_options(mechanism: :plain, protocol: protocol))
        consumer.assign([TP["t", 0]])
        records = []
        sec_until(3) {records.concat(consumer.poll(timeout: 0.1)); records.size >= 10}
        expect(records.map(&:value)).to be == Array.new(10) {|i| "m#{i}"}
        consumer.close
      end
    end
  end

  it "joins a group, consumes and commits over sasl_ssl" do
    secured_run(topics: {"t" => 2}) do |broker, task|
      events = []
      coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: 0.02)
      broker.directory.log("t", 0).append(%w[a b c])
      broker.directory.log("t", 1).append(%w[d e])
      consumer = AKS::Consumer.new(bootstrap_servers: broker.address,
        **gt_options(client_id: "sec", request_timeout_overhead: 2, enable_auto_commit: false), **secured_options)
      consumer.subscribe(["t"])
      got = []
      sec_until(5) {got.concat(consumer.poll(timeout: 0.05)); got.size >= 5}
      expect(got.map(&:value).sort).to be == %w[a b c d e]
      consumer.commit
      expect(coordinator.group("g").offsets.values.map {|o| o.respond_to?(:offset) ? o.offset : o}.sort).to be == [2, 3]
      every_connection_authenticated_first(broker)
      consumer.close
      coordinator.stop
    end
  end

  it "runs the Processor with commit: :message over sasl_ssl" do
    secured_run(topics: {"t" => 2}) do |broker, task|
      coordinator = FakeGroupCoordinator.new([broker], parent: task, log: [], initial_delay: 0.02)
      pt_fill(broker, {0 => 6, 1 => 4})
      seen = []
      processor = CK::Processor.new(["t"], bootstrap_servers: broker.address, commit: :message,
        **gt_options(client_id: "sec-proc", request_timeout_overhead: 2), **secured_options)
      runner = pt_start(processor) {|message| seen << message.value}
      expect(sec_until(5) {seen.size == 10}).to be == true
      processor.stop
      runner.wait
      expect(seen.sort).to be == (0...6).map {|i| "0:#{i}"}.concat((0...4).map {|i| "1:#{i}"}).sort
      expect(pt_offsets(coordinator).values.map {|o| o.respond_to?(:offset) ? o.offset : o}.sort).to be == [4, 6]
      coordinator.stop
    end
  end

  it "runs Async::Kafka.consume with the same options" do
    secured_run(topics: {"t" => 1}) do |broker, task|
      coordinator = FakeGroupCoordinator.new([broker], parent: task, log: [], initial_delay: 0.02)
      pt_fill(broker, {0 => 3})
      seen = []
      security = AKS::Security.new(protocol: :sasl_ssl, ssl: TestPki.client_options, sasl: sec_sasl(mechanism: :scram_sha_512))
      consumer_task = task.async do
        AKS.consume(["t"], bootstrap_servers: broker.address, security: security, commit: :batch,
          **gt_options(client_id: "sec-consume", request_timeout_overhead: 2)) {|message| seen << message.value}
      end
      expect(ct_until(5) {seen.size == 3}).to be == true
      consumer_task.stop
      expect(seen).to be == %w[0:0 0:1 0:2]
      coordinator.stop
    end
  end

  it "shares one prebuilt Security between pool, producer and consumer" do
    secured_run(topics: {"t" => 1}) do |broker|
      security = AKS::Security.new(protocol: :sasl_ssl, ssl: TestPki.client_options, sasl: sec_sasl(mechanism: :plain))
      cluster = AKS::Cluster.new(bootstrap_servers: broker.address, security: security, request_timeout_overhead: 2)
      mirror_produced(broker)
      producer = AKS::Producer.new(cluster: cluster, request_timeout_overhead: 2, linger: 0.01)
      producer.produce("t", "x").wait(timeout: 5)
      consumer = AKS::Consumer.new(cluster: cluster, auto_offset_reset: :earliest, fetch_max_wait: 0.05, request_timeout: 1)
      consumer.assign([TP["t", 0]])
      got = []
      sec_until(3) {got.concat(consumer.poll(timeout: 0.05)); got.size == 1}
      expect(got.map(&:value)).to be == ["x"]
      producer.close
      consumer.close
      cluster.close
    end
  end

  it "keeps a producer and a group consumer correct across several re-authentications" do
    secured_run(topics: {"t" => 2}, lifetime_ms: 300) do |broker, task, sasl|
      coordinator = FakeGroupCoordinator.new([broker], parent: task, log: [], initial_delay: 0.02)
      mirror_produced(broker)
      producer = AKS::Producer.new(bootstrap_servers: broker.address, request_timeout_overhead: 2, linger: 0.005,
        **secured_options)
      consumer = AKS::Consumer.new(bootstrap_servers: broker.address,
        **gt_options(client_id: "reauth", request_timeout_overhead: 2, session_timeout: 5, enable_auto_commit: false),
        **secured_options)
      consumer.subscribe(["t"])
      got = []
      sent = 0
      started = sec_now
      while sec_now - started < 1.2
        3.times {producer.produce("t", "v#{sent}", key: "k#{sent}"); sent += 1}
        got.concat(consumer.poll(timeout: 0.05))
        sleep 0.01
      end
      producer.flush
      sec_until(5) {got.concat(consumer.poll(timeout: 0.05)); got.size >= sent}
      expect(got.map(&:value).sort).to be == Array.new(sent) {|i| "v#{i}"}.sort
      expect(sasl.authentications.count(&:reauth)).to be >= 3
      expect(sasl.events.select {|e| e.first == :expired}).to be == []
      consumer.close
      producer.close
      coordinator.stop
    end
  end
end
