# frozen_string_literal: true

require_relative "consumer_support"
require_relative "producer_support"
require_relative "security_support"

# A close before the first response frame is a transient failure (broker restart, proxy flap); only positive
# evidence, or a streak of such closes on one address, is a SecurityProtocolMismatchError.
def ec_flaky_api_versions(broker, failures)
  seen = 0
  broker.on(18) do |request|
    seen += 1
    seen <= failures ? FakeBroker::Disconnect.new : broker.send(:default_response, request)
  end
end

def ad_options(**overrides) = {request_timeout_overhead: 1, metadata_min_age: 0, api_timeout: 5}.merge(overrides) unless respond_to?(:ad_options, true)

# The production span (10 s) would make these tests slow: shrink it, keep the count.
def ec_quick_verdict(cluster)
  cluster.early_closes.min_span = 0.1
  cluster.early_closes.threshold = 3
end

def ec_tls_options = {security_protocol: :ssl, ssl: TestPki.client_options}

describe "closed before the first response" do
  it "is a retriable ConnectionClosedError carrying the hint, not a mismatch" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      ec_flaky_api_versions(broker, 1)
      conn = AKS::Connection.new("127.0.0.1", broker.port, connect_timeout: 2)
      error = sec_outcome {conn.connect}
      expect(error).to be_a(AKS::ConnectionClosedError)
      expect(error).not.to be_a(AKS::SecurityProtocolMismatchError)
      expect(error.retriable?).to be == true
      expect(error.transient?).to be == true
      expect(error.message).to be(:include?, "Possible causes")
      expect(error.message).to be(:include?, "expects TLS")
      expect(AKS::Connection.new("127.0.0.1", broker.port, connect_timeout: 2).connect.connected?).to be == true
    end
  end

  it "becomes a mismatch after 3 closes of one address in a row over the span, and a success resets the count" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      tracker = AKS::Connection::EarlyCloseTracker.new(threshold: 3, min_span: 0.1)
      ec_flaky_api_versions(broker, 2)
      dial = -> {sec_outcome {AKS::Connection.new("127.0.0.1", broker.port, connect_timeout: 2, early_closes: tracker).connect}}
      expect(dial.call).to be_a(AKS::ConnectionClosedError)
      expect(dial.call).to be_a(AKS::ConnectionClosedError)
      expect(dial.call).to be_a(AKS::Connection) # the broker recovered: reset
      broker.on(18) {FakeBroker::Disconnect.new}
      2.times {expect(dial.call).to be_a(AKS::ConnectionClosedError)}
      sleep 0.15
      error = dial.call
      expect(error).to be_a(AKS::SecurityProtocolMismatchError)
      expect(error.retriable?).to be == false
      expect(error.message).to be(:include?, "3 connections")
      expect(error.message).to be(:include?, "not a restart")
    end
  end

  it "needs both the count and the span, and forgets closes older than the window" do
    tracker = AKS::Connection::EarlyCloseTracker.new(threshold: 3, min_span: 10, window: 30)
    expect(tracker.record("a:1", 0)).to be == [1, 0]
    expect(tracker.record("a:1", 1)).to be == [2, 1]
    expect(tracker.mismatch?(*tracker.record("a:1", 2))).to be == false # 3 closes but only 2 s
    expect(tracker.mismatch?(*tracker.record("a:1", 11))).to be == true
    expect(tracker.record("a:1", 11 + 31)).to be == [1, 0]
    expect(tracker.record("b:1", 5)).to be == [1, 0]
    tracker.reset("b:1")
    expect(tracker.record("b:1", 6)).to be == [1, 0]
  end

  it "is retried by the producer until the broker recovers" do
    pt_run(topics: {"t" => 1}) do |producer, broker, _task|
      ec_flaky_api_versions(broker, 2)
      expect(producer.produce_sync("t", "v", timeout: 4)).not.to be_nil
      expect(pt_values(broker)).to be == ["v"]
    end
  end

  it "is retried by the consumer until the broker recovers" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      ec_flaky_api_versions(broker, 2)
      consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
      begin
        consumer.assign([AKS::TopicPartition.new("t", 0)])
        # metadata is served after the two dropped dials
        expect(ct_until(4) {ct_outcome {consumer.poll(timeout: 0.1)}.is_a?(Array) && broker.requests_for(3).size > 0}).to be == true
      ensure
        consumer.close
      end
    end
  end

  it "is retried by Admin until the broker recovers" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      ec_flaky_api_versions(broker, 2)
      PK::Admin.open(bootstrap_servers: broker.address, **ad_options(retry_backoff: 0.01, retry_backoff_max: 0.05)) do |admin|
        expect(admin.topics.map(&:name)).to be == ["t"]
      end
    end
  end
end

describe "a real TLS/plaintext mismatch" do
  it "fails a TLS producer against a plaintext broker fast, with the TLS message" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options(delivery_timeout: 20, metadata_wait: 15), **ec_tls_options)
      ec_quick_verdict(pt_cluster(producer))
      started = pt_now
      error = pt_outcome {producer.produce_sync("t", "v", timeout: 15)}
      expect(error).to be_a(AKS::SecurityProtocolMismatchError)
      expect(pt_now - started).to be < 5
      producer.close(flush: false)
    end
  end

  it "fails a plaintext producer against a TLS broker fast" do
    FakeBroker.run(topics: {"t" => 1}, tls: TestPki.server_context) do |broker|
      producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options(delivery_timeout: 20, metadata_wait: 15))
      ec_quick_verdict(pt_cluster(producer))
      started = pt_now
      error = pt_outcome {producer.produce_sync("t", "v", timeout: 15)}
      expect(error).to be_a(AKS::SecurityProtocolMismatchError)
      expect(pt_now - started).to be < 5
      producer.close(flush: false)
    end
  end

  it "fails Admin (TLS client, plaintext broker) fast instead of retrying" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      PK::Admin.open(bootstrap_servers: broker.address, **ad_options(api_timeout: 20, retry_backoff: 0.01, retry_backoff_max: 0.05),
        **ec_tls_options) do |admin|
        ec_quick_verdict(admin.instance_variable_get(:@cluster))
        started = pt_now
        error = pt_outcome {admin.topics}
        expect(error).to be_a(AKS::SecurityProtocolMismatchError)
        expect(error.message).to be(:include?, "security_protocol")
        expect(pt_now - started).to be < 5
      end
    end
  end

  it "fails Admin (plaintext client, TLS broker) fast instead of retrying" do
    FakeBroker.run(topics: {"t" => 1}, tls: TestPki.server_context) do |broker|
      PK::Admin.open(bootstrap_servers: broker.address, **ad_options(api_timeout: 20, retry_backoff: 0.01, retry_backoff_max: 0.05)) do |admin|
        ec_quick_verdict(admin.instance_variable_get(:@cluster))
        started = pt_now
        error = pt_outcome {admin.topics}
        expect(error).to be_a(AKS::SecurityProtocolMismatchError)
        expect(error.message).to be(:include?, "TLS")
        expect(pt_now - started).to be < 5
      end
    end
  end
end
