# frozen_string_literal: true

require_relative "group_support"
require_relative "producer_support"
require_relative "security_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# async moves the transient children of a stopped task to its parent instead of stopping them; the clients watch
# for that and shut themselves down.
describe "Clients whose creating task is stopped without close" do
  def kafka_tasks(root) = root.traverse.filter_map {|node, _| node if node.annotation.to_s.start_with?("kafka")}

  def expect_gone(root, broker)
    expect(ct_until(5) {kafka_tasks(root).empty? && broker.open_connections.zero?}).to be == true
  end

  it "stops a SASL client whose connections hold a re-authentication timer: no fibers, no sockets" do
    sasl = FakeSasl.new(users: {"alice" => "alice-secret-pw"}, session_lifetime_ms: 5000)
    FakeBroker.run(topics: {"t" => 1}, sasl: sasl) do |broker, root|
      owner = root.async do
        producer = PK::Producer.new(bootstrap_servers: broker.address, security_protocol: :sasl_plaintext,
          sasl: {mechanism: :scram_sha_256, username: "alice", password: "alice-secret-pw"}, owner_check_interval: 0.05,
          request_timeout_overhead: 2)
        producer.produce("t", "x").wait(timeout: 5)
        sleep
      end
      expect(ct_until {kafka_tasks(root).any? {|t| t.annotation.to_s.start_with?("kafka reauth")}}).to be == true
      owner.stop
      expect_gone(root, broker)
    end
  end

  it "stops a manually assigning consumer: no fibers, no sockets" do
    FakeBroker.run(topics: {"t" => 2}) do |broker, root|
      gt_append(broker, "t", 0, %w[a b])
      owner = root.async do
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options(owner_check_interval: 0.05))
        consumer.assign([TP["t", 0]])
        ct_collect(consumer, 2)
        sleep
      end
      expect(ct_until {broker.open_connections.positive? && !kafka_tasks(root).empty?}).to be == true
      owner.stop
      expect_gone(root, broker)
    end
  end

  it "stops a group consumer (manual assignment with a group id) without any group traffic" do
    gt_run do |broker, coordinator, _events, root|
      owner = root.async do
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **gt_options(owner_check_interval: 0.05))
        consumer.assign([TP["t", 0]])
        sleep
      end
      expect(ct_until {broker.open_connections.positive?}).to be == true
      owner.stop
      expect_gone(root, broker)
      expect(coordinator.request_count(13)).to be == 0
    end
  end

  it "stops a subscribed consumer without LeaveGroup; the heartbeat stops" do
    gt_run do |broker, coordinator, events, root|
      owner = root.async do
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **gt_options(owner_check_interval: 0.05))
        gt_subscribe(consumer, "c1", events)
        sleep
      end
      expect(ct_until {coordinator.group("g").members.size == 1 && broker.requests_for(12).size >= 2}).to be == true
      owner.stop
      expect(ct_until(5) {kafka_tasks(root).empty? && broker.open_connections.zero?}).to be == true
      beats = broker.requests_for(12).size
      sleep 0.2
      expect(broker.requests_for(12).size).to be == beats
      expect(events.count {|e| e[0] == :leave}).to be == 0
    end
  end

  it "stops a producer: fibers end, the record in flight fails, sockets close" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, root|
      handle = nil
      owner = root.async do
        producer = CK::Producer.new(bootstrap_servers: broker.address, request_timeout_overhead: 5, owner_check_interval: 0.05,
          linger: 0.01, idempotent: false, acks: 1)
        producer.produce("t", "first").wait(timeout: 2)
        broker.produce_hook = ->(_call) {FakeBroker::Hang.new}
        handle = producer.produce("t", "unanswered")
        sleep
      end
      expect(ct_until {handle && broker.open_connections.positive?}).to be_truthy
      owner.stop
      expect(ct_until(5) {kafka_tasks(root).empty? && broker.open_connections.zero?}).to be == true
      expect(ct_outcome {handle.wait(timeout: 1)}).to be_a(CK::ProducerClosedError)
    end
  end

  it "keeps working while the owner lives and stops watching after close" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, root|
      consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options(owner_check_interval: 0.05))
      consumer.assign([TP["t", 0]])
      sleep 0.2
      expect(consumer).not.to be(:closed?)
      consumer.close
      expect(ct_until {kafka_tasks(root).empty?}).to be == true
    end
  end

  it "closes the sockets of a producer whose owner stopped while a delivery callback is blocked" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, root|
      in_callback = false
      owner = root.async do
        producer = CK::Producer.new(bootstrap_servers: broker.address, owner_check_interval: 0.05, linger: 0.01,
          idempotent: false, acks: 1, request_timeout_overhead: 2)
        producer.produce("t", "x") do |_handle|
          in_callback = true
          sleep # waits for something that will never happen, like a stopped owner
        end
        sleep
      end
      expect(ct_until {in_callback}).to be == true
      owner.stop
      expect(ct_until(3) {broker.open_connections.zero? && kafka_tasks(root).empty?}).to be == true
    end
  end

  it "starts no fibers when Producer.new fails because of an invalid owner_check_interval" do
    FakeBroker.run(topics: {"t" => 1}) do |broker, root|
      outcome = ct_outcome {CK::Producer.new(bootstrap_servers: broker.address, owner_check_interval: 0)}
      expect(outcome).to be_a(Async::Kafka::ConfigError)
      expect(kafka_tasks(root).map(&:annotation)).to be == []
    end
  end
end
