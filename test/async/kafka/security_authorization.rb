# frozen_string_literal: true

require_relative "producer_support"
require_relative "processing_support"
require_relative "security_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# Authorization and authentication failures must surface as clear, non-retriable errors and must not be retried
# forever or hidden.
describe "Async::Kafka authorization failures" do
  TOPIC_AUTH = 29
  GROUP_AUTH = 30
  CLUSTER_AUTH = 31
  TXN_AUTH = 53

  it "classifies the authorization codes as non-retriable errors" do
    [TOPIC_AUTH, GROUP_AUTH, CLUSTER_AUTH, TXN_AUTH, 58, 33, 34].each do |code|
      error = AKS::Errors.exception_for(code, "ctx")
      expect(error).to be_a(AKS::KafkaError)
      expect(error.retriable?).to be == false
    end
    expect(AKS::Errors::TopicAuthorizationFailed).to be_a(Class)
    expect(AKS::Errors::TransactionalIdAuthorizationFailed).to be_a(Class)
  end

  it "fails a produced record with TopicAuthorizationFailed and does not resend it" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => TOPIC_AUTH})}
      producer = AKS::Producer.new(bootstrap_servers: broker.address, **pt_options(idempotent: false))
      handle = producer.produce("t", "v")
      error = pt_outcome {handle.wait(timeout: 3)}
      expect(error).to be_a(AKS::Errors::TopicAuthorizationFailed)
      expect(error.retriable?).to be == false
      sleep 0.2
      expect(broker.produce_calls.size).to be == 1
      producer.close(flush: false)
    end
  end

  it "fails an idempotent producer's record with TopicAuthorizationFailed without retrying" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => TOPIC_AUTH})}
      producer = AKS::Producer.new(bootstrap_servers: broker.address, **pt_options(idempotent: true))
      error = pt_outcome {producer.produce("t", "v").wait(timeout: 3)}
      expect(error).to be_a(AKS::Errors::TopicAuthorizationFailed)
      sleep 0.2
      expect(broker.produce_calls.size).to be == 1
      producer.close(flush: false)
    end
  end

  it "raises TopicAuthorizationFailed from produce when the topic's metadata is denied" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      broker.on(3) do |request|
        topics = request.message.topics.to_a.map do |t|
          AKS::Protocol::Messages::MetadataResponse::MetadataResponseTopic.new(error_code: TOPIC_AUTH, name: t.name, partitions: [])
        end
        AKS::Protocol::Messages::MetadataResponse.new(
          brokers: [AKS::Protocol::Messages::MetadataResponse::MetadataResponseBroker.new(node_id: 1, host: "127.0.0.1", port: broker.port)],
          cluster_id: "fake", controller_id: 1, topics: topics)
      end
      producer = AKS::Producer.new(bootstrap_servers: broker.address, **pt_options(idempotent: false))
      started = pt_now
      error = pt_outcome {producer.produce("t", "v")}
      expect(error).to be_a(AKS::Errors::TopicAuthorizationFailed)
      expect(pt_now - started).to be < 1
      producer.close(flush: false)
    end
  end

  it "makes the idempotent producer fail clearly on CLUSTER_AUTHORIZATION_FAILED from InitProducerId" do
    FakeBroker.run(topics: {"t" => 1}) do |broker|
      broker.on(22) {AKS::Protocol::Messages::InitProducerIdResponse.new(error_code: CLUSTER_AUTH)}
      producer = AKS::Producer.new(bootstrap_servers: broker.address, **pt_options(idempotent: true))
      error = pt_outcome {producer.produce("t", "v").wait(timeout: 3)}
      expect(error).to be_a(AKS::ProducerFatalError)
      expect(error.message).to be(:include?, "CLUSTER_AUTHORIZATION_FAILED")
      producer.close(flush: false)
    end
  end

  it "surfaces TopicAuthorizationFailed from poll and does not hammer the broker" do
    ct_run(topics: {"t" => 1}) do |consumer, broker|
      ct_log(broker).append(%w[a b])
      broker.fetch_hook = ->(_call) {FakeBroker::FetchFault.new(codes: {["t", 0] => TOPIC_AUTH})}
      consumer.assign([TP["t", 0]])
      errors = []
      deadline = sec_now + 1.0
      while sec_now < deadline
        begin
          consumer.poll(timeout: 0.05)
        rescue AKS::Error => e
          errors << e
        end
      end
      expect(errors).not.to be == []
      expect(errors.first).to be_a(AKS::Errors::TopicAuthorizationFailed)
      expect(errors.first.retriable?).to be == false
      expect(broker.fetch_calls.size).to be < 40
    end
  end

  it "surfaces GroupAuthorizationFailed from JoinGroup instead of retrying forever" do
    gt_run do |broker, coordinator, _events, _task|
      coordinator.fail(11, GROUP_AUTH, times: 100)
      consumer = gt_consumer(broker, "denied")
      error = pt_outcome do
        consumer.subscribe(["t"])
        ct_until(3) {consumer.poll(timeout: 0.05); false}
      end
      expect(error).to be_a(AKS::ConsumerFatalError)
      expect(error.cause).to be_a(AKS::Errors::GroupAuthorizationFailed)
      expect(error.message).to be(:include?, "GROUP_AUTHORIZATION_FAILED")
      expect(coordinator.request_count(11)).to be <= 3
      consumer.close
    end
  end

  it "raises GroupAuthorizationFailed from commit without retrying" do
    gt_run do |broker, coordinator, _events, _task|
      pt_fill(broker, {0 => 3})
      consumer = gt_consumer(broker, "c1", enable_auto_commit: false)
      gt_subscribe(consumer, "c1", [])
      expect(gt_stable(consumer)).to be == true
      consumer.poll(timeout: 0.2)
      coordinator.fail(8, GROUP_AUTH, times: 100)
      error = pt_outcome {consumer.commit}
      expect(error).to be_a(AKS::Errors::GroupAuthorizationFailed)
      expect(coordinator.request_count(8)).to be <= 2
      consumer.close
    end
  end

  it "stops the Processor with the broker's error on TOPIC_AUTHORIZATION_FAILED" do
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events, _task|
      broker.fetch_hook = ->(_call) {FakeBroker::FetchFault.new(codes: {["t", 0] => TOPIC_AUTH})}
      processor = pt_processor(broker, "denied", on_error: :raise)
      runner = pt_start(processor) {|_message| nil}
      result = runner.wait
      expect(result).to be_a(AKS::Errors::TopicAuthorizationFailed).or(be_a(AKS::ConsumerFatalError))
    end
  end

  it "fails the produce path with AuthenticationError (not a retry loop) when the credentials stop working" do
    sasl = FakeSasl.new(users: sec_users)
    FakeBroker.run(topics: {"t" => 1}, sasl: sasl) do |broker|
      producer = AKS::Producer.new(bootstrap_servers: broker.address, security_protocol: :sasl_plaintext,
        sasl: sec_sasl(mechanism: :plain, password: "wrong"), **pt_options(idempotent: false))
      started = pt_now
      error = pt_outcome {producer.produce("t", "v")}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(pt_now - started).to be < 2
      expect(sasl.authentications).to be == []
      producer.close(flush: false)
    end
  end

  it "fails queued batches with AuthenticationError when a later connection cannot authenticate" do
    sasl = FakeSasl.new(users: sec_users)
    FakeBroker.run(topics: {"t" => 1}, sasl: sasl) do |broker|
      password = "alice-secret-pw"
      producer = AKS::Producer.new(bootstrap_servers: broker.address, security_protocol: :sasl_plaintext,
        sasl: sec_sasl(mechanism: :plain, password: -> {password}), **pt_options(idempotent: false))
      expect(producer.produce("t", "first").wait(timeout: 3).offset).to be == 0
      password = "revoked"
      producer.instance_variable_get(:@cluster).instance_variable_get(:@pool).close_where {true}
      handle = producer.produce("t", "second")
      error = pt_outcome {handle.wait(timeout: 3)}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(producer.buffered_records).to be == 0
      producer.close(flush: false)
    end
  end

  it "surfaces an AuthenticationError from poll when the fetch connection cannot authenticate" do
    sasl = FakeSasl.new(users: sec_users)
    FakeBroker.run(topics: {"t" => 1}, sasl: sasl) do |broker|
      password = "alice-secret-pw"
      consumer = AKS::Consumer.new(bootstrap_servers: broker.address, security_protocol: :sasl_plaintext,
        sasl: sec_sasl(mechanism: :plain, password: -> {password}), **ct_options)
      consumer.assign([TP["t", 0]])
      consumer.poll(timeout: 0.2)
      password = "revoked"
      # drop every connection; the next fetch reconnects with the new password
      consumer.instance_variable_get(:@cluster).instance_variable_get(:@pool).close_where {true}
      errors = []
      deadline = sec_now + 2
      while sec_now < deadline && errors.empty?
        begin
          consumer.poll(timeout: 0.05)
        rescue AKS::Error => e
          errors << e
        end
      end
      expect(errors.first).to be_a(AKS::AuthenticationError)
      consumer.close
    end
  end
end
