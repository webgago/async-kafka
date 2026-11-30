# frozen_string_literal: true

require "async/kafka"
require_relative "fake_broker"

PK = Async::Kafka unless defined?(PK)

# Short timeouts so failures are fast; every test can override.
def pt_options(**overrides)
  {request_timeout_overhead: 1, linger: 0.01, delivery_timeout: 5, request_timeout: 1, retry_backoff: 0.01,
   retry_backoff_max: 0.05, metadata_wait: 1}.merge(overrides)
end

# A fake broker plus a producer talking to it; the producer is always stopped afterwards.
def pt_run(topics: nil, directory: nil, fake: {}, **producer_options)
  broker_options = (directory ? {directory: directory} : {topics: topics || {"t" => 3}}).merge(fake)
  FakeBroker.run(**broker_options) do |broker, task|
    producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options(**producer_options))
    begin
      yield producer, broker, task
    ensure
      producer.close(flush: false)
    end
  end
end

def pt_outcome
  yield
rescue StandardError => e
  e
end

def pt_wait_all(handles) = handles.map {|handle| pt_outcome {handle.wait(timeout: 5)}}

def pt_log(broker, topic, partition) = broker.directory.records(topic, partition)

def pt_values(broker, topic = "t")
  broker.directory.topics.fetch(topic).each_index.flat_map {|i| pt_log(broker, topic, i).map(&:value)}
end

# Polls (yielding to the reactor) until the block is true or `seconds` pass.
def pt_until(seconds = 2)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
  until yield
    return false if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    sleep 0.005
  end
  true
end

def pt_now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

# Producer internals the tests reach into.
def pt_dispatcher(producer) = producer.instance_variable_get(:@dispatcher)
def pt_cluster(producer) = producer.instance_variable_get(:@cluster)
def pt_accumulator(producer) = producer.instance_variable_get(:@accumulator)
