# frozen_string_literal: true

require "async/kafka"
require_relative "fake_broker"

CK = Async::Kafka unless defined?(CK)

# Short timeouts so failures are fast; every test can override.
def ct_options(**overrides)
  {request_timeout_overhead: 1, fetch_max_wait: 0.05, request_timeout: 1, retry_backoff: 0.01,
   retry_backoff_max: 0.05, metadata_wait: 1, api_timeout: 2, auto_offset_reset: :earliest}.merge(overrides)
end

# A fake broker plus a consumer talking to it; the consumer is always closed afterwards. `fill` is called with
# the broker's directory before the consumer is created, to put records into the logs.
def ct_run(topics: nil, directory: nil, **consumer_options)
  broker_options = directory ? {directory: directory} : {topics: topics || {"t" => 3}}
  FakeBroker.run(**broker_options) do |broker, task|
    consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options(**consumer_options))
    begin
      yield consumer, broker, task
    ensure
      consumer.close
    end
  end
end

def ct_log(broker, topic = "t", partition = 0) = broker.directory.log(topic, partition)

# Polls until `count` records arrived or `seconds` passed (never hangs); returns what it got.
def ct_collect(consumer, count, seconds: 3, max_records: 500)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
  records = []
  while records.size < count
    left = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
    break if left <= 0
    records.concat(consumer.poll(timeout: [left, 0.2].min, max_records: max_records))
  end
  records
end

def ct_outcome
  yield
rescue StandardError => e
  e
end

def ct_until(seconds = 2)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
  until yield
    return false if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    sleep 0.005
  end
  true
end

def ct_values(records) = records.map(&:value)
