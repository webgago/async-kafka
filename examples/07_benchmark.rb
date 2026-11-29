#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 7: a rough throughput check on your machine. Produces COUNT records of SIZE bytes to a fresh topic, then
# reads them back with a manually assigned consumer.
#
#   bundle exec ruby examples/07_benchmark.rb                      # 100_000 x 100 bytes
#   COUNT=500000 SIZE=1000 COMPRESSION=gzip bundle exec ruby examples/07_benchmark.rb
require_relative "support"

count = Integer(ENV.fetch("COUNT", "100000"))
size = Integer(ENV.fetch("SIZE", "100"))
compression = ENV.fetch("COMPRESSION", "none").to_sym
topic = "bench-#{Time.now.strftime("%Y%m%d%H%M%S")}"
payload = ("x" * size).freeze

def measure
  started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  yield
  Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
end

def report(label, count, size, seconds)
  puts format("%-8s %9d records in %6.2fs  %10.0f rec/s  %7.1f MiB/s", label, count, seconds, count / seconds,
    count * size / seconds / 1024 / 1024)
end

Sync do
  cluster = Async::Kafka::Cluster.new(bootstrap_servers: Examples::BOOTSTRAP)
  Examples.create_topics(cluster, {topic => 3})
  puts "topic #{topic}, #{count} records of #{size} bytes, compression #{compression}"

  Async::Kafka::Producer.open(cluster: cluster, linger: 0.01, compression: compression,
    max_buffered_records: 200_000) do |producer|
    seconds = measure do
      count.times {producer.produce(topic, payload)}
      producer.flush
    end
    report("produce", count, size, seconds)
  end

  Async::Kafka::Consumer.open(cluster: cluster, auto_offset_reset: :earliest) do |consumer|
    consumer.assign(Examples.partitions_of(cluster, topic))
    read = 0
    idle_timeout = false
    seconds = measure do
      while read < count
        records = consumer.poll(timeout: 5.0, max_records: 5000)
        if records.empty?
          idle_timeout = true
          break
        end
        read += records.size
      end
    end
    report("consume", read, size, seconds)
    warn "consume incomplete: received #{read} of #{count} records before a 5-second idle timeout" if idle_timeout
  end
ensure
  cluster&.close
end
