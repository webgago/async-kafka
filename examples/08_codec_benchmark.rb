#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 8: micro-benchmark of the record codec, no broker needed. Times RecordBatch.build and RecordBatch.decode for
# batches of 500 records (100 B and 1 KB values), the CRC-32C on its own, the Encoder varint writer and framing, and
# prints which CRC-32C implementation is in use (a native `digest-crc` is picked up when installed;
# ASYNC_KAFKA_PURE_CRC32C=1 forces pure Ruby). Each number is the median of 7 rounds.
#
#   bundle exec ruby examples/08_codec_benchmark.rb
#   ASYNC_KAFKA_PURE_CRC32C=1 bundle exec ruby examples/08_codec_benchmark.rb
require "async/kafka"

include Async::Kafka # rubocop:disable Style/MixinUsage

def median_us(iterations, rounds = 7)
  yield
  times = Array.new(rounds) do
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    iterations.times {yield}
    Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
  end
  times.sort[rounds / 2] / iterations * 1e6
end

def report(label, microseconds) = puts(format("%-40s %10.1f us", label, microseconds))

puts "CRC-32C implementation: #{CRC32C.implementation_name}"
now = Process.clock_gettime(Process::CLOCK_REALTIME, :millisecond)
[100, 1000].each do |size|
  value = ("x" * size).b
  records = Array.new(500) {|i| Record.new(key: "key-#{i}", value: value, timestamp: now)}
  bytes = RecordBatch.build(records)
  report("build 500 x #{size} B", median_us(40) {RecordBatch.build(records)})
  report("decode 500 x #{size} B", median_us(40) {RecordBatch.decode(bytes)})
  report("CRC-32C of #{bytes.bytesize} B", median_us(40) {CRC32C.checksum(bytes)})
end
report("Encoder varint x1000", median_us(200) do
  encoder = Protocol::Encoder.new
  1000.times {|i| encoder.varint(i * 37).varlong(i * 100_003)}
end)
payload = ("z" * 1_000_000).b
report("Framing.frame 1 MB", median_us(100) {Protocol::Framing.frame(payload)})
