# frozen_string_literal: true

# Instrumented variant of acks0.rb (docs/dev/INVESTIGATIONS.md, section 2; backlog B-11).
#
# Wraps Producer::Sender#acknowledge_unconfirmed to count the records the sender considered delivered at the moment
# of `close`, and after the close polls the broker's end offsets at 0, 0.5, 1.5, 3, 6 and 10 s. It tells apart
# three explanations: records lost at close (acked_at_close below 120), records that are only visible late (the
# polled values grow), and records the broker never stored (the polled values stay constant below 120).
#
# Needs a real broker and `docker exec` access to its container (kafka-get-offsets.sh). Creates topics named
# acks0t-<pid>-<n> and leaves them behind.
#
#   KAFKA_BOOTSTRAP   broker address (default localhost:9092)
#   KAFKA_CONTAINER   name or id of the broker's container (required)
#   DELAY=<seconds>   sleep between the last flush and close (default 0)
#
# Run from the repository root (iteration count optional, default 10):
#
#   KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec ruby -Ilib docs/dev/repro/acks0_trace.rb 30
#
# Expected: every line shows acked_at_close=120/120; a lossy iteration shows constant polled values below 120,
# for example [64, 64, 64, 64, 64, 64], and is marked "<-- LOSS". Loss is intermittent (see the investigation).
require "open3"
require "async/kafka"

BOOT = ENV.fetch("KAFKA_BOOTSTRAP", "localhost:9092")
CONTAINER = ENV.fetch("KAFKA_CONTAINER") { abort "set KAFKA_CONTAINER to the broker's container (docker compose ps -q kafka)" }
M = Async::Kafka::Protocol::Messages
$acked = Hash.new(0)
$batches = []
Async::Kafka::Producer::Sender.prepend(Module.new do
  def acknowledge_unconfirmed(batches)
    batches.each {|b| $acked[b.partition] += b.size; $batches << [b.partition, b.size]}
    super
  end
end)

def create(name, parts)
  Sync do
    c = Async::Kafka::Cluster.new(bootstrap_servers: BOOT)
    c.refresh_metadata!
    t = M::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: parts, replication_factor: 1)
    c.request(c.brokers.first.node_id, M::CreateTopicsRequest.new(topics: [t], timeout_ms: 10_000))
    c.close
  end
end

def offsets(topic)
  out, = Open3.capture2("docker", "exec", CONTAINER, "/opt/kafka/bin/kafka-get-offsets.sh",
    "--bootstrap-server", "localhost:9092", "--topic", topic)
  out.lines.map {|l| l.strip.split(":").last.to_i}
end

delay = ENV.fetch("DELAY", "0").to_f
Integer(ARGV.fetch(0, "10")).times do |n|
  $acked.clear
  $batches.clear
  topic = "acks0t-#{Process.pid}-#{n}"
  create(topic, 2)
  at_close = nil
  Sync do
    p = Async::Kafka::Producer.new(bootstrap_servers: BOOT, linger: 0.02, acks: 0, idempotent: false)
    3.times do |r|
      hs = 40.times.map {|i| p.produce(topic, "r#{r}-#{i}-" + "z" * 50, key: "k#{i % 5}")}
      hs.each {|h| h.wait(timeout: 30)}
      p.flush(timeout: 30)
    end
    sleep delay if delay > 0
    at_close = [$acked.dup, $batches.size]
    p.close
  end
  seen = []
  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  [0, 0.5, 1.5, 3, 6, 10].each do |at|
    sleep [at - (Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0), 0].max
    o = offsets(topic)
    seen << o.sum
    $last = o
  end
  lost = seen.last != 120
  puts "#{n}: acked_at_close=#{at_close[0].values.sum}/120 (batches #{at_close[1]}: " \
    "#{$batches.map {|b| b.join("x")}.join(",")}) stored_over_time(0,.5,1.5,3,6,10s)=#{seen.inspect} " \
    "per_partition_final=#{$last.inspect}#{lost ? "  <-- LOSS" : ""}"
end
