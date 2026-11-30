# frozen_string_literal: true

# Event tracer for the acks=0 loss (docs/dev/INVESTIGATIONS.md, section 1; backlog B-11).
#
# Logs, per iteration, the connection lifecycle (every Connection#terminate, every Produce write) and every batch
# the sender considers delivered (Producer::Sender#acknowledge_unconfirmed), with milliseconds since start. On a
# lossy iteration it prints that log; the interesting line is a `terminate ... closed the connection before a
# response frame` shortly after the first Produce write: the broker closed the connection.
#
# Needs a real broker and `docker exec` access to its container. Creates topics named acks0v-<pid>-<n>.
#
#   KAFKA_BOOTSTRAP   broker address (default localhost:9092)
#   KAFKA_CONTAINER   name or id of the broker's container (required)
#   WARM=<seconds>    sleep after creating the topic (control: WARM=2 made 60 of 60 iterations store 120)
#   ACKS=1            produce with acks 1 instead of 0 (control: 60 of 60 iterations stored 120)
#   ALL=1             keep going after the first loss (default: stop at the first loss)
#
# Run from the repository root (iteration count optional, default 10):
#
#   KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec ruby -Ilib docs/dev/repro/acks0_trace2.rb 60
#
# Expected: "<n>: 120/120 [48, 72]" lines; the first lossy iteration prints "<-- LOSS" followed by the event log.
# The exact per-partition split depends on the key hash (here 48/72 when nothing is lost).
require "open3"
require "async/kafka"

BOOT = ENV.fetch("KAFKA_BOOTSTRAP", "localhost:9092")
CONTAINER = ENV.fetch("KAFKA_CONTAINER") { abort "set KAFKA_CONTAINER to the broker's container (docker compose ps -q kafka)" }
M = Async::Kafka::Protocol::Messages
$log = []
T0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
def ev(s) = $log << format("%7.3f %s", Process.clock_gettime(Process::CLOCK_MONOTONIC) - T0, s)

Async::Kafka::Producer::Sender.prepend(Module.new do
  def acknowledge_unconfirmed(batches)
    batches.each {|b| ev "acks0 written p#{b.partition} x#{b.size} (node #{node_id})"}
    super
  end
end)
Async::Kafka::Connection.prepend(Module.new do
  def terminate(err)
    ev "terminate #{address} #{err.class}: #{err.message[0, 100]}"
    super
  end

  def write_request(pending, body, **kw)
    ev "write api=#{pending.api_key} #{body.bytesize}B to #{address}" if pending.api_key == 0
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

acks = ENV["ACKS"] ? ENV["ACKS"].to_i : 0
Integer(ARGV.fetch(0, "10")).times do |n|
  $log.clear
  topic = "acks0v-#{Process.pid}-#{n}"
  create(topic, 2)
  sleep ENV.fetch("WARM", "0").to_f
  ev "topic created #{topic}"
  Sync do
    p = Async::Kafka::Producer.new(bootstrap_servers: BOOT, linger: 0.02, acks: acks, idempotent: false)
    3.times do |r|
      ev "round #{r}"
      hs = 40.times.map {|i| p.produce(topic, "r#{r}-#{i}-" + "z" * 50, key: "k#{i % 5}")}
      hs.each {|h| h.wait(timeout: 30)}
      p.flush(timeout: 30)
    end
    ev "closing"
    p.close
    ev "closed"
  end
  sleep 2
  o = offsets(topic)
  puts "#{n}: #{o.sum}/120 #{o.inspect}#{o.sum == 120 ? "" : "  <-- LOSS"}"
  if o.sum != 120
    puts $log
    break unless ENV["ALL"]
  end
end
