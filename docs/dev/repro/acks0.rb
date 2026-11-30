# frozen_string_literal: true

# Repro for the intermittent acks=0 record loss (docs/dev/INVESTIGATIONS.md, section 1; backlog B-11).
#
# Per iteration: create a topic with 2 partitions, produce 3 rounds of 40 records with acks: 0 (waiting for the
# handles and flushing after each round), close the producer, wait 1.5 s, and ask the broker for the end offsets.
# Prints "<n>: <stored>/120" and marks an iteration "<-- LOSS" when fewer than 120 records are stored.
#
# Needs a real broker and the broker's CLI tools inside its container (it runs kafka-get-offsets.sh with
# `docker exec`). It creates topics named acks0-<pid>-<n> and leaves them behind.
#
#   KAFKA_BOOTSTRAP   broker address (default localhost:9092)
#   KAFKA_CONTAINER   name or id of the broker's container (required)
#
# Run from the repository root (an iteration count may be given, default 10):
#
#   KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec ruby -Ilib docs/dev/repro/acks0.rb 60
#
# Expected on a broker with the default listener setup: most iterations print 120/120; about 2 to 3 of 60 print a
# smaller number that is a multiple of the batch sizes (24 and 16 records per round), see the investigation.
require "open3"
require "async/kafka"

BOOT = ENV.fetch("KAFKA_BOOTSTRAP", "localhost:9092")
CONTAINER = ENV.fetch("KAFKA_CONTAINER") { abort "set KAFKA_CONTAINER to the broker's container (docker compose ps -q kafka)" }
M = Async::Kafka::Protocol::Messages

def create(name, partitions)
  Sync do
    cluster = Async::Kafka::Cluster.new(bootstrap_servers: BOOT)
    cluster.refresh_metadata!
    topic = M::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions, replication_factor: 1)
    cluster.request(cluster.brokers.first.node_id, M::CreateTopicsRequest.new(topics: [topic], timeout_ms: 10_000))
    cluster.close
  end
end

def stored(topic)
  out, = Open3.capture2("docker", "exec", CONTAINER, "/opt/kafka/bin/kafka-get-offsets.sh",
    "--bootstrap-server", "localhost:9092", "--topic", topic)
  out.lines.sum {|l| l.strip.split(":").last.to_i}
end

iterations = Integer(ARGV.fetch(0, "10"))
lost = 0
iterations.times do |n|
  topic = "acks0-#{Process.pid}-#{n}"
  create(topic, 2)
  Sync do
    producer = Async::Kafka::Producer.new(bootstrap_servers: BOOT, linger: 0.02, acks: 0, idempotent: false)
    3.times do |round|
      handles = 40.times.map {|i| producer.produce(topic, "r#{round}-#{i}-" + ("z" * 50), key: "k#{i % 5}")}
      handles.each {|h| h.wait(timeout: 30)}
      producer.flush(timeout: 30)
    end
    producer.close
  end
  sleep 1.5
  count = stored(topic)
  lost += 1 if count != 120
  puts "#{n}: #{count}/120#{count == 120 ? "" : "  <-- LOSS"}"
end
puts "iterations with loss: #{lost}/#{iterations}"
