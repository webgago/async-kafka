# frozen_string_literal: true

require_relative "consumer_support"
require_relative "fake_group_coordinator"

# Short timings so rebalances and failures are quick; every test can override.
def gt_options(**overrides)
  ct_options(session_timeout: 2, heartbeat_interval: 0.05, rebalance_timeout: 2, group_id: "g", close_timeout: 2,
    auto_commit_interval: 0.1, metadata_max_age: 30, **overrides)
end

# A fake cluster with a group coordinator. Yields (broker, coordinator, events, task); `events` is the shared log
# that callbacks and the coordinator append to.
# `broker_options` go to the FakeBroker (say `ranges:` to cap the versions it advertises).
def gt_run(topics: {"t" => 6}, initial_delay: 0.05, broker_options: {}, **coordinator_options)
  FakeBroker.run(topics: topics, **broker_options) do |broker, task|
    events = []
    coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: initial_delay,
      **coordinator_options)
    begin
      yield broker, coordinator, events, task
    ensure
      coordinator.stop
    end
  end
end

def gt_consumer(broker, name, **options)
  CK::Consumer.new(bootstrap_servers: broker.address, **gt_options(client_id: name, **options))
end

# Subscribes and records every callback into `events` as [:assigned, name, partitions] etc.
def gt_subscribe(consumer, name, events, topics = ["t"], **callbacks)
  consumer.subscribe(topics,
    on_assigned: ->(parts) {events << [:assigned, name, parts]; callbacks[:on_assigned]&.call(parts)},
    on_revoked: ->(parts) {events << [:revoked, name, parts]; callbacks[:on_revoked]&.call(parts)},
    on_lost: ->(parts) {events << [:lost, name, parts]; callbacks[:on_lost]&.call(parts)})
end

# Waits until the consumer is :stable and holds a non-empty assignment (polling in between so it keeps "polling").
def gt_stable(consumer, seconds: 5, count: nil)
  ct_until(seconds) do
    consumer.poll(timeout: 0.01)
    consumer.group_state == :stable && (count ? consumer.assignment.size == count : !consumer.assignment.empty?)
  end
end

def gt_append(broker, topic, partition, values) = broker.directory.log(topic, partition).append(values)

# The ApiVersions ranges of a broker that speaks ConsumerGroupHeartbeat up to v0 only (no regex field).
def gt_heartbeat_v0
  Async::Kafka::Protocol::Messages::REGISTRY.to_h {|key, e| [key, key == 68 ? (0..0) : e[:request]::VALID_VERSIONS]}
end

# A logger that records [level, text] of every line it is given.
class GtRecordingLogger
  attr_reader :lines

  def initialize = @lines = []

  %i[debug info warn error].each do |level|
    define_method(level) {|*args, &block| @lines << [level, (args.drop(1).map {|a| a.is_a?(Exception) ? a.message : a.to_s} << block&.call.to_s).join(" ").strip]}
  end

  def texts(level) = @lines.select {|l| l[0] == level}.map(&:last)
end
