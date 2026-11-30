# frozen_string_literal: true

require_relative "group_support"

# Collects every event of an `instrumentation:` receiver as [name, payload].
class CpEventLog
  attr_reader :events

  def initialize = @events = []

  def call(name, payload)
    @events << [name, payload]
    nil
  end

  def named(name) = @events.select {|event, _| event == name}.map(&:last)
end

# The instrumentation events of the KIP-848 member: the ones of the classic member (consumer.rebalance; the
# commits come from the shared committer), with the same payload keys.
describe "Async::Kafka::Consumer groups: instrumentation of the consumer protocol (KIP-848)" do
  def cp_consumer(broker, name, **options) = gt_consumer(broker, name, group_protocol: :consumer, **options)

  def expect_payload(payload, expected) = expect(payload.slice(*expected.keys)).to be == expected

  def rebalances(log) = log.named(Async::Kafka::Instrumentation::Events::CONSUMER_REBALANCE)

  it "sends the same consumer.rebalance payload keys as the classic member" do
    classic = CpEventLog.new
    gt_run do |broker, _coordinator, events|
      consumer = gt_consumer(broker, "c1", instrumentation: classic)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      consumer.close
    end
    modern = CpEventLog.new
    gt_run do |broker, _coordinator, events|
      consumer = cp_consumer(broker, "c1", instrumentation: modern)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      consumer.close
    end
    expect(rebalances(modern).map {|p| p.keys.sort}.uniq).to be == rebalances(classic).map {|p| p.keys.sort}.uniq
    expect(rebalances(modern).map {|p| p[:phase]}).to be == rebalances(classic).map {|p| p[:phase]}
  end

  it "reports a join: revoked (nothing) and assigned, reason :initial, with the member epoch as generation" do
    log = CpEventLog.new
    gt_run do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1", instrumentation: log)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      expect(ct_until {rebalances(log).size == 2}).to be == true
      revoked, assigned = rebalances(log)
      expect_payload(revoked, group_id: "g", phase: :revoked, reason: :initial, revoked: 0, assigned: 0, leader: false, cooperative: true)
      expect_payload(assigned, group_id: "g", phase: :assigned, reason: :initial, revoked: 0, assigned: 6, leader: false, cooperative: true)
      expect(assigned[:member_id]).to be == consumer.member_id
      expect(assigned[:generation]).to be == coordinator.consumer_epoch("g")
      expect(assigned[:duration]).to be >= 0
      expect(assigned[:duration]).to be >= revoked[:duration]
      # steady state: heartbeats that bring nothing new are no rebalance
      sleep 0.3
      expect(rebalances(log).size).to be == 2
      consumer.close
      expect(rebalances(log).size).to be == 2
    end
  end

  it "reports the partitions given up and the partitions owned afterwards when a member joins" do
    log = CpEventLog.new
    gt_run do |broker, coordinator, events|
      coordinator.consumer_heartbeat_interval = 0.05
      c1 = cp_consumer(broker, "c1", instrumentation: log)
      gt_subscribe(c1, "c1", events)
      expect(gt_stable(c1, count: 6)).to be == true
      log.events.clear
      c2 = cp_consumer(broker, "c2")
      gt_subscribe(c2, "c2", events)
      expect(ct_until(8) do
        [c1, c2].each {|c| c.poll(timeout: 0.01)}
        [c1, c2].all? {|c| c.group_state == :stable && c.assignment.size == 3}
      end).to be == true
      phases = rebalances(log)
      expect(phases.map {|p| p[:reason]}.uniq).to be == [:rebalance]
      expect(phases.select {|p| p[:phase] == :revoked}.sum {|p| p[:revoked]}).to be == 3
      expect_payload(phases.last, phase: :assigned, assigned: 3)
      expect(phases.map {|p| p[:phase]}).to be == %i[revoked assigned] * (phases.size / 2)
      [c1, c2].each(&:close)
    end
  end

  it "reports a lost membership: revoked with the old epoch, then assigned, both with reason :lost" do
    log = CpEventLog.new
    gt_run do |broker, coordinator, events|
      consumer = cp_consumer(broker, "c1", instrumentation: log)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      old_epoch = consumer.generation
      log.events.clear
      coordinator.fence_consumer("g", consumer.member_id)
      expect(ct_until(5) {rebalances(log).any? {|p| p[:phase] == :assigned}}).to be == true
      revoked, assigned = rebalances(log)
      expect_payload(revoked, phase: :revoked, reason: :lost, revoked: 6, generation: old_epoch)
      expect_payload(assigned, phase: :assigned, reason: :lost, assigned: 6)
      expect(assigned[:duration]).to be >= revoked[:duration]
      consumer.close
    end
  end

  it "reports a rejoin after a stop in polling as :initial again" do
    log = CpEventLog.new
    gt_run do |broker, _coordinator, events|
      consumer = cp_consumer(broker, "c1", instrumentation: log, max_poll_interval: 0.2)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer, count: 6)).to be == true
      expect(ct_until(5) {events.any? {|e| e[0] == :revoked}}).to be == true
      log.events.clear
      expect(gt_stable(consumer, count: 6)).to be == true
      expect(ct_until {rebalances(log).any? {|p| p[:phase] == :assigned}}).to be == true
      expect(rebalances(log).map {|p| p[:reason]}.uniq).to be == [:initial]
      consumer.close
    end
  end

  it "keeps committing through the shared committer: consumer.commit events carry the member's group" do
    log = CpEventLog.new
    gt_run do |broker, _coordinator, events|
      gt_append(broker, "t", 0, %w[a b])
      consumer = cp_consumer(broker, "c1", instrumentation: log)
      gt_subscribe(consumer, "c1", events)
      expect(ct_collect(consumer, 2).size).to be == 2
      consumer.commit
      commit = log.named(Async::Kafka::Instrumentation::Events::CONSUMER_COMMIT).find {|payload| payload[:committed]}
      expect(commit[:group_id]).to be == "g"
      expect(commit[:offsets]).to be == {Async::Kafka::TopicPartition["t", 0] => 2}
      consumer.close
    end
  end
end
