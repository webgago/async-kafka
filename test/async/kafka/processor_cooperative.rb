# frozen_string_literal: true

require_relative "processing_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Processor: cooperative rebalancing (KIP-429)" do
  def coop = %i[cooperative_sticky]

  def both_settled?(processors, total)
    processors.all? {|p| p.consumer.group_state == :stable} && processors.map {|p| p.consumer.generation}.uniq.size == 1 &&
      processors.sum {|p| p.consumer.assignment.size} == total
  end

  it "keeps processing the partitions it keeps while a member joins and only drains the revoked ones" do
    gt_run do |broker, coordinator, events|
      pt_fill(broker, (0..5).to_h {|p| [p, 20]})
      processed = [] # [name, partition, offset, time]
      handler = lambda do |name|
        ->(message) {sleep 0.002; processed << [name, message.partition, message.offset, PT_NOW.call]}
      end
      revoke_window = nil
      p1 = pt_processor(broker, "p1", partition_assignors: coop, commit: :batch, commit_interval: 60,
        on_revoked: lambda do |parts|
          events << [:user_revoked, parts.size]
          started = PT_NOW.call
          sleep 0.4 # a slow callback: the rebalance is in progress for this long
          revoke_window = [started, PT_NOW.call]
        end)
      t1 = pt_start(p1, &handler.call("p1"))
      expect(ct_until {p1.stats.processed >= 120}).to be == true
      expect(ct_until {p1.consumer.assignment.size == 6}).to be == true
      kept_before = p1.consumer.assignment

      # a steady stream into every partition, so there is always something to process
      feeder = Async::Task.current.async do
        loop do
          6.times {|p| gt_append(broker, "t", p, ["more"])}
          sleep 0.01
        end
      end
      events.clear
      p2 = pt_processor(broker, "p2", partition_assignors: coop, commit: :batch, commit_interval: 60)
      t2 = pt_start(p2, &handler.call("p2"))
      expect(ct_until(10) {both_settled?([p1, p2], 6)}).to be == true
      kept = p1.consumer.assignment
      expect(kept.size).to be == 3
      expect(kept - kept_before).to be == []
      expect(p1.consumer.generation).to be == 3

      # the user's callback ran once, for the three revoked partitions only
      expect(events.select {|e| e[0] == :user_revoked}).to be == [[:user_revoked, 3]]
      # p1 went on handling the kept partitions while its on_revoked callback (and so the rebalance) was running
      during = processed.count do |name, partition, _o, at|
        name == "p1" && kept.include?(TP["t", partition]) && at > revoke_window[0] && at < revoke_window[1]
      end
      expect(during).to be > 0
      # the revoked partitions were committed before p2 took them over: nothing was handled twice
      expect(processed.map {|name, partition, offset, _| [partition, offset]}.tally.values.max).to be == 1
      # the commit of the revoke step covers only the revoked partitions
      revoke_commit = events.find {|e| e[0] == :commit && e[1] == "p1"}
      expect(revoke_commit[2].map {|t, p, _| TP[t, p]} & kept).to be == []
      expect(revoke_commit[2].size).to be == 3
      expect(events.count {|e| e[0] == :lost}).to be == 0

      feeder.stop
      p1.stop
      p2.stop
      t1.wait
      t2.wait
    end
  end

  it "keeps the partitions of a member that left going and picks up the added ones without a revoke" do
    gt_run do |broker, _coordinator, events|
      pt_fill(broker, (0..5).to_h {|p| [p, 10]})
      seen = []
      p1 = pt_processor(broker, "p1", partition_assignors: coop, commit: :batch, commit_interval: 0.1,
        on_revoked: ->(parts) {events << [:user_revoked, parts.size]})
      p2 = pt_processor(broker, "p2", partition_assignors: coop, commit: :batch, commit_interval: 0.1)
      t1 = pt_start(p1) {|m| seen << [m.partition, m.offset]}
      t2 = pt_start(p2) {|m| seen << [m.partition, m.offset]}
      expect(ct_until(10) {both_settled?([p1, p2], 6) && seen.size == 60}).to be == true
      events.clear
      p2.stop
      t2.wait
      expect(ct_until(10) {p1.consumer.assignment.size == 6 && p1.consumer.group_state == :stable}).to be == true
      pt_fill(broker, (0..5).to_h {|p| [p, 2]})
      expect(ct_until(10) {seen.size == 72}).to be == true
      expect(events.select {|e| e[0] == :user_revoked}).to be == []
      expect(seen.tally.values.max).to be == 1
      p1.stop
      t1.wait
    end
  end
end
