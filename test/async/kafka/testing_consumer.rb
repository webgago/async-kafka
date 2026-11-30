# frozen_string_literal: true

require "async"
require "async/kafka"
require "async/kafka/testing"

TK = Async::Kafka unless defined?(TK)
TKTP = Async::Kafka::TopicPartition unless defined?(TKTP)

def tk_until(seconds = 3)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
  until yield
    return false if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    sleep 0.005
  end
  true
end

describe "Async::Kafka::Testing" do
  it "is not loaded by require \"async/kafka\" alone" do
    out = IO.popen([RbConfig.ruby, "-I", File.expand_path("../../../lib", __dir__), "-e",
      'require "async/kafka"; print defined?(Async::Kafka::Testing).inspect'], &:read)
    expect(out).to be == "nil"
  end

  with "Testing::Consumer" do
    def consumer(**options) = TK::Testing::Consumer.new(**options)

    it "builds the processor's consumer: and processes pushed records in a handler" do
      Sync do |task|
        consumer = consumer()
        processor = TK::Processor.new(["orders"], consumer: consumer, commit: :message)
        consumer.push("orders", value: "a", key: "k1", headers: {"trace" => "t"})
        consumer.push("orders", value: "b", partition: 1)
        consumer.push("orders", value: "c")
        seen = []
        run = task.async {processor.run {|m| seen << [m.partition, m.offset, m.key, m.value, m.headers_hash]}}
        expect(tk_until {processor.stats.processed == 3}).to be == true
        expect(seen.sort_by(&:first)).to be == [[0, 0, "k1", "a", {"trace" => "t"}], [0, 1, nil, "c", {}], [1, 0, nil, "b", {}]].sort_by(&:first)
        consumer.push("orders", value: "d", partition: 1)
        expect(tk_until {processor.stats.processed == 4}).to be == true
        processor.stop
        run.wait
        expect(consumer.closed?).to be == true
      end
    end

    it "records commits and reports them in the stats" do
      Sync do |task|
        consumer = consumer()
        processor = TK::Processor.new(["orders"], consumer: consumer, commit: :message)
        3.times {|i| consumer.push("orders", value: "v#{i}")}
        run = task.async {processor.run {|_m| nil}}
        expect(tk_until {consumer.committed_offsets[TKTP["orders", 0]] == 3}).to be == true
        stats = processor.stats
        expect(stats.committed_offsets).to be == {TKTP["orders", 0] => 3}
        expect(stats.assigned).to be == [TKTP["orders", 0]]
        expect(stats.lag).to be == {TKTP["orders", 0] => 0}
        expect(stats.commits).to be >= 1
        expect(consumer.commits.last).to be == {TKTP["orders", 0] => 3}
        expect(consumer.committed([["orders", 0]])).to be == {TKTP["orders", 0] => 3}
        processor.stop
        run.wait
      end
    end

    it "simulates a revoke and an assign: commits before the revoke, then redelivers from the committed offset" do
      Sync do |task|
        consumer = consumer()
        events = []
        processor = TK::Processor.new(["orders"], consumer: consumer, commit: :batch, commit_interval: 60,
          commit_threshold: 1000, on_assigned: ->(tps) {events << [:assigned, tps]}, on_revoked: ->(tps) {events << [:revoked, tps]})
        2.times {|i| consumer.push("orders", value: "v#{i}")}
        seen = []
        run = task.async {processor.run {|m| seen << m.offset}}
        expect(tk_until {seen.size == 2}).to be == true
        expect(consumer.commits).to be == []
        consumer.revoke
        expect(consumer.commits).to be == [{TKTP["orders", 0] => 2}]
        expect(events.map(&:first)).to be == [:assigned, :revoked]
        expect(processor.stats.assigned).to be == []
        consumer.push("orders", value: "v2")
        consumer.assign(["orders", 0])
        expect(tk_until {seen.size == 3}).to be == true
        expect(seen).to be == [0, 1, 2]
        expect(events.map(&:first)).to be == [:assigned, :revoked, :assigned]
        processor.stop
        run.wait
      end
    end

    it "calls on_lost without committing when the membership is lost" do
      Sync do |task|
        consumer = consumer()
        lost = []
        processor = TK::Processor.new(["orders"], consumer: consumer, commit: :batch, commit_interval: 60,
          commit_threshold: 1000, on_lost: ->(tps) {lost << tps})
        consumer.push("orders", value: "a")
        run = task.async {processor.run {|_m| nil}}
        expect(tk_until {processor.stats.processed == 1}).to be == true
        consumer.lose
        expect(lost).to be == [[TKTP["orders", 0]]]
        expect(consumer.commits).to be == []
        processor.stop
        run.wait
      end
    end

    it "counts a commit the group refused as a stale commit" do
      Sync do |task|
        consumer = consumer()
        processor = TK::Processor.new(["orders"], consumer: consumer, commit: :message)
        consumer.fail_next_commit
        consumer.push("orders", value: "a")
        run = task.async {processor.run {|_m| nil}}
        expect(tk_until {processor.stats.stale_commits == 1}).to be == true
        processor.stop
        run.wait
      end
    end

    it "pauses a partition when the processor's queue is full of it" do
      Sync do |task|
        consumer = consumer()
        gate = Async::Condition.new
        open = false
        processor = TK::Processor.new(["orders"], consumer: consumer, concurrency: 1, max_queued_records: 2,
          max_lane_records: 1, ordering: :partition)
        6.times {|i| consumer.push("orders", value: "a#{i}")}
        6.times {|i| consumer.push("orders", value: "b#{i}", partition: 1)}
        pauses = []
        consumer.define_singleton_method(:pause) {|*tps| pauses.concat(tps); super(*tps)}
        run = task.async {processor.run {|_m| gate.wait until open}}
        expect(tk_until {!pauses.empty?}).to be == true
        open = true
        gate.signal
        expect(tk_until(5) {processor.stats.processed == 12}).to be == true
        processor.stop
        run.wait
      end
    end

    it "works as a consumer on its own: poll, seek, pause, position, lag" do
      Sync do
        consumer = consumer()
        tp = TKTP["t", 0]
        consumer.subscribe(["t"])
        5.times {|i| consumer.push("t", value: "v#{i}")}
        expect(consumer.poll(timeout: 0.1, max_records: 2).map(&:offset)).to be == [0, 1]
        expect(consumer.position(tp)).to be == 2
        expect(consumer.lag).to be == {tp => 3}
        consumer.pause(tp)
        expect(consumer.poll(timeout: 0.01)).to be == []
        consumer.resume(tp)
        consumer.seek(tp, 4)
        expect(consumer.poll(timeout: 0.1).map(&:value)).to be == ["v4"]
        consumer.seek_to_beginning
        expect(consumer.total_lag).to be == 5
        expect {consumer.pause(TKTP["t", 9])}.to raise_exception(TK::NotAssignedError)
        expect {consumer.commit({tp => 5, TKTP["t", 3] => 1})}.to raise_exception(TK::CommitFailedError)
        expect(consumer.commit(consumer.log("t", 0).first)).to be == {tp => 1}
        expect(consumer.poll(timeout: 0.02, max_records: 0)).to be == []
        consumer.close
        expect {consumer.poll}.to raise_exception(TK::ConsumerClosedError)
        expect(consumer.fetched_lag).to be == {}
      end
    end

    it "keeps revoked and lost partitions unassigned until assign or a new push" do
      Sync do
        consumer = consumer()
        events = []
        consumer.subscribe(["t"], on_assigned: ->(tps) {events << [:assigned, tps]}, on_revoked: ->(tps) {events << [:revoked, tps]},
          on_lost: ->(tps) {events << [:lost, tps]})
        consumer.push("t", value: "a")
        consumer.push("t", value: "b", partition: 1)
        expect(consumer.poll(timeout: 0.1).size).to be == 2
        consumer.revoke(TKTP["t", 0])
        consumer.lose(TKTP["t", 1])
        expect(consumer.poll(timeout: 0.02)).to be == []
        expect(consumer.assignment).to be == []
        consumer.push("t", value: "c")
        expect(consumer.poll(timeout: 0.1).map(&:value)).to be == ["a", "c"]
        consumer.assign(["t", 1])
        expect(consumer.poll(timeout: 0.1).map(&:value)).to be == ["b"]
        expect(events.map(&:first)).to be == [:assigned, :revoked, :lost, :assigned, :assigned]
      end
    end

    it "revokes the partitions of topics that a new subscription drops" do
      Sync do
        consumer = consumer()
        events = []
        consumer.subscribe(["a", "b"], on_revoked: ->(tps) {events << tps})
        consumer.push("a", value: "1")
        consumer.push("b", value: "2")
        expect(consumer.poll(timeout: 0.1).size).to be == 2
        consumer.subscribe(["a"])
        expect(events).to be == [[TKTP["b", 0]]]
        expect(consumer.assignment).to be == [TKTP["a", 0]]
        consumer.push("b", value: "3")
        consumer.push("a", value: "4")
        expect(consumer.poll(timeout: 0.1).map(&:value)).to be == ["4"]
      end
    end

    it "matches a Regexp subscription against the whole topic name" do
      Sync do
        consumer = consumer()
        consumer.subscribe([/orders/])
        consumer.push("orders-dlq", value: "x")
        expect(consumer.poll(timeout: 0.02)).to be == []
        consumer.push("orders", value: "y")
        expect(consumer.poll(timeout: 0.1).map(&:value)).to be == ["y"]
        consumer.subscribe([/orders.*/])
        consumer.push("orders-dlq", value: "z")
        expect(consumer.poll(timeout: 0.1).map(&:value)).to be == ["x", "z"]
      end
    end

    it "wakes a waiting poll when a record is pushed" do
      Sync do |task|
        consumer = consumer()
        consumer.subscribe(["t"])
        task.async {sleep 0.02; consumer.push("t", value: "late")}
        expect(consumer.poll(timeout: 2).map(&:value)).to be == ["late"]
      end
    end

    it "is rejected by the processor when it lacks the consumer interface" do
      Sync do
        expect {TK::Processor.new(["t"], consumer: Object.new)}.to raise_exception(TK::ConfigError)
      end
    end
  end

  with "Testing::Producer" do
    it "records produced records and returns settled handles with reports" do
      Sync do
        producer = TK::Testing::Producer.new
        handle = producer.produce("orders", "a", key: "k", headers: {"h" => "1"}, timestamp: 1000)
        expect(handle.succeeded?).to be == true
        expect(handle.wait).to be == TK::DeliveryReport.new(topic: "orders", partition: 0, offset: 0, timestamp: 1000)
        report = producer.produce_sync("orders", "b", partition: 1)
        expect(report.offset).to be == 0
        expect(producer.produce_sync("orders", "c").offset).to be == 1
        handles = producer.produce_many("other", [{value: "x"}, {value: nil, key: "k"}])
        expect(TK::DeliveryHandle.wait_all(handles).map(&:offset)).to be == [0, 1]
        expect(producer.records("orders").map(&:value)).to be == ["a", "b", "c"]
        first = producer.records.first
        expect(first.key).to be == "k"
        expect(first.headers_hash).to be == {"h" => "1"}
        expect(first.timestamp).to be == 1000
        expect(producer.records("other").map(&:value)).to be == ["x", nil]
        expect(producer.flush).to be == nil
        producer.clear
        expect(producer.records).to be == []
      end
    end

    it "calls the delivery callback, fails what fail_next says and refuses records once closed" do
      Sync do
        producer = TK::Testing::Producer.new
        seen = []
        producer.produce("t", "a") {|handle| seen << handle.succeeded?}
        producer.fail_next(TK::DeliveryTimeoutError.new("slow"))
        expect {producer.produce_sync("t", "b")}.to raise_exception(TK::DeliveryTimeoutError)
        expect(producer.records.map(&:value)).to be == ["a"]
        expect(seen).to be == [true]
        expect {producer.produce("bad topic!", "x")}.to raise_exception(ArgumentError)
        expect {producer.produce_many("t", [{key: "k"}])}.to raise_exception(ArgumentError)
        producer.close
        expect(producer.closed?).to be == true
        expect {producer.produce("t", "c")}.to raise_exception(TK::ProducerClosedError)
      end
    end
  end
end
