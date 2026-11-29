# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

def ctx_fill(log)
  log.append(%w[p1-a], producer_id: 1, transactional: true) # 0
  log.append(%w[p2-a], producer_id: 2, transactional: true) # 1
  log.append(%w[plain], producer_id: -1) # 2
  log.append(%w[p1-b p1-c], producer_id: 1, transactional: true) # 3, 4
  log.append_control(:abort, producer_id: 1) # 5
  log.append(%w[p2-b], producer_id: 2, transactional: true) # 6
  log.append_control(:commit, producer_id: 2) # 7
  log.append(%w[after], producer_id: 1, transactional: true) # 8
  log.append_control(:commit, producer_id: 1) # 9
end

describe "Async::Kafka::Consumer transactions" do
  it "read_committed skips aborted data, returns committed data, and never returns control records" do
    ct_run(isolation_level: :read_committed) do |consumer, broker|
      ctx_fill(ct_log(broker))
      consumer.assign([TP["t", 0]])
      records = ct_collect(consumer, 4)
      expect(ct_values(records)).to be == %w[p2-a plain p2-b after]
      expect(records.map(&:offset)).to be == [1, 2, 6, 8]
      expect(consumer.poll(timeout: 0.1)).to be == []
      expect(consumer.position(TP["t", 0])).to be == 10 # past every marker and aborted record
      expect(broker.fetch_calls.last.request.message.isolation_level).to be == 1
    end
  end

  it "read_uncommitted returns aborted data too, but still no control records" do
    ct_run(isolation_level: :read_uncommitted) do |consumer, broker|
      ctx_fill(ct_log(broker))
      consumer.assign([TP["t", 0]])
      records = ct_collect(consumer, 7)
      expect(ct_values(records)).to be == %w[p1-a p2-a plain p1-b p1-c p2-b after]
      expect(records.map(&:offset)).to be == [0, 1, 2, 3, 4, 6, 8]
      expect(consumer.poll(timeout: 0.1)).to be == []
      expect(consumer.position(TP["t", 0])).to be == 10
      expect(broker.fetch_calls.last.request.message.isolation_level).to be == 0
    end
  end

  it "read_committed holds back an open transaction until it is committed, then delivers it" do
    ct_run(isolation_level: :read_committed) do |consumer, broker|
      log = ct_log(broker)
      log.append(%w[a])
      log.append(%w[t1 t2], producer_id: 4, transactional: true)
      log.append(%w[b])
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
      expect(consumer.poll(timeout: 0.2)).to be == [] # t1, t2 and b are beyond the last stable offset
      log.append_control(:commit, producer_id: 4)
      expect(ct_values(ct_collect(consumer, 3))).to be == %w[t1 t2 b]
    end
  end

  it "read_committed drops an aborted transaction that spans several fetches" do
    ct_run(isolation_level: :read_committed, max_partition_fetch_bytes: 1) do |consumer, broker|
      log = ct_log(broker)
      log.append(%w[before])
      6.times {|i| log.append(["doomed-#{i}"], producer_id: 9, transactional: true)}
      log.append(%w[mid], producer_id: -1)
      log.append(%w[kept], producer_id: 8, transactional: true)
      log.append_control(:abort, producer_id: 9)
      log.append_control(:commit, producer_id: 8)
      log.append(%w[tail])
      consumer.assign([TP["t", 0]])
      records = ct_collect(consumer, 4)
      expect(ct_values(records)).to be == %w[before mid kept tail]
      expect(broker.fetch_calls.map {|c| c.partitions.first.offset}.uniq.size).to be > 6 # one batch per fetch
    end
  end

  it "read_committed also handles the aborted list when a fetch starts in the middle of the transaction" do
    ct_run(isolation_level: :read_committed) do |consumer, broker|
      log = ct_log(broker)
      4.times {|i| log.append(["x#{i}"], producer_id: 3, transactional: true)}
      log.append_control(:abort, producer_id: 3)
      log.append(%w[ok])
      consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 2})
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[ok]
      expect(consumer.position(TP["t", 0])).to be == 6
    end
  end

  it "does not duplicate or lose records of a producer whose transactions alternate between abort and commit" do
    ct_run(isolation_level: :read_committed, max_partition_fetch_bytes: 1) do |consumer, broker|
      log = ct_log(broker)
      expected = []
      10.times do |i|
        log.append(["t#{i}"], producer_id: 5, transactional: true)
        if i.even?
          log.append_control(:commit, producer_id: 5)
          expected << "t#{i}"
        else
          log.append_control(:abort, producer_id: 5)
        end
      end
      consumer.assign([TP["t", 0]])
      expect(ct_values(ct_collect(consumer, expected.size))).to be == expected
    end
  end
end
