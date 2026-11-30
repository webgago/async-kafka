# frozen_string_literal: true

require_relative "producer_support"

# A broker that rejects a partition's records above `limit` bytes with MESSAGE_TOO_LARGE (10).
def ph_limit_hook(limit, rejected)
  lambda do |call|
    big = call.partitions.select {|pc| pc.bytes.bytesize > limit}
    next nil if big.empty?
    rejected.concat(big.map {|pc| pc.batches.sum {|batch| batch.records.size}})
    FakeBroker::Fail.new(big.to_h {|pc| [[pc.topic, pc.partition], 10]})
  end
end

def ph_value(i) = "v#{i}-" + ("x" * 200)

describe "Async::Kafka::Producer broker-side MESSAGE_TOO_LARGE splitting (B-13)" do
  [false, true].each do |idempotent|
    it "splits a batch the broker rejects and delivers every record in order (idempotent: #{idempotent})" do
      pt_run(topics: {"t" => 1}, idempotent: idempotent, linger: 0.2) do |producer, broker|
        rejected = []
        broker.produce_hook = ph_limit_hook(700, rejected)
        handles = 8.times.map {|i| producer.produce("t", ph_value(i))}
        reports = pt_wait_all(handles)
        expect(reports.map(&:class).uniq).to be == [PK::DeliveryReport]
        expect(rejected).not.to be(:empty?)
        expect(pt_log(broker, "t", 0).map(&:value)).to be == 8.times.map {|i| ph_value(i)}
        expect(reports.map(&:offset)).to be == (0...8).to_a
        expect(broker.directory.batches[["t", 0]].size).to be > 1
        if idempotent
          # the halves took over the sequence numbers of the rejected batch: contiguous, nothing skipped or reused
          next_sequence = 0
          broker.directory.batches[["t", 0]].each do |batch|
            expect(batch.base_sequence).to be == next_sequence
            next_sequence += batch.records.size
          end
          expect(next_sequence).to be == 8
          # and the producer carries on from where the split ended
          producer.produce_sync("t", "after", timeout: 3)
          expect(broker.directory.batches[["t", 0]].last.base_sequence).to be == 8
        end
      end
    end
  end

  it "keeps later in-flight batches valid when an earlier batch is split (idempotent, several in flight)" do
    pt_run(topics: {"t" => 1}, idempotent: true, max_batch_bytes: 1500, linger: 0) do |producer, broker|
      rejected = []
      broker.produce_hook = ph_limit_hook(700, rejected)
      handles = 12.times.map {|i| producer.produce("t", ph_value(i))}
      expect(pt_wait_all(handles).map(&:class).uniq).to be == [PK::DeliveryReport]
      expect(pt_log(broker, "t", 0).map(&:value).sort).to be == 12.times.map {|i| ph_value(i)}.sort
      expect(pt_log(broker, "t", 0).map(&:base_sequence).minmax.first).to be == 0
    end
  end

  it "fails a single record the broker finds too large, with the broker's error" do
    pt_run(topics: {"t" => 1}, idempotent: true) do |producer, broker|
      broker.produce_hook = ph_limit_hook(300, [])
      error = pt_outcome {producer.produce_sync("t", "y" * 1000, timeout: 3)}
      expect(error).to be_a(PK::Error)
      expect(error.code).to be == 10
      expect(error.retriable?).to be == false
      # its sequence number was given back: the next record goes through
      expect(producer.produce_sync("t", "ok", timeout: 3)).to be_a(PK::DeliveryReport)
      expect(broker.directory.batches[["t", 0]].last.base_sequence).to be == 0
    end
  end

  it "splits down to the record that is too large and fails only that one" do
    pt_run(topics: {"t" => 1}, idempotent: false, linger: 0.2) do |producer, broker|
      broker.produce_hook = ph_limit_hook(500, [])
      values = ["a" * 50, "b" * 50, "c" * 2000, "d" * 50]
      outcomes = pt_wait_all(values.map {|v| producer.produce("t", v)})
      expect(outcomes.map {|o| o.is_a?(PK::DeliveryReport)}).to be == [true, true, false, true]
      expect(outcomes[2].code).to be == 10
      expect(pt_log(broker, "t", 0).map(&:value)).to be == ["a" * 50, "b" * 50, "d" * 50]
    end
  end
end

describe "Async::Kafka::Producer sender retirement (B-15)" do
  it "stops and forgets the sender of a broker that leads no partition any more" do
    directory = FakeBroker::Directory.new({"t" => [1]})
    FakeBroker.run(directory: directory, node_id: 1) do |one, task|
      two = FakeBroker.new(node_id: 2, directory: directory).start(task)
      producer = PK::Producer.new(bootstrap_servers: one.address, **pt_options)
      begin
        producer.produce_sync("t", "a", timeout: 3)
        senders = pt_dispatcher(producer).instance_variable_get(:@senders)
        expect(senders.keys).to be == [1]
        old = senders[1]
        directory.move_leader("t", 0, 2)
        producer.produce_sync("t", "b", timeout: 3) # NOT_LEADER from 1, a refresh, then node 2
        expect(pt_until {senders.keys == [2]}).to be == true
        expect(old.idle?).to be == true
        expect(pt_log(two, "t", 0).map(&:value)).to be == ["a", "b"]
        # the leader comes back: a new sender is made for it
        directory.move_leader("t", 0, 1)
        producer.produce_sync("t", "c", timeout: 3)
        expect(pt_until {senders.keys == [1]}).to be == true
      ensure
        producer.close(flush: false)
        two.stop
      end
    end
  end
end
