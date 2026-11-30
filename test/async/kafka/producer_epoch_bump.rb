# frozen_string_literal: true

require_relative "producer_support"

# OUT_OF_ORDER_SEQUENCE_NUMBER recovery of an idempotent producer (backlog B-10): when the broker's sequence state for a
# partition cannot be reconciled with ours, the producer epoch is bumped (KIP-360) and the queued batches are resent in
# order, instead of resending the same bytes until delivery_timeout.

OOSN_TINY = {max_batch_bytes: 250, linger: 0}.freeze # every ~100 byte record becomes a batch of its own
def oo_fail(code, partition = 0) = FakeBroker::Fail.new({["t", partition] => code})
def oo_record(i) = "v#{i}-" + ("x" * 100)

# The next Produce requests get these scripted outcomes (nil = behave normally); afterwards the broker is normal.
def oo_script(broker, *actions)
  queue = actions.dup
  broker.produce_hook = ->(_call) {queue.shift}
end

def oo_queue(producer, partition = 0) = pt_accumulator(producer).instance_variable_get(:@queues).fetch(["t", partition])

def oo_values(broker, partition = 0) = pt_log(broker, "t", partition).map {|r| r.value[/\Av\d+/]}

describe "Async::Kafka::Producer epoch bump after OUT_OF_ORDER_SEQUENCE_NUMBER" do
  # The state of docs/dev/repro/oosn_repro.rb: batch 0 is acknowledged, then batch 1 is answered with 45 while the
  # producer believes the broker is somewhere else (acked_sequence forced). Before the fix that retried the same bytes
  # until DeliveryTimeoutError (40 Produce requests in 2 s).
  [[3, "behind"], [0, "ahead"]].each do |acked, name|
    it "no longer stalls on a batch that is #{name} the acknowledged sequence" do
      pt_run(topics: {"t" => 1}, delivery_timeout: 2, **OOSN_TINY) do |producer, broker|
        producer.produce_sync("t", oo_record(0), timeout: 3)
        seen = []
        broker.produce_hook = lambda do |call|
          seen << call.partitions.flat_map {|p| p.batches.map(&:base_sequence)}
          oo_queue(producer).acked_sequence = acked if seen.size == 1
          seen.size == 1 ? oo_fail(45) : nil
        end
        started = pt_now
        report = producer.produce_sync("t", oo_record(1), timeout: 3)
        expect(report.offset).to be == 1
        expect(pt_now - started).to be < 1.0
        expect(seen).to be == [[1], [0]] # sent once with its old sequence, then renumbered
        expect(broker.directory.init_requests.size).to be == 2
        expect(oo_values(broker)).to be == %w[v0 v1]
      end
    end
  end

  it "ends in bounded time when the broker keeps answering 45 (instead of 40 retries until the delivery timeout)" do
    pt_run(topics: {"t" => 1}, delivery_timeout: 2, **OOSN_TINY) do |producer, broker|
      producer.produce_sync("t", oo_record(0), timeout: 3)
      oo_queue(producer).acked_sequence = 3
      calls = 0
      broker.produce_hook = ->(_call) {calls += 1; oo_fail(45)}
      started = pt_now
      error = pt_outcome {producer.produce_sync("t", oo_record(1), timeout: 3)}
      expect(error).to be_a(PK::ProducerFatalError)
      expect(pt_now - started).to be < 1.5
      expect(calls).to be <= 8
    end
  end

  it "keeps the order of the batches queued behind the failing one, with the epoch bumped on the same producer id" do
    directory = FakeBroker::Directory.new({"t" => 1}, bump_epochs: true)
    pt_run(directory: directory, **OOSN_TINY) do |producer, broker|
      producer.produce_sync("t", oo_record(0), timeout: 3)
      oo_script(broker, oo_fail(45))
      handles = (1..5).map {|i| producer.produce("t", oo_record(i))}
      expect(pt_wait_all(handles).map(&:class).uniq).to be == [PK::DeliveryReport]
      expect(oo_values(broker)).to be == %w[v0 v1 v2 v3 v4 v5]
      batches = broker.directory.batches[["t", 0]]
      expect(batches.map(&:base_sequence)).to be == [0, 0, 1, 2, 3, 4]
      expect(batches.map(&:producer_id).uniq.size).to be == 1
      expect(batches.map(&:producer_epoch)).to be == [0, 1, 1, 1, 1, 1]
      init = broker.directory.init_requests.last
      expect(init.version).to be >= 3
      expect([init.message.producer_id, init.message.producer_epoch]).to be == [batches[0].producer_id, 0]
    end
  end

  it "fails instead of resending a batch an earlier attempt may have stored, and delivers the rest" do
    pt_run(topics: {"t" => 1}, **OOSN_TINY) do |producer, broker|
      oo_script(broker, FakeBroker::Disconnect.new, oo_fail(45)) # attempt 1: written, answer lost; attempt 2: 45
      first = producer.produce("t", oo_record(0))
      error = pt_outcome {first.wait(timeout: 5)}
      expect(error).to be_a(PK::Error)
      expect(error.message).to be(:include?, "OUT_OF_ORDER")
      later = producer.produce_sync("t", oo_record(1), timeout: 3)
      expect(later.offset).to be == 0
      expect(oo_values(broker)).to be == %w[v1]
      expect(broker.directory.batches[["t", 0]].map(&:base_sequence)).to be == [0]
    end
  end

  it "resends a batch that no earlier attempt wrote (the 45 rejected it before anything was appended)" do
    pt_run(topics: {"t" => 1}, **OOSN_TINY) do |producer, broker|
      oo_script(broker, oo_fail(45))
      expect(producer.produce_sync("t", oo_record(0), timeout: 3).offset).to be == 0
      expect(oo_values(broker)).to be == %w[v0]
    end
  end

  it "does not touch the records of other partitions" do
    directory = FakeBroker::Directory.new({"t" => 2}, bump_epochs: true)
    pt_run(directory: directory, **OOSN_TINY) do |producer, broker|
      producer.produce_sync("t", oo_record(0), partition: 0, timeout: 3)
      producer.produce_sync("t", oo_record(100), partition: 1, timeout: 3)
      failed = false
      broker.produce_hook = ->(_call) {failed ? nil : (failed = true; oo_fail(45, 0))}
      handles = (1..4).flat_map {|i| [producer.produce("t", oo_record(i), partition: 0), producer.produce("t", oo_record(100 + i), partition: 1)]}
      expect(pt_wait_all(handles).map(&:class).uniq).to be == [PK::DeliveryReport]
      expect(oo_values(broker, 0)).to be == %w[v0 v1 v2 v3 v4]
      expect(oo_values(broker, 1)).to be == %w[v100 v101 v102 v103 v104] # once each, in order
    end
  end

  describe "against a broker without InitProducerId v3" do
    def old_broker_ranges
      ranges = PK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges[22] = (0..2)
      ranges
    end

    it "renews the producer id instead (no producer id/epoch in the request) and still recovers" do
      FakeBroker.run(topics: {"t" => 1}, ranges: old_broker_ranges) do |broker|
        producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options(delivery_timeout: 2, **OOSN_TINY))
        begin
          producer.produce_sync("t", oo_record(0), timeout: 3)
          oo_queue(producer).acked_sequence = 3 # the batch is behind: no recovery before the fix
          oo_script(broker, oo_fail(45))
          expect(producer.produce_sync("t", oo_record(1), timeout: 3).offset).to be == 1
          inits = broker.directory.init_requests
          expect(inits.size).to be == 2
          expect(inits.map(&:version).uniq.max).to be <= 2
          expect(inits.map {|r| r.message.producer_id}).to be == [-1, -1]
          expect(oo_values(broker)).to be == %w[v0 v1]
          expect(broker.directory.batches[["t", 0]].map(&:producer_id).uniq.size).to be == 2
        ensure
          producer.close(flush: false)
        end
      end
    end
  end

  it "falls back to a new producer id when the broker refuses the epoch bump" do
    pt_run(topics: {"t" => 1}, **OOSN_TINY) do |producer, broker|
      producer.produce_sync("t", oo_record(0), timeout: 3)
      oo_script(broker, oo_fail(45))
      broker.on(22) do |request|
        broker.directory.init_requests << request
        if request.message.producer_id >= 0
          PK::Protocol::Messages::InitProducerIdResponse.new(error_code: 47)
        else
          PK::Protocol::Messages::InitProducerIdResponse.new(producer_id: broker.directory.new_producer_id, producer_epoch: 0)
        end
      end
      expect(producer.produce_sync("t", oo_record(1), timeout: 3).offset).to be == 1
      expect(broker.directory.init_requests.map {|r| r.message.producer_id}.last(2).first).to be >= 0
      expect(broker.directory.init_requests.last.message.producer_id).to be == -1
    end
  end
end
