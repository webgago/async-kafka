# frozen_string_literal: true

# Reproduction of the OUT_OF_ORDER_SEQUENCE_NUMBER (45) retry behaviour (docs/dev/INVESTIGATIONS.md, section 1;
# backlog B-10). This is a sus test file that uses the in-process fake broker; no real broker, no Docker.
#
# STATUS: the stall this script was written for NO LONGER REPRODUCES (fixed by PR #72). Before that PR, an
# idempotent batch answered with 45 whose base_sequence was not queue.acked_sequence was resent unchanged until the
# delivery timeout (2.0 s, 40 or 41 Produce requests, only base_sequence 1 ever sent, one InitProducerId). The file is
# kept as the record of that state, and its assertions now describe what happens today. The regression tests of the
# fix, including a broker that stops answering 45, are in test/async/kafka/producer_epoch_bump.rb.
#
# Setup: an idempotent producer with delivery_timeout 2 and tiny batches. A first batch (sequence 0) is
# acknowledged, so queue.acked_sequence is 1. The fake broker then answers every Produce with error 45, and on the
# first request seen the hook forces queue.acked_sequence to a chosen value. A second batch (base_sequence 1) is
# produced and the script reports when and how it settles.
#
# The "acked_sequence moved on" state is SIMULATED: the hook sets queue.acked_sequence the moment the broker sees
# the batch, as if a later in-flight batch had been acknowledged while this one's answer was still on the wire (the
# fake broker serves one connection serially, so that race cannot be produced naturally). Whether a real broker
# sends 45 for an already acknowledged sequence has NOT been shown.
#
# Run from the repository root (sus accepts a path outside test/; a plain `bundle exec sus` only looks in test/):
#
#   bundle exec sus docs/dev/repro/oosn_repro.rb
#
# Expected: 3 tests pass and print, for each case, how it settled. The scripted broker answers 45 forever, so every
# case ends the same way, after about 0.2 s: the first request carries base_sequence 1, the producer bumps its epoch
# (an InitProducerId with the current id and epoch; the fake broker hands out a new id), the batch is resent as
# sequence 0 ([[1], [0]]), and after 5 resets without progress the producer fails with ProducerFatalError; 6 Produce
# requests and 6 InitProducerId requests in total. The request count can vary by timing; the outcome does not.
require_relative "../../../test/async/kafka/producer_support"

TINY = {max_batch_bytes: 250, linger: 0}.freeze unless defined?(TINY)
def pt_fail(code, topic = "t", partition = 0) = FakeBroker::Fail.new({[topic, partition] => code})
def pt_record(i) = "v#{i}-" + ("x" * 100)

def oosn_run(acked_to:, delivery_timeout: 2)
  pt_run(topics: {"t" => 1}, delivery_timeout: delivery_timeout, **TINY) do |producer, broker|
    producer.produce_sync("t", pt_record(0), timeout: 3) # seq 0 acked: acked_sequence=1, established
    queue = pt_accumulator(producer).instance_variable_get(:@queues).fetch(["t", 0])
    t0 = pt_now
    stamps = []
    broker.produce_hook = lambda do |call|
      seqs = call.partitions.flat_map {|p| p.batches.map(&:base_sequence)}
      queue.acked_sequence = acked_to if stamps.empty?
      stamps << [(pt_now - t0).round(3), seqs, queue.acked_sequence]
      pt_fail(45)
    end
    handle = producer.produce("t", pt_record(1)) # batch with base_sequence 1
    result = pt_outcome {handle.wait(timeout: 6)}
    elapsed = pt_now - t0
    idem = producer.instance_variable_get(:@idempotence)
    puts "\n--- acked_sequence forced to #{acked_to}, batch base_sequence=1 ---"
    puts "settled after #{elapsed.round(3)}s (delivery_timeout=#{delivery_timeout}) with #{result.class}: #{result.message[0, 110] rescue result.inspect}"
    puts "Produce requests seen: #{stamps.size}; distinct base_sequences: #{stamps.map {|s| s[1]}.uniq.inspect}"
    puts "first 4 (t, seqs, acked): #{stamps.first(4).inspect}; last: #{stamps.last.inspect}"
    puts "InitProducerId requests: #{broker.directory.init_requests.size}; resets_total=#{idem.resets_total}; log size=#{pt_log(broker, "t", 0).size}"
    yield result, elapsed, stamps, broker
  end
end

describe "OOSN for a sequence that is not the next expected one (fixed by PR #72: epoch bump, no stall)" do
  def expect_epoch_bump_then_fatal(result, elapsed, stamps, broker)
    expect(result).to be_a(PK::ProducerFatalError) # a broker that never stops answering 45
    expect(elapsed).to be < 1.5 # before PR #72: >= 1.9 s and DeliveryTimeoutError
    expect(stamps.map {|s| s[1]}.uniq).to be == [[1], [0]] # before PR #72: only [[1]]
    expect(broker.directory.init_requests.size).to be > 1 # before PR #72: 1
  end

  it "BEHIND acked (base 1 < acked 3): the epoch is bumped and the batch resent as sequence 0" do
    oosn_run(acked_to: 3) {|*args| expect_epoch_bump_then_fatal(*args)}
  end

  it "GAP (base 1 > acked 0): the same" do
    oosn_run(acked_to: 0) {|*args| expect_epoch_bump_then_fatal(*args)}
  end

  it "CONTROL (base 1 == acked 1): resets the producer id, as before PR #72" do
    oosn_run(acked_to: 1) do |result, elapsed, stamps, broker|
      puts "control result: #{result.class}"
      expect_epoch_bump_then_fatal(result, elapsed, stamps, broker)
    end
  end
end
