# frozen_string_literal: true

require_relative "consumer_support"

describe "Async::Kafka::Consumer review fixes" do
  describe "offsets beyond int64" do
    it "rejects them in seek and assign without touching any state" do
      ct_run do |consumer, broker|
        ct_log(broker).append(%w[a b c])
        consumer.assign([["t", 0]], offsets: {["t", 0] => 1})
        too_big = 2**63
        expect {consumer.seek("t", 0, too_big)}.to raise_exception(ArgumentError)
        expect {consumer.assign([["t", 0], ["t", 1]], offsets: {["t", 0] => 0, ["t", 1] => too_big})}
          .to raise_exception(ArgumentError)
        expect(consumer.assignment).to be == [["t", 0]]
        expect(consumer.position("t", 0)).to be == 1
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[b c]
        consumer.seek("t", 0, 2**63 - 1) # the largest valid offset is still accepted
      end
    end
  end

  describe "fatal errors" do
    it "keeps the original error as the cause of the ConsumerFatalError" do
      ct_run do |consumer|
        consumer.assign([["t", 0]])
        original = RuntimeError.new("boom")
        consumer.fetcher.fatal!(original)
        raised = begin
          consumer.poll(timeout: 0.1)
        rescue StandardError => e
          e
        end
        expect(raised).to be_a(CK::ConsumerFatalError)
        expect(raised.cause).to be_equal(original)
      end
    end
  end

  describe "assign with auto_offset_reset: :none" do
    it "wakes a poll that is already blocked so it raises NoOffsetError" do
      ct_run(auto_offset_reset: :none) do |consumer, _broker, task|
        consumer.assign([["t", 0]], offsets: {["t", 0] => 0})
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        poller = task.async do
          consumer.poll(timeout: 5)
        rescue StandardError => e
          e
        end
        task.yield
        consumer.assign([["t", 0], ["t", 1]], offsets: {["t", 0] => 0})
        result = poller.wait
        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
        expect(result).to be_a(CK::NoOffsetError)
        expect(elapsed).to be < 2
      end
    end
  end
end
