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
end
