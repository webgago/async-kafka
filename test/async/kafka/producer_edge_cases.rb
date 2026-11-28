# frozen_string_literal: true

require_relative "producer_support"

describe "Async::Kafka::Producer input edge cases" do
  it "rejects a header key that cannot be transcoded to UTF-8 for this call only" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
      bad = "k\xFF".dup.force_encoding("US-ASCII")
      expect(pt_outcome {producer.produce("t", "bad", headers: {bad => "v"})}).to be_a(ArgumentError)
      expect(pt_outcome {producer.produce("t", "good").wait(timeout: 3)}).to be_a(PK::DeliveryReport)
    end
  end

  it "sends header keys of other encodings as UTF-8" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
      key = "caf\xE9".dup.force_encoding("ISO-8859-1")
      producer.produce("t", "v", headers: {key => "x"}).wait(timeout: 3)
      record = pt_log(broker, "t", 0).first
      expect(record.headers.map {|k, _| k.b}).to be == ["caf".b + "\xC3\xA9".b]
    end
  end

  it "counts a header key at its UTF-8 size, so a key that expands is held to max_message_bytes" do
    pt_run(topics: {"t" => 1}, idempotent: false, max_message_bytes: 1000) do |producer, broker|
      expanding = ("\xE9" * 600).dup.force_encoding("ISO-8859-1") # 600 bytes here, 1200 once sent as UTF-8
      expect(pt_outcome {producer.produce("t", "v", headers: {expanding => "v"})}).to be_a(PK::MessageTooLargeError)
    end
  end

  it "rejects a timestamp outside 0..2**63-1 for this call only" do
    pt_run(topics: {"t" => 1}, idempotent: false) do |producer, broker|
      [2**63, -1, Time.at(-5)].each do |timestamp|
        expect(pt_outcome {producer.produce("t", "bad", timestamp: timestamp)}).to be_a(ArgumentError)
      end
      expect(pt_outcome {producer.produce("t", "good").wait(timeout: 3)}).to be_a(PK::DeliveryReport)
      expect(pt_outcome {producer.produce("t", "epoch", timestamp: 0).wait(timeout: 3)}).to be_a(PK::DeliveryReport)
    end
  end

  it "refuses a record larger than max_buffered_bytes instead of exceeding the buffer bound" do
    pt_run(topics: {"t" => 1}, idempotent: false, max_buffered_bytes: 1000) do |producer, broker|
      expect(pt_outcome {producer.produce("t", "x" * 2000)}).to be_a(PK::MessageTooLargeError)
      expect(producer.buffered_bytes).to be == 0
      expect(pt_outcome {producer.produce("t", "x" * 100).wait(timeout: 3)}).to be_a(PK::DeliveryReport)
    end
  end
end

