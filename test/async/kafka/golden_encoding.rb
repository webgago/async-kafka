# frozen_string_literal: true

require "json"
require_relative "golden_encoding_cases"

describe "wire bytes pinned against the implementation before the I-M7 rewrite" do
  expected = JSON.parse(File.read(File.expand_path("../../fixtures/encoding_golden.json", __dir__)))

  GoldenEncodingCases::CASES.each do |name, build|
    it "encodes #{name} byte for byte" do
      expect(GoldenEncodingCases.fingerprint(build.call)).to be == expected.fetch(name)
    end
  end

  it "has a fixture entry for every case and no stale ones" do
    expect(expected.keys.sort).to be == GoldenEncodingCases::CASES.keys.sort
  end

  it "builds the same frame from prefix and parts as from the concatenation" do
    head = "head\xff".b
    body = "b\xc3\xb6dy".b
    frame = Async::Kafka::Protocol::Framing.frame(head + body)
    expect(Async::Kafka::Protocol::Framing.prefix(head.bytesize + body.bytesize) + head + body).to be == frame
    expect(frame.encoding).to be == Encoding::BINARY
  end

  it "does not modify or alias a binary payload when framing" do
    payload = "abc".b
    frame = Async::Kafka::Protocol::Framing.frame(payload)
    expect(payload).to be == "abc".b
    expect(frame.equal?(payload)).to be == false
  end

  describe "RecordBatch.build" do
    K = Async::Kafka
    ERRORS = {
      "a float timestamp" => [-> { K::RecordBatch.build([K::Record.new(timestamp: 1000, value: "a"), K::Record.new(timestamp: 1000.5, value: "b")]) },
        K::Protocol::EncodeError, "0.5 is not a valid varlong"],
      "a timestamp delta beyond 64 bits" => [-> { K::RecordBatch.build([K::Record.new(timestamp: 1000), K::Record.new(timestamp: 1000 + 2**64)]) },
        K::Protocol::EncodeError, "18446744073709551616 is not a valid varlong"],
      "a nil header key" => [-> { K::RecordBatch.build([K::Record.new(timestamp: 1, headers: [[nil, "x"]])]) },
        K::Protocol::EncodeError, "header key must not be nil"],
      "equal offsets" => [-> { K::RecordBatch.build([K::Record.new(timestamp: 1, offset: 5), K::Record.new(timestamp: 1, offset: 5)]) },
        K::Protocol::EncodeError, "record offsets must increase monotonically (offset 5 at index 1, expected at least 6)"],
      "an offset delta beyond 32 bits" => [-> { K::RecordBatch.build([K::Record.new(timestamp: 1, offset: 2**40)]) },
        K::Protocol::EncodeError, "1099511627776 is not a valid varint"],
      "a producer id beyond 64 bits" => [-> { K::RecordBatch.build([K::Record.new(timestamp: 1)], producer_id: 2**70) },
        K::Protocol::EncodeError, "1180591620717411303424 is not a valid int64"],
      "a base sequence beyond 32 bits" => [-> { K::RecordBatch.build([K::Record.new(timestamp: 1)], base_sequence: 2**31) },
        K::Protocol::EncodeError, "2147483648 is not a valid int32"],
      "no records" => [-> { K::RecordBatch.build([]) }, ArgumentError, "a batch needs at least one record"],
      "a Hash with an unknown key" => [-> { K::RecordBatch.build([{foo: 1}]) }, ArgumentError, "unknown keyword: :foo"]
    }

    ERRORS.each do |name, (call, error_class, message)|
      it "raises #{error_class.name.split("::").last} for #{name}, as before" do
        raised = begin
          call.call
          nil
        rescue Exception => e # rubocop:disable Lint/RescueException
          e
        end
        expect(raised.class).to be == error_class
        expect(raised.message).to be == message
      end
    end

    it "does not modify the caller's array or records" do
      records = [{key: "a", value: "1", timestamp: 5}, K::Record.new(key: "b", value: "2")]
      before = records.map(&:dup)
      bytes = K::RecordBatch.build(records)
      expect(records).to be == before
      expect(records.first).to be_a(Hash)
      decoded = K::RecordBatch.decode(bytes)
      expect(decoded.records.map {|r| [r.key, r.value, r.offset]}).to be == [["a", "1", 0], ["b", "2", 1]]
    end

    it "encodes the same records inside a gzip batch as in a plain one" do
      records = Array.new(40) {|i| K::Record.new(timestamp: 1_700_000_000_000 + i, key: "k#{i}", value: "v" * 200, headers: [["h", "x"]])}
      plain = K::RecordBatch.decode(K::RecordBatch.build(records))
      gzip = K::RecordBatch.decode(K::RecordBatch.build(records, compression: :gzip))
      expect(gzip.compression).to be == :gzip
      expect(gzip.records).to be == plain.records
      expect(gzip.records.size).to be == 40
    end
  end
end
