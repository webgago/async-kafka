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
end
