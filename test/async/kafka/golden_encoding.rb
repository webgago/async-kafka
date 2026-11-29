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
end
