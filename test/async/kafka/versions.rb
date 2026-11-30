# frozen_string_literal: true

require "async/kafka"

AKV = Async::Kafka unless defined?(AKV)

describe "Async::Kafka::ClientVersions" do
  it "caps the generated VALID_VERSIONS at the preferred maxima" do
    expect(AKV::ClientVersions.range(3)).to be == (0..12) # Metadata
    expect(AKV::ClientVersions.range(0)).to be == (3..12) # Produce (generated min is 3; the sender caps it at 11 outside transaction protocol v2)
    expect(AKV::ClientVersions.range(1)).to be == (4..13) # Fetch
    expect(AKV::ClientVersions.range(18)).to be == (0..3) # ApiVersions
    expect(AKV::ClientVersions.range(15)).to be == (0..5) # DescribeGroups (generated up to 6)
    expect(AKV::ClientVersions.range(16)).to be == (0..4) # ListGroups (generated up to 5)
    expect(AKV::ClientVersions.range(42)).to be == (0..2) # DeleteGroups
    expect(AKV::ClientVersions.range(37)).to be == (0..3) # CreatePartitions
    expect(AKV::ClientVersions.range(44)).to be == (0..1) # IncrementalAlterConfigs
    expect(AKV::ClientVersions.range(47)).to be == (0..0) # OffsetDelete
  end

  it "has a preferred maximum for every generated API, never above what is generated" do
    AKV::Protocol::Messages::REGISTRY.each do |key, entry|
      expect(AKV::ClientVersions::PREFERRED_MAX.key?(entry[:name])).to be == true
      range = AKV::ClientVersions.range(key)
      expect(range.end).to be <= entry[:request]::VALID_VERSIONS.end
      expect(range.begin).to be <= range.end
    end
  end
end

describe "Async::Kafka::BrokerVersions#choose" do
  def versions(ranges) = AKV::BrokerVersions.new(ranges, label: "b:9092")

  it "picks min(client max, broker max)" do
    expect(versions(3 => (0..13)).choose(3)).to be == 12
    expect(versions(3 => (0..9)).choose(3)).to be == 9
  end

  it "honours a cap" do
    expect(versions(3 => (0..13)).choose(3, cap: 4)).to be == 4
  end

  it "accepts an explicit client range" do
    expect(versions(3 => (0..13)).choose(3, client_range: (0..5))).to be == 5
  end

  it "raises when the broker lacks the API entirely, naming API and broker" do
    error = begin
      versions(3 => (0..13)).choose(0)
    rescue AKV::UnsupportedVersionError => e
      e
    end
    expect(error).to be_a(AKV::UnsupportedVersionError)
    expect(error.message).to be(:include?, "Produce")
    expect(error.message).to be(:include?, "b:9092")
  end

  it "raises when the broker's minimum is above the client's maximum" do
    error = begin
      versions(3 => (13..13)).choose(3)
    rescue AKV::UnsupportedVersionError => e
      e
    end
    expect(error.message).to be(:include?, "Metadata")
    expect(error.message).to be(:include?, "v0-v12")
    expect(error.message).to be(:include?, "v13-v13")
  end

  it "raises when the broker's maximum is below the client's minimum" do
    expect {versions(0 => (0..2)).choose(0)}.to raise_exception(AKV::UnsupportedVersionError) # client min is 3
  end

  it "raises when the cap is below both minimums" do
    expect {versions(0 => (3..11)).choose(0, cap: 2)}.to raise_exception(AKV::UnsupportedVersionError)
  end

  it "is built from an ApiVersions response" do
    response = AKV::Protocol::Messages::ApiVersionsResponse.new(api_keys: [
      AKV::Protocol::Messages::ApiVersionsResponse::ApiVersion.new(api_key: 3, min_version: 1, max_version: 11)
    ])
    table = AKV::BrokerVersions.from_response(response)
    expect(table[3]).to be == (1..11)
    expect(table.supports?(0)).to be == false
    expect(table.choose(3)).to be == 11
  end
end
