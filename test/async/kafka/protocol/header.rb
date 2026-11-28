# frozen_string_literal: true

require "stringio"
require_relative "support"

describe "Protocol headers" do
  describe Protocol::RequestHeader do
    # api_key=18 (0012) api_version=3 (0003) correlation_id=7 (00000007) client_id="ab" (int16 len 2, 6162)
    v1 = "0012 0003 00000007 0002 6162"

    it "encodes v1" do
      h = Protocol::RequestHeader.new(api_key: 18, api_version: 3, correlation_id: 7, client_id: "ab")
      expect(h.encode(1)).to be == hex(v1)
    end

    it "encodes v2 as v1 plus an empty tagged-field section, with client_id still NOT compact" do
      h = Protocol::RequestHeader.new(api_key: 18, api_version: 3, correlation_id: 7, client_id: "ab")
      # A compact string would be 03 6162; the header must keep 0002 6162.
      expect(h.encode(2)).to be == hex("#{v1} 00")
    end

    it "encodes a null client_id as length -1" do
      h = Protocol::RequestHeader.new(api_key: 1, api_version: 12, correlation_id: 1)
      expect(h.encode(1)).to be == hex("0001 000c 00000001 ffff")
      expect(h.encode(2)).to be == hex("0001 000c 00000001 ffff 00")
    end

    it "decodes v1 and v2" do
      expected = Protocol::RequestHeader.new(api_key: 18, api_version: 3, correlation_id: 7, client_id: "ab")
      expect(Protocol::RequestHeader.decode(hex(v1), 1)).to be == expected
      expect(Protocol::RequestHeader.decode(hex("#{v1} 00"), 2)).to be == expected
    end

    it "preserves unknown tagged fields in v2" do
      h = Protocol::RequestHeader.decode(hex("#{v1} 01 09 01 ff"), 2)
      expect(h.unknown_tags).to be == {9 => "\xff".b}
      expect(h.encode(2)).to be == hex("#{v1} 01 09 01 ff")
    end

    it "rejects unknown versions and truncated input" do
      expect {Protocol::RequestHeader.new(api_key: 1, api_version: 0, correlation_id: 1).encode(0)}
        .to raise_exception(Protocol::UnsupportedVersionError)
      expect {Protocol::RequestHeader.decode(hex("0012 0003"), 1)}.to raise_exception(Protocol::DecodeError)
    end

    it "picks the header version from the API's flexible versions" do
      expect(Protocol::RequestHeader.version_for(18, 2)).to be == 1
      expect(Protocol::RequestHeader.version_for(18, 3)).to be == 2
      expect(Protocol::RequestHeader.version_for(0, 8)).to be == 1
      expect(Protocol::RequestHeader.version_for(0, 9)).to be == 2
      expect(Protocol::RequestHeader.version_for(17, 1)).to be == 1
    end
  end

  describe Protocol::ResponseHeader do
    it "encodes v0 as the correlation id only" do
      expect(Protocol::ResponseHeader.new(correlation_id: 42).encode(0)).to be == hex("0000002a")
    end

    it "encodes v1 with an empty tagged-field section" do
      expect(Protocol::ResponseHeader.new(correlation_id: 42).encode(1)).to be == hex("0000002a 00")
    end

    it "decodes v0 and v1" do
      expect(Protocol::ResponseHeader.decode(hex("0000002a"), 0).correlation_id).to be == 42
      h = Protocol::ResponseHeader.decode(hex("ffffffff 01 05 02 abcd"), 1)
      expect(h.correlation_id).to be == -1
      expect(h.unknown_tags).to be == {5 => "\xab\xcd".b}
    end

    it "always uses v0 for ApiVersions, whatever its version" do
      (0..4).each {|v| expect(Protocol::ResponseHeader.version_for(18, v)).to be == 0}
    end

    it "uses v1 for other flexible versions and v0 otherwise" do
      expect(Protocol::ResponseHeader.version_for(3, 8)).to be == 0
      expect(Protocol::ResponseHeader.version_for(3, 9)).to be == 1
      expect(Protocol::ResponseHeader.version_for(0, 9)).to be == 1
      expect(Protocol::ResponseHeader.version_for(17, 1)).to be == 0
    end

    it "raises on truncated input" do
      expect {Protocol::ResponseHeader.decode(hex("0000"), 0)}.to raise_exception(Protocol::DecodeError)
      expect {Protocol::ResponseHeader.decode(hex("0000002a"), 1)}.to raise_exception(Protocol::DecodeError)
    end
  end

  describe Protocol::Framing do
    it "prepends an int32 length" do
      expect(Protocol::Framing.frame("abc".b)).to be == hex("00000003 616263")
      expect(Protocol::Framing.frame("".b)).to be == hex("00000000")
    end

    it "splits complete frames and reports incomplete ones" do
      payload, rest = Protocol::Framing.split(hex("00000002 aabb 0000"))
      expect(payload).to be == hex("aabb")
      expect(rest).to be == hex("0000")
      expect(Protocol::Framing.split(hex("00000005 aabb"))).to be == nil
      expect(Protocol::Framing.split(hex("000000"))).to be == nil
    end

    it "reads a frame from an IO-like object" do
      io = StringIO.new(hex("00000003 616263 00000000"))
      expect(Protocol::Framing.read(io)).to be == "abc".b
      expect(Protocol::Framing.read(io)).to be == "".b
      expect {Protocol::Framing.read(io)}.to raise_exception(Protocol::DecodeError)
    end

    it "raises on a short or negative frame" do
      expect {Protocol::Framing.read(StringIO.new(hex("00000005 aa")))}.to raise_exception(Protocol::DecodeError)
      expect {Protocol::Framing.read(StringIO.new(hex("ffffffff")))}.to raise_exception(Protocol::DecodeError)
      expect {Protocol::Framing.split(hex("ffffffff"))}.to raise_exception(Protocol::DecodeError)
    end
  end
end
