# frozen_string_literal: true

require_relative "support"

describe "Protocol::ConsumerProtocol" do
  CProto = Async::Kafka::Protocol::ConsumerProtocol unless defined?(CProto)
  include ProtocolSupport

  # Golden bytes follow ConsumerProtocolSubscription.json / ConsumerProtocolAssignment.json (Kafka 4.0.0).
  it "encodes a v0 subscription: version, topics, null user data" do
    expect(CProto.encode_subscription(%w[a b])).to be == hex("0000 00000002 0001 61 0001 62 ffffffff")
  end

  it "encodes a v0 assignment: version, topic -> partitions, null user data" do
    expect(CProto.encode_assignment([["t", 0], ["t", 1], ["u", 2]])).to be ==
      hex("0000 00000002 0001 74 00000002 00000000 00000001 0001 75 00000001 00000002 ffffffff")
    expect(CProto.encode_assignment([])).to be == hex("0000 00000000 ffffffff")
  end

  it "round trips both blobs" do
    sub = CProto.decode_subscription(CProto.encode_subscription(%w[x y z], user_data: "u".b))
    expect(sub.topics).to be == %w[x y z]
    expect(sub.user_data).to be == "u"
    expect(sub.owned_partitions).to be == []
    asg = CProto.decode_assignment(CProto.encode_assignment([["x", 3], ["x", 1], ["y", 0]]))
    expect(asg.partitions).to be == [["x", 3], ["x", 1], ["y", 0]]
  end

  # What the Java client sends: version 1 adds owned partitions, 2 the generation, 3 the rack.
  it "decodes subscriptions of versions 1 to 3 (as written by Java members)" do
    v1 = hex("0001 00000001 0001 74 ffffffff 00000001 0001 74 00000002 00000000 00000001")
    sub = CProto.decode_subscription(v1)
    expect(sub.topics).to be == ["t"]
    expect(sub.owned_partitions).to be == [["t", 0], ["t", 1]]
    expect(sub.generation_id).to be == -1

    v3 = hex("0003 00000001 0001 74 00000002 abcd 00000000 0000000c 0002 7231")
    sub = CProto.decode_subscription(v3)
    expect(sub.user_data).to be == hex("abcd")
    expect(sub.owned_partitions).to be == []
    expect(sub.generation_id).to be == 12
    expect(sub.rack_id).to be == "r1"
  end

  it "decodes assignments of versions 1 to 3 and reads newer versions as the newest known" do
    body = "00000001 0001 74 00000001 00000005 00000002 abcd"
    [1, 2, 3].each do |v|
      asg = CProto.decode_assignment(hex("%04x #{body}" % v))
      expect(asg.partitions).to be == [["t", 5]]
      expect(asg.user_data).to be == hex("abcd")
    end
    expect(CProto.decode_assignment(hex("0009 #{body}")).partitions).to be == [["t", 5]]
  end

  it "treats an empty assignment blob as no partitions" do
    expect(CProto.decode_assignment("").partitions).to be == []
    expect(CProto.decode_assignment(nil).partitions).to be == []
  end

  it "rejects malformed blobs" do
    expect {CProto.decode_subscription("\x00".b)}.to raise_exception(Async::Kafka::Protocol::DecodeError)
    expect {CProto.decode_subscription(hex("ffff 00000000 ffffffff"))}.to raise_exception(Async::Kafka::Protocol::DecodeError)
    expect {CProto.decode_assignment(hex("0000 00000001 0001 74"))}.to raise_exception(Async::Kafka::Protocol::DecodeError)
  end

  it "round trips the generated blob messages for every version with random contents" do
    [Async::Kafka::Protocol::Messages::ConsumerProtocolSubscription,
     Async::Kafka::Protocol::Messages::ConsumerProtocolAssignment].each do |klass|
      klass::VALID_VERSIONS.each do |version|
        (1..6).each do |seed|
          filled = ProtocolSupport::Filler.new(seed * 31 + version).fill(klass, version, klass::FLEXIBLE_FROM)
          expect(klass.decode(filled.encode(version), version)).to be == filled
        end
      end
    end
  end
end
