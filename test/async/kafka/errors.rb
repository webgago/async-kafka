# frozen_string_literal: true

require "async/kafka"

AKE = Async::Kafka unless defined?(AKE)

describe "Async::Kafka::Errors" do
  it "has the official codes, names and retriable flags for well-known errors" do
    {
      0 => ["NONE", false], 1 => ["OFFSET_OUT_OF_RANGE", false], 3 => ["UNKNOWN_TOPIC_OR_PARTITION", true],
      5 => ["LEADER_NOT_AVAILABLE", true], 6 => ["NOT_LEADER_OR_FOLLOWER", true], 7 => ["REQUEST_TIMED_OUT", true],
      15 => ["COORDINATOR_NOT_AVAILABLE", true], 16 => ["NOT_COORDINATOR", true], 25 => ["UNKNOWN_MEMBER_ID", false],
      27 => ["REBALANCE_IN_PROGRESS", false], 35 => ["UNSUPPORTED_VERSION", false],
      36 => ["TOPIC_ALREADY_EXISTS", false], 79 => ["MEMBER_ID_REQUIRED", false], -1 => ["UNKNOWN_SERVER_ERROR", false]
    }.each do |code, (name, retriable)|
      entry = AKE::Errors.for_code(code)
      expect(entry.name).to be == name
      expect(entry.retriable?).to be == retriable
    end
  end

  it "covers every code from -1 to 129 exactly once, each with a message except NONE" do
    codes = AKE::Errors::ENTRIES.map(&:code)
    expect(codes.sort).to be == (-1..129).to_a
    expect(codes.uniq.size).to be == codes.size
    expect(AKE::Errors::ENTRIES.reject(&:none?).all? {|e| e.message && !e.message.empty?}).to be == true
  end

  it "looks up by name and reports unknown codes as non-retriable" do
    expect(AKE::Errors.for_name("NOT_COORDINATOR").code).to be == 16
    unknown = AKE::Errors.for_code(31_337)
    expect(unknown.retriable?).to be == false
    expect(unknown.name).to be(:include?, "31337")
  end

  it "does nothing for NONE and raises a typed, annotated exception otherwise" do
    expect(AKE::Errors.raise_for(0, "ignored")).to be == nil
    error = begin
      AKE::Errors.raise_for(6, "fetch orders-0")
    rescue AKE::KafkaError => e
      e
    end
    expect(error).to be_a(AKE::Errors::NotLeaderOrFollower)
    expect(error.code).to be == 6
    expect(error.error_name).to be == "NOT_LEADER_OR_FOLLOWER"
    expect(error.retriable?).to be == true
    expect(error.message).to be(:start_with?, "fetch orders-0: NOT_LEADER_OR_FOLLOWER (6)")
  end

  it "raises the base KafkaError for codes it does not know" do
    expect {AKE::Errors.raise_for(31_337)}.to raise_exception(AKE::KafkaError)
  end

  it "defines one class per code under KafkaError" do
    expect(AKE::Errors::MemberIdRequired.superclass).to be == AKE::KafkaError
    expect(AKE::Errors::UnsupportedVersion.new(35, "UNSUPPORTED_VERSION", "m").retriable?).to be == false
  end
end

describe "Async::Kafka transport errors" do
  it "treats dial errors as retriable and post-send errors as maybe delivered" do
    dial = AKE::ConnectFailedError.new("refused")
    expect(dial.retriable?).to be == true
    expect(dial.request_sent?).to be == false
    expect(AKE::ConnectTimeoutError.new("slow")).to be_a(AKE::ConnectFailedError)

    [AKE::RequestTimeoutError, AKE::UnexpectedCorrelationIdError, AKE::FrameTooLargeError,
      AKE::ConnectionClosedError].each do |klass|
      error = klass.new("x")
      expect(error).to be_a(AKE::ConnectionError)
      expect(error.retriable?).to be == false
      expect(error.maybe_delivered?).to be == true
    end
  end

  it "lists every failed address in NoBrokerAvailableError" do
    error = AKE::NoBrokerAvailableError.new([["a:1", AKE::ConnectFailedError.new("refused")], ["b:2", RuntimeError.new("boom")]])
    expect(error.message).to be(:include?, "a:1")
    expect(error.message).to be(:include?, "b:2")
    expect(error.retriable?).to be == true
  end
end

describe "Async::Kafka error hierarchy" do
  it "answers transient? for the whole tree" do
    expect(AKE::Error.new.transient?).to be == false
    expect(AKE::Errors::LeaderNotAvailable.new(5, "LEADER_NOT_AVAILABLE", "m", retriable: true).transient?).to be == true
    expect(AKE::Errors::UnknownMemberId.new(25, "UNKNOWN_MEMBER_ID", "m").transient?).to be == false
    expect(AKE::NoBrokerAvailableError.new([]).transient?).to be == true
    expect(AKE::AuthenticationError.new("x").transient?).to be == false
    expect(AKE::TlsError.new("x").transient?).to be == false
  end

  it "keeps a connection failure transient whether or not the request may have been sent" do
    dial = AKE::ConnectFailedError.new("refused")
    sent = AKE::ConnectionClosedError.new("closed")
    expect(dial.transient?).to be == true
    expect(sent.transient?).to be == true
    expect(dial.safe_to_resend?).to be == true
    expect(sent.safe_to_resend?).to be == false
    expect(sent.with_request_sent(false).safe_to_resend?).to be == true
    expect(sent.retriable?).to be == false
  end

  it "puts the protocol codec errors under Async::Kafka::Error, never retriable" do
    [AKE::Protocol::DecodeError, AKE::Protocol::EncodeError, AKE::Protocol::CorruptBatchError,
      AKE::Protocol::UnsupportedCompressionError, AKE::Protocol::UnsupportedVersionError].each do |klass|
      error = klass.new("x")
      expect(error).to be_a(AKE::Protocol::Error)
      expect(error).to be_a(AKE::Error)
      expect(error.retriable?).to be == false
      expect(error.transient?).to be == false
    end
  end

  it "has a single UnsupportedVersionError" do
    expect(AKE::UnsupportedVersionError).to be_equal(AKE::Protocol::UnsupportedVersionError)
    expect(AKE::UnsupportedVersionError.new("x")).to be_a(AKE::Error)
  end
end

describe "Async::Kafka grouping errors" do
  it "groups the closed errors under ClosedError" do
    expect(AKE::ProducerClosedError.new("x")).to be_a(AKE::ClosedError)
    expect(AKE::ConsumerClosedError.new("x")).to be_a(AKE::ClosedError)
    expect(AKE::ClosedError.superclass).to be == AKE::Error
  end

  it "groups the timeouts under TimeoutError without moving RequestTimeoutError out of ConnectionError" do
    [AKE::WaitTimeoutError.new("x"), AKE::DeliveryTimeoutError.new("x"), AKE::RequestTimeoutError.new("x")].each do |error|
      expect(error).to be_a(AKE::TimeoutError)
      expect(error).to be_a(AKE::Error)
    end
    expect(AKE::RequestTimeoutError.new("x")).to be_a(AKE::ConnectionError)
    caught = begin
      raise AKE::WaitTimeoutError, "x"
    rescue AKE::TimeoutError => e
      e
    end
    expect(caught).to be_a(AKE::WaitTimeoutError)
    expect(AKE::ProducerClosedError.new("x")).not.to be_a(AKE::TimeoutError)
  end

  it "makes NotAssignedError a StateError naming the partition" do
    error = AKE::NotAssignedError.new("orders", 3)
    expect(error).to be_a(AKE::StateError)
    expect(error.topic).to be == "orders"
    expect(error.partition).to be == 3
    expect(error.message).to be(:include?, "orders-3")
  end

  it "is not an ArgumentError for ConfigError, but is an Error" do
    expect(AKE::ConfigError.new("x")).to be_a(AKE::Error)
    expect(AKE::ConfigError.new("x")).not.to be_a(ArgumentError)
  end
end

describe "Async::Kafka::Errors::Code" do
  it "has one named constant per table entry, with the entry's code" do
    AKE::Errors::ENTRIES.each do |entry|
      expect(AKE::Errors::Code.const_get(entry.name)).to be == entry.code
    end
    expect(AKE::Errors::Code.constants.size).to be == AKE::Errors::ENTRIES.size
  end

  it "names the codes the client reacts to" do
    expect(AKE::Errors::Code::NOT_COORDINATOR).to be == 16
    expect(AKE::Errors::Code::UNKNOWN_SERVER_ERROR).to be == -1
    expect(AKE::Errors::Code::NONE).to be == 0
  end
end
