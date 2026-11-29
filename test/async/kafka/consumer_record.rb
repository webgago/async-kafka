# frozen_string_literal: true

require_relative "consumer_support"

describe "Async::Kafka::ConsumerRecord helpers" do
  def record(**fields) = CK::ConsumerRecord.build(topic: "t", value: "v", **fields)

  it "is also available as Async::Kafka::Message" do
    expect(CK::Message).to be_equal(CK::ConsumerRecord)
  end

  it "builds a record with defaults for everything but topic and value" do
    r = CK::ConsumerRecord.build(topic: "orders", value: "v")
    expect(r.topic).to be == "orders"
    expect(r.partition).to be == 0
    expect(r.offset).to be == 0
    expect(r.key).to be == nil
    expect(r.value).to be == "v"
    expect(r.headers).to be == []
    expect(r.timestamp_type).to be == :create_time
    expect(r.leader_epoch).to be == -1
    expect(r.timestamp).to be_a(Integer)
    expect(r.time).to be_a(Time)
  end

  it "takes the timestamp as a Time or as milliseconds" do
    expect(record(timestamp: Time.at(1_700_000_000, 123, :millisecond)).timestamp).to be == 1_700_000_000_123
    expect(record(timestamp: 42).timestamp).to be == 42
    expect(record(timestamp: nil).timestamp).to be == -1
    expect(proc {record(timestamp: "now")}).to raise_exception(ArgumentError)
  end

  it "takes headers as a Hash or as pairs, as binary-safe pairs" do
    expect(record(headers: {"a" => "1", b: "2"}).headers).to be == [["a", "1"], ["b", "2"]]
    expect(record(headers: [["a", "1"], ["a", nil]]).headers).to be == [["a", "1"], ["a", nil]]
    expect(proc {record(headers: 5)}).to raise_exception(ArgumentError)
    expect(proc {record(headers: ["x"])}).to raise_exception(ArgumentError)
  end

  it "validates the partition and offset" do
    expect(proc {record(partition: -1)}).to raise_exception(ArgumentError)
    expect(proc {record(offset: "1")}).to raise_exception(ArgumentError)
  end

  it "returns the headers as a Hash where the last value wins" do
    r = record(headers: [["a", "1"], ["b", "x"], ["a", "2"], ["c", nil]])
    expect(r.headers_hash).to be == {"a" => "2", "b" => "x", "c" => nil}
    expect(r.headers).to be == [["a", "1"], ["b", "x"], ["a", "2"], ["c", nil]]
    expect(record.headers_hash).to be == {}
  end

  it "returns its TopicPartition" do
    expect(record(partition: 3).topic_partition).to be == CK::TopicPartition["t", 3]
  end

  it "returns the timestamp as a Time, nil when it is unset" do
    expect(record(timestamp: 1_700_000_000_500).time).to be == Time.at(1_700_000_000, 500, :millisecond)
    expect(record(timestamp: nil).time).to be == nil
    expect(CK::ConsumerRecord.new(topic: "t", partition: 0, offset: 0, timestamp: nil, timestamp_type: :create_time,
      key: nil, value: nil, headers: [], leader_epoch: -1).time).to be == nil
  end

  it "keeps the raw key and value; they are the key and value unless deserialized" do
    r = record(key: "k")
    expect(r.raw_key).to be == "k"
    expect(r.raw_value).to be == "v"
  end

  it "deserializes key and value, keeping the raw bytes, and leaves nil alone" do
    r = record(key: "7", value: "1,2")
    out = r.deserialize(key_deserializer: ->(k) {k.to_i}, value_deserializer: ->(v) {v.split(",").map(&:to_i)})
    expect(out.key).to be == 7
    expect(out.value).to be == [1, 2]
    expect(out.raw_key).to be == "7"
    expect(out.raw_value).to be == "1,2"
    expect(out.offset).to be == r.offset
    tombstone = CK::ConsumerRecord.build(topic: "t", value: nil).deserialize(value_deserializer: ->(_) {raise "never"})
    expect(tombstone.value).to be == nil
    expect(r.deserialize).to be_equal(r)
  end

  it "raises a DeserializationError naming the record when a deserializer fails" do
    r = record(partition: 2, offset: 9, value: "oops")
    error = begin
      r.deserialize(value_deserializer: ->(_) {raise ArgumentError, "bad json"})
    rescue CK::Error => e
      e
    end
    expect(error).to be_a(CK::DeserializationError)
    expect(error.topic).to be == "t"
    expect(error.partition).to be == 2
    expect(error.offset).to be == 9
    expect(error.field).to be == :value
    expect(error.message).to be(:include?, "bad json")
    expect(error.cause).to be_a(ArgumentError)
  end
end
