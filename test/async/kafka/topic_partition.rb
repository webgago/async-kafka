# frozen_string_literal: true

require "async/kafka"

describe "Async::Kafka::TopicPartition" do
  let(:tp_class) {Async::Kafka::TopicPartition}

  it "is built with [] or new and exposes topic and partition" do
    tp = tp_class["orders", 3]
    expect(tp.topic).to be == "orders"
    expect(tp.partition).to be == 3
    expect(tp_class.new("orders", 3)).to be == tp
    expect(tp_class.new(topic: "orders", partition: 3)).to be == tp
  end

  it "is frozen and does not share the caller's topic String" do
    name = +"orders"
    tp = tp_class[name, 0]
    expect(tp.frozen?).to be == true
    expect(tp.topic.frozen?).to be == true
    name << "x"
    expect(tp.topic).to be == "orders"
  end

  it "destructures like [topic, partition]" do
    topic, partition = tp_class["orders", 1]
    expect([topic, partition]).to be == ["orders", 1]
    expect(tp_class["orders", 1].to_ary).to be == ["orders", 1]
    expect(tp_class["orders", 1].deconstruct).to be == ["orders", 1]
    matched = case tp_class["orders", 1]
    in [String => t, Integer => p] then [t, p]
    end
    expect(matched).to be == ["orders", 1]
    pairs = {tp_class["a", 0] => 5}.map {|(t, p), offset| [t, p, offset]}
    expect(pairs).to be == [["a", 0, 5]]
  end

  it "prints as topic-partition" do
    expect(tp_class["orders", 0].to_s).to be == "orders-0"
  end

  it "compares by value and works as a Hash key" do
    expect(tp_class["t", 0]).to be == tp_class["t", 0]
    expect(tp_class["t", 0].eql?(tp_class["t", 0])).to be == true
    expect(tp_class["t", 0].hash).to be == tp_class["t", 0].hash
    expect(tp_class["t", 0] == ["t", 0]).to be == false
    hash = {tp_class["t", 0] => 7}
    expect(hash[tp_class["t", 0]]).to be == 7
    expect(hash[["t", 0]]).to be == nil
  end

  it "sorts by topic, then partition" do
    list = [tp_class["b", 0], tp_class["a", 2], tp_class["a", 10], tp_class["a", 1]]
    expect(list.sort).to be == [tp_class["a", 1], tp_class["a", 2], tp_class["a", 10], tp_class["b", 0]]
    expect(tp_class["a", 1] < tp_class["a", 2]).to be == true
    expect(tp_class["a", 1] <=> "a-1").to be == nil
  end

  it "rejects a bad topic name with a message that names the rule" do
    ["", ".", "..", "a b", "x" * 250, "\u00fc", nil, :orders, 1].each do |topic|
      error = nil
      begin
        tp_class[topic, 0]
      rescue ArgumentError => e
        error = e
      end
      expect(error.class).to be == ArgumentError
      expect(error.message).to be(:include?, "invalid topic name")
      expect(error.message).to be(:include?, "a-z A-Z 0-9 . _ -")
    end
  end

  it "rejects a bad partition" do
    [-1, 1.0, "0", nil].each do |partition|
      error = nil
      begin
        tp_class["orders", partition]
      rescue ArgumentError => e
        error = e
      end
      expect(error.class).to be == ArgumentError
      expect(error.message).to be(:include?, "partition")
    end
  end

  it "wraps a TopicPartition (same object) or a 2-element Array" do
    tp = tp_class["orders", 0]
    expect(tp_class.wrap(tp)).to be(:equal?, tp)
    expect(tp_class.wrap(["orders", 0])).to be == tp
  end

  it "refuses anything else in wrap, naming the TopicPartition form" do
    [["orders"], ["orders", 0, 1], "orders-0", nil, {topic: "orders", partition: 0}, ["", 0], ["orders", -1]].each do |bad|
      error = nil
      begin
        tp_class.wrap(bad)
      rescue ArgumentError => e
        error = e
      end
      expect(error.class).to be == ArgumentError
      expect(error.message).to be(:include?, "TopicPartition[")
    end
  end
end
