# frozen_string_literal: true

require_relative "processing_support"
require_relative "producer_support"
require "json"

JSON_OUT = ->(v) {JSON.generate(v)}
JSON_IN = ->(bytes) {JSON.parse(bytes)}

describe "Async::Kafka serializers" do
  with "Producer" do
    it "writes raw Strings by default and names value_serializer: when given anything else" do
      pt_run do |producer, broker|
        producer.produce_sync("t", "raw", partition: 0)
        error = pt_outcome {producer.produce("t", {a: 1})}
        expect(error).to be_a(ArgumentError)
        expect(error.message).to be(:include?, "value_serializer:")
        error = pt_outcome {producer.produce("t", "v", key: 5)}
        expect(error.message).to be(:include?, "key_serializer:")
        expect(pt_values(broker)).to be == %w[raw]
      end
    end

    it "applies value_serializer and key_serializer in produce and produce_sync" do
      pt_run(value_serializer: JSON_OUT, key_serializer: ->(k) {k.to_s}) do |producer, broker|
        producer.produce_sync("t", {a: 1}, key: :k1, partition: 0)
        producer.produce("t", [1, 2], key: 7, partition: 0).wait(timeout: 5)
        records = pt_log(broker, "t", 0)
        expect(records.map(&:value)).to be == ['{"a":1}', "[1,2]"]
        expect(records.map(&:key)).to be == %w[k1 7]
      end
    end

    it "does not serialize nil (a tombstone stays nil) and still checks the result is a String" do
      pt_run(value_serializer: JSON_OUT) do |producer, broker|
        producer.produce_sync("t", nil, key: "k", partition: 0)
        expect(pt_log(broker, "t", 0).map(&:value)).to be == [nil]
      end
      pt_run(value_serializer: ->(v) {v}) do |producer|
        error = pt_outcome {producer.produce("t", 5)}
        expect(error).to be_a(ArgumentError)
        expect(error.message).to be(:include?, "value_serializer")
      end
    end

    it "wraps a failing serializer in an ArgumentError naming the serializer" do
      pt_run(value_serializer: ->(_) {raise "no"}) do |producer|
        error = pt_outcome {producer.produce("t", 1)}
        expect(error).to be_a(ArgumentError)
        expect(error.message).to be(:include?, "value_serializer")
        expect(error.cause).to be_a(RuntimeError)
      end
    end

    it "rejects a serializer that is not callable" do
      Sync do
        error = pt_outcome {PK::Producer.new(bootstrap_servers: "127.0.0.1:1", value_serializer: "json")}
        expect(error).to be_a(Async::Kafka::ConfigError)
      end
    end
  end

  with "Consumer" do
    it "deserializes key and value in poll and keeps the raw bytes" do
      ct_run(value_deserializer: JSON_IN, key_deserializer: ->(k) {k.to_i}) do |consumer, broker|
        ct_log(broker).append([{key: "5", value: '{"a":1}'}, {key: nil, value: nil}])
        consumer.assign([["t", 0]])
        records = ct_collect(consumer, 2)
        expect(records.map(&:value)).to be == [{"a" => 1}, nil]
        expect(records.map(&:key)).to be == [5, nil]
        expect(records.first.raw_value).to be == '{"a":1}'
        expect(records.first.raw_key).to be == "5"
      end
    end

    it "raises a DeserializationError from poll, never skipping or losing a record" do
      ct_run(value_deserializer: JSON_IN) do |consumer, broker|
        ct_log(broker).append(['{"n":0}', "not json", '{"n":2}'])
        consumer.assign([["t", 0]])
        got = ct_collect(consumer, 1)
        expect(got.map {|r| r.value["n"]}).to be == [0]
        error = pt_outcome {ct_collect(consumer, 1)}
        expect(error).to be_a(CK::DeserializationError)
        expect(error).to be_a(CK::Error)
        expect([error.topic, error.partition, error.offset, error.field]).to be == ["t", 0, 1, :value]
        expect(error.record.raw_value).to be == "not json"
        # the failing record is still the next one; skipping it is the caller's decision
        expect(consumer.position(["t", 0])).to be == 1
        expect(pt_outcome {ct_collect(consumer, 1)}).to be_a(CK::DeserializationError)
        consumer.seek(["t", 0], 2)
        expect(ct_collect(consumer, 1).map {|r| r.value["n"]}).to be == [2]
      end
    end

    it "does not touch records when no deserializer is given" do
      ct_run do |consumer, broker|
        ct_log(broker).append(%w[a])
        consumer.assign([["t", 0]])
        r = ct_collect(consumer, 1).first
        expect([r.value, r.raw_value]).to be == %w[a a]
      end
    end

    it "accepts a Time in offsets_for_times" do
      ct_run do |consumer, broker|
        ct_log(broker).append([{value: "a", timestamp: 1000}, {value: "b", timestamp: 2000}])
        found = consumer.offsets_for_times({["t", 0] => Time.at(1.5)})
        expect(found[CK::TopicPartition["t", 0]].offset).to be == 1
        expect(pt_outcome {consumer.offsets_for_times({["t", 0] => Time.at(-1)})}).to be_a(ArgumentError)
        expect(pt_outcome {consumer.offsets_for_times({["t", 0] => "x"})}).to be_a(ArgumentError)
      end
    end
  end

  with "Processor" do
    it "hands deserialized records to the handler" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        gt_append(broker, "t", 0, ['{"n":0}', '{"n":1}'])
        processor = pt_processor(broker, value_deserializer: JSON_IN)
        seen = []
        task = pt_start(processor) do |m|
          seen << [m.value, m.raw_value]
          processor.stop if seen.size == 2
        end
        task.wait
        expect(seen).to be == [[{"n" => 0}, '{"n":0}'], [{"n" => 1}, '{"n":1}']]
      end
    end

    it "fails only the record whose deserializer failed, through on_error, with the raw record" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        gt_append(broker, "t", 0, ['{"n":0}', "bad", '{"n":2}'])
        errors = []
        processor = pt_processor(broker, value_deserializer: JSON_IN, commit: :message,
          on_error: ->(error, message) {errors << [error.class, message.offset, message.raw_value]})
        seen = []
        task = pt_start(processor) do |m|
          seen << m.value["n"]
          processor.stop if seen.size == 2
        end
        task.wait
        expect(seen).to be == [0, 2]
        expect(errors).to be == [[CK::DeserializationError, 1, "bad"]]
        expect(pt_offsets(coordinator)[["t", 0]]).to be == 3
      end
    end

    it "raises the DeserializationError from run with on_error: :raise" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        gt_append(broker, "t", 0, ["bad"])
        processor = pt_processor(broker, value_deserializer: JSON_IN)
        error = pt_start(processor) {|_m| nil}.wait
        expect(error).to be_a(CK::DeserializationError)
        expect(error.offset).to be == 0
      end
    end
  end
end
