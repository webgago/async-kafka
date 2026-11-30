# frozen_string_literal: true

require "async/kafka"
require_relative "group_support"
require_relative "producer_support"

describe "Async::Kafka option schemas" do
  O = Async::Kafka::Options unless defined?(O)

  it "declare the shared defaults once" do
    %i[request_timeout retry_backoff retry_backoff_max metadata_wait owner_check_interval].each do |name|
      common = O::COMMON.default(name)
      expect(Async::Kafka::Producer::OPTIONS.default(name)).to be == common
      expect(Async::Kafka::Consumer::OPTIONS.default(name)).to be == common
    end
    expect(Async::Kafka::Cluster::OPTIONS.default(:metadata_max_age)).to be == 300
  end

  it "resolves defaults and checks every given value" do
    resolved = Async::Kafka::Cluster::OPTIONS.resolve({connect_timeout: 3})
    expect(resolved[:connect_timeout]).to be == 3
    expect(resolved[:metadata_min_age]).to be == 5
    expect {Async::Kafka::Cluster::OPTIONS.resolve({connect_timeout: 0})}.to raise_exception(Async::Kafka::ConfigError, message: be =~ /connect_timeout/)
  end

  describe "unknown keywords" do
    def message_of
      yield
      nil
    rescue Async::Kafka::ConfigError => e
      e.message
    end

    it "raise ConfigError with a hint on a producer" do
      pt_run(topics: {"t" => 1}) do |_producer, broker, _task|
        message = message_of {PK::Producer.new(bootstrap_servers: broker.address, retry_backof: 1)}
        expect(message).to be =~ /unknown option for Producer: :retry_backof \(did you mean retry_backoff:\?\)/
        expect(message_of {PK::Producer.new(bootstrap_servers: broker.address, zzzzzz: 1)}).to be == "unknown option for Producer: :zzzzzz"
        expect(message_of {PK::Producer.new(bootstrap_servers: broker.address, conect_timeout: 1)}).to be =~ /did you mean connect_timeout:/
      end
    end

    it "raise ConfigError with a hint on a consumer, a processor and a cluster" do
      FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
        expect(message_of {CK::Consumer.new(bootstrap_servers: broker.address, fetch_max_byte: 1)}).to be =~ /fetch_max_bytes:/
        expect(message_of {CK::Processor.new(["t"], bootstrap_servers: broker.address, group_id: "g", concurency: 1)}).to be =~ /unknown option for Processor: :concurency \(did you mean concurrency:\?\)/
        expect(message_of {CK::Cluster.new(bootstrap_servers: broker.address, metadata_min_ag: 1)}).to be =~ /unknown option for Cluster: :metadata_min_ag \(did you mean metadata_min_age:/
      end
    end
  end

  describe "Cluster options" do
    [{metadata_min_age: -1}, {metadata_max_age: 0}, {connect_timeout: 0}, {request_timeout_overhead: -1},
      {max_frame_size: 0}, {max_in_flight: 0}, {socket_factory: 5}].each do |options|
      it "reject #{options.inspect}" do
        Sync do
          expect {CK::Cluster.new(bootstrap_servers: "h:1", **options)}.to raise_exception(CK::ConfigError, message: be =~ /#{options.keys.first}/)
        end
      end
    end
  end

  describe "topic names" do
    it "are checked by one rule everywhere" do
      ["", ".", "..", "a b", nil, "x" * 250].each do |name|
        expect {CK::Validate.topic!(name)}.to raise_exception(ArgumentError)
      end
      expect(CK::Validate.topic!("ok.topic-1")).to be == "ok.topic-1"
      gt_run do |broker, _coordinator, events, _task|
        consumer = gt_consumer(broker, "c1")
        [".", ".."].each do |name|
          expect {consumer.subscribe([name])}.to raise_exception(ArgumentError)
          expect {consumer.assign([[name, 0]])}.to raise_exception(ArgumentError)
        end
        consumer.close
      end
      pt_run(topics: {"t" => 1}) do |producer, _broker, _task|
        expect {producer.produce(".", "x")}.to raise_exception(ArgumentError)
        expect {producer.produce_many("..", [{value: "x"}])}.to raise_exception(ArgumentError)
      end
    end
  end

  describe "docs/OPTIONS.md" do
    it "is the generated reference, so it cannot drift from the schemas" do
      require_relative "../../../lib/async/kafka/options_reference"
      path = File.expand_path("../../../docs/OPTIONS.md", __dir__)
      expect(File.read(path)).to be == Async::Kafka::OptionsReference.markdown
    end

    it "mentions every public option of every schema" do
      text = File.read(File.expand_path("../../../docs/OPTIONS.md", __dir__))
      [Async::Kafka::Producer::OPTIONS, Async::Kafka::Consumer::OPTIONS, Async::Kafka::Processor::OPTIONS,
        Async::Kafka::Admin::OPTIONS, Async::Kafka::Cluster::OPTIONS].each do |schema|
        schema.options.reject(&:api_private).each do |option|
          expect(text).to be(:include?, "`#{option.name}`")
        end
      end
    end
  end
end
