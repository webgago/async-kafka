# frozen_string_literal: true

require "async/kafka"

describe "Async::Kafka::Producer::Config" do
  K = Async::Kafka unless defined?(K)
  CONFIG_LOG = Class.new do
    attr_reader :infos

    def initialize = @infos = []

    def info(_subject, message) = @infos << message
  end unless defined?(CONFIG_LOG)

  def options(**overrides)
    {acks: K::Producer::ACKS_UNSET, idempotent: nil, linger: 0.01, max_batch_bytes: 1_000_000,
     max_message_bytes: nil, max_buffered_records: 50_000, max_buffered_bytes: 64 * 1024 * 1024,
     max_request_bytes: 8_000_000, retries: K::Producer::INT32_MAX, delivery_timeout: 120, request_timeout: 30,
     compression: :none, partitioner: nil, max_in_flight: 5, retry_backoff: 0.1, retry_backoff_max: 1.0,
     retry_ambiguous: true, max_block: nil, metadata_wait: 60, clock: K::Producer::MONOTONIC_CLOCK,
     random: Random, owner_check_interval: 1.0, value_serializer: nil, key_serializer: nil,
     logger: CONFIG_LOG.new}.merge(overrides)
  end

  def build(**overrides) = K::Producer::Config.build(**options(**overrides))

  it "builds a frozen object with the defaults resolved" do
    config = build
    expect(config.frozen?).to be == true
    expect(config.acks).to be == -1
    expect(config.idempotent).to be == true
    expect(config.partition_limit).to be == 5
    expect(config.max_message_bytes).to be == 1_000_000
    expect(config.partitioner).to be_a(K::Partitioner::Default)
    expect(config.backoff.initial).to be == 0.1
  end

  it "limits partitions to one in flight without idempotence" do
    config = build(idempotent: false)
    expect(config.idempotent).to be == false
    expect(config.partition_limit).to be == 1
  end

  it "keeps an explicit max_message_bytes" do
    expect(build(max_message_bytes: 5000).max_message_bytes).to be == 5000
  end

  it "disables an unrequested idempotence for retries 0 or acks other than :all, with an info line" do
    logger = CONFIG_LOG.new
    expect(build(retries: 0, logger: logger).idempotent).to be == false
    expect(build(acks: 1, logger: logger).idempotent).to be == false
    expect(logger.infos.size).to be == 2
    expect(build(acks: :all).idempotent).to be == true
  end

  [
    [{acks: 2}, /acks must be/],
    [{linger: -1}, /linger must be zero or a positive/],
    [{max_batch_bytes: 0}, /max_batch_bytes/],
    [{max_buffered_records: 0}, /max_buffered_records/],
    [{max_buffered_bytes: "x"}, /max_buffered_bytes/],
    [{max_request_bytes: 0}, /max_request_bytes/],
    [{delivery_timeout: 0}, /delivery_timeout/],
    [{request_timeout: 0}, /request_timeout/],
    [{max_in_flight: 0}, /max_in_flight/],
    [{retry_backoff: 0}, /retry_backoff/],
    [{retry_backoff_max: 0}, /retry_backoff_max/],
    [{metadata_wait: -1}, /metadata_wait/],
    [{owner_check_interval: 0}, /owner_check_interval/],
    [{retries: -1}, /retries/],
    [{max_block: -1}, /max_block/],
    [{max_message_bytes: 0}, /max_message_bytes/],
    [{delivery_timeout: 1, request_timeout: 1, linger: 1}, /at least linger \+ request_timeout/],
    [{compression: :nonsense}, /unknown compression/],
    [{partitioner: Object.new}, /partitioner must respond to call/],
    [{value_serializer: 5}, /value_serializer must respond to #call/],
    [{key_serializer: "x"}, /key_serializer must respond to #call/],
    [{idempotent: true, retries: 0}, /retries must be greater than 0/],
    [{idempotent: true, acks: 1}, /acks must be :all/],
    [{max_in_flight: 6}, /at most 5/]
  ].each do |overrides, message|
    it "raises ConfigError for #{overrides.inspect}" do
      expect {build(**overrides)}.to raise_exception(K::ConfigError, message: be =~ message)
    end
  end

  it "accepts max_in_flight above 5 without idempotence" do
    expect(build(max_in_flight: 10, idempotent: false).partition_limit).to be == 1
  end
end

describe "Async::Kafka::Producer::RecordInput" do
  K2 = Async::Kafka unless defined?(K2)

  def config(**overrides)
    K2::Producer::Config.build(**{acks: -1, idempotent: false, linger: 0.01, max_batch_bytes: 1000,
      max_message_bytes: nil, max_buffered_records: 10, max_buffered_bytes: 5000, max_request_bytes: 1000,
      retries: 1, delivery_timeout: 10, request_timeout: 1, compression: :none, partitioner: nil, max_in_flight: 1,
      retry_backoff: 0.1, retry_backoff_max: 1, retry_ambiguous: true, max_block: nil, metadata_wait: 1,
      clock: -> {0}, random: Random, owner_check_interval: 1, value_serializer: nil, key_serializer: nil,
      logger: Console}.merge(overrides))
  end

  def input(value = "v", **options)
    K2::Producer::RecordInput.build(config(**options.delete(:config) || {}), "t", value, key: nil, partition: nil,
      headers: nil, timestamp: nil, **options)
  end

  it "holds frozen bytes, normalized headers, a timestamp and the estimated size" do
    record = input(+"value", key: +"k", headers: {a: "1", "b" => nil}, timestamp: 42, partition: 2)
    expect(record.topic).to be == "t"
    expect(record.value).to be == "value"
    expect(record.value.frozen?).to be == true
    expect(record.key.frozen?).to be == true
    expect(record.headers).to be == [["a", "1"], ["b", nil]]
    expect(record.timestamp).to be == 42
    expect(record.partition).to be == 2
    expect(record.size).to be == K2::Producer::Accumulator.record_size(record.key, record.value, record.headers)
    expect(record.frozen?).to be == true
  end

  it "defaults the timestamp to now and accepts a Time" do
    expect(input.timestamp).to be > 0
    expect(input(timestamp: Time.at(1, 500, :millisecond)).timestamp).to be == 1500
  end

  it "applies the serializers but leaves nil alone" do
    record = input({"a" => 1}, config: {value_serializer: ->(v) {v.keys.first}})
    expect(record.value).to be == "a"
    expect(input(nil, config: {value_serializer: ->(_v) {raise "never"}}).value).to be_nil
  end

  [
    [{value: 5}, ArgumentError, /value must be a String or nil/],
    [{timestamp: -1}, ArgumentError, /timestamp must be between/],
    [{timestamp: "x"}, ArgumentError, /timestamp must be an Integer/],
    [{partition: -1}, ArgumentError, /partition must be a non-negative/],
    [{headers: 5}, ArgumentError, /headers must be a Hash or an Array/],
    [{headers: [["a"]]}, ArgumentError, /invalid header/],
    [{value: "x" * 2000}, K2::MessageTooLargeError, /max_message_bytes/]
  ].each do |options, error, message|
    it "raises #{error} for #{options.inspect}" do
      value = options.delete(:value) || "v"
      expect {input(value, **options)}.to raise_exception(error, message: be =~ message)
    end
  end

  it "refuses a record larger than max_buffered_bytes" do
    expect {input("x" * 900, config: {max_buffered_bytes: 500, max_batch_bytes: 5000})}.to raise_exception(K2::MessageTooLargeError)
  end

  it "validates topic names" do
    K2::Producer::RecordInput.validate_topic!("ok.topic-1")
    ["", "..", ".", "a b", nil, "x" * 250].each do |name|
      expect {K2::Producer::RecordInput.validate_topic!(name)}.to raise_exception(ArgumentError)
    end
  end
end

describe "Async::Kafka::Producer::Lifecycle" do
  Lifecycle = Async::Kafka::Producer::Lifecycle unless defined?(Lifecycle)

  it "starts open and follows close: open -> closing -> closed" do
    lifecycle = Lifecycle.new
    expect(lifecycle.open?).to be == true
    expect(lifecycle.shutting_down?).to be == false
    lifecycle.transition!(:closing)
    expect(lifecycle.shutting_down?).to be == true
    expect(lifecycle.closed?).to be == false
    lifecycle.transition!(:closed)
    expect(lifecycle.closed?).to be == true
  end

  it "rejects illegal transitions" do
    lifecycle = Lifecycle.new
    expect {lifecycle.transition!(:open)}.to raise_exception(ArgumentError)
    lifecycle.transition!(:closing)
    expect {lifecycle.transition!(:failed)}.to raise_exception(ArgumentError)
    lifecycle.transition!(:closed)
    expect {lifecycle.transition!(:closing)}.to raise_exception(ArgumentError)
  end

  it "records the first fatal error, moves an open producer to :failed and still allows close" do
    lifecycle = Lifecycle.new
    first = RuntimeError.new("first")
    expect(lifecycle.fail!(first)).to be == true
    expect(lifecycle.fail!(RuntimeError.new("second"))).to be == false
    expect(lifecycle.state).to be == :failed
    expect(lifecycle.error).to be_equal(first)
    lifecycle.transition!(:closing)
    expect(lifecycle.error).to be_equal(first)
  end

  it "keeps the state when an error arrives while closing" do
    lifecycle = Lifecycle.new
    lifecycle.transition!(:closing)
    lifecycle.fail!(RuntimeError.new("late"))
    expect(lifecycle.state).to be == :closing
    expect(lifecycle.error).not.to be_nil
  end

  it "releases later closers once the shutdown is done" do
    Sync do
      lifecycle = Lifecycle.new
      woken = false
      waiter = Async {lifecycle.wait_done; woken = true}
      sleep 0.01
      expect(woken).to be == false
      lifecycle.done!
      waiter.wait
      expect(woken).to be == true
      lifecycle.wait_done # returns at once when already done
    end
  end
end

describe "Async::Kafka::Producer::Idempotence#reset!" do
  Idem = Async::Kafka::Producer::Idempotence unless defined?(Idem)

  def bound(enabled = true)
    fatal = []
    wakes = []
    idempotence = Idem.new(enabled).bind(accumulator: nil, cluster: nil, owner: nil, backoff: nil,
      on_refresh: ->(_topics) {}, known_topics: -> {[]}, on_fatal: ->(error) {fatal << error}, wake: -> {wakes << 1})
    [idempotence, fatal, wakes]
  end

  it "asks for a new producer id and wakes the dispatcher" do
    idempotence, fatal, wakes = bound
    idempotence.install(1, 0)
    idempotence.reset!(RuntimeError.new("x"))
    expect(idempotence.resetting?).to be == true
    expect(wakes.size).to be == 1
    expect(fatal).to be(:empty?)
  end

  it "fails the producer after too many resets without progress" do
    idempotence, fatal, = bound
    idempotence.install(1, 0)
    (Idem::MAX_RESETS_WITHOUT_PROGRESS + 1).times do
      idempotence.install(1, 0)
      idempotence.reset!(RuntimeError.new("boom"))
    end
    expect(fatal.size).to be == 1
    expect(fatal.first).to be_a(Async::Kafka::ProducerFatalError)
  end

  it "does nothing when idempotence is off" do
    idempotence, fatal, wakes = bound(false)
    idempotence.reset!(RuntimeError.new("x"))
    expect([fatal, wakes]).to be == [[], []]
  end
end
