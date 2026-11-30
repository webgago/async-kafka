# frozen_string_literal: true

require "async/kafka"

AKR = Async::Kafka unless defined?(AKR)

# Deterministic clock/sleep: sleeping advances the clock.
class FakeTime
  attr_reader :sleeps

  def initialize
    @now = 0.0
    @sleeps = []
  end

  def clock = -> {@now}

  def sleeper = ->(seconds) {@sleeps << seconds; @now += seconds}
end

class FixedRandom
  def initialize(value) = @value = value
  def rand = @value
end

describe "Async::Kafka::Retry" do
  it "keeps the jitter within +/- the configured fraction" do
    low = AKR::Retry.backoff(1, 1.0, 10, 2, 0.2, FixedRandom.new(0.0))
    mid = AKR::Retry.backoff(1, 1.0, 10, 2, 0.2, FixedRandom.new(0.5))
    high = AKR::Retry.backoff(1, 1.0, 10, 2, 0.2, FixedRandom.new(1.0))
    expect(low).to be_within(1e-9).of(0.8)
    expect(mid).to be_within(1e-9).of(1.0)
    expect(high).to be_within(1e-9).of(1.2)
    1000.times do
      delay = AKR::Retry.backoff(3, 0.25, 5, 2, 0.2)
      expect(delay).to be_within(0.2 + 1e-9).of(1.0)
    end
  end
end

describe "Async::Kafka::Retry::Backoff" do
  it "gives exactly the delays of Retry.backoff for the same inputs" do
    backoff = AKR::Retry::Backoff.new(initial: 0.1, maximum: 1.0, random: Random.new(42))
    reference = Random.new(42)
    (1..12).each do |attempt|
      expect(backoff.delay(attempt)).to be == AKR::Retry.backoff(attempt, 0.1, 1.0, 2, 0.2, reference)
    end
  end

  it "defaults to a multiplier of 2 and a jitter of 0.2, both overridable" do
    plain = AKR::Retry::Backoff.new(initial: 1.0, maximum: 100, random: FixedRandom.new(1.0))
    expect(plain.delay(3)).to be_within(1e-9).of(4 * 1.2)
    custom = AKR::Retry::Backoff.new(initial: 1.0, maximum: 100, multiplier: 3, jitter: 0, random: FixedRandom.new(1.0))
    expect(custom.delay(3)).to be == 9.0
  end

  it "is built from settings that answer retry_backoff, retry_backoff_max and random" do
    settings = Struct.new(:retry_backoff, :retry_backoff_max, :random).new(0.5, 2, FixedRandom.new(0.5))
    backoff = AKR::Retry::Backoff.from(settings)
    expect(backoff.delay(1)).to be == 0.5
    expect(backoff.delay(5)).to be == 2.0
  end
end

describe "Async::Kafka::Retry.until_deadline" do
  let(:time) {FakeTime.new}
  let(:backoff) {AKR::Retry::Backoff.new(initial: 1, maximum: 1, jitter: 0)}

  def retriable = AKR::Errors.exception_for(5, "x")

  def loop_until(deadline, classify: ->(e, _attempt) {e.is_a?(AKR::Error) && e.transient? ? :retry : :raise}, **options, &block)
    AKR::Retry.until_deadline(deadline, backoff: backoff, classify: classify, clock: time.clock, sleeper: time.sleeper,
      **options, &block)
  end

  it "returns the block's value, yielding 1-based attempts and the previous error" do
    seen = []
    result = loop_until(10) do |attempt, last_error|
      seen << [attempt, last_error&.class]
      raise retriable if attempt < 3
      :done
    end
    expect(result).to be == :done
    expect(seen).to be == [[1, nil], [2, retriable.class], [3, retriable.class]]
    expect(time.sleeps).to be == [1, 1]
  end

  it "raises the last error when the next sleep would pass the deadline" do
    attempts = 0
    error = retriable
    expect {loop_until(3.5) {attempts += 1; raise error}}.to raise_exception(error.class)
    expect(attempts).to be == 4
    expect(time.sleeps).to be == [1, 1, 1] # a fourth sleep would end at 4.0 > 3.5
  end

  it "raises what the timeout callback builds, given the last error" do
    given = []
    timeout = ->(last_error) {given << last_error; IOError.new("out of time")}
    expect {loop_until(1.5, timeout: timeout) {raise retriable}}.to raise_exception(IOError, message: be == "out of time")
    expect(given.size).to be == 1
    expect(given.first).to be_a(AKR::KafkaError)
  end

  it "raises the last error by default, or a Deadline::Exceeded when there was none" do
    expect {loop_until(1.5) {raise retriable}}.to raise_exception(AKR::KafkaError)
    expect {loop_until(1.5) {raise AKR::Retry::Again}}.to raise_exception(AKR::Deadline::Exceeded)
  end

  it "makes the first attempt even when the deadline has passed" do
    attempts = 0
    expect(loop_until(-1) {attempts += 1; :ok}).to be == :ok
    expect(attempts).to be == 1
  end

  it "re-raises an error that classify answers :raise to, without sleeping" do
    attempts = 0
    expect {loop_until(10) {attempts += 1; raise IOError, "no"}}.to raise_exception(IOError)
    expect(attempts).to be == 1
    expect(time.sleeps).to be == []
  end

  it "lets classify call the expiry on the spot, reporting the error of the attempt before" do
    classify = ->(error, _attempt) {error.is_a?(IOError) ? :timeout : :retry}
    expect do
      loop_until(10, classify: classify, timeout: ->(last) {last}) {|attempt| raise(attempt == 1 ? retriable : IOError, "x")}
    end.to raise_exception(AKR::KafkaError)
    expect(time.sleeps).to be == [1]
  end

  it "retries without sleeping on :retry_now" do
    attempts = 0
    result = loop_until(10, classify: ->(_e, _attempt) {:retry_now}) do |attempt|
      raise retriable if attempt < 3
      :ok
    end
    expect(result).to be == :ok
    expect(time.sleeps).to be == []
  end

  it "retries on Again, which carries the error to report if time runs out" do
    attempts = 0
    error = retriable
    expect {loop_until(2.5) {attempts += 1; raise AKR::Retry::Again.new(error)}}.to raise_exception(error.class)
    expect(attempts).to be == 3
  end

  it "passes the failed attempt number to classify and to on_retry" do
    classified = []
    retried = []
    classify = ->(e, attempt) {classified << attempt; :retry}
    on_retry = ->(error, attempt, delay) {retried << [attempt, delay]}
    loop_until(2.5, classify: classify, on_retry: on_retry) {raise retriable} rescue nil
    expect(classified).to be == [1, 2, 3]
    expect(retried).to be == [[1, 1], [2, 1]]
  end

  it "does not sleep when on_retry used the time up" do
    on_retry = ->(*) {time.sleeper.call(2)}
    attempts = 0
    expect {loop_until(1.5, on_retry: on_retry) {attempts += 1; raise retriable}}.to raise_exception(AKR::KafkaError)
    expect(attempts).to be == 1
    expect(time.sleeps).to be == [2]
  end

  it "does not start another attempt when the sleep overran the deadline" do
    now = 0.0
    attempts = 0
    late = ->(_seconds) {now += 5}
    expect do
      AKR::Retry.until_deadline(1, backoff: backoff, classify: ->(_e, _attempt) {:retry}, clock: -> {now}, sleeper: late) do
        attempts += 1
        raise retriable
      end
    end.to raise_exception(AKR::KafkaError)
    expect(attempts).to be == 1
  end

  it "retries forever without a deadline" do
    result = loop_until(nil) do |attempt|
      raise retriable if attempt < 50
      attempt
    end
    expect(result).to be == 50
  end
end

describe "Async::Kafka::Deadline" do
  it "yields and leaves errors untouched when there is no limit" do
    Sync do
      expect(AKR::Deadline.within(nil) {:ok}).to be == :ok
      expect {AKR::Deadline.within(nil) {raise IOError, "boom"}}.to raise_exception(IOError, message: be == "boom")
    end
  end

  it "lets an expiring enclosing deadline unwind through a limitless one" do
    Sync do
      error = begin
        AKR::Deadline.within(0.05, "outer") {AKR::Deadline.within(nil) {sleep 1}}
      rescue StandardError => e
        e
      end
      expect(error).to be_a(AKR::Deadline::Exceeded)
      expect(error.message).to be == "outer"
    end
  end
end
