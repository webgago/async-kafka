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
  let(:time) {FakeTime.new}

  def run(**options, &block)
    AKR::Retry.run(clock: time.clock, sleeper: time.sleeper, jitter: 0, **options, &block)
  end

  def retriable = AKR::Errors.exception_for(5, "x")

  it "returns the block's value without sleeping when it succeeds" do
    expect(run {|attempt| attempt}).to be == 1
    expect(time.sleeps).to be == []
  end

  it "backs off exponentially up to max_backoff and succeeds eventually" do
    result = run(initial_backoff: 0.25, max_backoff: 1, multiplier: 2, retries: 10) do |attempt|
      raise retriable if attempt < 6
      :ok
    end
    expect(result).to be == :ok
    expect(time.sleeps).to be == [0.25, 0.5, 1, 1, 1]
  end

  it "makes retries + 1 attempts then re-raises the last error annotated with the attempt count" do
    attempts = 0
    error = begin
      run(retries: 3) {attempts += 1; raise retriable}
    rescue AKR::KafkaError => e
      e
    end
    expect(attempts).to be == 4
    expect(error.retry_attempts).to be == 4
    expect(time.sleeps.size).to be == 3
  end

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

  it "applies the jitter to each sleep when Retry.run is given a random source" do
    AKR::Retry.run(retries: 1, initial_backoff: 1, jitter: 0.5, random: FixedRandom.new(1.0),
      clock: time.clock, sleeper: time.sleeper) {|attempt| raise retriable if attempt == 1}
    expect(time.sleeps).to be == [1.5]
  end

  it "stops when the overall deadline would be exceeded" do
    attempts = 0
    expect do
      run(retries: 100, initial_backoff: 1, max_backoff: 1, deadline: 3.5) {attempts += 1; raise retriable}
    end.to raise_exception(AKR::KafkaError)
    expect(time.sleeps).to be == [1, 1, 1] # a fourth sleep would end at 4.0 > 3.5
    expect(attempts).to be == 4
  end

  it "does not start another attempt when on_retry used up the deadline" do
    attempts = 0
    callback = ->(_error, _attempt, _delay) {time.sleeper.call(2)} # a slow callback, e.g. a metadata refresh
    error = begin
      run(retries: 5, initial_backoff: 0.1, deadline: 1, on_retry: callback) {attempts += 1; raise retriable}
    rescue AKR::KafkaError => e
      e
    end
    expect(error).to be_a(AKR::KafkaError)
    expect(error.retry_attempts).to be == 1
    expect(attempts).to be == 1
    expect(time.sleeps).to be == [2] # and it did not sleep on top of that
  end

  it "does not sleep past the deadline when on_retry left too little time for the backoff" do
    now = 0.0
    sleeps = []
    attempts = 0
    callback = ->(_error, _attempt, _delay) {now += 0.9}
    sleeper = ->(seconds) {sleeps << seconds; now += seconds}
    error = begin
      AKR::Retry.run(retries: 5, initial_backoff: 0.25, jitter: 0, deadline: 1, clock: -> {now}, sleeper: sleeper,
        on_retry: callback) {attempts += 1; raise retriable}
    rescue AKR::KafkaError => e
      e
    end
    expect(error).to be_a(AKR::KafkaError)
    expect(attempts).to be == 1
    expect(sleeps).to be == [] # sleeping 0.25s from t=0.9 would end at 1.15, after the deadline
    expect(now).to be <= 1.0
  end

  it "does not start another attempt when the sleep overran the deadline" do
    now = 0.0
    attempts = 0
    late_sleeper = ->(_seconds) {now += 5} # a delayed wake-up
    error = begin
      AKR::Retry.run(retries: 5, initial_backoff: 0.1, jitter: 0, deadline: 1, clock: -> {now}, sleeper: late_sleeper) do
        attempts += 1
        raise retriable
      end
    rescue AKR::KafkaError => e
      e
    end
    expect(error).to be_a(AKR::KafkaError)
    expect(attempts).to be == 1
  end

  it "does not retry non-retriable Kafka errors" do
    attempts = 0
    expect do
      run {attempts += 1; raise AKR::Errors.exception_for(25, "x")}
    end.to raise_exception(AKR::Errors::UnknownMemberId)
    expect(attempts).to be == 1
  end

  it "never retries programmer errors, even if they claim to be retriable" do
    [NoMethodError, ArgumentError, TypeError, NameError].each do |klass|
      attempts = 0
      expect do
        run do
          attempts += 1
          error = klass.new("bug")
          error.define_singleton_method(:retriable?) {true}
          raise error
        end
      end.to raise_exception(klass)
      expect(attempts).to be == 1
    end
  end

  it "retries dial errors but not post-send connection errors unless idempotent" do
    attempts = 0
    expect {run(retries: 2) {attempts += 1; raise AKR::ConnectFailedError, "refused"}}.to raise_exception(AKR::ConnectFailedError)
    expect(attempts).to be == 3

    attempts = 0
    expect {run(retries: 2) {attempts += 1; raise AKR::RequestTimeoutError, "slow"}}.to raise_exception(AKR::RequestTimeoutError)
    expect(attempts).to be == 1

    attempts = 0
    expect do
      run(retries: 2, idempotent: true) {attempts += 1; raise AKR::RequestTimeoutError, "slow"}
    end.to raise_exception(AKR::RequestTimeoutError)
    expect(attempts).to be == 3
  end

  it "calls on_retry before each sleep" do
    seen = []
    run(retries: 2, on_retry: ->(error, attempt, delay) {seen << [attempt, delay]}) {raise retriable} rescue nil
    expect(seen).to be == [[1, 0.25], [2, 0.5]]
  end

  it "sleeps with the fiber scheduler by default" do
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    Sync do
      AKR::Retry.run(retries: 1, initial_backoff: 0.05, jitter: 0) {|attempt| raise retriable if attempt == 1}
    end
    expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be >= 0.045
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
