# frozen_string_literal: true

require "async"
require "async/condition"
require "async/kafka"

describe "Async::Kafka::Waiting" do
  let(:waiting) {Async::Kafka::Waiting}

  def elapsed
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    yield
    Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
  end

  it "returns true at once when the predicate already holds, even with a zero timeout" do
    Sync do
      condition = Async::Condition.new
      expect(waiting.wait(condition, 0) {true}).to be == true
      expect(waiting.wait(condition, 5) {true}).to be == true
      expect(waiting.wait(condition) {true}).to be == true
    end
  end

  it "never waits with a timeout of zero or less" do
    Sync do
      condition = Async::Condition.new
      expect(elapsed {expect(waiting.wait(condition, 0) {false}).to be == false}).to be < 0.05
      expect(waiting.wait(condition, -1) {false}).to be == false
    end
  end

  it "returns true when signalled before the timeout" do
    Sync do |task|
      condition = Async::Condition.new
      done = false
      task.async {sleep 0.02; done = true; condition.signal}
      expect(waiting.wait(condition, 5) {done}).to be == true
    end
  end

  it "waits for as long as it takes without a timeout" do
    Sync do |task|
      condition = Async::Condition.new
      done = false
      task.async {sleep 0.05; done = true; condition.signal}
      expect(waiting.wait(condition) {done}).to be == true
    end
  end

  it "returns false when the time runs out" do
    Sync do
      condition = Async::Condition.new
      took = elapsed {expect(waiting.wait(condition, 0.05) {false}).to be == false}
      expect(took).to be >= 0.04
    end
  end

  it "keeps waiting through wake-ups that do not satisfy the predicate, within one overall timeout" do
    Sync do |task|
      condition = Async::Condition.new
      wakes = 0
      task.async {5.times {sleep 0.02; wakes += 1; condition.signal}}
      took = elapsed {expect(waiting.wait(condition, 0.15) {false}).to be == false}
      expect(wakes).to be == 5
      expect(took).to be < 0.3 # the timer is not restarted by each wake-up
    end
  end

  it "counts a change that raced the timer" do
    Sync do
      condition = Async::Condition.new
      done = false
      calls = 0
      result = waiting.wait(condition, 0.03) {calls += 1; done = true if calls > 1; done}
      expect(result).to be == true # no signal ever came: the check at expiry saw it
    end
  end

  it "lets the cancellation of the waiting fiber through" do
    Sync do |task|
      condition = Async::Condition.new
      reached = false
      waiter = task.async {waiting.wait(condition, 5) {false}; reached = true}
      task.yield
      waiter.stop
      expect(waiter.stopped?).to be == true
      expect(reached).to be == false
    end
  end

  it "is not swallowed by a rescue of StandardError in the block" do
    Sync do
      condition = Async::Condition.new
      swallowed = false
      calls = 0
      result = waiting.wait(condition, 0.03) do
        calls += 1
        begin
          sleep 1 if calls == 2 # inside the wait, after the first check: the timer fires in here
        rescue StandardError
          swallowed = true
        end
        false
      end
      expect(result).to be == false
      expect(swallowed).to be == false
    end
  end

  it "does not take the expiry of an enclosing wait for its own" do
    Sync do
      outer = Async::Condition.new
      inner = Async::Condition.new
      inner_result = :unset
      calls = 0
      outer_result = waiting.wait(outer, 0.05) do
        calls += 1
        inner_result = waiting.wait(inner, 10) {false} if calls == 2 # the outer timer fires inside this one
        false
      end
      expect(inner_result).to be == :unset # unwound by the outer wait, not mistaken for its own expiry
      expect(outer_result).to be == false
    end
  end
end
