# frozen_string_literal: true

require "async"
require "async/kafka"

describe "Async::Kafka::SingleFlight" do
  let(:flight_class) {Async::Kafka::SingleFlight}

  it "hands the value to every waiter" do
    Sync do |task|
      flight = flight_class.new
      results = []
      3.times {task.async {results << flight.wait}}
      task.yield
      expect(flight.done?).to be == false
      flight.finish(value: :answer)
      task.yield
      expect(results).to be == [:answer, :answer, :answer]
      expect(flight.done?).to be == true
    end
  end

  it "returns at once when it has finished already" do
    Sync do
      flight = flight_class.new
      flight.finish(value: 42)
      expect(flight.wait).to be == 42
      expect(flight.wait(0) {raise "not expected"}).to be == 42
    end
  end

  it "re-raises the error in every waiter" do
    Sync do |task|
      flight = flight_class.new
      errors = []
      2.times do
        task.async do
          flight.wait
        rescue => e
          errors << e
        end
      end
      task.yield
      boom = RuntimeError.new("boom")
      flight.finish(error: boom)
      task.yield
      expect(errors).to be == [boom, boom]
      expect {flight.wait}.to raise_exception(RuntimeError, message: be == "boom")
    end
  end

  it "ignores a second finish" do
    flight = flight_class.new
    expect(flight.finish(value: 1)).to be == true
    expect(flight.finish(error: RuntimeError.new("late"))).to be == false
    Sync {expect(flight.wait).to be == 1}
  end

  it "carries the key" do
    expect(flight_class.new([:a]).key).to be == [:a]
    expect(flight_class.new.key).to be == nil
  end

  it "calls the block on timeout, which decides what is raised, while the work carries on" do
    Sync do |task|
      flight = flight_class.new
      expect {flight.wait(0.03) {raise ArgumentError, "too slow"}}.to raise_exception(ArgumentError)
      expect {flight.wait(0) {raise ArgumentError, "too slow"}}.to raise_exception(ArgumentError)
      task.async {sleep 0.01; flight.finish(value: :late)}
      expect(flight.wait).to be == :late
    end
  end

  it "raises WaitTimeoutError on timeout without a block" do
    Sync do
      expect {flight_class.new.wait(0.03)}.to raise_exception(Async::Kafka::WaitTimeoutError)
    end
  end

  it "stops only the waiting when a waiter is cancelled" do
    Sync do |task|
      flight = flight_class.new
      waiter = task.async {flight.wait}
      task.yield
      waiter.stop
      expect(flight.done?).to be == false
      flight.finish(value: :ok)
      expect(flight.wait).to be == :ok
    end
  end
end
