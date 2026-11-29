# frozen_string_literal: true

require "async"
require "async/semaphore"
require "async/kafka"

describe "Async::Kafka::Connection::ReauthGate" do
  def gate_with(closed: [false])
    semaphore = Async::Semaphore.new(5)
    gate = Async::Kafka::Connection::ReauthGate.new(semaphore: semaphore, closed: -> {closed[0]},
      raise_closed: -> {raise Async::Kafka::ConnectionClosedError, "closed"})
    [gate, closed]
  end

  it "admits requests without parking while no re-authentication runs" do
    Sync do
      gate, = gate_with
      ticket = :unset
      gate.admit(nil, "m", nil) {|t| ticket = t}
      expect(ticket).to be == nil
      expect(gate.active?).to be == false
    end
  end

  it "drains after the admitted requests finished, parks later ones and replays them in arrival order" do
    Sync do |task|
      gate, = gate_with
      order = []
      gate.begin_reauth
      parked = 3.times.map do |i|
        task.async {gate.admit(nil, "m", nil) {|ticket| order << i; ticket.written.push(true)}}
      end
      task.yield
      expect(order).to be == []
      expect(gate.drain).to be == true
      expect(gate.replay {false}).to be == true
      parked.each(&:wait)
      expect(order).to be == [0, 1, 2]
      gate.end_reauth
      expect(gate.active?).to be == false
    end
  end

  it "fails parked requests with the closed error on release_all" do
    Sync do |task|
      gate, = gate_with
      gate.begin_reauth
      outcome = task.async {begin; gate.admit(nil, "m", nil) {}; rescue => e; e; end}
      task.yield
      gate.release_all
      expect(outcome.wait).to be_a(Async::Kafka::ConnectionClosedError)
    end
  end

  it "times a parked request out with the lazily built message, and leaves the line" do
    Sync do |task|
      gate, = gate_with
      gate.begin_reauth
      built = []
      exceeded = ->(detail) {built << detail; "budget exceeded #{detail}"}
      limit = Async::Kafka::Deadline::CLOCK.call + 0.05
      error = begin
        gate.admit(limit, exceeded, "parked") {}
      rescue Async::Kafka::RequestTimeoutError => e
        e
      end
      expect(error.message).to be == "budget exceeded parked"
      expect(built).to be == ["parked"]
      expect(gate.instance_variable_get(:@parked)).to be == []
    end
  end

  it "stops the replay when the next re-authentication is due, after at least one release" do
    Sync do |task|
      gate, = gate_with
      gate.begin_reauth
      done = 3.times.map {task.async {gate.admit(nil, "m", nil) {|ticket| ticket.written.push(true)}}}
      task.yield
      expect(gate.replay {true}).to be == false # released one, then the deadline
      expect(gate.replay {false}).to be == true
      done.each(&:wait)
    end
  end

  it "does not build the timeout message when the deadline is met" do
    Sync do
      built = 0
      message = ->(_) {built += 1; "x"}
      expect(Async::Kafka::Deadline.within(1, message) {:fine}).to be == :fine
      expect(built).to be == 0
      expect {Async::Kafka::Deadline.within(0, message, "d") {}}.to raise_exception(Async::Kafka::Deadline::Exceeded)
      expect(built).to be == 1
    end
  end
end
