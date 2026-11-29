# frozen_string_literal: true

require_relative "processing_support"

# Runs a fake broker with a group coordinator in a thread of its own (so the test thread has no reactor), with
# `counts` records ({partition => n}) in "t"; yields the broker's address and stops it afterwards.
def ctl_with_broker(counts)
  ready = Queue.new
  stop = Queue.new
  thread = Thread.new do
    gt_run(topics: {"t" => counts.size}) do |broker, coordinator, events, task|
      pt_fill(broker, counts)
      ready << [broker.address, coordinator, events]
      task.async {stop.pop}.wait
    end
  end
  address, coordinator, events = ready.pop
  begin
    yield address, coordinator, events
  ensure
    stop << :stop
    thread.join(5)
  end
end

describe "Async::Kafka.consume outside a reactor" do
  it "runs the consumer in a reactor of its own and calls the handler with the message only" do
    ctl_with_broker({0 => 3}) do |address, coordinator|
      expect(Async::Task.current?).to be == nil
      main = Thread.current
      seen = []
      killer = nil
      # the handler gets one argument (a processor to stop would be created by the caller); Ctrl-C ends the run
      result = Async::Kafka.consume(["t"], bootstrap_servers: address, **gt_options(client_id: "c"), commit: :message) do |m|
        seen << m.value
        killer ||= Thread.new {sleep 0.1; main.raise(Interrupt)} if seen.size == 3
      end
      killer.join
      expect(result).to be == nil
      expect(seen).to be == %w[0:0 0:1 0:2]
      expect(coordinator.group("g").offsets).to be == {["t", 0] => 3}
    end
  end

  it "still needs a block, without starting a reactor" do
    expect {Async::Kafka.consume(["t"], bootstrap_servers: "127.0.0.1:1", group_id: "g")}.to raise_exception(ArgumentError)
  end

  it "ends gracefully on Ctrl-C: the running handler finishes, its offset is committed, the group is left" do
    ctl_with_broker({0 => 3}) do |address, coordinator, events|
      main = Thread.current
      seen = []
      finished = []
      killer = nil
      stats = Async::Kafka.consume(["t"], bootstrap_servers: address, **gt_options(client_id: "c"), commit: :message) do |m|
        seen << m.value
        if seen.size == 3
          killer = Thread.new {sleep 0.1; main.raise(Interrupt)}
          sleep 0.5 # still busy when Ctrl-C arrives
          finished << m.value
        end
      end
      killer.join
      expect(stats).to be == nil # no Interrupt escapes
      expect(finished).to be == ["0:2"]
      expect(events.count {|e| e[0] == :leave}).to be == 1
      expect(coordinator.group("g").offsets).to be == {["t", 0] => 3}
    end
  end
end
