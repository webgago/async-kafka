# frozen_string_literal: true

require "async"
require "async/queue"
require "async/kafka"

describe "Async::Kafka::Cluster::MetadataTracker" do
  let(:tracker_class) {Async::Kafka::Cluster::MetadataTracker}
  let(:quiet) {Class.new {def debug(*) = nil; def warn(*) = nil}.new}

  # A settable clock.
  let(:clock_class) do
    Class.new do
      attr_accessor :now

      def initialize = @now = 100.0
      def call = @now
    end
  end

  # A fetch that records each round's topics; `script` (called with the topics and the call number) may raise or block.
  def recording(script = nil)
    calls = []
    fetch = ->(topics) do
      calls << topics.sort
      script&.call(topics, calls.size)
    end
    [fetch, calls]
  end

  def build(fetch, clock: Async::Kafka::Runtime::CLOCK, **options)
    runtime = Async::Kafka::Runtime.new(logger: quiet, clock: clock)
    tracker_class.new(fetch: fetch, max_age: 300, runtime: runtime, **options)
  end

  def settle(times = 5) = times.times {Async::Task.current.yield}

  it "coalesces concurrent stale! calls into one round" do
    Sync do
      fetch, calls = recording
      tracker = build(fetch)
      epochs = 20.times.map {|i| tracker.stale!(["t#{i % 3}"])}
      expect(epochs.uniq).to be == [1]
      expect(tracker.wait(1, timeout: 1)).to be == true
      expect(calls).to be == [%w[t0 t1 t2]]
      tracker.close
    end
  end

  it "runs one more round for requests that arrive while a round is in flight" do
    Sync do
      gate = Async::Queue.new
      started = Async::Queue.new
      fetch, calls = recording(->(_topics, n) {started.push(n); gate.pop if n == 1})
      tracker = build(fetch)
      first = tracker.stale!(["a"])
      started.pop
      later = tracker.stale!(["b"]) # sent after the in-flight round began
      also = tracker.stale!(["c"])
      expect([first, later, also]).to be == [1, 2, 2]
      expect(tracker.epoch_reached?(1)).to be == false
      gate.push(true)
      expect(tracker.wait(2, timeout: 1)).to be == true
      expect(calls).to be == [["a"], %w[b c]]
      tracker.close
    end
  end

  it "numbers epochs monotonically and reports them reached in order" do
    Sync do
      fetch, = recording
      tracker = build(fetch)
      seen = 5.times.map do
        epoch = tracker.stale!(["a"])
        tracker.wait(epoch, timeout: 1)
        expect(tracker.epoch_reached?(epoch)).to be == true
        expect(tracker.epoch_reached?(epoch + 1)).to be == false
        epoch
      end
      expect(seen).to be == [1, 2, 3, 4, 5]
      expect(tracker.completed_epoch).to be == 5
      tracker.close
    end
  end

  it "ages each topic on its own" do
    Sync do
      clock = clock_class.new
      fetch, = recording
      tracker = build(fetch, clock: clock)
      expect(tracker.age("a")).to be_nil
      tracker.wait(tracker.stale!(%w[a b]), timeout: 1) # both at t=100
      clock.now += 50
      tracker.wait(tracker.stale!(["a"]), timeout: 1)
      expect(tracker.age("a")).to be == 0
      expect(tracker.age("b")).to be == 50
      expect(tracker.age("never")).to be_nil
      tracker.close
    end
  end

  it "takes the age of topics it did not fetch from the seed" do
    Sync do
      clock = clock_class.new
      fetch, = recording
      tracker = build(fetch, clock: clock, seed: ->(topic) {topic == "a" ? 70.0 : nil})
      expect(tracker.age("a")).to be == 30
      expect(tracker.age("b")).to be_nil
      tracker.close
    end
  end

  it "retries a failed round with backoff and wakes the waiter when one succeeds" do
    Sync do
      fetch, calls = recording(->(_topics, n) {raise Async::Kafka::NoBrokerAvailableError.new([]) if n < 3})
      backoff = Async::Kafka::Retry::Backoff.new(initial: 0.03, maximum: 0.1, jitter: 0)
      tracker = build(fetch, backoff: backoff)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      expect(tracker.wait(tracker.stale!(["a"]), timeout: 2)).to be == true
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
      expect(calls).to be == [["a"], ["a"], ["a"]]
      expect(elapsed).to be >= 0.09 # 0.03 + 0.06 between the three attempts
      expect(tracker.last_error).to be_nil
      tracker.close
    end
  end

  it "does not retry before the backoff is over, however many callers ask" do
    Sync do
      clock = clock_class.new
      fetch, calls = recording(->(_topics, n) {raise Async::Kafka::NoBrokerAvailableError.new([]) if n == 1})
      backoff = Async::Kafka::Retry::Backoff.new(initial: 10, maximum: 10, jitter: 0)
      tracker = build(fetch, clock: clock, backoff: backoff)
      tracker.stale!(["a"])
      settle
      expect(calls.size).to be == 1
      5.times {tracker.stale!(["a"])}
      settle
      expect(calls.size).to be == 1 # gated
      clock.now += 11
      expect(tracker.refresh_due).to be == true
      expect(calls.size).to be == 2
      tracker.close
    end
  end

  it "hands a failure that is not transient to the waiters of that round, and keeps retrying" do
    Sync do
      boom = Class.new(StandardError)
      fetch, calls = recording(->(_topics, n) {raise boom, "denied" if n == 1})
      backoff = Async::Kafka::Retry::Backoff.new(initial: 0.02, maximum: 0.05, jitter: 0)
      tracker = build(fetch, backoff: backoff)
      epoch = tracker.stale!(["a"])
      expect {tracker.wait(epoch, timeout: 2)}.to raise_exception(boom)
      expect(tracker.last_error).to be_a(boom)
      later = tracker.stale!(["a"]) # nothing waits for the failed round any more
      expect(tracker.wait(later, timeout: 2)).to be == true # the retry succeeded
      expect(tracker.last_error).to be_nil
      expect(calls.size).to be >= 2
      tracker.close
    end
  end

  it "wakes every waiter when its epoch is reached" do
    Sync do |task|
      gate = Async::Queue.new
      fetch, = recording(->(_topics, _n) {gate.pop})
      tracker = build(fetch)
      epoch = tracker.stale!(["a"])
      results = []
      3.times {task.async {results << tracker.wait(epoch, timeout: 2)}}
      settle
      expect(results).to be == []
      gate.push(true)
      settle(10)
      expect(results).to be == [true, true, true]
      tracker.close
    end
  end

  it "times a wait out without a result" do
    Sync do
      gate = Async::Queue.new
      fetch, = recording(->(_topics, _n) {gate.pop})
      tracker = build(fetch)
      expect(tracker.wait(tracker.stale!(["a"]), timeout: 0.02)).to be == false
      tracker.close
    end
  end

  it "ignores a stale! sent before the refresh that covers the topic began" do
    Sync do
      clock = clock_class.new
      fetch, calls = recording
      tracker = build(fetch, clock: clock)
      tracker.wait(tracker.stale!(["a"]), timeout: 1) # a round began at t=100
      clock.now += 5
      epoch = tracker.stale!(["a"], sent_at: 99.0) # a response to a request sent before that round: a late one
      expect(epoch).to be == 1
      expect(tracker.epoch_reached?(epoch)).to be == true
      settle
      expect(calls.size).to be == 1
      epoch = tracker.stale!(["a"], sent_at: 100.0) # sent when the round began: not covered
      expect(epoch).to be == 2
      tracker.wait(epoch, timeout: 1)
      expect(calls.size).to be == 2
      epoch = tracker.stale!(["a"], sent_at: 104.0) # sent before the second round began (t=105): covered again
      expect(epoch).to be == 2
      settle
      expect(calls.size).to be == 2
      tracker.close
    end
  end

  it "makes a stale! sent before an in-flight round wait for that round, and asks again if it fails" do
    Sync do
      clock = clock_class.new
      gate = Async::Queue.new
      started = Async::Queue.new
      script = ->(_topics, n) do
        started.push(n)
        if n == 1
          gate.pop
          raise Async::Kafka::NoBrokerAvailableError.new([])
        end
      end
      fetch, calls = recording(script)
      backoff = Async::Kafka::Retry::Backoff.new(initial: 0.01, maximum: 0.01, jitter: 0)
      tracker = build(fetch, clock: clock, backoff: backoff)
      tracker.stale!(["a"])
      started.pop
      clock.now += 1
      epoch = tracker.stale!(["a"], sent_at: 99.5) # sent before the round in flight began: covered by it
      expect(epoch).to be == 1
      gate.push(true) # the round fails: it covered nothing, so the topic is fetched again
      settle
      clock.now += 1 # the backoff (on the tracker's clock) is over
      sleep 0.05
      settle
      expect(calls.size).to be == 2
      expect(tracker.epoch_reached?(epoch)).to be == true
      tracker.close
    end
  end

  it "renews watched topics that reached max_age, and only those" do
    Sync do
      clock = clock_class.new
      fetch, calls = recording
      tracker = build(fetch, clock: clock)
      tracker.watch(%w[a b]) # never fetched: due at once
      settle
      expect(calls).to be == [%w[a b]]
      clock.now += 200
      tracker.wait(tracker.stale!(["a"]), timeout: 1)
      expect(calls.last).to be == ["a"]
      clock.now += 150 # b is 350 s old, a only 150
      expect(tracker.next_due).to be <= clock.now # b is due
      expect(tracker.refresh_due).to be == true
      expect(calls.last).to be == ["b"]
      expect(tracker.next_due).to be == 600.0 # a was fetched at t=300
      tracker.unwatch(%w[a b])
      expect(tracker.watched).to be == []
      tracker.close
    end
  end

  it "counts watches per topic: one watcher leaving does not stop the renewal another needs" do
    Sync do
      clock = clock_class.new
      fetch, calls = recording
      tracker = build(fetch, clock: clock)
      tracker.watch(%w[a b]) # first client
      tracker.watch(%w[a])   # second client
      settle
      expect(tracker.watchers("a")).to be == 2
      tracker.unwatch(%w[a b]) # the first client closes
      expect(tracker.watching?("a")).to be == true
      expect(tracker.watching?("b")).to be == false
      calls.clear
      clock.now += 301
      expect(tracker.refresh_due).to be == true
      expect(calls).to be == [["a"]]
      tracker.unwatch(%w[a]) # the second one closes
      expect(tracker.watching?("a")).to be == false
      clock.now += 301
      expect(tracker.refresh_due).to be == false
      tracker.unwatch(%w[a]) # an unmatched unwatch is ignored
      expect(tracker.watchers("a")).to be == 0
      tracker.close
    end
  end

  it "ensure_fresh answers at once for young topics and fetches only the old ones otherwise" do
    Sync do
      clock = clock_class.new
      fetch, calls = recording
      tracker = build(fetch, clock: clock)
      expect(tracker.ensure_fresh(%w[a b], max_age: 60, timeout: 1)).to be == true # never fetched
      expect(calls).to be == [%w[a b]]
      clock.now += 30
      expect(tracker.ensure_fresh(%w[a b], max_age: 60, timeout: 1)).to be == true
      expect(calls.size).to be == 1 # both are 30 s old
      clock.now += 40
      tracker.wait(tracker.stale!(["b"]), timeout: 1) # b is young again, a is 70 s old
      expect(tracker.ensure_fresh(%w[a b], max_age: 60, timeout: 1)).to be == true
      expect(calls.last).to be == ["a"]
      tracker.close
    end
  end

  it "wakes waiters with ClosedError when closed, and refuses new stale! calls" do
    Sync do |task|
      gate = Async::Queue.new
      fetch, = recording(->(_topics, _n) {gate.pop})
      tracker = build(fetch)
      epoch = tracker.stale!(["a"])
      outcome = task.async {tracker.wait(epoch, timeout: 2)}.tap {settle}
      tracker.close
      expect {outcome.wait}.to raise_exception(Async::Kafka::ClosedError)
      expect {tracker.stale!(["a"])}.to raise_exception(Async::Kafka::ClosedError)
    end
  end

  it "tells subscribers the topics and the error of every round, successful or failed" do
    Sync do
      fetch, = recording(->(_topics, n) {raise Async::Kafka::NoBrokerAvailableError.new([]) if n == 1})
      backoff = Async::Kafka::Retry::Backoff.new(initial: 0.02, maximum: 0.02, jitter: 0)
      tracker = build(fetch, backoff: backoff)
      seen = []
      subscriber = tracker.subscribe {|topics, error| seen << [topics.sort, error&.class]}
      expect(tracker.wait(tracker.stale!(%w[b a]), timeout: 2)).to be == true
      expect(seen).to be == [[%w[a b], Async::Kafka::NoBrokerAvailableError], [%w[a b], nil]]
      tracker.unsubscribe(subscriber)
      tracker.wait(tracker.stale!(["a"]), timeout: 2)
      expect(seen.size).to be == 2
      tracker.close
    end
  end

  it "keeps running rounds when a subscriber raises" do
    Sync do
      fetch, = recording
      tracker = build(fetch)
      tracker.subscribe {|*| raise "subscriber bug"}
      expect(tracker.wait(tracker.stale!(["a"]), timeout: 2)).to be == true
      expect(tracker.wait(tracker.stale!(["a"]), timeout: 2)).to be == true
      tracker.close
    end
  end

  it "remembers the error of a transient failure in last_error, though no waiter is given it" do
    Sync do
      gate = Async::Queue.new
      fetch, = recording(->(_topics, n) {n == 1 ? raise(Async::Kafka::NoBrokerAvailableError.new([])) : gate.pop})
      backoff = Async::Kafka::Retry::Backoff.new(initial: 0.01, maximum: 0.01, jitter: 0)
      tracker = build(fetch, backoff: backoff)
      expect(tracker.wait(tracker.stale!(["a"]), timeout: 0.1)).to be == false
      expect(tracker.last_error).to be_a(Async::Kafka::NoBrokerAvailableError)
      tracker.close
    end
  end

  it "returns false from wait(until_failure: true) when the round that was asked for fails, however transient" do
    Sync do
      fetch, = recording(->(_topics, _n) {raise Async::Kafka::NoBrokerAvailableError.new([])})
      backoff = Async::Kafka::Retry::Backoff.new(initial: 5, maximum: 5, jitter: 0)
      tracker = build(fetch, backoff: backoff)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      expect(tracker.wait(tracker.stale!(["a"]), until_failure: true)).to be == false
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1
      expect(tracker.last_error).to be_a(Async::Kafka::NoBrokerAvailableError)
      tracker.close
    end
  end

  it "does not count the failure of an earlier round for wait(until_failure: true)" do
    Sync do
      gate = Async::Queue.new
      fetch, = recording(->(_topics, n) {n == 1 ? (gate.pop; raise(Async::Kafka::NoBrokerAvailableError.new([]))) : nil})
      backoff = Async::Kafka::Retry::Backoff.new(initial: 0.01, maximum: 0.01, jitter: 0)
      tracker = build(fetch, backoff: backoff)
      tracker.stale!(["a"])
      settle
      epoch = tracker.stale!(["b"]) # round 2: asked for while round 1 is in flight
      gate.push(true) # round 1 fails; round 2 (a and b together) succeeds
      expect(tracker.wait(epoch, until_failure: true, timeout: 2)).to be == true
      tracker.close
    end
  end

  it "is the one tracker of a Cluster, closed with it" do
    Sync do
      cluster = Async::Kafka::Cluster.new(bootstrap_servers: "127.0.0.1:1")
      expect(cluster.metadata_tracker).to be_equal(cluster.metadata_tracker)
      tracker = cluster.metadata_tracker
      cluster.close
      expect(tracker.closed?).to be == true
    end
  end
end
