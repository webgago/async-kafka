# frozen_string_literal: true

require_relative "processing_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Processor: backpressure, spawn hook, consume" do
  def committed(coordinator, partition = 0) = pt_offsets(coordinator)[["t", partition]]

  def buffered(processor) = processor.consumer.fetcher.positions.buffered_records

  it "bounds queued and running messages and the fetch buffer when handlers are slow, without a rebalance" do
    gt_run(topics: {"t" => 3}) do |broker, coordinator, events|
      3.times do |p|
        40.times {|b| gt_append(broker, "t", p, Array.new(10) {|i| {value: "v#{b * 10 + i}" * 100}})}
      end
      lost = []
      processor = pt_processor(broker, concurrency: 2, max_queued_records: 6, max_buffered_records: 20,
        max_partition_fetch_bytes: 4_000, commit: :batch, commit_interval: 0.2, on_lost: ->(parts) {lost << parts})
      task = pt_start(processor) {|_m| sleep 0.01}
      peak_work = 0
      peak_buffer = 0
      finished = ct_until(10) do
        stats = processor.stats
        peak_work = [peak_work, stats.queued + stats.in_flight].max
        peak_buffer = [peak_buffer, buffered(processor)].max
        stats.processed >= 150
      end
      expect(finished).to be == true # processing advanced: a total stall must not pass the bounds below vacuously
      expect(peak_work).to be <= 6
      # a soft bound: the records already requested when the limit was hit still arrive (a few per partition)
      expect(peak_buffer).to be <= 20 + 3 * 45
      expect(peak_buffer).to be < 600
      expect(lost).to be == []
      expect(events.count {|e| e[0] == :expired}).to be == 0
      expect(processor.consumer.generation).to be == 1
      processor.stop
      task.wait
    end
  end

  it "pauses a partition whose queue is full, so a slow partition does not starve the others" do
    gt_run(topics: {"t" => 3}) do |broker, coordinator, _events|
      pt_fill(broker, {0 => 30, 1 => 60, 2 => 60})
      processor = pt_processor(broker, concurrency: 10, max_queued_records: 20, max_lane_records: 4,
        commit: :message)
      seen_paused = false
      task = pt_start(processor) {|m| sleep(m.partition.zero? ? 0.1 : 0)}
      done = ct_until(8) do
        seen_paused ||= processor.stats.paused.include?(TP["t", 0])
        committed(coordinator, 1) == 60 && committed(coordinator, 2) == 60
      end
      expect(done).to be == true
      expect(seen_paused).to be == true
      expect(processor.stats.processed - 120).to be < 15 # the slow partition only got a few messages done
      processor.stop
      task.wait
    end
  end

  it "keeps polling alive while every handler is busy: no max_poll_interval departure, no session loss" do
    gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
      pt_fill(broker, {0 => 3})
      processor = pt_processor(broker, concurrency: 1, max_queued_records: 2, max_poll_interval: 0.4, session_timeout: 1,
        keepalive_interval: 0.1, commit: :message)
      task = pt_start(processor) {|_m| sleep 0.6} # longer than max_poll_interval, with the queue full: no poll in between
      expect(ct_until(10) {processor.stats.processed == 3}).to be == true
      expect(events.count {|e| e[0] == :leave}).to be == 0
      expect(events.count {|e| e[0] == :expired}).to be == 0
      expect(processor.consumer.generation).to be == 1
      expect(ct_until {committed(coordinator) == 3}).to be == true
      processor.stop
      task.wait
    end
  end

  it "uses a spawn hook that blocks when its own limit is reached" do
    gt_run(topics: {"t" => 4}) do |broker, coordinator, _events|
      pt_fill(broker, (0..3).to_h {|p| [p, 6]})
      semaphore = Async::Semaphore.new(2)
      spawned = 0
      hook = ->(&block) {semaphore.async {spawned += 1; block.call}}
      processor = pt_processor(broker, spawn: hook, commit: :batch, commit_interval: 0.2)
      probe = PtProbe.new(delay: 0.01, seed: 4)
      task = pt_start(processor, &probe)
      expect(ct_until(10) {probe.count == 24}).to be == true
      expect(probe.max_active).to be == 2
      expect(spawned).to be == 24
      expect(probe.max_per_partition).to be == 1
      processor.stop
      task.wait
      expect(pt_offsets(coordinator).values).to be == [6, 6, 6, 6]
    end
  end

  it "does not run a message after stop was requested, even if it was already claimed" do
    gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
      pt_fill(broker, {0 => 20})
      processor = pt_processor(broker, commit: :message)
      count = 0
      task = pt_start(processor) do |_m|
        count += 1
        processor.stop if count == 3
      end
      task.wait
      expect(count).to be == 3
      expect(committed(coordinator)).to be == 3
    end
  end

  with "Async::Kafka.consume" do
    it "runs the block, hands the processor to a two-argument block, and returns the stats after stop" do
      gt_run(topics: {"t" => 2}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 5, 1 => 5})
        seen = []
        stats = Async::Kafka.consume(["t"], bootstrap_servers: broker.address, **gt_options(client_id: "c"),
          commit: :message) do |message, processor|
          seen << message.value
          processor.stop if seen.size == 10
        end
        expect(stats.processed).to be == 10
        expect(seen.sort).to be == (0..1).flat_map {|p| (0...5).map {|i| "#{p}:#{i}"}}.sort
        expect(pt_offsets(coordinator)).to be == {["t", 0] => 5, ["t", 1] => 5}
      end
    end

    it "hands the processor to a handler with an optional second parameter, and only to those with two or more" do
      handlers = {
        lambda_optional: ->(m, processor = nil) {[m, processor]},
        proc_optional: proc {|m, processor = nil| [m, processor]},
        lambda_required: ->(m, processor) {[m, processor]},
        proc_required: proc {|m, processor| [m, processor]},
        lambda_rest: ->(m, processor, *rest) {[m, processor]},
        method_object: method(:consume_handler_method)
      }
      handlers.each do |name, handler|
        expect(Async::Kafka.send(:takes_processor?, handler)).to be == true
      end
      {
        lambda_one: ->(m) {m},
        proc_one: proc {|m| m},
        proc_zero: proc {nil},
        symbol: :upcase.to_proc,
        lambda_rest_only: ->(*args) {args},
        message_and_rest: ->(m, *rest) {m},
        keyword: ->(m, processor: nil) {m}
      }.each do |name, handler|
        expect(Async::Kafka.send(:takes_processor?, handler)).to be == false
      end
    end

    def consume_handler_method(message, processor = nil) = [message, processor]

    it "calls a handler with an optional second parameter with the Processor" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 1})
        got = []
        handler = proc {|m, processor = nil| got << processor; processor&.stop}
        task = Async::Task.current.async do
          Async::Kafka.consume(["t"], bootstrap_servers: broker.address, **gt_options(client_id: "c"), &handler)
        rescue StandardError => e
          e
        end
        expect(ct_until(5) {got.size == 1}).to be == true
        expect(got.first).to be_a(Async::Kafka::Processor)
        task.stop # (only needed when the handler did not get a Processor to stop)
        task.wait
      end
    end

    it "raises the handler's error after the graceful drain" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 5})
        error = ct_outcome do
          Async::Kafka.consume(["t"], bootstrap_servers: broker.address, **gt_options(client_id: "c"), logger: PtLogger.new) do |m|
            raise "bad" if m.offset == 3
          end
        end
        expect(error).to be_a(RuntimeError)
        expect(pt_offsets(coordinator)).to be == {["t", 0] => 3}
      end
    end

    it "needs a block" do
      Sync do
        expect(ct_outcome {Async::Kafka.consume(["t"], bootstrap_servers: "127.0.0.1:1", group_id: "g")}).to be_a(ArgumentError)
      end
    end
  end

  it "chains the user's on_assigned and on_revoked after its own work" do
    gt_run(topics: {"t" => 2}) do |broker, coordinator, events|
      pt_fill(broker, {0 => 3, 1 => 3})
      processor = pt_processor(broker, commit: :batch, commit_interval: 60,
        on_assigned: ->(parts) {events << [:user_assigned, parts.size]},
        on_revoked: ->(parts) {events << [:user_revoked, parts.size]})
      task = pt_start(processor) {|_m| nil}
      expect(ct_until {processor.stats.processed == 6}).to be == true
      processor.stop
      task.wait
      expect(events.select {|e| e[0] == :user_assigned}).to be == [[:user_assigned, 2]]
      expect(events.select {|e| e[0] == :user_revoked}).to be == [[:user_revoked, 2]]
      # the processor committed before the user's on_revoked ran at close, and before it left
      expect(events.index {|e| e[0] == :commit}).to be < events.index {|e| e[0] == :user_revoked}
    end
  end

  it "reports stats" do
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
      pt_fill(broker, {0 => 4})
      processor = pt_processor(broker, commit: :message)
      task = pt_start(processor) {|_m| nil}
      expect(ct_until {processor.stats.processed == 4}).to be == true
      stats = processor.stats
      expect(stats.delivered).to be == 4
      expect(stats.assigned).to be == [TP["t", 0]]
      expect(ct_until {processor.committed_offsets == {TP["t", 0] => 4}}).to be == true
      expect(processor.watermarks).to be == {TP["t", 0] => 4}
      processor.stop
      task.wait
    end
  end

  describe "shutdown drain longer than max_poll_interval" do
    def drain_scenario(**options)
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 1})
        logger = PtLogger.new
        processor = pt_processor(broker, "p1", concurrency: 1, max_poll_interval: 0.4, keepalive_interval: 0.1,
          commit: :batch, commit_interval: 60, shutdown_timeout: 5, logger: logger, **options)
        started = Async::Condition.new
        running = false
        finished = false
        task = pt_start(processor) do |_m|
          running = true
          started.signal
          sleep 1.2 # three times max_poll_interval, well inside shutdown_timeout
          finished = true
        end
        started.wait until running
        processor.stop
        task.wait
        yield processor, coordinator, events, logger, finished
      end
    end

    it "keeps the member alive while draining, so a handler that fits in shutdown_timeout finishes and commits" do
      drain_scenario(revoke_timeout: 0.2) do |processor, coordinator, _events, logger, finished|
        warnings = logger.at(:warn).map {|l| l[2].to_s}
        expect(warnings.grep(/revoked partitions did not finish/)).to be == []
        expect(finished).to be == true
        expect(pt_offsets(coordinator).values).to be == [1]
        expect(processor.stats.commits).to be >= 1
      end
    end

    it "commits the same drain with the default revoke_timeout" do
      drain_scenario do |_processor, coordinator, _events, _logger, finished|
        expect(finished).to be == true
        expect(pt_offsets(coordinator).values).to be == [1]
      end
    end
  end

  it "counts a message once when the spawn hook schedules the task and returns before it starts" do
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events, root|
      pt_fill(broker, {0 => 8})
      scheduled = Thread::Queue.new
      root.async(transient: true) {loop {root.async(&scheduled.pop)}}
      hook = ->(&block) {scheduled << block}
      processor = pt_processor(broker, spawn: hook, commit: :batch, commit_interval: 0.2, shutdown_timeout: 1)
      probe = PtProbe.new(delay: 0.01, seed: 4)
      task = pt_start(processor, &probe)
      expect(ct_until(5) {probe.count == 8}).to be == true
      expect(ct_until(2) {processor.stats.queued.zero?}).to be == true
      in_flight = processor.stats.in_flight
      overlap = probe.max_per_partition
      processor.stop
      task.wait
      expect(in_flight).to be == 0
      expect(overlap).to be == 1
    end
  end

  it "gives the claim back when the spawn hook raises before it took the block" do
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
      pt_fill(broker, {0 => 3})
      calls = 0
      hook = lambda do |&block|
        calls += 1
        raise "no capacity" if calls == 1
        Async::Task.current.async {block.call}
      end
      processor = pt_processor(broker, spawn: hook, commit: :batch, commit_interval: 0.2, shutdown_timeout: 1)
      task = pt_start(processor) {|_message| nil}
      outcome = task.wait
      expect(outcome).to be_a(RuntimeError)
      expect(processor.stats.in_flight).to be == 0
    end
  end

  it "cancels the handlers of all lost partitions together, without waiting for the grace period per partition" do
    gt_run(topics: {"t" => 3}) do |broker, _coordinator, _events|
      pt_fill(broker, {0 => 1, 1 => 1, 2 => 1})
      lost = []
      processor = pt_processor(broker, "p1", commit: :message, shutdown_timeout: 0.5, on_lost: ->(parts) {lost << parts})
      started = []
      task = pt_start(processor) do |message|
        started << message.partition
        sleep 30
      end
      expect(ct_until(5) {started.size == 3}).to be == true
      began = PT_NOW.call
      processor.send(:on_lost, [TP["t", 0], TP["t", 1], TP["t", 2]])
      elapsed = PT_NOW.call - began
      expect(elapsed).to be < CK::Processor::CANCEL_GRACE / 2.0
      expect(processor.stats.in_flight).to be == 0
      expect(lost).to be == [[TP["t", 0], TP["t", 1], TP["t", 2]]]
      processor.stop
      task.wait
    end
  end

  it "does not wait for the handlers of healthy partitions when one partition is lost" do
    gt_run(topics: {"t" => 3}) do |broker, _coordinator, _events|
      pt_fill(broker, {0 => 1, 1 => 1, 2 => 1})
      processor = pt_processor(broker, "p1", commit: :message, shutdown_timeout: 0.5)
      started = []
      task = pt_start(processor) do |message|
        started << message.partition
        sleep 30
      end
      expect(ct_until(5) {started.size == 3}).to be == true
      began = PT_NOW.call
      processor.send(:on_lost, [TP["t", 0]])
      elapsed = PT_NOW.call - began
      expect(elapsed).to be < CK::Processor::CANCEL_GRACE / 2.0
      expect(processor.stats.in_flight).to be == 2 # the healthy partitions keep running
      processor.stop
      task.wait
    end
  end

  describe "late results of a lost partition" do
    it "ignores a failure raised by the cleanup of a cancelled handler: no on_error, no stop" do
      gt_run(topics: {"t" => 2}) do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 1, 1 => 1})
        errors = []
        processor = pt_processor(broker, "p1", commit: :message, shutdown_timeout: 0.5,
          on_error: ->(error, message) {errors << [error.message, message.partition]})
        started = []
        task = pt_start(processor) do |message|
          started << message.partition
          if message.partition == 0
            begin
              sleep 30
            ensure
              raise "cleanup of a cancelled handler failed"
            end
          else
            sleep 30
          end
        end
        expect(ct_until(5) {started.size == 2}).to be == true
        processor.send(:on_lost, [TP["t", 0]])
        expect(ct_until(2) {processor.stats.in_flight == 1}).to be == true
        expect(errors).to be == []
        expect(processor.stopped?).to be == false
        expect(processor.failure).to be_nil
        expect(processor.stats.failed).to be == 0
        processor.stop
        task.wait
      end
    end

    it "ignores a late failure of a handler that could not be cancelled" do
      gt_run(topics: {"t" => 2}) do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 1, 1 => 1})
        gate = Async::Condition.new
        released = false
        processor = pt_processor(broker, "p1", commit: :message, shutdown_timeout: 0.5, on_error: :raise)
        started = []
        task = pt_start(processor) do |message|
          started << message.partition
          if message.partition == 0
            begin
              gate.wait until released
            rescue Async::Stop
              retry # swallows the cancellation, like a handler stuck in cleanup
            end
            raise IOError, "late failure after the partition was lost"
          else
            sleep 30
          end
        end
        expect(ct_until(5) {started.size == 2}).to be == true
        processor.send(:on_lost, [TP["t", 0]])
        released = true
        gate.signal
        expect(ct_until(2) {processor.stats.in_flight == 1}).to be == true
        expect(processor.stopped?).to be == false
        expect(processor.failure).to be_nil
        processor.stop
        task.wait
      end
    end

    it "does not count a late success of a lost partition" do
      gt_run(topics: {"t" => 2}) do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 1, 1 => 1})
        gate = Async::Condition.new
        released = false
        processor = pt_processor(broker, "p1", commit: :message, shutdown_timeout: 0.5)
        started = []
        task = pt_start(processor) do |message|
          started << message.partition
          if message.partition == 0
            begin
              gate.wait until released
            rescue Async::Stop
              retry
            end
          else
            sleep 30
          end
        end
        expect(ct_until(5) {started.size == 2}).to be == true
        processor.send(:on_lost, [TP["t", 0]])
        released = true
        gate.signal
        expect(ct_until(2) {processor.stats.in_flight == 1}).to be == true
        expect(processor.stats.processed).to be == 0
        processor.stop
        task.wait
      end
    end
  end

  describe "a revoke abandoned by the member's rebalance timer (review round 3)" do
    it "still removes the partition state and voids the late results" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 2})
        gate = Async::Condition.new
        release = false
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, revoke_timeout: 30)
        task = pt_start(processor) do |m|
          gate.wait until release if m.offset == 0
        end
        expect(ct_until {processor.stats.in_flight == 1}).to be == true
        timeout_class = Class.new(StandardError)
        begin
          Async::Task.current.with_timeout(0.2, timeout_class) {processor.send(:on_revoked, [TP["t", 0]])}
        rescue timeout_class
          nil
        end
        expect(processor.stats.assigned).to be == [] # not eligible for commits any more
        release = true
        gate.signal
        expect(ct_until {processor.stats.in_flight.zero?}).to be == true
        expect(processor.stats.processed).to be == 0 # the late result was voided
        processor.stop
        task.wait
      end
    end
  end
end
