# frozen_string_literal: true

require_relative "processing_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Processor: ordering and concurrency" do
  def run_all(broker, total, probe, **options)
    processor = pt_processor(broker, "p1", **options)
    task = pt_start(processor, &probe)
    done = ct_until(10) {probe.count >= total}
    yield processor if block_given?
    processor.stop
    result = task.wait
    expect(done).to be == true
    expect(result).to be_a(Async::Kafka::ProcessorStats)
    processor
  end

  it "ordering: :partition runs one message at a time per partition, in order, with partitions overlapping" do
    gt_run do |broker, _coordinator, _events|
      pt_fill(broker, (0..5).to_h {|p| [p, 25]})
      probe = PtProbe.new(delay: 0.006, seed: 11)
      run_all(broker, 150, probe, concurrency: 100)
      probe.finished_by_partition.each_value {|offsets| expect(offsets).to be == (0...25).to_a}
      expect(probe.max_per_partition).to be == 1
      expect(probe.max_active).to be > 1
    end
  end

  it "never runs more handlers than the concurrency limit" do
    gt_run do |broker, _coordinator, _events|
      pt_fill(broker, (0..5).to_h {|p| [p, 12]})
      probe = PtProbe.new(delay: 0.01, seed: 3)
      run_all(broker, 72, probe, concurrency: 2)
      expect(probe.max_active).to be == 2
      probe.finished_by_partition.each_value {|offsets| expect(offsets).to be == (0...12).to_a}
    end
  end

  it "ordering: :key keeps one key in order and lets other keys overlap, also inside a partition" do
    gt_run(topics: {"t" => 2}) do |broker, _coordinator, _events|
      pt_fill(broker, {0 => 60, 1 => 60}, key: ->(_p, i) {"k#{i % 4}"})
      probe = PtProbe.new(delay: 0.006, seed: 5)
      run_all(broker, 120, probe, ordering: :key, concurrency: 100)
      expect(probe.max_per_key).to be == 1
      expect(probe.max_per_partition).to be > 1
      # per partition and key the offsets finished in increasing order
      records = {}
      probe.finished.each do |tp, offset|
        key = "k#{offset % 4}"
        (records[[tp, key]] ||= []) << offset
      end
      records.each_value {|offsets| expect(offsets).to be == offsets.sort}
    end
  end

  it "ordering: :key treats messages without a key as one serial lane per partition" do
    gt_run(topics: {"t" => 2}) do |broker, _coordinator, _events|
      pt_fill(broker, {0 => 20, 1 => 20})
      probe = PtProbe.new(delay: 0.004, seed: 9)
      run_all(broker, 40, probe, ordering: :key)
      expect(probe.max_per_partition).to be == 1
      probe.finished_by_partition.each_value {|offsets| expect(offsets).to be == (0...20).to_a}
    end
  end

  it "ordering: :none runs the messages of a partition concurrently, up to the limit" do
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
      pt_fill(broker, {0 => 40})
      probe = PtProbe.new(delay: 0.02, seed: 2)
      run_all(broker, 40, probe, ordering: :none, concurrency: 8)
      expect(probe.max_per_partition).to be == 8
      expect(probe.finished.map(&:last).sort).to be == (0...40).to_a
    end
  end

  it "commits only up to the contiguous watermark with :none, never past a message still running" do
    gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
      pt_fill(broker, {0 => 6})
      release = Async::Condition.new
      gate_open = false
      # offset 1 is stuck until released; the others finish at once
      handler = lambda do |m|
        release.wait until gate_open if m.offset == 1
      end
      processor = pt_processor(broker, "p1", ordering: :none, commit: :message)
      task = pt_start(processor, &handler)
      expect(ct_until {processor.stats.processed == 5}).to be == true
      expect(ct_until {pt_offsets(coordinator)[["t", 0]] == 1}).to be == true
      sleep 0.15
      expect(pt_offsets(coordinator)[["t", 0]]).to be == 1
      expect(pt_commits(events).flat_map(&:last).map(&:last).max).to be == 1
      gate_open = true
      release.signal
      expect(ct_until {pt_offsets(coordinator)[["t", 0]] == 6}).to be == true
      processor.stop
      task.wait
    end
  end

  it "validates the options with clear errors" do
    gt_run do |broker, _coordinator, _events|
      {commit: :sometimes, ordering: :random, concurrency: 0, commit_threshold: 0, commit_interval: 0,
       shutdown_timeout: -1, on_error: :ignore, spawn: 3, max_queued_records: 0}.each do |name, value|
        error = ct_outcome {pt_processor(broker, "x", **{name => value})}
        expect(error).to be_a(Async::Kafka::ConfigError)
        expect(error.message).to be(:include?, name.to_s)
      end
      expect(ct_outcome {pt_processor(broker, "x", enable_auto_commit: true)}.message).to be(:include?, "enable_auto_commit")
      expect(ct_outcome {CK::Processor.new(["t"], bootstrap_servers: broker.address)}.message).to be(:include?, "group_id")
      consumer = gt_consumer(broker, "auto")
      expect(ct_outcome {CK::Processor.new(["t"], consumer: consumer)}.message).to be(:include?, "enable_auto_commit: false")
      consumer.close
    end
  end

  describe "offsets retained behind one blocked handler" do
    TRACKER_TOTAL = 1500
    TRACKER_LIMIT = 100

    # Runs `ordering` over one partition whose first message blocks until released; yields once the partition is paused.
    def blocked_first_message(ordering, **fill)
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => TRACKER_TOTAL}, **fill)
        processor = pt_processor(broker, "p1", concurrency: 4, ordering: ordering, commit: :message,
          max_outstanding_records: TRACKER_LIMIT)
        release = Async::Condition.new
        task = pt_start(processor) {|m| release.wait if m.offset.zero?}
        expect(ct_until(10) {processor.stats.paused == [TP["t", 0]] && processor.in_flight == 1 && processor.queued.zero?}).to be == true
        stats = processor.stats
        expect(stats.watermarks[TP["t", 0]]).to be == 0
        # everything but the stuck message finished, yet the backlog stays near the limit (a poll batch of overshoot)
        expect(stats.delivered).to be <= TRACKER_LIMIT + 8
        expect(stats.processed).to be == stats.delivered - 1
        yield processor, coordinator, release
        processor.stop
        task.wait
      end
    end

    it "pauses the partition at max_outstanding_records with ordering: :none and drains once the handler finishes" do
      blocked_first_message(:none) do |processor, coordinator, release|
        release.signal
        expect(ct_until(10) {processor.stats.processed == TRACKER_TOTAL}).to be == true
        expect(ct_until(10) {pt_offsets(coordinator).values == [TRACKER_TOTAL]}).to be == true
        expect(processor.stats.paused).to be == []
      end
    end

    it "does the same with ordering: :key when one key is stuck" do
      blocked_first_message(:key, key: ->(_p, i) {i.zero? ? "stuck" : "k#{i % 7}"}) do |processor, coordinator, release|
        release.signal
        expect(ct_until(10) {processor.stats.processed == TRACKER_TOTAL}).to be == true
        expect(ct_until(10) {pt_offsets(coordinator).values == [TRACKER_TOTAL]}).to be == true
      end
    end

    it "does not pause the default :partition ordering for outstanding offsets" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 300})
        processor = pt_processor(broker, "p1", concurrency: 2, max_outstanding_records: 20, max_queued_records: 10, max_lane_records: 10)
        task = pt_start(processor) {|_m| nil}
        expect(ct_until(10) {pt_offsets(coordinator).values == [300]}).to be == true
        processor.stop
        task.wait
      end
    end

    it "validates max_outstanding_records" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        [0, -1, 1.5, "10"].each do |value|
          error = ct_outcome {pt_processor(broker, "p1", max_outstanding_records: value)}
          expect(error).to be_a(Async::Kafka::ConfigError)
          expect(error.message).to be(:include?, "max_outstanding_records")
        end
      end
    end
  end

  it "ordering: :key: a clean revoke can deliver a handled message again when its lane predecessor was dropped" do
    gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
      pt_fill(broker, {0 => 3}, key: ->(_p, i) {(i == 2) ? "B" : "A"})
      gate = Async::Condition.new
      release = false
      processed = []
      processor = pt_processor(broker, "p1", commit: :batch, commit_interval: 60, ordering: :key)
      task = pt_start(processor) do |message|
        gate.wait until release if message.offset == 0
        processed << message.offset
      end
      # offset 0 (key A) runs, offset 1 (key A) is queued behind it, offset 2 (key B) runs and finishes
      expect(ct_until(5) {processed == [2] && processor.queued == 1}).to be == true
      revoking = Async::Task.current.async {processor.send(:on_revoked, [TP["t", 0]])}
      expect(ct_until(2) {processor.queued.zero?}).to be == true # the queued offset 1 was dropped
      release = true
      gate.signal
      revoking.wait
      # the watermark stops below the dropped offset 1, so the already handled offset 2 is delivered again
      expect(pt_offsets(coordinator)[["t", 0]]).to be == 1
      expect(processed).to be == [2, 0]
      processor.stop
      task.wait
    end
  end
end
