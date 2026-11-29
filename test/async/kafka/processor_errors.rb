# frozen_string_literal: true

require_relative "processing_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Processor: handler errors" do
  def committed(coordinator, partition = 0) = pt_offsets(coordinator)[["t", partition]]

  with "on_error: :raise (default)" do
    it "drains, commits below the failed offset, leaves the group and raises the original error with context" do
      gt_run(topics: {"t" => 2}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 10, 1 => 10})
        boom = ArgumentError.new("boom")
        logger = PtLogger.new
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, logger: logger)
        processed = []
        task = pt_start(processor) do |m|
          sleep 0.02 if m.partition == 1 && m.offset == 0 # in flight while partition 0 fails
          raise boom if m.partition == 0 && m.offset == 6
          processed << [m.partition, m.offset]
        end
        error = task.wait
        expect(error).to be_equal(boom)
        expect(error.kafka_topic).to be == "t"
        expect([error.kafka_partition, error.kafka_offset]).to be == [0, 6]
        expect(error.message).to be == "boom"
        # nothing of partition 0 above the failed message ran; what was done below it is committed
        expect(processed.select {|p, _| p == 0}.map(&:last)).to be == (0...6).to_a
        expect(committed(coordinator, 0)).to be == 6
        # the in-flight handler of the other partition was awaited and its watermark committed
        expect(processed).to be(:include?, [1, 0])
        expect(committed(coordinator, 1)).to be >= 1
        expect(events.index {|e| e[0] == :commit}).to be < events.index {|e| e[0] == :leave}
        expect(processor.consumer.closed?).to be == true
        expect(processor.failure.record.offset).to be == 6
        expect(processor.stats.failed).to be == 1
        message = logger.at(:error).first
        expect(message[2]).to be(:include?, "t-0 offset 6")
        expect(message[3]).to be_equal(boom)
      end
    end

    it "never commits past the failed message with ordering: :none, however many later ones finished" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 10})
        processor = pt_processor(broker, ordering: :none, commit: :batch, commit_interval: 60)
        task = pt_start(processor) do |m|
          sleep 0.02 if m.offset > 3
          raise "fail" if m.offset == 3
        end
        expect(task.wait).to be_a(RuntimeError)
        expect(committed(coordinator)).to be == 3
      end
    end

    it "redelivers the failed message first to the next consumer of the group, without loss" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 10})
        first = pt_processor(broker, "p1", commit: :message)
        seen = []
        task = pt_start(first) do |m|
          raise IOError, "flaky" if m.offset == 6
          seen << m.offset
        end
        expect(task.wait).to be_a(IOError)
        expect(seen).to be == (0...6).to_a
        second = pt_processor(broker, "p2", commit: :message)
        again = []
        task2 = pt_start(second) {|m| again << m.offset}
        expect(ct_until {again.size == 4}).to be == true
        expect(again).to be == [6, 7, 8, 9]
        second.stop
        task2.wait
        expect(committed(coordinator)).to be == 10
      end
    end
  end

  with "on_error: :skip" do
    it "logs at error level, counts the message as finished and goes on" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 8})
        logger = PtLogger.new
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, on_error: :skip, logger: logger)
        seen = []
        task = pt_start(processor) do |m|
          raise "bad message" if m.offset == 3
          seen << m.offset
        end
        expect(ct_until {processor.stats.processed == 7}).to be == true
        processor.stop
        stats = task.wait
        expect(seen).to be == [0, 1, 2, 4, 5, 6, 7]
        expect(stats.skipped).to be == 1
        expect(stats.failed).to be == 0
        expect(committed(coordinator)).to be == 8
        expect(logger.at(:error).size).to be == 1
        expect(logger.at(:error).first[2]).to be(:include?, "t-0 offset 3")
      end
    end
  end

  with "on_error: a callable" do
    it "treats a callable that returns as handled: the offset advances" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 6})
        handled = []
        on_error = ->(error, message) {handled << [error.message, message.offset]}
        processor = pt_processor(broker, commit: :message, on_error: on_error)
        task = pt_start(processor) {|m| raise "bad #{m.offset}" if m.offset.odd?}
        expect(ct_until {committed(coordinator) == 6}).to be == true
        processor.stop
        task.wait
        expect(handled).to be == [["bad 1", 1], ["bad 3", 3], ["bad 5", 5]]
      end
    end

    it "treats a callable that raises as unhandled: the original error is raised, the offset is not committed" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 6})
        original = KeyError.new("original")
        on_error = ->(error, _message) {raise "handler of the handler broke" if error.is_a?(KeyError)}
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, on_error: on_error, logger: PtLogger.new)
        task = pt_start(processor) {|m| raise original if m.offset == 2}
        expect(task.wait).to be_equal(original)
        expect(committed(coordinator)).to be == 2
      end
    end

    it "re-raising the same error from the callable is unhandled too (the rescue_from pattern)" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 4})
        processor = pt_processor(broker, commit: :message, on_error: ->(error, _m) {raise error}, logger: PtLogger.new)
        task = pt_start(processor) {|m| raise TypeError, "nope" if m.offset == 1}
        expect(task.wait).to be_a(TypeError)
        expect(committed(coordinator)).to be == 1
      end
    end
  end

  it "fails the processor, after a graceful drain, when the final commit fails with a broker error" do
    gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
      pt_fill(broker, {0 => 3})
      processor = pt_processor(broker, commit: :batch, commit_interval: 60, api_timeout: 0.3, logger: PtLogger.new)
      task = pt_start(processor) {|_m| nil}
      expect(ct_until {processor.stats.processed == 3}).to be == true
      coordinator.fail(8, 29, times: 10) # GROUP_AUTHORIZATION_FAILED: not retriable
      processor.stop
      error = task.wait
      expect(error).to be_a(Async::Kafka::KafkaError)
      expect(processor.consumer.closed?).to be == true
    end
  end

  it "drops a commit the group refuses and keeps going (CommitFailedError is not fatal)" do
    gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
      pt_fill(broker, {0 => 4})
      logger = PtLogger.new
      processor = pt_processor(broker, commit: :message, logger: logger)
      coordinator.fail(8, 22, times: 1) # ILLEGAL_GENERATION on the first commit
      task = pt_start(processor) {|_m| sleep 0.01}
      expect(ct_until(5) {processor.stats.stale_commits >= 1}).to be == true
      # the refusal also drops the membership: the group redelivers what was not committed, so nothing is lost
      expect(ct_until(5) {pt_offsets(coordinator)[["t", 0]] == 4}).to be == true
      processor.stop
      stats = task.wait
      expect(stats).to be_a(Async::Kafka::ProcessorStats)
      expect(stats.processed).to be >= 4
      expect(logger.at(:warn).any? {|l| l[2].to_s.include?("dropping a commit")}).to be == true
    end
  end

  describe "cancelled handlers and lost partitions (review round 3)" do
    it "does not commit a handler cancelled by shutdown_timeout whose ensure raised (on_error: :skip)" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 3})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, shutdown_timeout: 0.2, on_error: :skip)
        handler = lambda do |m|
          next unless m.offset == 1
          begin
            sleep 30
          ensure
            raise ArgumentError, "cleanup failed" # replaces the cancellation
          end
        end
        task = pt_start(processor, &handler)
        expect(ct_until {processor.stats.processed == 1 && processor.stats.in_flight == 1}).to be == true
        processor.stop
        task.wait
        expect(processor.stats.skipped).to be == 0
        expect(pt_offsets(coordinator)[["t", 0]]).to be == 1 # offset 1 never completed
      end
    end

    it "does not commit a handler cancelled by shutdown_timeout that swallows the cancellation and returns" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 3})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, shutdown_timeout: 0.2)
        task = pt_start(processor) do |m|
          next unless m.offset == 1
          begin
            sleep 30
          rescue Async::Cancel
            nil
          end
        end
        expect(ct_until {processor.stats.processed == 1 && processor.stats.in_flight == 1}).to be == true
        processor.stop
        task.wait
        expect(pt_offsets(coordinator)[["t", 0]]).to be == 1
      end
    end

    it "records no skipped count when the partition was lost while a callable on_error ran (cancellation swallowed)" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 1})
        entered = false
        on_error = lambda do |_e, _m|
          entered = true
          begin
            sleep 30
          rescue Async::Cancel
            nil
          end
        end
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, on_error: on_error)
        task = pt_start(processor) {|_m| raise "boom"}
        expect(ct_until {entered}).to be == true
        processor.send(:on_lost, [TP["t", 0]])
        expect(ct_until {processor.stats.in_flight.zero?}).to be == true
        expect(processor.stats.skipped).to be == 0
        processor.stop
        task.wait
      end
    end

    # A callable on_error that shutdown_timeout cancels: whatever the callback reports afterwards is void.
    def stop_during_on_error(on_error_body)
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 3})
        entered = false
        on_error = lambda do |e, m|
          entered = true
          on_error_body.call(e, m)
        end
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, shutdown_timeout: 0.1, on_error: on_error)
        task = pt_start(processor) {|m| raise ArgumentError, "boom" if m.offset == 1}
        expect(ct_until {entered}).to be == true
        processor.stop
        result = task.wait
        yield processor, coordinator, result
      end
    end

    it "records no skipped count when shutdown_timeout cancels a callable on_error that swallows the cancellation" do
      swallow = lambda do |_e, _m|
        sleep 30
      rescue Exception # rubocop:disable Lint/RescueException
        nil
      end
      stop_during_on_error(swallow) do |processor, coordinator, _result|
        expect(processor.stats.skipped).to be == 0
        expect(processor.stats.failed).to be == 0
        expect(pt_offsets(coordinator)[["t", 0]]).to be == 1 # offset 1 never completed
      end
    end

    it "does not fail the processor when the cleanup of a callable on_error cancelled by shutdown_timeout raises" do
      broken_cleanup = lambda do |_e, _m|
        sleep 30
      ensure
        raise IOError, "cleanup failed"
      end
      stop_during_on_error(broken_cleanup) do |processor, coordinator, result|
        expect(processor.stats.failed).to be == 0
        expect(processor.stats.skipped).to be == 0
        expect(result).to be_a(Async::Kafka::ProcessorStats) # an ordinary shutdown, not a failure
        expect(pt_offsets(coordinator)[["t", 0]]).to be == 1
      end
    end

    it "does not stop the processor when on_error raises after the partition was lost" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 1})
        entered = false
        on_error = lambda do |_e, _m|
          entered = true
          begin
            sleep 30
          rescue Async::Cancel
            raise IOError, "cleanup failed while cancelled"
          end
        end
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, on_error: on_error)
        task = pt_start(processor) {|_m| raise "boom"}
        expect(ct_until {entered}).to be == true
        processor.send(:on_lost, [TP["t", 0]])
        expect(ct_until {processor.stats.in_flight.zero?}).to be == true
        expect(processor.stats.failed).to be == 0
        expect(processor.stopped?).to be == false # a lost partition's failure must not stop the healthy ones
        processor.stop
        task.wait
      end
    end
  end
end
