# frozen_string_literal: true

require_relative "processing_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Processor: commits" do
  def committed(coordinator, partition = 0) = pt_offsets(coordinator)[["t", partition]]

  def offsets_committed_for(events, partition = 0)
    pt_commits(events).flat_map(&:last).select {|(_, p, _)| p == partition}.map(&:last)
  end

  with "commit: :batch" do
    it "commits when the interval has passed, not before" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 10})
        processor = pt_processor(broker, commit: :batch, commit_interval: 0.4, commit_threshold: 1000)
        started = PT_NOW.call
        task = pt_start(processor) {|_m| nil}
        expect(ct_until {processor.stats.processed == 10}).to be == true
        sleep 0.15
        expect(pt_commits(events)).to be == []
        expect(processor.watermarks).to be == {TP["t", 0] => 10}
        expect(ct_until(2) {committed(coordinator) == 10}).to be == true
        expect(PT_NOW.call - started).to be >= 0.39
        expect(pt_commits(events).size).to be == 1
        processor.stop
        task.wait
      end
    end

    it "commits when the threshold is reached, before the interval" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 13})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, commit_threshold: 5)
        task = pt_start(processor) {|_m| nil}
        expect(ct_until {processor.stats.processed == 13}).to be == true
        expect(ct_until {committed(coordinator).to_i >= 5}).to be == true
        sleep 0.1
        # whatever the scheduling: the first commit comes at the first threshold crossing (5, 10, or a commit that
        # coalesced everything resolved meanwhile, up to 13), never earlier and never at the 60s interval
        expect(offsets_committed_for(events).all? {|o| o >= 5}).to be == true
        expect(committed(coordinator)).to be <= 13
        processor.stop
        task.wait
        expect(committed(coordinator)).to be == 13
      end
    end

    it "commits everything resolved so far in one coalesced commit when the first threshold commit is slow" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 13})
        first = true
        original = coordinator.method(:offset_commit)
        coordinator.define_singleton_method(:offset_commit) do |request|
          if first
            first = false
            sleep 0.2 # the first commit (5) stays in flight while the other messages are processed
          end
          original.call(request)
        end
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, commit_threshold: 5)
        task = pt_start(processor) {|_m| nil}
        expect(ct_until {processor.stats.processed == 13}).to be == true
        expect(ct_until(3) {committed(coordinator) == 13}).to be == true # before any shutdown commit
        expect(offsets_committed_for(events).all? {|o| o >= 5}).to be == true
        processor.stop
        task.wait
        expect(committed(coordinator)).to be == 13
      end
    end

    it "always commits on shutdown, before it leaves the group" do
      gt_run(topics: {"t" => 2}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 7, 1 => 4})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60)
        task = pt_start(processor) {|_m| nil}
        expect(ct_until {processor.stats.processed == 11}).to be == true
        expect(pt_commits(events)).to be == []
        processor.stop
        stats = task.wait
        expect(stats.committed_offsets).to be == {TP["t", 0] => 7, TP["t", 1] => 4}
        expect(pt_offsets(coordinator)).to be == {["t", 0] => 7, ["t", 1] => 4}
        expect(events.index {|e| e[0] == :commit}).to be < events.index {|e| e[0] == :leave}
        expect(processor.consumer.closed?).to be == true
        expect(processor.finished?).to be == true
      end
    end

    it "commits what is done after a handler error, below the failed message" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 10})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60)
        task = pt_start(processor) {|m| raise ArgumentError, "bad" if m.offset == 6}
        error = task.wait
        expect(error).to be_a(ArgumentError)
        expect(committed(coordinator)).to be == 6
      end
    end
  end

  with "commit: :message" do
    it "commits after every completed message, never waiting on a timer" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 6})
        processor = pt_processor(broker, commit: :message, commit_interval: 60, commit_threshold: 1000)
        task = pt_start(processor) {|_m| sleep 0.03}
        expect(ct_until {committed(coordinator) == 6}).to be == true
        expect(offsets_committed_for(events)).to be == [1, 2, 3, 4, 5, 6]
        processor.stop
        task.wait
      end
    end

    it "coalesces commits while one is in flight: latest watermark wins, one request at a time" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 40})
        coordinator.delay(8, 0.1, times: 3)
        processor = pt_processor(broker, commit: :message)
        task = pt_start(processor) {|_m| sleep 0.002}
        expect(ct_until(5) {committed(coordinator) == 40}).to be == true
        commits = offsets_committed_for(events)
        expect(commits.size).to be < 40
        expect(commits).to be == commits.sort
        expect(commits.uniq).to be == commits
        processor.stop
        task.wait
        # The broker logs a request when it receives it, the processor counts it when the answer arrives: compare
        # only once the shutdown (which waits for the commit in flight) is over.
        expect(processor.stats.commits).to be == offsets_committed_for(events).size
      end
    end

    it "advances only to the contiguous watermark with ordering: :key" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 8}, key: ->(_p, i) {"k#{i % 2}"})
        gate = Async::Condition.new
        open = false
        # key k0 (even offsets) is stuck at offset 2; odd offsets finish at once
        handler = lambda do |m|
          gate.wait until open if m.offset == 2
        end
        processor = pt_processor(broker, commit: :message, ordering: :key)
        task = pt_start(processor, &handler)
        expect(ct_until {committed(coordinator) == 2}).to be == true
        sleep 0.15
        expect(offsets_committed_for(events).max).to be == 2
        open = true
        gate.signal
        expect(ct_until {committed(coordinator) == 8}).to be == true
        processor.stop
        task.wait
      end
    end
  end

  it "commit_now commits every watermark immediately" do
    gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
      pt_fill(broker, {0 => 5})
      processor = pt_processor(broker, commit: :batch, commit_interval: 60)
      task = pt_start(processor) {|_m| nil}
      expect(ct_until {processor.stats.processed == 5}).to be == true
      expect(processor.commit_now).to be == {TP["t", 0] => 5}
      expect(committed(coordinator)).to be == 5
      expect(processor.commit_now).to be == {}
      processor.stop
      task.wait
    end
  end

  describe "rebalances" do
    it "waits for the running handlers of revoked partitions, then commits, before the consumer rejoins" do
      gt_run(topics: {"t" => 2}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 6, 1 => 6})
        processor = pt_processor(broker, "p1", commit: :batch, commit_interval: 60,
          on_revoked: ->(parts) {events << [:user_revoked, "p1", parts.size]})
        handler = lambda do |m|
          events << [:handler_start, m.partition, m.offset]
          sleep 0.25 if m.offset == 2
          events << [:handler_done, m.partition, m.offset]
        end
        task = pt_start(processor, &handler)
        expect(ct_until {events.count {|e| e[0] == :handler_start && e[2] == 2} == 2}).to be == true
        joins_before = events.count {|e| e[0] == :join && e[1] == "p1"}
        other = gt_consumer(broker, "p2")
        gt_subscribe(other, "p2", events)
        # the callback returns first and the rejoin follows: wait for the JoinGroup before comparing positions
        rejoined = -> {events.any? {|e| e[0] == :user_revoked} && events.count {|e| e[0] == :join && e[1] == "p1"} > joins_before}
        expect(ct_until(5) {other.poll(timeout: 0.01); rejoined.call}).to be == true
        done_two = events.each_index.select {|i| events[i][0] == :handler_done && events[i][2] == 2}
        expect(done_two.size).to be == 2
        revoked_at = events.index {|e| e[0] == :user_revoked}
        commit_at = events.index {|e| e[0] == :commit && e[1] == "p1"}
        rejoin_at = events.each_index.select {|i| events[i][0] == :join && events[i][1] == "p1"}.last
        # in-flight handlers finished, then the commit (of everything done so far), then the user callback, then the join
        expect(done_two.max).to be < commit_at
        expect(commit_at).to be < revoked_at
        expect(revoked_at).to be < rejoin_at
        expect(events.count {|e| e[0] == :join && e[1] == "p1"}).to be > joins_before
        first_commit = events[commit_at][2].to_h {|t, p, o| [p, o]}
        expect(first_commit.values.min).to be >= 3 # offsets 0..2 were finished on both partitions
        expect(ct_until(5) {other.poll(timeout: 0.01); other.group_state == :stable && other.assignment.size >= 1}).to be == true
        processor.stop
        task.wait
        other.close
      end
    end

    it "cancels handlers that do not finish within revoke_timeout and commits only what finished" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 4})
        cancelled = []
        processor = pt_processor(broker, "p1", commit: :batch, commit_interval: 60, revoke_timeout: 0.3)
        handler = lambda do |m|
          if m.offset == 2
            begin
              sleep 30
            rescue Async::Cancel
              cancelled << m.offset
              raise
            end
          end
        end
        task = pt_start(processor, &handler)
        expect(ct_until {processor.stats.in_flight == 1 && processor.stats.processed == 2}).to be == true
        other = gt_consumer(broker, "p2")
        gt_subscribe(other, "p2", events)
        expect(ct_until(5) {other.poll(timeout: 0.01); !cancelled.empty?}).to be == true
        expect(ct_until(5) {other.poll(timeout: 0.01); committed(coordinator)}).to be == true
        expect(committed(coordinator)).to be == 2
        processor.stop
        task.wait
        other.close
      end
    end

    it "does not commit when the membership is lost, cancels the running handlers and discards their results" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 4})
        lost = []
        cancelled = []
        processor = pt_processor(broker, "p1", commit: :message, session_timeout: 0.4,
          on_lost: ->(parts) {lost << parts})
        handler = lambda do |m|
          next unless m.offset == 2
          begin
            sleep 30
          rescue Async::Cancel
            cancelled << m.offset
            raise
          end
        end
        task = pt_start(processor, &handler)
        expect(ct_until {processor.stats.processed == 2 && processor.stats.in_flight == 1}).to be == true
        expect(ct_until {committed(coordinator) == 2}).to be == true
        commits_before = pt_commits(events).size
        coordinator.fail(12, 25)
        expect(ct_until(5) {!lost.empty?}).to be == true
        expect(ct_until(2) {!cancelled.empty?}).to be == true
        sleep 0.2
        expect(pt_commits(events).size).to be == commits_before
        expect(committed(coordinator)).to be == 2
        processor.stop
        task.wait
      end
    end
  end

  describe "a commit response that arrives after the partition was reassigned" do
    # late: the response of the commit of 5 is held on the client until the partition was assigned again.
    def late_response_scenario(late:)
      tp = TP["t", 0]
      result = {}
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 5})
        gate = {open: !late, hit: false}
        handler_gate = {open: true}
        assigned = 0
        processor = pt_processor(broker, "p1", commit: :batch, commit_interval: 0.05, on_assigned: ->(_) {assigned += 1})
        task = pt_start(processor) {|_m| sleep 0.01 until handler_gate[:open]}
        sleep 0.001 until processor.consumer.member
        client = processor.consumer.member.instance_variable_get(:@committer).instance_variable_get(:@coordinator)
        original = client.method(:request)
        client.define_singleton_method(:request) do |message, **kw|
          response = original.call(message, **kw)
          if message.is_a?(Async::Kafka::Protocol::Messages::OffsetCommitRequest) && !gate[:open]
            gate[:hit] = true
            sleep 0.01 until gate[:open]
          end
          response
        end
        expect(ct_until(5) {pt_offsets(coordinator)[tp.to_ary] == 5 && (!late || gate[:hit])}).to be == true
        expect(ct_until(5) {processor.committed_offsets[tp] == 5}).to be == true unless late
        coordinator.group("g").offsets[tp.to_ary] = 2 # another member lowered the group's offset
        handler_gate[:open] = false
        processor.consumer.member.lost!(:test)
        expect(ct_until(10) {assigned == 2}).to be == true
        gate[:open] = true # now the late response arrives
        sleep 0.3
        result[:committed_after_assign] = processor.committed_offsets[tp]
        handler_gate[:open] = true # the replay of 2..4 finishes: the watermark is 5 again
        expect(ct_until(5) {processor.watermarks[tp] == 5 || processor.stats.processed >= 8}).to be == true
        sleep 1.0
        result[:broker_before_stop] = pt_offsets(coordinator)[tp.to_ary]
        processor.stop
        task.wait
        result[:broker_after_stop] = pt_offsets(coordinator)[tp.to_ary]
      end
      result
    end

    it "control: a commit that finished before the reassignment, the replayed watermark is committed again" do
      expect(late_response_scenario(late: false)[:broker_after_stop]).to be == 5
    end

    it "does not leave the replayed watermark uncommitted" do
      r = late_response_scenario(late: true)
      expect(r[:committed_after_assign]).to be == nil
      expect(r[:broker_before_stop]).to be == 5
      expect(r[:broker_after_stop]).to be == 5
    end
  end

  describe "shutdown" do
    it "lets slow in-flight handlers finish within shutdown_timeout, then commits them" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 3})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, shutdown_timeout: 2)
        task = pt_start(processor) {|m| sleep 0.3 if m.offset == 1}
        expect(ct_until {processor.stats.in_flight >= 1}).to be == true
        started = PT_NOW.call
        processor.stop
        task.wait
        expect(PT_NOW.call - started).to be >= 0.1
        expect(committed(coordinator)).to be == 2 # offsets 0 and 1 finished; 2 was never started
        expect(processor.stats.processed).to be == 2
      end
    end

    it "cancels handlers still running after shutdown_timeout and commits only the watermark" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 3})
        cancelled = false
        processor = pt_processor(broker, commit: :batch, commit_interval: 60, shutdown_timeout: 0.2)
        handler = lambda do |m|
          next unless m.offset == 1
          begin
            sleep 30
          rescue Async::Cancel
            cancelled = true
            raise
          end
        end
        task = pt_start(processor, &handler)
        expect(ct_until {processor.stats.processed == 1 && processor.stats.in_flight == 1}).to be == true
        processor.stop
        stats = task.wait
        expect(cancelled).to be == true
        expect(committed(coordinator)).to be == 1
        expect(stats.in_flight).to be == 0
      end
    end

    it "can be stopped from inside a handler, and stop is idempotent" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 10})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60)
        task = pt_start(processor) do |m|
          if m.offset == 4
            processor.stop
            processor.stop(wait: true) # ignored inside a handler: it would wait for itself
          end
        end
        stats = task.wait
        expect(stats).to be_a(Async::Kafka::ProcessorStats)
        expect(committed(coordinator)).to be == 5
        processor.stop
        processor.stop(wait: true)
        expect(processor.finished?).to be == true
      end
    end

    it "stop(wait: true) from another task returns after the shutdown" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 3})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60)
        task = pt_start(processor) {|_m| nil}
        expect(ct_until {processor.stats.processed == 3}).to be == true
        processor.stop(wait: true)
        expect(processor.finished?).to be == true
        expect(committed(coordinator)).to be == 3
        task.wait
      end
    end

    it "shuts down gracefully when the task running it is stopped (no zombie fibers, group left)" do
      gt_run(topics: {"t" => 2}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 5, 1 => 5})
        processor = pt_processor(broker, commit: :batch, commit_interval: 60)
        task = Async::Task.current.async {processor.run {|_m| nil}}
        expect(ct_until {processor.stats.processed == 10}).to be == true
        task.stop
        expect(ct_until {processor.finished?}).to be == true
        expect(pt_offsets(coordinator)).to be == {["t", 0] => 5, ["t", 1] => 5}
        expect(events.map(&:first)).to be(:include?, :leave)
        expect(ct_until {broker.open_connections == 0}).to be == true
        expect(coordinator.group("g").members.size).to be == 0
      end
    end
  end

  with "reassignment" do
    it "commits a watermark it reaches again after another owner lowered the group's committed offset" do
      gt_run(topics: {"t" => 2}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 5, 1 => 5})
        processor = pt_processor(broker, "p1", commit: :batch, commit_interval: 0.05)
        processed = []
        task = pt_start(processor) {|m| processed << [m.partition, m.offset]}
        expect(ct_until(5) {pt_offsets(coordinator)[["t", 0]] == 5 && pt_offsets(coordinator)[["t", 1]] == 5}).to be == true
        other = gt_consumer(broker, "p2")
        gt_subscribe(other, "p2", events)
        expect(gt_stable(other)).to be == true
        tp = other.assignment.first
        expect(tp).not.to be_nil
        other.commit({tp => 2}, sync: true) # lowers what the group has for a partition p1 gave up
        expect(pt_offsets(coordinator)[tp.to_ary]).to be == 2
        processed.clear
        other.close(commit: false)
        # p1 regains the partition, resumes at 2 and finishes 2..4 again: 5 is committed again, though p1 had
        # committed 5 before
        expect(ct_until(8) {pt_offsets(coordinator)[tp.to_ary] == 5}).to be == true
        expect(processed.count {|p, _| p == tp.partition}).to be >= 3
        processor.stop
        task.wait
        expect(pt_offsets(coordinator)[tp.to_ary]).to be == 5
      end
    end
  end
end
