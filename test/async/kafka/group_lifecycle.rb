# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer groups: heartbeat, faults and closing" do
  def settle(consumers, seconds: 5, count: 6)
    ct_until(seconds) do
      consumers.each {|c| c.poll(timeout: 0.01)}
      consumers.all? {|c| c.group_state == :stable} && consumers.map(&:generation).uniq.size == 1 &&
        consumers.sum {|c| c.assignment.size} == count
    end
  end

  def count(events, kind, name = nil) = events.count {|e| e[0] == kind && (name.nil? || e[1] == name)}

  describe "heartbeat" do
    it "keeps the session alive while poll is not called at all" do
      gt_run do |broker, coordinator, events|
        session = 1.0
        consumer = gt_consumer(broker, "c1", session_timeout: session, max_poll_interval: nil)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        before = broker.requests_for(12).size
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        # No poll from here on. Waiting for the heartbeats themselves (not a fixed sleep and a count) keeps this
        # independent of a stalled reactor (a loaded runner), which would delay them all; the wait outlasts the
        # session timeout, so only the heartbeats can have kept the member in the group.
        enough = ct_until(20) {broker.requests_for(12).size - before >= 30 && Process.clock_gettime(Process::CLOCK_MONOTONIC) - started > session * 1.2}
        expect(enough).to be == true
        expect(consumer.generation).to be == 1
        expect(consumer.group_state).to be == :stable
        expect(coordinator.group("g").members.size).to be == 1
        expect(count(events, :revoked) + count(events, :lost)).to be == 0
        consumer.close
      end
    end

    it "keeps the session alive while a handler works for longer than session_timeout" do
      gt_run do |broker, coordinator, events|
        6.times {|p| gt_append(broker, "t", p, %w[a])}
        consumer = gt_consumer(broker, "c1", session_timeout: 0.25, max_poll_interval: nil)
        gt_subscribe(consumer, "c1", events)
        records = ct_collect(consumer, 6)
        expect(records.size).to be == 6
        sleep 0.7 # the "handler"
        expect(coordinator.group("g").members.size).to be == 1
        expect(count(events, :expired)).to be == 0
        consumer.poll(timeout: 0.1)
        expect(consumer.generation).to be == 1
        expect(consumer.assignment.size).to be == 6
        consumer.close
      end
    end

    it "stops heartbeating when the consumer is closed" do
      gt_run do |broker, _coordinator, events|
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        sleep 0.2
        consumer.close
        count = broker.requests_for(12).size
        sleep 0.3
        expect(broker.requests_for(12).size).to be == count
      end
    end

    it "treats a membership error from a heartbeat as lost: on_lost, no commit, rejoin with an empty member id" do
      gt_run do |broker, coordinator, events|
        6.times {|p| gt_append(broker, "t", p, %w[a b])}
        consumer = gt_consumer(broker, "c1", auto_commit_interval: 60, session_timeout: 0.4)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 12).size).to be == 12
        old_id = consumer.member_id
        coordinator.fail(12, 25)
        ok = ct_until(5) do
          consumer.poll(timeout: 0.01)
          consumer.generation == 2 && consumer.group_state == :stable && !consumer.assignment.empty?
        end
        expect(ok).to be == true
        expect(count(events, :lost, "c1")).to be == 1
        expect(events.find {|e| e[0] == :lost}[2].size).to be == 6
        expect(count(events, :revoked)).to be == 0
        expect(count(events, :commit)).to be == 0
        ids = broker.requests_for(11).map {|r| r.message.member_id}
        expect(ids.count("")).to be == 2 # the first join and the one after the loss, each answered with MEMBER_ID_REQUIRED
        expect(consumer.member_id).not.to be == old_id
        consumer.close
      end
    end

    it "treats ILLEGAL_GENERATION from a heartbeat as lost as well" do
      gt_run do |broker, coordinator, events|
        consumer = gt_consumer(broker, "c1", session_timeout: 0.4)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        coordinator.fail(12, 22)
        expect(ct_until(5) {consumer.poll(timeout: 0.01); count(events, :lost) == 1 && consumer.group_state == :stable}).to be == true
        consumer.close
      end
    end

    it "treats a coordinator that does not answer heartbeats for session_timeout as lost" do
      gt_run do |broker, coordinator, events|
        consumer = gt_consumer(broker, "c1", session_timeout: 0.3)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        coordinator.fail(12, 14, times: 10_000)
        expect(ct_until(5) {consumer.poll(timeout: 0.01); count(events, :lost) == 1}).to be == true
        coordinator.clear_faults
        expect(ct_until(5) {consumer.poll(timeout: 0.01); consumer.group_state == :stable && !consumer.assignment.empty?}).to be == true
        consumer.close
      end
    end
  end

  describe "heartbeat and the session deadline" do
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    it "reports the lost session near session_timeout when the coordinator lookup stalls" do
      gt_run do |broker, coordinator, events, _task|
        consumer = gt_consumer(broker, "c1", session_timeout: 0.3, request_timeout_overhead: 1)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        coordinator.delay(10, 5.0, times: 1) # the coordinator lookup stalls ...
        coordinator.disconnect(12, times: 1) # ... after a heartbeat lost its connection (coordinator forgotten)
        started = now
        expect(ct_until(5) {consumer.poll(timeout: 0.01); events.count {|e| e[0] == :lost} == 1}).to be == true
        expect(now - started).to be < 0.7
        consumer.close
      end
    end
  end

  describe "a fatal error while the join completes" do
    it "keeps the member :failed and does not run on_assigned" do
      gt_run do |broker, coordinator, events, _task|
        consumer = gt_consumer(broker, "c1", group_instance_id: "inst-1")
        gt_subscribe(consumer, "c1", events)
        coordinator.delay(9, 0.5, times: 1) # the OffsetFetch of the join completion
        expect(ct_until {coordinator.request_count(9) >= 1 && consumer.group_state == :syncing}).to be == true
        consumer.member.fatal!(Async::Kafka::Errors.exception_for(82, "fenced while joining")) # what a heartbeat does
        expect(consumer.group_state).to be == :failed
        expect(ct_until(1.5) {consumer.group_state != :failed}).to be == false
        expect(events.count {|e| e[0] == :assigned}).to be == 0
        expect(ct_outcome {consumer.poll(timeout: 0.01)}).to be_a(CK::ConsumerFatalError)
        consumer.close
      end
    end
  end

  describe "coordinator trouble" do
    it "looks the coordinator up again when it moves to another broker, without a rebalance" do
      gt_run do |broker, coordinator, events, task|
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        other = FakeBroker.new(node_id: 2, directory: broker.directory).start(task)
        coordinator.add_broker(other)
        lookups = coordinator.request_count(10)
        coordinator.move_to(other)
        expect(ct_until(5) {other.requests_for(12).size >= 2}).to be == true
        expect(coordinator.request_count(10)).to be > lookups
        expect(consumer.generation).to be == 1
        expect(count(events, :lost) + count(events, :revoked)).to be == 0
        # commits go to the new coordinator too
        consumer.commit({TP["t", 0] => 1})
        expect(other.requests_for(8).size).to be == 1
        consumer.close
        other.stop
      end
    end

    it "retries the join through COORDINATOR_NOT_AVAILABLE, LOAD_IN_PROGRESS and a dropped connection" do
      gt_run do |broker, coordinator, events|
        coordinator.fail(10, 15)
        coordinator.fail(11, 14)
        coordinator.fail(11, 16)
        coordinator.disconnect(11)
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer, seconds: 8)).to be == true
        expect(consumer.generation).to be == 1
        expect(coordinator.request_count(10)).to be >= 3
        consumer.close
      end
    end

    it "rejoins when the broker answers REBALANCE_IN_PROGRESS to SyncGroup, and when the generation is stale" do
      gt_run do |broker, coordinator, events|
        coordinator.fail(14, 27)
        coordinator.fail(14, 22)
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer, seconds: 8)).to be == true
        expect(coordinator.request_count(14)).to be == 3
        consumer.close
      end
    end

    it "looks the coordinator up only once for many callers" do
      gt_run do |broker, coordinator, events|
        consumer = gt_consumer(broker, "c1", enable_auto_commit: false)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        group = consumer.coordinator
        group.invalidate!
        lookups = coordinator.request_count(10)
        coordinator.delay(10, 0.1)
        Async::Task.current.then do |task|
          fibers = 5.times.map {task.async {group.ensure!}}
          fibers.each(&:wait)
        end
        expect(coordinator.request_count(10) - lookups).to be == 1
        consumer.close
      end
    end
  end

  describe "fatal errors" do
    it "fails poll when another consumer takes over the static instance id" do
      gt_run do |broker, _coordinator, events|
        first = gt_consumer(broker, "first", group_instance_id: "inst")
        gt_subscribe(first, "first", events)
        expect(gt_stable(first)).to be == true
        second = gt_consumer(broker, "second", group_instance_id: "inst")
        gt_subscribe(second, "second", events)
        error = ct_outcome {40.times {first.poll(timeout: 0.1)}}
        expect(error).to be_a(CK::ConsumerFatalError)
        expect(error.message).to be(:include?, "\"inst\"")
        expect(error.message).to be(:include?, "\"g\"")
        expect(error.message).to be(:include?, "fenced")
        expect(error.cause).to be_a(CK::Errors::FencedInstanceId)
        expect(ct_outcome {first.poll(timeout: 0)}).to be_a(CK::ConsumerFatalError)
        first.close # already reported by poll
        expect(gt_stable(second, seconds: 5)).to be == true
        second.close
      end
    end

    it "reports a fatal group error from close when poll never did" do
      gt_run do |broker, coordinator, events|
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        coordinator.fail(12, 82)
        expect(ct_until {consumer.group_state == :failed}).to be == true
        error = ct_outcome {consumer.close}
        expect(error).to be_a(CK::ConsumerFatalError)
        expect(ct_outcome {consumer.close}).to be == consumer # reported once
      end
    end

    it "fails when the members share no assignor, naming the assignors" do
      gt_run do |broker, coordinator, events|
        coordinator.fail(11, 23)
        consumer = gt_consumer(broker, "c1", partition_assignors: [:roundrobin])
        gt_subscribe(consumer, "c1", events)
        error = ct_outcome {30.times {consumer.poll(timeout: 0.1)}}
        expect(error).to be_a(CK::ConsumerFatalError)
        expect(error.message).to be(:include?, "roundrobin")
        expect(error.message).to be(:include?, "\"g\"")
        consumer.close
      end
    end

    it "fails on an authorization error instead of retrying forever" do
      gt_run do |broker, coordinator, events|
        coordinator.fail(11, 30)
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events)
        error = ct_outcome {30.times {consumer.poll(timeout: 0.1)}}
        expect(error).to be_a(CK::ConsumerFatalError)
        expect(error.cause).to be_a(CK::Errors::GroupAuthorizationFailed)
        expect(coordinator.request_count(11)).to be == 1
        consumer.close
      end
    end
  end

  describe "callbacks" do
    it "survives exceptions in callbacks" do
      gt_run do |broker, _coordinator, events|
        gt_append(broker, "t", 0, %w[a])
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events, on_assigned: ->(_) {raise "boom"}, on_revoked: ->(_) {raise "bang"})
        expect(ct_collect(consumer, 1).size).to be == 1
        other = gt_consumer(broker, "c2")
        gt_subscribe(other, "c2", events)
        expect(settle([consumer, other])).to be == true
        [consumer, other].each(&:close)
      end
    end

    it "bounds a slow on_revoked by rebalance_timeout" do
      gt_run do |broker, _coordinator, events|
        c1 = gt_consumer(broker, "c1", rebalance_timeout: 0.4, max_poll_interval: nil)
        gt_subscribe(c1, "c1", events, on_revoked: ->(_) {sleep 30})
        expect(gt_stable(c1, count: 6)).to be == true
        c2 = gt_consumer(broker, "c2", rebalance_timeout: 0.4, max_poll_interval: nil)
        gt_subscribe(c2, "c2", events)
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        expect(settle([c1, c2], seconds: 6)).to be == true
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 4
        [c1, c2].each(&:close)
      end
    end

    it "runs on_assigned with positions known and before fetching starts" do
      gt_run do |broker, coordinator, events|
        gt_append(broker, "t", 0, %w[a b c])
        coordinator.group("g").offsets[["t", 0]] = 1
        seen = []
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events, on_assigned: lambda do |parts|
          seen << consumer.position(TP["t", 0])
          consumer.seek(TP["t", 0], 2)
          seen << parts.size
        end)
        records = ct_collect(consumer, 1)
        expect(seen).to be == [1, 6]
        expect(records.map(&:offset)).to be == [2]
        consumer.close
      end
    end
  end

  describe "poll" do
    it "returns early with [] when the assignment changes" do
      gt_run do |broker, _coordinator, events, task|
        c1 = gt_consumer(broker, "c1")
        gt_subscribe(c1, "c1", events)
        expect(gt_stable(c1, count: 6)).to be == true
        c2 = gt_consumer(broker, "c2")
        task.async do
          sleep 0.2
          gt_subscribe(c2, "c2", events)
        end
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        records = c1.poll(timeout: 10)
        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
        expect(records).to be == []
        expect(elapsed).to be < 3
        expect(settle([c1, c2])).to be == true
        [c1, c2].each(&:close)
      end
    end

    it "does not return records of revoked partitions after a rebalance" do
      gt_run do |broker, _coordinator, events|
        6.times {|p| gt_append(broker, "t", p, Array.new(50) {|i| "v#{i}"})}
        c1 = gt_consumer(broker, "c1")
        gt_subscribe(c1, "c1", events)
        first = ct_collect(c1, 1, max_records: 1)
        expect(first.size).to be == 1
        c2 = gt_consumer(broker, "c2")
        gt_subscribe(c2, "c2", events)
        expect(settle([c1, c2])).to be == true
        revoked = c1.assignment
        later = ct_collect(c1, 10, seconds: 0.3)
        expect(later.map(&:partition).uniq.all? {|p| revoked.include?(["t", p])}).to be == true
        [c1, c2].each(&:close)
      end
    end
  end

  describe "unsubscribe" do
    it "runs on_revoked, commits, leaves and leaves the consumer usable (dynamic member)" do
      gt_run(topics: {"t" => 6, "u" => 2}) do |broker, coordinator, events|
        6.times {|p| gt_append(broker, "t", p, %w[a b])}
        consumer = gt_consumer(broker, "c1", auto_commit_interval: 60)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 12).size).to be == 12
        events.clear
        expect(consumer.unsubscribe).to be == consumer
        expect(events.map(&:first)).to be == %i[revoked commit leave]
        expect(coordinator.group("g").offsets.values.uniq).to be == [2]
        expect(coordinator.group("g").members).to be == {}
        expect(consumer.assignment).to be == []
        expect(consumer.generation).to be == -1
        expect(consumer.member_id).to be_nil
        expect(consumer.group_state).to be == :unjoined
        expect(consumer.poll(timeout: 0.05)).to be == []
        consumer.unsubscribe # idempotent
        expect(events.count {|e| e[0] == :leave}).to be == 1
        # subscribe again, then assign instead
        gt_subscribe(consumer, "c1", events, ["u"])
        expect(gt_stable(consumer, count: 2)).to be == true
        consumer.unsubscribe
        consumer.assign([TP["t", 0]])
        gt_append(broker, "t", 0, %w[c])
        expect(ct_collect(consumer, 3).map(&:value)).to be == %w[a b c] # a fresh assignment starts at auto_offset_reset
        consumer.close
      end
    end

    it "does not send LeaveGroup for a static member unless leave_on_close is true" do
      gt_run do |broker, coordinator, events|
        gt_append(broker, "t", 0, %w[a])
        a = gt_consumer(broker, "a", group_instance_id: "i1", enable_auto_commit: false, session_timeout: 0.3)
        gt_subscribe(a, "a", events)
        expect(ct_collect(a, 1).size).to be == 1
        a.unsubscribe
        expect(count(events, :leave)).to be == 0
        expect(count(events, :revoked)).to be == 1
        expect(count(events, :commit)).to be == 0 # no auto-commit
        expect(coordinator.group("g").members.size).to be == 1 # still registered under its instance id
        a.close

        b = gt_consumer(broker, "b", group_instance_id: "i2", leave_on_close: true)
        gt_subscribe(b, "b", events)
        expect(gt_stable(b)).to be == true
        b.unsubscribe
        expect(count(events, :leave, "b")).to be == 1
        b.close
      end
    end

    it "drops a manual assignment (with and without a group id) and works from a poll loop" do
      gt_run do |broker, _coordinator, _events, task|
        gt_append(broker, "t", 0, %w[a b])
        consumer = gt_consumer(broker, "m", enable_auto_commit: false)
        consumer.assign([TP["t", 0]])
        expect(ct_collect(consumer, 2).size).to be == 2
        poller = task.async {consumer.poll(timeout: 5)}
        sleep 0.05
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        consumer.unsubscribe
        expect(poller.wait).to be == []
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 2
        expect(consumer.assignment).to be == []
        consumer.subscribe(["t"])
        expect(gt_stable(consumer, count: 6)).to be == true
        consumer.close

        plain = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
        plain.assign([TP["t", 0]])
        plain.unsubscribe
        expect(plain.assignment).to be == []
        plain.assign([TP["t", 1]])
        plain.close
      end
    end

    it "refuses to run inside a rebalance callback" do
      gt_run do |broker, _coordinator, events|
        outcome = nil
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events, on_assigned: ->(_) {outcome = ct_outcome {consumer.unsubscribe}})
        expect(ct_until {outcome}).to be_truthy
        expect(outcome).to be_a(CK::StateError)
        consumer.close
      end
    end
  end

  describe "max_poll_interval" do
    let(:clock) do
      Class.new do
        def initialize = @t = 1000.0
        def call = @t
        def advance(seconds) = @t += seconds
      end.new
    end

    it "leaves the group when poll is not called for max_poll_interval, and rejoins on the next poll" do
      gt_run do |broker, coordinator, events|
        gt_append(broker, "t", 0, %w[a])
        consumer = gt_consumer(broker, "c1", clock: clock, max_poll_interval: 10, auto_commit_interval: 1000)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 1).size).to be == 1
        clock.advance(6)
        consumer.poll(timeout: 0)
        clock.advance(6)
        consumer.member.wake
        sleep 0.1
        expect(consumer.group_state).to be == :stable # polled 6s ago only
        clock.advance(11)
        consumer.member.wake
        expect(ct_until {consumer.group_state == :unjoined}).to be == true
        expect(consumer.assignment).to be == []
        expect(count(events, :revoked, "c1")).to be == 1
        expect(events.index {|e| e[0] == :commit}).to be < events.index {|e| e[0] == :leave}
        expect(coordinator.group("g").members.size).to be == 0
        expect(consumer.generation).to be == -1
        sleep 0.2
        expect(count(events, :join, "c1")).to be == 2 # the initial two (MEMBER_ID_REQUIRED round trip), no rejoin yet
        expect(ct_until(5) {consumer.poll(timeout: 0.01); consumer.group_state == :stable && consumer.assignment.size == 6}).to be == true
        expect(coordinator.group("g").members.size).to be == 1
        consumer.close
      end
    end
  end

  describe "static membership" do
    it "keeps assignment and generation when a member restarts within the session timeout" do
      gt_run do |broker, coordinator, events|
        a = gt_consumer(broker, "a", group_instance_id: "i1", session_timeout: 5)
        b = gt_consumer(broker, "b", group_instance_id: "i2", session_timeout: 5)
        [a, b].each_with_index {|c, i| gt_subscribe(c, %w[a b][i], events)}
        expect(settle([a, b])).to be == true
        generation = a.generation
        follower, name, instance = a.group_leader? ? [b, "b", "i2"] : [a, "a", "i1"]
        assignment = follower.assignment.sort
        old_member_id = follower.member_id
        follower.close
        expect(count(events, :leave, name)).to be == 0 # static members do not leave on close
        expect(coordinator.group("g").members.size).to be == 2
        restarted = gt_consumer(broker, name, group_instance_id: instance, session_timeout: 5)
        gt_subscribe(restarted, name, events)
        ok = ct_until(5) do
          [a, b].reject {|c| c.equal?(follower)}.each {|c| c.poll(timeout: 0.01)}
          restarted.poll(timeout: 0.01)
          restarted.group_state == :stable && !restarted.assignment.empty?
        end
        expect(ok).to be == true
        expect(restarted.generation).to be == generation
        expect(coordinator.generation("g")).to be == generation
        expect(restarted.assignment.sort).to be == assignment
        expect(restarted.member_id).not.to be == old_member_id
        expect(events.find {|e| e[0] == :static_rejoin}[2..]).to be == [true, :stable]
        expect(count(events, :lost)).to be == 0
        expect(restarted.group_state).to be == :stable
        [a, b].reject {|c| c.equal?(follower)}.each(&:close)
        restarted.close
      end
    end

    it "sends the instance id in JoinGroup, SyncGroup, Heartbeat, LeaveGroup and OffsetCommit" do
      gt_run do |broker, _coordinator, events|
        consumer = gt_consumer(broker, "c1", group_instance_id: "inst-1", leave_on_close: true)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        expect(ct_until {broker.requests_for(12).size >= 1}).to be == true
        consumer.commit({TP["t", 0] => 1})
        consumer.close
        [11, 14, 12, 13, 8].each do |api|
          request = broker.requests_for(api).last.message
          id = api == 13 ? request.members.first.group_instance_id : request.group_instance_id
          expect([api, id]).to be == [api, "inst-1"]
        end
        expect(count(events, :leave, "c1")).to be == 1
      end
    end
  end

  describe "callback chosen on close and unsubscribe" do
    def callback_kinds(events) = events.map(&:first).select {|k| %i[revoked lost].include?(k)}

    it "runs on_revoked when a healthy member closes" do
      gt_run(topics: {"t" => 1}) do |broker, _c, events, _task|
        consumer = gt_consumer(broker, "c1", session_timeout: 0.3)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer, count: 1)).to be == true
        consumer.close
        expect(callback_kinds(events)).to be == [:revoked]
      end
    end

    it "runs on_lost when the fiber itself noticed the lost membership" do
      gt_run(topics: {"t" => 1}) do |broker, _c, events, _task|
        consumer = gt_consumer(broker, "c1", session_timeout: 0.3)
        begin
          gt_subscribe(consumer, "c1", events)
          expect(gt_stable(consumer, count: 1)).to be == true
          consumer.member.lost!(:test)
          expect(ct_until(3) {consumer.poll(timeout: 0.01); callback_kinds(events).include?(:lost)}).to be == true
          expect(callback_kinds(events)).to be == [:lost]
        ensure
          consumer.close
        end
      end
    end

    it "runs on_lost, not on_revoked, when closed right after the membership was lost" do
      gt_run(topics: {"t" => 1}) do |broker, _c, events, _task|
        consumer = gt_consumer(broker, "c1", session_timeout: 0.3)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer, count: 1)).to be == true
        expect(ct_until {consumer.member.state == :stable}).to be == true
        consumer.member.lost!(:test)
        consumer.close
        expect(callback_kinds(events)).to be == [:lost]
      end
    end

    it "runs on_lost, not on_revoked, when unsubscribed right after the membership was lost" do
      gt_run(topics: {"t" => 1}) do |broker, _c, events, _task|
        consumer = gt_consumer(broker, "c1", session_timeout: 0.3)
        begin
          gt_subscribe(consumer, "c1", events)
          expect(gt_stable(consumer, count: 1)).to be == true
          consumer.member.lost!(:test)
          consumer.unsubscribe
          expect(callback_kinds(events)).to be == [:lost]
        ensure
          consumer.close
        end
      end
    end
  end

  describe "close" do
    it "commits, runs on_revoked and leaves the group (dynamic member)" do
      gt_run do |broker, coordinator, events|
        6.times {|p| gt_append(broker, "t", p, %w[a b])}
        consumer = gt_consumer(broker, "c1", auto_commit_interval: 60)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 12).size).to be == 12
        events.clear
        consumer.close
        kinds = events.map(&:first)
        expect(kinds).to be == %i[revoked commit leave]
        expect(coordinator.group("g").offsets.values.uniq).to be == [2]
        expect(coordinator.group("g").members).to be == {}
        expect(consumer.group_state).to be == :closed
      end
    end

    it "does not commit with close(commit: false) or when auto-commit is off" do
      gt_run do |broker, _coordinator, events|
        gt_append(broker, "t", 0, %w[a])
        a = gt_consumer(broker, "a", auto_commit_interval: 60)
        gt_subscribe(a, "a", events)
        expect(ct_collect(a, 1).size).to be == 1
        a.close(commit: false)
        expect(count(events, :commit)).to be == 0
      end
      gt_run do |broker, _coordinator, events|
        gt_append(broker, "t", 0, %w[a])
        b = gt_consumer(broker, "b", enable_auto_commit: false)
        gt_subscribe(b, "b", events)
        expect(ct_collect(b, 1).size).to be == 1
        b.close
        expect(count(events, :commit)).to be == 0
      end
      gt_run do |broker, _coordinator, events|
        gt_append(broker, "t", 0, %w[a])
        c = gt_consumer(broker, "c", enable_auto_commit: false)
        gt_subscribe(c, "c", events)
        expect(ct_collect(c, 1).size).to be == 1
        c.close(commit: true)
        expect(count(events, :commit)).to be == 1
      end
    end

    it "is idempotent and callable from a callback" do
      gt_run do |broker, _coordinator, events|
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events, on_assigned: ->(_) {consumer.close})
        expect(ct_until {consumer.group_state == :closed}).to be == true
        consumer.close
        consumer.close
        expect(count(events, :leave)).to be == 1
        expect(count(events, :assigned)).to be == 1
        expect(ct_outcome {consumer.poll(timeout: 0)}).to be_a(CK::ConsumerClosedError)
      end
    end

    it "wakes a blocked poll with ConsumerClosedError" do
      gt_run do |broker, _coordinator, events, task|
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        outcome = nil
        poller = task.async {outcome = ct_outcome {consumer.poll(timeout: 30)}}
        sleep 0.1
        consumer.close
        poller.wait
        expect(outcome).to be_a(CK::ConsumerClosedError)
      end
    end

    it "returns promptly when closed while a slow on_revoked runs in the member fiber" do
      gt_run do |broker, _coordinator, events|
        c1 = gt_consumer(broker, "c1", rebalance_timeout: 30, max_poll_interval: nil)
        gt_subscribe(c1, "c1", events, on_revoked: ->(_) {sleep 30})
        expect(gt_stable(c1, count: 6)).to be == true
        c2 = gt_consumer(broker, "c2")
        gt_subscribe(c2, "c2", events)
        expect(ct_until {events.any? {|e| e[0] == :revoked && e[1] == "c1"}}).to be == true
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        c1.close
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 3
        expect(settle([c2], count: 6)).to be == true
        c2.close
      end
    end

    it "evicts a member that dies without leaving: the others get its partitions after the session timeout" do
      gt_run do |broker, coordinator, events, task|
        c1 = gt_consumer(broker, "c1", session_timeout: 0.5)
        gt_subscribe(c1, "c1", events)
        dying = nil
        victim = task.async do
          dying = gt_consumer(broker, "c2", session_timeout: 0.5)
          gt_subscribe(dying, "c2", events)
          loop {dying.poll(timeout: 0.05)}
        end
        ok = ct_until(5) do
          c1.poll(timeout: 0.01)
          c1.group_state == :stable && c1.assignment.size == 3 && dying&.assignment&.size == 3
        end
        expect(ok).to be == true
        victim.stop
        stopped_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        ok = ct_until(5) do
          c1.poll(timeout: 0.01)
          c1.group_state == :stable && c1.assignment.size == 6
        end
        expect(ok).to be == true
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - stopped_at).to be < 4
        expect(count(events, :expired)).to be == 1
        expect(count(events, :leave, "c2")).to be == 0
        c1.close
      end
    end
  end

  describe "review findings" do
    def kafka_tasks(root) = root.traverse.filter_map {|node, _| node if node.annotation.to_s.start_with?("kafka")}

    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    it "does not fail another consumer's in-flight commit when a joining consumer is closed (shared cluster)" do
      gt_run do |broker, coordinator, _events, _task|
        cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 2)
        other = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "other", group_id: "gb", api_timeout: 5))
        joiner = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "joiner", group_id: "ga"))
        begin
          other.assign([TP["t", 0]])
          coordinator.delay(8, 0.6, only: ->(request) {request.message.group_id == "gb"})
          coordinator.delay(11, 1.5, only: ->(request) {request.message.group_id == "ga"})
          joiner.subscribe(["t"])
          expect(ct_until {joiner.group_state == :joining && broker.requests_for(11).size >= 1}).to be == true
          handle = other.commit_async({TP["t", 0] => 1})
          # The commit is answered on a connection of its own: it reaches the broker while the JoinGroup is pending.
          expect(ct_until(0.3) {broker.requests_for(8).size >= 1}).to be == true
          joiner.close
          expect(handle.wait(timeout: 5)).to be == {TP["t", 0] => 1}
          expect(broker.requests_for(8).size).to be == 1 # not failed by the other consumer's close, so not retried
        ensure
          other.close
          cluster.close
        end
      end
    end

    it "closes the group connection of a consumer that is closed, and leaves the other consumers' alone" do
      gt_run do |broker, _coordinator, _events, _task|
        cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 2)
        a = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "a", group_id: "ga"))
        b = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "b", group_id: "gb"))
        begin
          [a, b].each {|c| c.subscribe(["t"])}
          expect(ct_until {[a, b].each {|c| c.poll(timeout: 0.01)}; [a, b].all? {|c| c.group_state == :stable}}).to be == true
          # (the offset lookups of a consumer have a private connection too: only the group ones are meant here)
          keys = -> {cluster.instance_variable_get(:@pool).instance_variable_get(:@connections).keys.select {|key| key.size == 3 && key[1] == :group}}
          expect(keys.call.size).to be == 2 # one private group connection per consumer
          a.close
          owners = keys.call.map {|key| key[2]}
          expect(owners).to be == [b.coordinator]
          expect(ct_until(0.3) {b.poll(timeout: 0.01); b.group_state != :stable}).to be == false
        ensure
          b.close
          cluster.close
        end
      end
    end

    it "reports the membership lost about session_timeout after the last heartbeat answer when heartbeats are never answered" do
      gt_run do |broker, coordinator, events, _task|
        consumer = gt_consumer(broker, "c1", session_timeout: 0.3, request_timeout_overhead: 1)
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        coordinator.delay(12, 5.0, times: 1)
        started = now
        expect(ct_until(5) {consumer.poll(timeout: 0.01); count(events, :lost) == 1}).to be == true
        expect(now - started).to be < 0.9 # session_timeout, not session_timeout + the transport overhead
        consumer.close
      end
    end

    it "refuses static membership when JoinGroup v5 is not available instead of joining as a dynamic member" do
      ranges = Async::Kafka::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges[11] = (2..4)
      FakeBroker.run(topics: {"t" => 2}, ranges: ranges) do |broker, task|
        events = []
        coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: 0.05)
        consumer = gt_consumer(broker, "c1", group_instance_id: "inst-1")
        gt_subscribe(consumer, "c1", events)
        outcome = nil
        ct_until(3) do
          outcome = ct_outcome {consumer.poll(timeout: 0.01)}
          outcome.is_a?(StandardError)
        end
        expect(outcome).to be_a(CK::ConsumerFatalError)
        expect(outcome.message).to be(:include?, "static membership")
        expect((coordinator.group("g")&.members || {})).to be(:empty?)
        consumer.close
        coordinator.stop
      end
    end

    it "surfaces TOPIC_AUTHORIZATION_FAILED from poll when the only subscribed topic is denied" do
      FakeBroker.run(topics: {"t" => 2, "denied" => 1}) do |broker, task|
        events = []
        coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: 0.05)
        broker.on(3) do |request|
          response = broker.send(:metadata, request)
          response.topics.each do |topic|
            next unless topic.name == "denied"
            topic.error_code = 29
            topic.partitions = []
          end
          response
        end
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events, ["denied"])
        outcome = nil
        ct_until(3) do
          outcome = ct_outcome {consumer.poll(timeout: 0.01)}
          outcome.is_a?(StandardError)
        end
        expect(outcome).to be_a(CK::Errors::TopicAuthorizationFailed)
        expect(outcome.message).to be(:include?, "denied")
        consumer.close
        coordinator.stop
      end
    end

    it "reports a denied topic once per detection and keeps delivering the allowed topic" do
      FakeBroker.run(topics: {"t" => 1, "denied" => 1}) do |broker, task|
        events = []
        coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: 0.05)
        gt_append(broker, "t", 0, %w[a b])
        broker.on(3) do |request|
          response = broker.send(:metadata, request)
          response.topics.each do |topic|
            next unless topic.name == "denied"
            topic.error_code = 29
            topic.partitions = []
          end
          response
        end
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events, %w[t denied])
        errors = []
        records = []
        ct_until(5) do
          begin
            records.concat(consumer.poll(timeout: 0.01))
          rescue CK::Error => e
            errors << e
          end
          records.size >= 2 && !errors.empty?
        end
        expect(ct_values(records)).to be == %w[a b]
        expect(errors.first).to be_a(CK::Errors::TopicAuthorizationFailed)
        expect(consumer.group_state).to be == :stable
        consumer.close
        coordinator.stop
      end
    end

    it "rejects unsubscribe from the on_revoked callback that an unsubscribe is running (no recursion)" do
      gt_run do |broker, _coordinator, events, _task|
        consumer = gt_consumer(broker, "c1")
        calls = 0
        inner = []
        gt_subscribe(consumer, "c1", events, ["t"], on_revoked: ->(_parts) {
          calls += 1
          inner << ct_outcome {consumer.unsubscribe} if calls < 4
        })
        expect(gt_stable(consumer)).to be == true
        calls = 0
        consumer.unsubscribe
        expect(inner.first).to be_a(CK::StateError)
        expect(calls).to be == 1
        consumer.close
      end
    end

    it "starts no fibers when Consumer.new fails because of an invalid owner_check_interval" do
      FakeBroker.run(topics: {"t" => 1}) do |broker, root|
        outcome = ct_outcome {CK::Consumer.new(bootstrap_servers: broker.address, **ct_options(owner_check_interval: 0))}
        expect(outcome).to be_a(CK::ConfigError)
        expect(kafka_tasks(root).map(&:annotation)).to be == []
      end
    end
  end

  describe "review findings (round 3)" do
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    it "bounds committed() by api_timeout when the coordinator's connection setup (ApiVersions) stalls" do
      gt_run do |broker, coordinator, _events, task|
        other = FakeBroker.new(node_id: 2, directory: broker.directory).start(task)
        begin
          coordinator.add_broker(other)
          coordinator.move_to(other)
          other.on(18) {FakeBroker::Delay.new(2.0, nil)} # the coordinator's broker never completes the handshake in time
          consumer = gt_consumer(broker, "c1", api_timeout: 0.3, request_timeout_overhead: 1, request_timeout: 3)
          consumer.assign([TP["t", 0]])
          started = now
          outcome = ct_outcome {consumer.committed([TP["t", 0]])}
          expect(outcome).to be_a(CK::RequestTimeoutError)
          expect(now - started).to be < 0.7 # api_timeout is 0.3s; the overhead cap alone would be 1s
          consumer.close
        ensure
          other.stop
        end
      end
    end

    it "looks the coordinator up on a connection of the consumer's own, so closing mid-lookup spares shared sockets" do
      gt_run do |broker, coordinator, _events, task|
        cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 2)
        consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "a", close_timeout: 0.2))
        begin
          cluster.metadata # warm the shared connection
          coordinator.delay(10, 0.6, times: 1)
          consumer.subscribe(["t"])
          sleep 0.15 # the member is waiting for FindCoordinator
          unrelated = task.async do
            cluster.request(broker.node_id, CK::Protocol::Messages::MetadataRequest.new(topics: nil, allow_auto_topic_creation: false))
          rescue StandardError => e
            e
          end
          sleep 0.05
          consumer.close
          expect(unrelated.wait).not.to be_a(StandardError)
        ensure
          consumer.close
          cluster.close
        end
      end
    end

    describe "membership lost while the member fiber is busy" do
      it "refuses commits and delivery right after lost!, before the fiber reacts" do
        gt_run(topics: {"t" => 1}) do |broker, _coordinator, events, _task|
          consumer = gt_consumer(broker, "c1", session_timeout: 0.3)
          begin
            gt_subscribe(consumer, "c1", events)
            expect(gt_stable(consumer, count: 1)).to be == true
            gt_append(broker, "t", 0, Array.new(10) {|i| "v#{i}"}) # appended after the polls of gt_stable
            expect(ct_collect(consumer, 1, max_records: 1).size).to be == 1 # the other nine sit in the buffer
            expect(ct_until {consumer.member.state == :stable}).to be == true
            consumer.member.lost!(:test)
            expect(ct_outcome {consumer.member.commit_identity}).to be_a(CK::CommitFailedError)
            expect(consumer.poll(timeout: 0, max_records: 5)).to be == []
            expect(ct_until(3) {consumer.poll(timeout: 0.01); count(events, :lost) == 1}).to be == true
            expect(gt_stable(consumer, count: 1)).to be == true
            expect(ct_outcome {consumer.member.commit_identity}).to be_a(CK::Consumer::Group::Identity) # the new membership commits
          ensure
            consumer.close
          end
        end
      end

      it "never installs or announces the assignment of a generation that was lost while the offsets were fetched" do
        gt_run(topics: {"t" => 1}) do |broker, coordinator, events, _task|
          consumer = gt_consumer(broker, "c1", session_timeout: 0.3)
          begin
            coordinator.delay(9, 0.4, times: 1) # OffsetFetch of the first generation
            announced_in = []
            gt_subscribe(consumer, "c1", events, on_assigned: ->(_parts) {announced_in << consumer.generation})
            expect(ct_until(3) {consumer.poll(timeout: 0.01); coordinator.request_count(9) >= 1}).to be == true
            consumer.member.lost!(:test)
            expect(gt_stable(consumer, count: 1)).to be == true
            expect(announced_in.first).to be >= 2 # generation 1 expired while its offsets were fetched: never announced
            expect(count(events, :lost)).to be == 0 # nothing had been handed to the application, so nothing is lost
          ensure
            consumer.close
          end
        end
      end
    end

    describe "a slow on_revoked callback and the outer close_timeout" do
      it "close gives up at close_timeout instead of continuing into LeaveGroup" do
        gt_run(topics: {"t" => 1}) do |broker, coordinator, events, _task|
          consumer = gt_consumer(broker, "c1", close_timeout: 0.2, rebalance_timeout: 5)
          gt_subscribe(consumer, "c1", events, on_revoked: ->(_parts) {sleep 0.8})
          expect(gt_stable(consumer, count: 1)).to be == true
          coordinator.delay(13, 0.5, times: 1)
          started = now
          consumer.close
          expect(now - started).to be < 0.45
          expect(coordinator.request_count(13)).to be == 0
        end
      end

      it "close shares one close_timeout between a stalled async commit and a blocked on_revoked" do
        gt_run(topics: {"t" => 1}) do |broker, coordinator, events, _task|
          consumer = gt_consumer(broker, "c1", enable_auto_commit: false, api_timeout: 30, close_timeout: 0.3,
            rebalance_timeout: 30)
          gt_subscribe(consumer, "c1", events, on_revoked: ->(_parts) {sleep 30})
          expect(gt_stable(consumer, count: 1)).to be == true
          coordinator.fail(8, 15, times: 10_000) # COORDINATOR_NOT_AVAILABLE: the async commit keeps retrying
          consumer.commit_async({TP["t", 0] => 1})
          expect(ct_until {coordinator.request_count(8) >= 1}).to be == true
          started = now
          consumer.close
          # the commit wait uses the whole budget; the final steps must not start a second one (that took 2 x 0.3)
          expect(now - started).to be < 0.5
        end
      end

      it "unsubscribe gives up at close_timeout instead of continuing into LeaveGroup" do
        gt_run(topics: {"t" => 1}) do |broker, coordinator, events, _task|
          consumer = gt_consumer(broker, "c1", close_timeout: 0.2, rebalance_timeout: 5)
          gt_subscribe(consumer, "c1", events, on_revoked: ->(_parts) {sleep 0.8})
          expect(gt_stable(consumer, count: 1)).to be == true
          coordinator.delay(13, 0.5, times: 1)
          started = now
          consumer.unsubscribe
          expect(now - started).to be < 0.45
          expect(coordinator.request_count(13)).to be == 0
          consumer.close
        end
      end
    end
  end
end

describe "Async::Kafka::Consumer groups: cancelled close" do
  it "stops the member and its heartbeats when the task running close is cancelled while it settles async commits" do
    gt_run do |broker, coordinator, events, task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 5, close_timeout: 2))
      begin
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        coordinator.delay(8, 5.0, times: 1) # the async commit stays parked, so close waits for it
        consumer.commit_async({TP["t", 0] => 1})
        expect(ct_until {coordinator.request_count(8) >= 1}).to be == true
        closer = task.async {consumer.close}
        sleep 0.1
        expect(closer).to be(:running?)
        closer.stop # cancelled in the middle of settle_async_commits
        expect(consumer.closed?).to be == true
        expect(consumer.group_state).to be == :closed
        beats = broker.requests_for(12).size
        sleep 0.25 # five heartbeat intervals
        expect(broker.requests_for(12).size).to be == beats
      ensure
        consumer.close
        cluster.close
      end
    end
  end
end

describe "Async::Kafka::Consumer groups: offset lookups on an injected cluster" do
  def metadata_request = CK::Protocol::Messages::MetadataRequest.new(topics: nil, allow_auto_topic_creation: false)

  # Runs `blocked` (a block called with the consumer) in a fiber while the broker holds ListOffsets back, pipelines
  # an unrelated request on the cluster's shared connection, then calls `cancel` and returns the unrelated outcome.
  def spare_shared_connection(blocked, cancel)
    outcome = nil
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events, task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 3)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "a", close_timeout: 1, api_timeout: 5))
      begin
        cluster.metadata # the shared :normal connection is open
        broker.on(2) {|request| FakeBroker::Delay.new(seconds: 0.5, response: broker.default_response(request, hook: false))}
        started = blocked.call(consumer, task)
        expect(ct_until(3) {started.call}).to be == true
        expect(ct_until(3) {broker.requests_for(2).size >= 1}).to be == true # parked in the lookup
        unrelated = task.async do
          cluster.request(broker.node_id, metadata_request)
        rescue StandardError => e
          e
        end
        sleep 0.02 # the unrelated request is pipelined behind the ListOffsets on the same connection
        cancel.call(consumer)
        outcome = unrelated.wait
      ensure
        consumer.close
        cluster.close
      end
    end
    outcome
  end

  it "does not fail unrelated requests when close cancels a rebalance callback blocked in position()" do
    entered = false
    blocked = ->(consumer, _task) do
      consumer.subscribe(["t"], on_assigned: ->(_parts) {entered = true; consumer.position(TP["t", 0])})
      -> {entered}
    end
    outcome = spare_shared_connection(blocked, ->(consumer) {consumer.close})
    expect(outcome).not.to be_a(StandardError)
  end

  it "does not fail unrelated requests when a caller of beginning_offsets is cancelled" do
    caller = nil
    blocked = ->(consumer, task) do
      caller = task.async {consumer.beginning_offsets([TP["t", 0]])}
      -> {true}
    end
    outcome = spare_shared_connection(blocked, ->(_consumer) {caller.stop})
    expect(outcome).not.to be_a(StandardError)
  end

  it "closes its private offsets connection with the consumer" do
    gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events, _task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "a"))
      begin
        consumer.assign([TP["t", 0]])
        consumer.position(TP["t", 0]) # a ListOffsets lookup
        keys = -> {cluster.instance_variable_get(:@pool).instance_variable_get(:@connections).keys.select {|key| key.size == 3}}
        expect(keys.call.size).to be == 1
        consumer.close
        expect(keys.call).to be(:empty?)
      ensure
        consumer.close
        cluster.close
      end
    end
  end
end
