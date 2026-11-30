# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# Pins what each way out of a membership does: which callback runs, whether it commits, leaves the group, stops
# the heartbeat and forgets the identity. (close, unsubscribe, abandon!, orphaned!, leave_idle and fail!.)
describe "Async::Kafka::Consumer groups: shutdown paths" do
  COMMIT_API = 8
  HEARTBEAT_API = 12

  # The ordering-relevant events, without the join/sync noise.
  def kinds(events) = events.map(&:first).select {|k| %i[revoked lost commit leave].include?(k)}

  def heartbeats_stopped?(broker)
    before = broker.requests_for(HEARTBEAT_API).size
    sleep 0.25 # five heartbeat intervals
    broker.requests_for(HEARTBEAT_API).size == before
  end

  # A stable single-member group that delivered two records, so that a commit has something to send.
  def delivered(broker, name = "c1", **options)
    gt_append(broker, "t", 0, %w[a b])
    consumer = gt_consumer(broker, name, auto_commit_interval: 60, **options)
    yield consumer if block_given?
    consumer
  end

  describe "close and unsubscribe after the membership was lost" do
    it "close runs on_lost (the member fiber gets to it first and forgets the identity), sends no OffsetCommit and no LeaveGroup" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        consumer = delivered(broker)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 2).size).to be == 2
        expect(ct_until {consumer.member.state == :stable}).to be == true
        events.clear
        consumer.member.lost!(:test)
        consumer.close
        expect(kinds(events)).to be == %i[lost]
        expect(coordinator.request_count(COMMIT_API)).to be == 0
        expect(consumer.generation).to be == -1
        expect(consumer.member_id).to be_nil
        expect(consumer.group_state).to be == :closed
        expect(heartbeats_stopped?(broker)).to be == true
      end
    end

    it "unsubscribe runs on_lost, sends no OffsetCommit and no LeaveGroup, and returns the member to :unjoined" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        consumer = delivered(broker)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 2).size).to be == 2
        expect(ct_until {consumer.member.state == :stable}).to be == true
        events.clear
        consumer.member.lost!(:test)
        consumer.unsubscribe
        expect(kinds(events)).to be == %i[lost]
        expect(coordinator.request_count(COMMIT_API)).to be == 0
        expect(consumer.generation).to be == -1
        expect(consumer.member_id).to be_nil
        expect(consumer.group_state).to be == :unjoined
        expect(consumer.assignment).to be == []
        expect(heartbeats_stopped?(broker)).to be == true
        consumer.close
      end
    end
  end

  describe "close and unsubscribe while the fiber is in a rebalance" do
    it "close does not run on_revoked again when the member fiber already runs it; it commits and leaves" do
      gt_run do |broker, _coordinator, events|
        c1 = gt_consumer(broker, "c1", rebalance_timeout: 30, max_poll_interval: nil, auto_commit_interval: 60)
        gt_subscribe(c1, "c1", events, on_revoked: ->(_) {sleep 30})
        expect(gt_stable(c1, count: 6)).to be == true
        c2 = gt_consumer(broker, "c2")
        gt_subscribe(c2, "c2", events)
        expect(ct_until {events.any? {|e| e[0] == :revoked && e[1] == "c1"}}).to be == true
        expect(c1.member.state).to be == :rebalancing
        c1.close
        expect(events.count {|e| e[0] == :revoked && e[1] == "c1"}).to be == 1
        expect(events.count {|e| e[0] == :leave && e[1] == "c1"}).to be == 1
        expect(c1.group_state).to be == :closed
        c2.close
      end
    end

    it "unsubscribe while the join is not finished runs no callback and leaves the group it had joined" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        consumer = gt_consumer(broker, "c1")
        gt_subscribe(consumer, "c1", events)
        coordinator.delay(9, 0.5, times: 1) # the OffsetFetch of the join completion
        expect(ct_until {coordinator.request_count(9) >= 1 && consumer.group_state == :syncing}).to be == true
        consumer.unsubscribe
        expect(events.count {|e| %i[assigned revoked lost commit].include?(e[0])}).to be == 0
        expect(events.count {|e| e[0] == :leave}).to be == 1
        expect(consumer.group_state).to be == :unjoined
        expect(consumer.generation).to be == -1
        expect(consumer.member_id).to be_nil
        expect(heartbeats_stopped?(broker)).to be == true
        consumer.close
      end
    end
  end

  describe "close of a manual assignment with a group id" do
    it "commits with enable_auto_commit, runs no callback, sends no LeaveGroup; close(commit: false) does not commit" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        gt_append(broker, "t", 0, %w[a b])
        consumer = gt_consumer(broker, "m", auto_commit_interval: 60)
        consumer.assign([TP["t", 0]])
        expect(ct_collect(consumer, 2).size).to be == 2
        consumer.close
        expect(coordinator.request_count(COMMIT_API)).to be == 1
        expect(coordinator.request_count(13)).to be == 0
        expect(consumer.group_state).to be == :closed
      end
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        gt_append(broker, "t", 0, %w[a b])
        consumer = gt_consumer(broker, "m", auto_commit_interval: 60)
        consumer.assign([TP["t", 0]])
        expect(ct_collect(consumer, 2).size).to be == 2
        consumer.close(commit: false)
        expect(coordinator.request_count(COMMIT_API)).to be == 0
      end
    end
  end

  describe "abandon!" do
    it "stops everything at once: no callback, commit or LeaveGroup; the member stays registered; idempotent" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        consumer = delivered(broker)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 2).size).to be == 2
        events.clear
        consumer.member.abandon!
        expect(consumer.member).to be(:closed?)
        expect(consumer.group_state).to be == :closed
        consumer.member.abandon!
        expect(heartbeats_stopped?(broker)).to be == true
        expect(kinds(events)).to be == []
        expect(coordinator.group("g").members.size).to be == 1
        consumer.close # a close after abandon! has nothing left to do
        expect(kinds(events)).to be == []
        expect(coordinator.request_count(13)).to be == 0
      end
    end

    it "is a no-op once close has started" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        consumer = delivered(broker)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 2).size).to be == 2
        events.clear
        consumer.close
        expect(kinds(events)).to be == %i[revoked commit leave]
        consumer.member.abandon!
        expect(consumer.group_state).to be == :closed
        expect(kinds(events)).to be == %i[revoked commit leave]
      end
    end
  end

  describe "orphaned!" do
    it "drops everything without callback, commit or LeaveGroup, and closes the consumer" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        consumer = delivered(broker)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 2).size).to be == 2
        events.clear
        consumer.member.orphaned!
        consumer.member.orphaned! # idempotent
        expect(consumer.member).to be(:closed?)
        expect(consumer.group_state).to be == :closed
        expect(consumer).to be(:closed?)
        expect(heartbeats_stopped?(broker)).to be == true
        expect(kinds(events)).to be == []
        expect(coordinator.request_count(13)).to be == 0
        expect(coordinator.group("g").members.size).to be == 1
      end
    end
  end

  describe "leave_idle (max_poll_interval)" do
    let(:clock) do
      Class.new do
        def initialize = @t = 1000.0
        def call = @t
        def advance(seconds) = @t += seconds
      end.new
    end

    it "runs on_revoked (never on_lost), commits, leaves, stops the heartbeat and forgets the identity" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        consumer = delivered(broker, clock: clock, max_poll_interval: 10)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 2).size).to be == 2
        events.clear
        clock.advance(11)
        consumer.member.wake
        expect(ct_until {consumer.group_state == :unjoined}).to be == true
        expect(kinds(events)).to be == %i[revoked commit leave]
        expect(consumer.generation).to be == -1
        expect(consumer.member_id).to be_nil
        expect(consumer.assignment).to be == []
        expect(coordinator.group("g").members.size).to be == 0
        expect(heartbeats_stopped?(broker)).to be == true
        consumer.close
        expect(kinds(events)).to be == %i[revoked commit leave] # closing an idle member does nothing more
      end
    end
  end

  describe "fail! (a fatal group error)" do
    it "stops the heartbeat; close then runs no callback, commit or LeaveGroup and the state stays :failed" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        consumer = delivered(broker)
        gt_subscribe(consumer, "c1", events)
        expect(ct_collect(consumer, 2).size).to be == 2
        events.clear
        consumer.member.fatal!(Async::Kafka::Errors.exception_for(82, "fenced"))
        expect(consumer.group_state).to be == :failed
        expect(heartbeats_stopped?(broker)).to be == true
        expect(ct_outcome {consumer.close}).to be_a(CK::ConsumerFatalError)
        expect(consumer.group_state).to be == :failed
        expect(kinds(events)).to be == []
        expect(coordinator.request_count(13)).to be == 0
      end
    end
  end

  describe "the state table" do
    it "walks :unjoined -> :joining -> :syncing -> :stable and ends in :closed" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        consumer = gt_consumer(broker, "c1")
        seen = [consumer.group_state]
        coordinator.delay(9, 0.3, times: 1)
        gt_subscribe(consumer, "c1", events)
        ct_until(5) do
          consumer.poll(timeout: 0.005)
          seen << consumer.group_state unless seen.last == consumer.group_state
          consumer.group_state == :stable
        end
        expect(seen).to be(:include?, :joining)
        expect(seen).to be(:include?, :syncing)
        expect(seen.last).to be == :stable
        consumer.close
        expect(consumer.group_state).to be == :closed
      end
    end

    it "rejects a move the table does not allow" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        consumer = gt_consumer(broker, "c1")
        consumer.subscribe(["t"])
        member = consumer.member
        expect(gt_stable(consumer, count: 1)).to be == true
        expect {member.send(:transition!, :syncing)}.to raise_exception(Async::Kafka::Consumer::Group::Member::IllegalTransition)
        expect(member.state).to be == :stable
        consumer.close
        expect(member.state).to be == :closed
        expect {member.send(:transition!, :stable)}.to raise_exception(Async::Kafka::Consumer::Group::Member::IllegalTransition)
        expect(member.state).to be == :closed
      end
    end

    it "allows exactly the moves of the table, from every state" do
      member_class = Async::Kafka::Consumer::Group::Member
      group = Struct.new(:group_id).new("g")
      table = member_class::TRANSITIONS
      expect(table.keys.sort).to be == %i[closed failed joining rebalancing stable syncing unjoined]
      table.each do |from, allowed|
        table.each_key do |to|
          member = member_class.allocate
          member.instance_variable_set(:@group, group)
          member.instance_variable_set(:@state, from)
          if from == to || allowed.include?(to)
            member.send(:transition!, to)
            expect(member.state).to be == to
          else
            expect {member.send(:transition!, to)}.to raise_exception(member_class::IllegalTransition)
            expect(member.state).to be == from
          end
        end
      end
    end
  end

  describe "the LeaveGroup reason" do
    LEAVE_API = 13

    def reasons(broker) = broker.requests_for(LEAVE_API).map {|r| r.message.members.first.reason}

    def joined_consumer(broker, events, **options)
      consumer = gt_consumer(broker, "c1", auto_commit_interval: 60, **options)
      gt_subscribe(consumer, "c1", events)
      expect(gt_stable(consumer)).to be == true
      consumer
    end

    it "says the consumer is closing by default and takes a custom reason from close" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        joined_consumer(broker, events).close
        expect(reasons(broker)).to be == ["the consumer is closing"]
      end
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        joined_consumer(broker, events).close(reason: "deploy 42 draining")
        expect(reasons(broker)).to be == ["deploy 42 draining"]
      end
    end

    it "says the consumer unsubscribed by default and takes a custom reason from unsubscribe" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        consumer = joined_consumer(broker, events)
        consumer.unsubscribe
        expect(reasons(broker)).to be == ["the consumer unsubscribed"]
        gt_subscribe(consumer, "c1", events)
        expect(gt_stable(consumer)).to be == true
        consumer.unsubscribe(reason: "switching topics")
        expect(reasons(broker)).to be == ["the consumer unsubscribed", "switching topics"]
        consumer.close
      end
    end

    it "names the poll interval when the member leaves because poll was not called" do
      clock = Class.new do
        def initialize = @t = 1000.0
        def call = @t
        def advance(seconds) = @t += seconds
      end.new
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        consumer = joined_consumer(broker, events, clock: clock, max_poll_interval: 10)
        clock.advance(11)
        consumer.member.wake
        expect(ct_until {consumer.group_state == :unjoined}).to be == true
        expect(reasons(broker).size).to be == 1
        expect(reasons(broker).first).to be =~ /poll interval exceeded.*10/
        consumer.close
      end
    end

    it "cuts a long reason and rejects a reason that is not a String" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        consumer = joined_consumer(broker, events)
        expect {consumer.close(reason: :symbol)}.to raise_exception(ArgumentError)
        expect {consumer.unsubscribe(reason: 5)}.to raise_exception(ArgumentError)
        consumer.close(reason: "x" * 1000)
        sent = reasons(broker).first
        expect(sent.length).to be == 255
        expect(sent.end_with?("...")).to be == true
      end
    end

    it "converts a long reason in another encoding to UTF-8 before cutting it" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        joined_consumer(broker, events).close(reason: ("a" * 300).encode("UTF-16LE"))
        sent = reasons(broker).first
        expect(sent.length).to be == 255
        expect(sent.encoding).to be == Encoding::UTF_8
        expect(sent).to be == "#{"a" * 252}..."
      end
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        joined_consumer(broker, events).close(reason: ("b" * 300).b)
        expect(reasons(broker).first.length).to be == 255
      end
    end

    it "sends no reason on LeaveGroup versions below 5" do
      ranges = FakeBroker::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges[LEAVE_API] = (0..4)
      FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker, task|
        events = []
        coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: 0.05)
        begin
          consumer = joined_consumer(broker, events)
          consumer.close(reason: "ignored on v4")
          request = broker.requests_for(LEAVE_API).first
          expect(request.version).to be == 4
          expect(request.message.members.first.reason).to be_nil
        ensure
          coordinator.stop
        end
      end
    end

    it "sends no LeaveGroup (so no reason) after an abandon" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events|
        consumer = joined_consumer(broker, events)
        consumer.member.abandon!
        consumer.close
        expect(reasons(broker)).to be == []
      end
    end
  end
end
