# frozen_string_literal: true

require_relative "group_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer groups: offsets" do
  def joined(broker, events, name = "c1", **options)
    consumer = gt_consumer(broker, name, enable_auto_commit: false, **options)
    gt_subscribe(consumer, name, events)
    # not polling: records must stay undelivered
    raise "did not join" unless ct_until {consumer.group_state == :stable && !consumer.assignment.empty?}
    consumer
  end

  def commits(events) = events.select {|e| e[0] == :commit}

  it "commits explicit offsets (next offset to read) under the member's identity" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      stored = consumer.commit({TP["t", 0] => 5, TP["t", 3] => 7})
      expect(stored).to be == {TP["t", 0] => 5, TP["t", 3] => 7}
      expect(coordinator.group("g").offsets).to be == {["t", 0] => 5, ["t", 3] => 7}
      request = broker.requests_for(8).last.message
      expect(request.group_id).to be == "g"
      expect(request.generation_id_or_member_epoch).to be == consumer.generation
      expect(request.member_id).to be == consumer.member_id
      expect(request.group_instance_id).to be_nil
      part = request.topics.first.partitions.first
      expect([part.committed_leader_epoch, part.committed_metadata]).to be == [-1, nil]
      consumer.close
    end
  end

  it "commits the positions of delivered records by default, and never sends empty or duplicate commits" do
    gt_run do |broker, coordinator, events|
      6.times {|p| gt_append(broker, "t", p, %w[a b c])}
      consumer = joined(broker, events)
      # positions are known (reset to earliest) but nothing was delivered: nothing to commit
      expect(consumer.commit).to be == {}
      expect(coordinator.request_count(8)).to be == 0
      records = ct_collect(consumer, 18)
      expect(records.size).to be == 18
      expect(consumer.commit.values.uniq).to be == [3]
      expect(coordinator.request_count(8)).to be == 1
      expect(consumer.commit).to be == {}
      expect(consumer.commit({TP["t", 0] => 3})).to be == {}
      expect(coordinator.request_count(8)).to be == 1
      consumer.close
    end
  end

  it "commits sought positions" do
    gt_run do |broker, coordinator, events|
      gt_append(broker, "t", 0, %w[a b c d])
      consumer = joined(broker, events)
      consumer.seek(TP["t", 0], 2)
      expect(consumer.commit).to be == {TP["t", 0] => 2}
      expect(coordinator.group("g").offsets[["t", 0]]).to be == 2
      consumer.close
    end
  end

  it "commits asynchronously and reports the outcome through the handle" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      handle = consumer.commit_async({TP["t", 1] => 9})
      expect(handle).to be_a(CK::Consumer::Group::CommitHandle)
      expect(handle.wait(timeout: 2)).to be == {TP["t", 1] => 9}
      expect(handle).to be(:done?)
      expect(coordinator.group("g").offsets[["t", 1]]).to be == 9

      coordinator.fail(8, 22)
      failed = consumer.commit_async({TP["t", 1] => 10})
      expect(ct_until {failed.done?}).to be == true
      expect(failed).to be(:failed?)
      expect(failed.error).to be_a(CK::CommitFailedError)
      expect {failed.wait}.to raise_exception(CK::CommitFailedError)
      consumer.close
    end
  end

  def record(partition, offset, topic: "t") = CK::ConsumerRecord.build(topic: topic, value: "v", partition: partition, offset: offset)

  it "commits a record: offset + 1 of its partition" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      expect(consumer.commit(record(0, 4))).to be == {TP["t", 0] => 5}
      expect(coordinator.group("g").offsets).to be == {["t", 0] => 5}
      consumer.close
    end
  end

  it "commits several records, the highest offset of each partition winning, whatever the order" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      stored = consumer.commit([record(0, 7), record(1, 2), record(0, 3), record(1, 9), record(2, 0)])
      expect(stored).to be == {TP["t", 0] => 8, TP["t", 1] => 10, TP["t", 2] => 1}
      expect(coordinator.group("g").offsets).to be == {["t", 0] => 8, ["t", 1] => 10, ["t", 2] => 1}
      expect(coordinator.request_count(8)).to be == 1
      expect(consumer.commit([])).to be == {}
      consumer.close
    end
  end

  it "rejects anything but a ConsumerRecord, an Array of them, a Hash or nil, before sending" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      expect {consumer.commit("record")}.to raise_exception(ArgumentError)
      expect {consumer.commit([record(0, 1), ["t", 0]])}.to raise_exception(ArgumentError)
      expect {consumer.commit_async(5)}.to raise_exception(ArgumentError)
      expect {consumer.commit({TP["t", 0] => -1})}.to raise_exception(ArgumentError)
      expect {consumer.commit(record(0, 1), sync: false)}.to raise_exception(ArgumentError)
      expect(coordinator.request_count(8)).to be == 0
      consumer.close
    end
  end

  it "commit_async takes records, offsets or nothing, and always returns a CommitHandle" do
    gt_run do |broker, coordinator, events|
      gt_append(broker, "t", 0, %w[a b c])
      consumer = joined(broker, events)
      handle = consumer.commit_async(record(0, 1))
      expect(handle).to be_a(CK::Consumer::Group::CommitHandle)
      expect(handle.wait(timeout: 2)).to be == {TP["t", 0] => 2}
      expect(consumer.commit_async([record(1, 5), record(1, 6)]).wait(timeout: 2)).to be == {TP["t", 1] => 7}
      expect(consumer.commit_async.wait(timeout: 2)).to be == {} # nothing delivered yet
      expect(consumer.commit_async({TP["t", 3] => 4}).wait(timeout: 2)).to be == {TP["t", 3] => 4}
      consumer.close
    end
  end

  it "commit_async only reports commit failures through the handle" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      coordinator.fail(8, 22)
      handle = consumer.commit_async(record(0, 1))
      expect {handle.wait(timeout: 2)}.to raise_exception(CK::CommitFailedError)
      consumer.close
    end
  end

  it "CommitHandle#wait takes timeout: as a keyword and raises WaitTimeoutError when it expires" do
    handle = CK::Consumer::Group::CommitHandle.new
    Sync do
      expect {handle.wait(timeout: 0.01)}.to raise_exception(CK::WaitTimeoutError)
      expect {handle.wait(0.01)}.to raise_exception(ArgumentError)
      handle.finish(offsets: {TP["t", 0] => 1})
      expect(handle.wait(timeout: 0.01)).to be == {TP["t", 0] => 1}
    end
  end

  it "raises CommitFailedError when the group refuses the member's generation" do
    {22 => "ILLEGAL_GENERATION", 25 => "UNKNOWN_MEMBER_ID", 27 => "REBALANCE_IN_PROGRESS", 82 => "FENCED_INSTANCE_ID"}.each do |code, name|
      gt_run do |broker, coordinator, events|
        consumer = joined(broker, events)
        coordinator.fail(8, code)
        error = ct_outcome {consumer.commit({TP["t", 0] => 1})}
        expect(error).to be_a(CK::CommitFailedError)
        expect(error.code).to be == code
        expect(error.message).to be(:include?, name)
        expect(error.message).to be(:include?, "\"g\"")
        expect(error.group_id).to be == "g"
        expect(error.generation).to be == 1
        if code == 82
          # a fenced instance id is fatal for the member; close reports it
          expect(ct_outcome {consumer.close}).to be_a(CK::ConsumerFatalError)
        else
          consumer.close
        end
      end
    end
  end

  it "retries retriable coordinator errors, looking the coordinator up again" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      lookups = coordinator.request_count(10)
      coordinator.fail(8, 15)
      coordinator.fail(8, 14)
      coordinator.fail(8, 16)
      expect(consumer.commit({TP["t", 0] => 4})).to be == {TP["t", 0] => 4}
      expect(coordinator.request_count(8)).to be == 4
      expect(coordinator.request_count(10)).to be > lookups
      expect(coordinator.group("g").offsets[["t", 0]]).to be == 4
      consumer.close
    end
  end

  it "retries a dropped connection and gives up with the error after api_timeout" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events, api_timeout: 0.5)
      coordinator.disconnect(8)
      expect(consumer.commit({TP["t", 0] => 4})).to be == {TP["t", 0] => 4}
      coordinator.fail(8, 14, times: 100)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      error = ct_outcome {consumer.commit({TP["t", 1] => 4})}
      expect(error).to be_a(CK::Errors::CoordinatorLoadInProgress)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 2
      consumer.close
    end
  end

  it "raises other broker errors without retrying" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      coordinator.fail(8, 3, times: 5)
      error = ct_outcome {consumer.commit({TP["t", 0] => 4})}
      expect(error).to be_a(CK::Errors::UnknownTopicOrPartition)
      expect(error.message).to be(:include?, "t-0")
      expect(coordinator.request_count(8)).to be == 1
      consumer.close
    end
  end

  it "refuses to commit while the member is not in a generation" do
    gt_run do |broker, coordinator, events|
      consumer = gt_consumer(broker, "c1", enable_auto_commit: false)
      coordinator.delay(14, 0.4)
      gt_subscribe(consumer, "c1", events)
      expect(ct_until {consumer.group_state == :syncing}).to be == true
      error = ct_outcome {consumer.commit({TP["t", 0] => 1})}
      expect(error).to be_a(CK::CommitFailedError)
      expect(error.message).to be(:include?, "joining the group")
      expect(coordinator.request_count(8)).to be == 0
      consumer.close
    end
  end

  it "reads committed offsets with committed()" do
    gt_run do |broker, coordinator, events|
      coordinator.group("g").offsets[["t", 2]] = 11
      consumer = joined(broker, events)
      consumer.commit({TP["t", 0] => 3})
      expect(consumer.committed([TP["t", 0], TP["t", 1], TP["t", 2]])).to be == {TP["t", 0] => 3, TP["t", 1] => nil, TP["t", 2] => 11}
      consumer.close
    end
  end

  it "retries committed() on UNSTABLE_OFFSET_COMMIT and coordinator errors" do
    gt_run do |broker, coordinator, events|
      consumer = joined(broker, events)
      coordinator.fail(9, 88)
      coordinator.fail(9, 14)
      expect(consumer.committed([TP["t", 0]])).to be == {TP["t", 0] => nil}
      expect(coordinator.request_count(9)).to be >= 4 # the join's fetch, two failures, one success
      expect(broker.requests_for(9).last.message.require_stable).to be == true
      consumer.close
    end
  end

  it "commits and reads offsets with manual assignment and a group id, without a membership" do
    gt_run do |broker, coordinator, _events|
      gt_append(broker, "t", 0, %w[a b c])
      consumer = CK::Consumer.new(bootstrap_servers: broker.address, **gt_options(client_id: "m", enable_auto_commit: false))
      consumer.assign([TP["t", 0]])
      expect(ct_collect(consumer, 3).size).to be == 3
      expect(consumer.generation).to be == -1
      expect(consumer.commit).to be == {TP["t", 0] => 3}
      request = broker.requests_for(8).last.message
      expect([request.generation_id_or_member_epoch, request.member_id]).to be == [-1, ""]
      expect(consumer.committed([TP["t", 0]])).to be == {TP["t", 0] => 3}
      expect(coordinator.group("g").offsets).to be == {["t", 0] => 3}
      consumer.close
    end
  end

  it "auto-commits manual assignments too" do
    gt_run do |broker, coordinator, _events|
      gt_append(broker, "t", 0, %w[a b])
      consumer = CK::Consumer.new(bootstrap_servers: broker.address, **gt_options(client_id: "m"))
      consumer.assign([TP["t", 0]])
      expect(ct_collect(consumer, 2).size).to be == 2
      expect(ct_until {coordinator.group("g").offsets[["t", 0]] == 2}).to be == true
      consumer.close
    end
  end

  it "needs a group id for commit and committed" do
    gt_run do |broker|
      consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
      consumer.assign([TP["t", 0]])
      expect(ct_outcome {consumer.commit({TP["t", 0] => 1})}).to be_a(CK::ConfigError)
      expect(ct_outcome {consumer.committed([TP["t", 0]])}).to be_a(CK::ConfigError)
      consumer.close
    end
  end

  it "validates the offsets given to commit" do
    gt_run do |broker, _coordinator, events|
      consumer = joined(broker, events)
      expect {consumer.commit([TP["t", 0]])}.to raise_exception(ArgumentError)
      expect {consumer.commit({TP["t", 0] => -1})}.to raise_exception(ArgumentError)
      expect {consumer.commit({"t" => 1})}.to raise_exception(ArgumentError)
      consumer.close
    end
  end

  it "auto-commits every auto_commit_interval of the injected clock" do
    clock = Class.new {
      def initialize = @t = 1000.0
      def call = @t
      def advance(seconds) = @t += seconds
    }.new
    gt_run do |broker, coordinator, events|
      gt_append(broker, "t", 0, %w[a b c])
      consumer = gt_consumer(broker, "c1", clock: clock, auto_commit_interval: 5, max_poll_interval: nil)
      gt_subscribe(consumer, "c1", events)
      expect(ct_collect(consumer, 3).size).to be == 3
      sleep 0.1
      expect(coordinator.request_count(8)).to be == 0
      clock.advance(4.9)
      consumer.member.wake
      sleep 0.05
      expect(coordinator.request_count(8)).to be == 0
      clock.advance(0.2)
      consumer.member.wake
      expect(ct_until {coordinator.group("g").offsets[["t", 0]] == 3}).to be == true
      expect(coordinator.request_count(8)).to be == 1
      gt_append(broker, "t", 0, %w[d])
      expect(ct_collect(consumer, 1).size).to be == 1
      clock.advance(5.1)
      consumer.member.wake
      expect(ct_until {coordinator.group("g").offsets[["t", 0]] == 4}).to be == true
      consumer.close
    end
  end

  it "does not auto-commit positions that were never delivered (committed or reset positions)" do
    gt_run do |broker, coordinator, events|
      6.times {|p| gt_append(broker, "t", p, %w[a b])}
      coordinator.group("g").offsets[["t", 0]] = 1
      consumer = gt_consumer(broker, "c1", auto_commit_interval: 0.05)
      gt_subscribe(consumer, "c1", events)
      expect(ct_until {consumer.group_state == :stable && consumer.assignment.size == 6}).to be == true
      sleep 0.3
      expect(coordinator.request_count(8)).to be == 0
      expect(ct_until {consumer.positions.size == 6}).to be == true
      consumer.close
    end
  end

  it "fetches committed offsets from a broker that has no OffsetFetch v7 (no require_stable to encode)" do
    ranges = Async::Kafka::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
    ranges[9] = (1..6)
    FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker, task|
      events = []
      coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: 0.05)
      consumer = gt_consumer(broker, "c1")
      consumer.assign([TP["t", 0]])
      expect(consumer.committed([TP["t", 0]])).to be == {TP["t", 0] => nil}
      expect(broker.requests_for(9).map(&:version).max).to be <= 6
      consumer.close
      coordinator.stop
    end
  end

  describe "retried commits" do
    COORDINATOR_LOAD_IN_PROGRESS = 14 unless defined?(COORDINATOR_LOAD_IN_PROGRESS)

    def commit_offset(request) = request.message.topics.first.partitions.first.committed_offset

    it "does not resend a commit under a newer generation after a rebalance during the retry backoff" do
      gt_run do |broker, coordinator, events|
        # long backoff: the whole rebalance of the second member fits into the first retry delay
        consumer = joined(broker, events, "c1", retry_backoff: 1.0, retry_backoff_max: 1.0, api_timeout: 10)
        first_generation = consumer.generation
        coordinator.fail(8, COORDINATOR_LOAD_IN_PROGRESS, times: 1)
        handle = consumer.commit_async({TP["t", 0] => 5})
        expect(ct_until {coordinator.request_count(8) >= 1}).to be == true # the first attempt got the retriable error

        other = gt_consumer(broker, "c2", enable_auto_commit: false)
        gt_subscribe(other, "c2", events)
        expect(ct_until(5) {consumer.generation > first_generation && consumer.group_state == :stable}).to be == true

        expect(ct_until(5) {handle.done?}).to be == true
        expect(ct_outcome {handle.wait}).to be_a(CK::CommitFailedError)
        generations = broker.requests_for(8).map {|r| r.message.generation_id_or_member_epoch}.uniq
        # every attempt of this commit carries the generation it was issued under
        expect(generations).to be == [first_generation]
        expect(coordinator.group("g").offsets[["t", 0]]).to be_nil
        other.close
        consumer.close
      end
    end

    it "does not let a retried older commit overwrite a newer one" do
      gt_run do |broker, coordinator, events|
        consumer = joined(broker, events, "c1", retry_backoff: 0.5, retry_backoff_max: 0.5, api_timeout: 10)
        coordinator.fail(8, COORDINATOR_LOAD_IN_PROGRESS, times: 1, only: ->(r) {commit_offset(r) == 10})
        older = consumer.commit_async({TP["t", 0] => 10})
        expect(ct_until {coordinator.request_count(8) >= 1}).to be == true # the older commit is now in its backoff

        expect(consumer.commit({TP["t", 0] => 20})).to be == {TP["t", 0] => 20}
        expect(ct_until(5) {older.done?}).to be == true

        expect(broker.requests_for(8).map {|r| commit_offset(r)}.last).to be == 20
        expect(coordinator.group("g").offsets[["t", 0]]).to be == 20
        expect(consumer.committer.committed_offsets[TP["t", 0]]).to be == 20
        consumer.close
      end
    end

    it "does not let a retried commit overwrite an offset that was committed and rewound meanwhile" do
      gt_run do |broker, coordinator, events|
        consumer = joined(broker, events, "c1", retry_backoff: 0.5, retry_backoff_max: 0.5, api_timeout: 10)
        tp = TP["t", 0]
        expect(consumer.commit({tp => 10})).to be == {tp => 10}
        coordinator.fail(8, COORDINATOR_LOAD_IN_PROGRESS, times: 1, only: ->(r) {commit_offset(r) == 15})
        older = consumer.commit_async({tp => 15})
        expect(ct_until {coordinator.request_count(8) >= 2}).to be == true # 15 failed and is in its backoff
        consumer.commit({tp => 20})
        consumer.commit({tp => 10}) # the cache holds 10 again, as when the older commit was issued
        expect(ct_until(5) {older.done?}).to be == true
        expect(coordinator.group("g").offsets[tp.to_ary]).to be == 10
        expect(consumer.committer.committed_offsets[tp]).to be == 10
        consumer.close
      end
    end

    # A coordinator whose first OffsetCommit answers NOT_COORDINATOR and whose lookup blocks until the test opens the
    # gate, so a commit can be suspended in the lookup while another one completes.
    class StaleCommitCoordinator
      Part = Struct.new(:partition_index, :error_code)
      Topic = Struct.new(:name, :partitions)
      Response = Struct.new(:topics)

      attr_reader :sent, :waiting

      def initialize
        @node = 1
        @sent = []
        @waiting = 0
        @gate = Async::Condition.new
        @open = false
        @flight = nil
        @failed = false
      end

      def group_id = "g"
      def open_gate = (@open = true; @gate.signal)
      def error_seen(code) = (@node = nil if code == 16)

      def ensure!(deadline: nil, abandon: nil)
        return @node if @node
        if @flight
          @waiting += 1
          @flight.wait
        else
          @flight = Async::Condition.new
          @gate.wait until @open
          @node = 1
          @flight.signal
          @flight = nil
        end
        @node
      end

      def request(message, **)
        offset = message.topics.first.partitions.first.committed_offset
        @sent << offset
        unless @failed
          @failed = true
          return Response.new([Topic.new("t", [Part.new(0, 16)])])
        end
        Response.new([Topic.new("t", [Part.new(0, 0)])])
      end
    end

    it "never sends an older offset after a newer commit completed while it was suspended in the coordinator lookup" do
      settings = Struct.new(:clock, :random, :api_timeout, :request_timeout, :retry_backoff, :retry_backoff_max)
        .new(-> {Process.clock_gettime(Process::CLOCK_MONOTONIC)}, Random.new(1), 5, 1, 0.02, 0.02)
      coordinator = StaleCommitCoordinator.new
      identity = CK::Consumer::Group::ANONYMOUS
      committer = CK::Consumer::Group::Committer.new(coordinator: coordinator, settings: settings, identity: -> {identity})
      Sync do |task|
        older = task.async {committer.commit({TP["t", 0] => 5})}
        sleep(0.001) until coordinator.sent.size == 1 # the older commit failed with NOT_COORDINATOR, now in its backoff
        newer = task.async {committer.commit({TP["t", 0] => 10})} # runs the (gated) lookup
        sleep(0.001) until coordinator.waiting == 1 # the older one woke up and joined that lookup
        coordinator.open_gate
        expect(newer.wait).to be == {TP["t", 0] => 10}
        expect(older.wait).to be == {}
      end
      expect(coordinator.sent).to be == [5, 10]
      expect(committer.committed_offsets[TP["t", 0]]).to be == 10
    end

    it "still lets a deliberate rewind commit a lower offset" do
      gt_run do |broker, coordinator, events|
        consumer = joined(broker, events)
        consumer.commit({TP["t", 0] => 20})
        expect(consumer.commit({TP["t", 0] => 5})).to be == {TP["t", 0] => 5}
        expect(coordinator.group("g").offsets[["t", 0]]).to be == 5
        consumer.close
      end
    end
  end

  describe "commit from on_revoked" do
    def joined_with_revoke_commit(broker, events)
      consumer = gt_consumer(broker, "c1", enable_auto_commit: false)
      attempts = []
      gt_subscribe(consumer, "c1", events, ["t"], on_revoked: lambda {|_parts|
        attempts << ct_outcome {consumer.commit({TP["t", 0] => 7})}
      })
      raise "did not join" unless ct_until {consumer.group_state == :stable && !consumer.assignment.empty?}
      [consumer, attempts]
    end

    it "commits from on_revoked during unsubscribe" do
      gt_run do |broker, coordinator, events|
        consumer, attempts = joined_with_revoke_commit(broker, events)
        consumer.unsubscribe
        expect(attempts).to be == [{TP["t", 0] => 7}]
        expect(coordinator.group("g").offsets[["t", 0]]).to be == 7
        consumer.close
      end
    end

    it "commits from on_revoked during close" do
      gt_run do |broker, coordinator, events|
        consumer, attempts = joined_with_revoke_commit(broker, events)
        consumer.close
        expect(attempts).to be == [{TP["t", 0] => 7}]
        expect(coordinator.group("g").offsets[["t", 0]]).to be == 7
        expect(consumer.closed?).to be == true
        expect(ct_outcome {consumer.commit({TP["t", 0] => 8})}).to be_a(CK::ConsumerClosedError)
      end
    end

    it "refuses everything but commit while close is revoking" do
      gt_run do |broker, _coordinator, events|
        consumer = gt_consumer(broker, "c1", enable_auto_commit: false)
        seen = []
        gt_subscribe(consumer, "c1", events, ["t"], on_revoked: lambda {|_parts|
          seen << consumer.closed? << ct_outcome {consumer.poll(timeout: 0)}.class << ct_outcome {consumer.seek(TP["t", 0], 1)}.class
        })
        raise "did not join" unless ct_until {consumer.group_state == :stable && !consumer.assignment.empty?}
        consumer.close
        expect(seen).to be == [true, CK::ConsumerClosedError, CK::ConsumerClosedError]
      end
    end
  end

  describe "async commits and api_timeout" do
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    it "settles the handle of an asynchronous commit that is retrying when the consumer is closed" do
      gt_run do |broker, coordinator, _events, _task|
        cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
        consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 5, close_timeout: 0.3))
        begin
          consumer.assign([TP["t", 0]])
          coordinator.fail(8, 15, times: 10_000) # COORDINATOR_NOT_AVAILABLE: retried with backoff
          handle = consumer.commit_async({TP["t", 0] => 1})
          expect(ct_until {coordinator.request_count(8) >= 1}).to be == true
          consumer.close
          expect(handle.done?).to be == true
          expect(handle.error).to be_a(CK::ConsumerClosedError)
        ensure
          cluster.close
        end
      end
    end

    it "does not write offsets after the consumer was closed (asynchronous commit in retry backoff, external cluster)" do
      gt_run do |broker, coordinator, _events, _task|
        cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
        consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 5, close_timeout: 0.3, retry_backoff: 0.02,
          retry_backoff_max: 0.05))
        begin
          consumer.assign([TP["t", 0]])
          coordinator.fail(8, 15, times: 10_000)
          consumer.commit_async({TP["t", 0] => 1})
          expect(ct_until {coordinator.request_count(8) >= 1}).to be == true
          consumer.close
          coordinator.clear_faults
          expect(ct_until(0.6) {coordinator.group("g").offsets[["t", 0]] == 1}).to be == false
        ensure
          cluster.close
        end
      end
    end

    it "bounds committed() by api_timeout when the coordinator lookup stalls" do
      gt_run do |broker, coordinator, _events, _task|
        consumer = gt_consumer(broker, "c1", api_timeout: 0.3, request_timeout_overhead: 1)
        consumer.assign([TP["t", 0]])
        coordinator.delay(10, 5.0, times: 1)
        started = now
        expect(ct_outcome {consumer.committed([TP["t", 0]])}).to be_a(StandardError)
        expect(now - started).to be < 0.8
        consumer.close
      end
    end

    it "keeps the metadata refresh between coordinator lookup attempts inside the lookup's deadline" do
      # No broker is reachable and the refresh between two attempts stalls far longer than the deadline.
      cluster = Object.new
      def cluster.brokers = raise(CK::NoBrokerAvailableError.new([["h:1", CK::ConnectionError.new("down")]]))
      def cluster.refresh_metadata!(**) = sleep(2.0)
      def cluster.close_owner_connections(*) = nil
      settings = Struct.new(:retry_backoff, :retry_backoff_max, :clock, :random, :logger)
        .new(0.01, 0.01, CK::Runtime::CLOCK, Random.new(1), Console)
      coordinator = CK::Consumer::Group::Coordinator.new(cluster: cluster, group_id: "g", settings: settings)
      started = now
      Sync {expect(ct_outcome {coordinator.ensure!(deadline: 0.2)}).to be_a(StandardError)}
      expect(now - started).to be < 0.6
    end

    it "gives commit only what is left of api_timeout after a slow, successful coordinator lookup" do
      gt_run do |broker, coordinator, _events, _task|
        consumer = gt_consumer(broker, "c1", api_timeout: 0.5, request_timeout_overhead: 1)
        consumer.assign([TP["t", 0]])
        coordinator.delay(10, 0.35, times: 1) # the lookup succeeds after 0.35s of the 0.5s
        coordinator.delay(8, 5.0, times: 1)   # the commit itself never answers
        started = now
        expect(ct_outcome {consumer.commit({TP["t", 0] => 5})}).to be_a(StandardError)
        expect(now - started).to be < 0.7
        consumer.close
      end
    end

    it "gives committed() only what is left of api_timeout after a slow, successful coordinator lookup" do
      gt_run do |broker, coordinator, _events, _task|
        consumer = gt_consumer(broker, "c1", api_timeout: 0.5, request_timeout_overhead: 1)
        consumer.assign([TP["t", 0]])
        coordinator.delay(10, 0.35, times: 1)
        coordinator.delay(9, 5.0, times: 1)
        started = now
        expect(ct_outcome {consumer.committed([TP["t", 0]])}).to be_a(StandardError)
        expect(now - started).to be < 0.7
        consumer.close
      end
    end

    it "bounds commit by api_timeout when the coordinator never answers OffsetCommit" do
      gt_run do |broker, coordinator, _events, _task|
        consumer = gt_consumer(broker, "c1", api_timeout: 0.1, request_timeout: 0.5, request_timeout_overhead: 0.5)
        consumer.assign([TP["t", 0]])
        coordinator.delay(8, 5.0, times: 1)
        started = now
        error = ct_outcome {consumer.commit({TP["t", 0] => 1})}
        expect(error).to be_a(CK::RequestTimeoutError)
        expect(now - started).to be < 0.6
        consumer.close
      end
    end

    it "bounds committed by api_timeout when the coordinator never answers OffsetFetch" do
      gt_run do |broker, coordinator, _events, _task|
        consumer = gt_consumer(broker, "c1", api_timeout: 0.1, request_timeout: 0.5, request_timeout_overhead: 0.5)
        coordinator.delay(9, 5.0, times: 1)
        started = now
        error = ct_outcome {consumer.committed([TP["t", 0]])}
        expect(error).to be_a(CK::RequestTimeoutError)
        expect(now - started).to be < 0.6
        consumer.close
      end
    end
  end
end

describe "Async::Kafka::Consumer groups: synchronous commit that outlives close" do
  it "does not write offsets (nor reconnect) when close happened during the retry backoff" do
    gt_run do |broker, coordinator, _events, task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 5, close_timeout: 0.3,
        retry_backoff: 0.3, retry_backoff_max: 0.3))
      begin
        consumer.assign([TP["t", 0]]) # no membership: the identity stays anonymous
        coordinator.fail(8, 15, times: 1) # COORDINATOR_NOT_AVAILABLE once, then the real answer
        outcome = nil
        committer = task.async {outcome = ct_outcome {consumer.commit({TP["t", 0] => 1})}}
        expect(ct_until {coordinator.request_count(8) >= 1}).to be == true
        consumer.close # the commit now sleeps in its retry backoff
        sent = coordinator.request_count(8)
        committer.wait
        expect(outcome).to be_a(CK::ConsumerClosedError)
        expect(coordinator.request_count(8)).to be == sent
        expect(coordinator.group("g").offsets[["t", 0]]).to be == nil
      ensure
        consumer.close
        cluster.close
      end
    end
  end
end

describe "Async::Kafka::Consumer groups: committed() that outlives close" do
  it "does not look the coordinator up, send OffsetFetch or reconnect when close happened during the retry backoff" do
    gt_run do |broker, coordinator, _events, task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 5, close_timeout: 0.3,
        retry_backoff: 0.3, retry_backoff_max: 0.3))
      begin
        consumer.assign([TP["t", 0]])
        coordinator.fail(9, 15, times: 1) # COORDINATOR_NOT_AVAILABLE once, then the real answer
        outcome = nil
        reader = task.async {outcome = ct_outcome {consumer.committed([TP["t", 0]])}}
        expect(ct_until {coordinator.request_count(9) >= 1}).to be == true
        consumer.close # committed() now sleeps in its retry backoff
        sent = coordinator.request_count(9)
        finds = broker.requests_for(10).size
        reader.wait
        expect(outcome).to be_a(CK::ConsumerClosedError)
        expect(coordinator.request_count(9)).to be == sent
        expect(broker.requests_for(10).size).to be == finds
        owned = cluster.instance_variable_get(:@pool).instance_variable_get(:@connections).keys.select {|key| key.size == 3}
        expect(owned).to be == []
      ensure
        consumer.close
        cluster.close
      end
    end
  end

  it "does not look the coordinator up again when the consumer closes while committed() waits for the lookup" do
    gt_run do |broker, coordinator, _events, task|
      cluster = CK::Cluster.new(bootstrap_servers: broker.address, request_timeout_overhead: 1)
      consumer = CK::Consumer.new(cluster: cluster, **gt_options(client_id: "c1", api_timeout: 5, close_timeout: 0.3))
      begin
        consumer.assign([TP["t", 0]])
        coordinator.delay(10, 0.3, times: 1)
        outcome = nil
        reader = task.async {outcome = ct_outcome {consumer.committed([TP["t", 0]])}}
        sleep 0.05
        consumer.close
        reader.wait
        expect(outcome).to be_a(StandardError)
        expect(coordinator.request_count(9)).to be == 0
        owned = cluster.instance_variable_get(:@pool).instance_variable_get(:@connections).keys.select {|key| key.size == 3}
        expect(owned).to be == []
      ensure
        consumer.close
        cluster.close
      end
    end
  end
end
