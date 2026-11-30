# frozen_string_literal: true

require_relative "consumer_support"
require "async/kafka/consumer/fetch_session"

FS_TP = Async::Kafka::TopicPartition unless defined?(FS_TP)
FS_SESSION = Async::Kafka::Consumer::FetchSession unless defined?(FS_SESSION)

# [session_id, session_epoch, partitions named, partitions forgotten] of every Fetch the broker received.
def fs_calls(broker)
  broker.fetch_calls.map do |call|
    message = call.request.message
    [message.session_id, message.session_epoch, call.partitions.map(&:partition).sort, call.forgotten.map(&:last).sort]
  end
end

def fs_wait_calls(broker, count = 2) = ct_until {broker.fetch_calls.size >= count}

describe "Async::Kafka::Consumer incremental fetch sessions (KIP-227)" do
  with "a consumer of three partitions" do
    it "starts with a full request that asks for a session, then continues it with a counting epoch" do
      ct_run(topics: {"t" => 3}) do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a b])
        consumer.assign([FS_TP["t", 0], FS_TP["t", 1], FS_TP["t", 2]])
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
        fs_wait_calls(broker, 4)
        calls = fs_calls(broker)
        expect(calls.first).to be == [0, 0, [0, 1, 2], []]
        id = broker.fetch_sessions.keys.first
        expect(broker.fetch_sessions.size).to be == 1
        rest = calls.drop(1)
        expect(rest.map(&:first).uniq).to be == [id]
        expect(rest.map {|c| c[1]}).to be == (1..rest.size).to_a
      end
    end

    it "sends only the partitions that changed, and no partition that did not" do
      ct_run(topics: {"t" => 3}) do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a b])
        consumer.assign([FS_TP["t", 0], FS_TP["t", 1], FS_TP["t", 2]])
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
        fs_wait_calls(broker, 4)
        later = fs_calls(broker).drop(1)
        expect(later.map {|c| c[2]}.flatten.uniq).to be == [0] # the offset of partition 0 moved; 1 and 2 stayed
        expect(later.map(&:last).flatten).to be == []
      end
    end

    it "does not lose a partition the answers omit: data that arrives later is read, lag and position follow" do
      ct_run(topics: {"t" => 3}) do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a])
        consumer.assign([FS_TP["t", 0], FS_TP["t", 1], FS_TP["t", 2]])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        sleep 0.2 # several answers that carry nothing for partitions 1 and 2
        expect(consumer.position(FS_TP["t", 2])).to be == 0
        ct_log(broker, "t", 2).append(%w[x y z])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[x y z]
        expect(consumer.position(FS_TP["t", 2])).to be == 3
        expect(ct_until {consumer.fetcher.positions[FS_TP["t", 2]].high_watermark == 3}).to be == true
        expect(consumer.fetcher.positions[FS_TP["t", 1]].high_watermark).to be == 0
        expect(consumer.fetcher.positions[FS_TP["t", 1]].error).to be == nil
      end
    end

    it "forgets a paused partition and sends it again, in full, when it is resumed" do
      ct_run(topics: {"t" => 3}) do |consumer, broker|
        ct_log(broker, "t", 1).append(%w[a b c])
        consumer.assign([FS_TP["t", 0], FS_TP["t", 1], FS_TP["t", 2]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        fs_wait_calls(broker, 3)
        consumer.pause(FS_TP["t", 2])
        expect(ct_until {fs_calls(broker).any? {|c| c.last == [2]}}).to be == true
        mark = broker.fetch_calls.size
        consumer.resume(FS_TP["t", 2])
        ct_log(broker, "t", 2).append(%w[late])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[late]
        expect(fs_calls(broker)[mark..].any? {|c| c[2].include?(2)}).to be == true
        expect(broker.fetch_calls.map {|c| c.request.message.session_epoch}.uniq.first).to be == 0
      end
    end

    it "forgets the partitions of a revoked assignment and adds the new ones" do
      ct_run(topics: {"t" => 3}) do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a])
        ct_log(broker, "t", 1).append(%w[b])
        consumer.assign([FS_TP["t", 0], FS_TP["t", 1]])
        expect(ct_values(ct_collect(consumer, 2)).sort).to be == %w[a b]
        consumer.assign([FS_TP["t", 1], FS_TP["t", 2]])
        ct_log(broker, "t", 2).append(%w[c])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
        calls = fs_calls(broker)
        expect(calls.any? {|c| c.last == [0]}).to be == true
        expect(calls.any? {|c| c[2].include?(2)}).to be == true
      end
    end
  end

  with "a session the broker lost" do
    it "answers FETCH_SESSION_ID_NOT_FOUND with a full request at once, without failing a partition" do
      ct_run(topics: {"t" => 2}) do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a])
        consumer.assign([FS_TP["t", 0], FS_TP["t", 1]])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        fs_wait_calls(broker, 3)
        broker.fetch_sessions.clear
        ct_log(broker, "t", 1).append(%w[b])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
        expect(ct_until {fs_calls(broker).drop(1).any? {|c| c[0] == 0 && c[1] == 0 && c[2] == [0, 1]}}).to be == true
        expect(consumer.fetcher.positions[FS_TP["t", 0]].error_count).to be == 0
        expect(ct_until {broker.fetch_sessions.size == 1}).to be == true
      end
    end

    it "answers INVALID_FETCH_SESSION_EPOCH with a full request at once" do
      ct_run(topics: {"t" => 1}) do |consumer, broker|
        ct_log(broker).append(%w[a])
        consumer.assign([FS_TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        fs_wait_calls(broker, 3)
        broker.fetch_session_fault = 71
        before = broker.fetch_calls.size
        ct_log(broker).append(%w[b])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
        expect(consumer.fetcher.positions[FS_TP["t", 0]].error_count).to be == 0
        expect(ct_until {fs_calls(broker)[before..].any? {|c| c[1] == 0 && c[0] == 0}}).to be == true
      end
    end

    it "keeps sending full requests when the broker has no room for a session" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        broker.fetch_session_slots = 0
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
        begin
          ct_log(broker).append(%w[a b])
          consumer.assign([FS_TP["t", 0]])
          expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
          fs_wait_calls(broker, 3)
          expect(fs_calls(broker).map {|c| c[0..1]}.uniq).to be == [[0, 0]]
          expect(broker.fetch_sessions.size).to be == 0
        ensure
          consumer.close
        end
      end
    end
  end

  with "a lost connection" do
    it "closes the old session with the final epoch on the new connection and starts a new one" do
      ct_run(topics: {"t" => 1}) do |consumer, broker|
        ct_log(broker).append(%w[a])
        consumer.assign([FS_TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        fs_wait_calls(broker, 3)
        old = broker.fetch_sessions.keys.first
        once = true
        broker.fetch_hook = lambda do |_call|
          next nil unless once
          once = false
          FakeBroker::Disconnect.new
        end
        ct_log(broker).append(%w[b])
        expect(ct_values(ct_collect(consumer, 1, seconds: 5))).to be == %w[b]
        expect(ct_until(3) {fs_calls(broker).any? {|c| c[1] == -1}}).to be == true
        calls = fs_calls(broker)
        closing = calls.index {|c| c[1] == -1 && c[0] == old}
        expect(closing).not.to be == nil
        expect(ct_until {fs_calls(broker)[closing + 1..].any? {|c| c[1] == 0 && c[0] == 0}}).to be == true
        expect(ct_until {broker.fetch_sessions.size == 1 && !broker.fetch_sessions.key?(old)}).to be == true
      end
    end
  end

  with "a consumer that is closed" do
    it "tells the broker to drop its session" do
      FakeBroker.run(topics: {"t" => 1}) do |broker|
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
        ct_log(broker).append(%w[a])
        consumer.assign([FS_TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        fs_wait_calls(broker, 3)
        expect(broker.fetch_sessions.size).to be == 1
        sleep 0.1 # let a long poll that is in flight end, so that its lane is idle: closing it then cannot be missed
        consumer.close
        expect(ct_until {broker.fetch_sessions.empty?}).to be == true
        expect(fs_calls(broker).last[1]).to be == -1
      end
    end
  end

  with "fetch_sessions: false" do
    it "sends every partition in every request, without a session" do
      ct_run(topics: {"t" => 2}, fetch_sessions: false) do |consumer, broker|
        ct_log(broker).append(%w[a])
        consumer.assign([FS_TP["t", 0], FS_TP["t", 1]])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
        fs_wait_calls(broker, 3)
        expect(fs_calls(broker).map {|c| [c[0], c[1], c[3]]}.uniq).to be == [[0, -1, []]]
        expect(broker.fetch_sessions.size).to be == 0
      end
    end
  end

  with "a broker without Fetch v7" do
    it "sends no session" do
      ranges = CK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges[1] = (4..6)
      FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker|
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
        begin
          ct_log(broker).append(%w[a])
          consumer.assign([FS_TP["t", 0]])
          expect(ct_values(ct_collect(consumer, 1))).to be == %w[a]
          expect(fs_calls(broker).map {|c| c[0..1]}.uniq).to be == [[0, -1]]
        ensure
          consumer.close
        end
      end
    end
  end

  describe "FetchSession" do
    def entry(topic, partition, offset, size = 100, epoch = nil)
      state = Struct.new(:topic, :partition, :leader_epoch).new(topic, partition, 0)
      Async::Kafka::Consumer::BrokerFetcher::Entry.new(state, 0, offset, size, epoch, nil, 0)
    end

    def response(id, error = 0) = Struct.new(:session_id, :error_code).new(id, error)

    it "counts the epoch up and wraps from the largest value to 1, never to 0" do
      session = FS_SESSION.new
      first = session.plan([entry("t", 0, 0)])
      expect(first.epoch).to be == 0
      session.complete(first, response(7))
      expect(session.epoch).to be == 1
      session.instance_variable_set(:@epoch, FS_SESSION::MAX_EPOCH)
      plan = session.plan([entry("t", 0, 1)])
      expect(plan.epoch).to be == FS_SESSION::MAX_EPOCH
      session.complete(plan, response(7))
      expect(session.epoch).to be == 1
    end

    it "plans only changes, forgets what is gone, and starts over from a session error" do
      session = FS_SESSION.new
      plan = session.plan([entry("t", 0, 0), entry("t", 1, 0)])
      session.complete(plan, response(5))
      same = session.plan([entry("t", 0, 0), entry("t", 1, 0)])
      expect(same.entries).to be == []
      moved = session.plan([entry("t", 0, 3), entry("t", 1, 0)])
      expect(moved.entries.map {|e| e.state.partition}).to be == [0]
      dropped = session.plan([entry("t", 1, 0)])
      expect(dropped.entries).to be == []
      expect(dropped.forgotten.map(&:partition)).to be == [0]
      session.complete(dropped, response(5))
      expect(session.size).to be == 1
      failed = session.plan([entry("t", 1, 0)])
      expect(session.complete(failed, response(0, 70))).to be == false
      expect(session.id).to be == 0
      expect(session.plan([entry("t", 1, 0)]).full).to be == true
    end

    it "remembers the leader epoch that was sent, not the one the state has when the answer arrives" do
      session = FS_SESSION.new
      session.complete(session.plan([entry("t", 0, 0)]), response(5))
      sent = entry("t", 0, 1)
      plan = session.plan([sent])
      expect(plan.entries.size).to be == 1
      sent.state.leader_epoch = 4 # the metadata moved it while the request was out
      session.complete(plan, response(5))
      later = entry("t", 0, 1)
      later.state.leader_epoch = 4
      later.leader_epoch = 4
      expect(session.plan([later]).entries.size).to be == 1 # the broker still has epoch 0: the change must be sent
    end

    it "closes a session it loses track of with the final epoch" do
      session = FS_SESSION.new
      session.complete(session.plan([entry("t", 0, 0)]), response(9))
      session.reset!
      plan = session.plan([entry("t", 0, 0)])
      expect([plan.session_id, plan.epoch, plan.full]).to be == [9, -1, true]
      session.complete(plan, response(0))
      expect(session.plan([entry("t", 0, 0)]).epoch).to be == 0
    end
  end
end
