# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

describe "Async::Kafka::Consumer positions" do
  describe "starting offsets" do
    it "starts at the beginning with auto_offset_reset: :earliest" do
      ct_run(auto_offset_reset: :earliest) do |consumer, broker|
        ct_log(broker).append(%w[a b c])
        ct_log(broker).delete_before(1)
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[b c]
        expect(consumer.position(TP["t", 0])).to be == 3
      end
    end

    it "starts at the end with auto_offset_reset: :latest and sees only what is written later" do
      ct_run(auto_offset_reset: :latest) do |consumer, broker|
        ct_log(broker).append(%w[old1 old2])
        consumer.assign([TP["t", 0]])
        expect(consumer.position(TP["t", 0])).to be == 2
        expect(consumer.poll(timeout: 0.15)).to be == []
        ct_log(broker).append(%w[new1 new2])
        records = ct_collect(consumer, 2)
        expect(ct_values(records)).to be == %w[new1 new2]
        expect(records.first.offset).to be == 2
      end
    end

    it "does not let a late offset reset overwrite a position that position() resolved" do
      ct_run(topics: {"t" => 1}, auto_offset_reset: :latest) do |consumer, broker|
        ct_log(broker).append(%w[a b c])
        tp = TP["t", 0]
        consumer.assign([tp])
        consumer.pause(tp) # no background reset while paused
        expect(consumer.position(TP["t", 0])).to be == 3
        state = consumer.fetcher.positions[tp]
        ct_log(broker).append(%w[d e]) # the end offset moves on; an answer computed now would say 5
        consumer.fetcher.send(:reset_offsets, 1, [[state, state.token, :latest]]) # the late background reset
        expect(state.position).to be == 3
        expect(state.fetch_offset).to be == 3
        expect(consumer.position(TP["t", 0])).to be == 3
      end
    end

    it "keeps the position position() resolved when a background reset, started meanwhile, answers later" do
      ct_run(topics: {"t" => 1}, auto_offset_reset: :latest) do |consumer, broker, task|
        ct_log(broker).append(%w[a b c])
        arrived = Async::Queue.new
        release = Async::Queue.new
        calls = 0
        broker.on(2) do |request|
          calls += 1
          # The first ListOffsets (the lookup of `position`) is answered with the end offset at that time but held
          # back; the second (the background reset) is queued behind it and computed after the log grew.
          answer = broker.send(:default_response, request)
          if calls == 1
            arrived.push(true)
            release.pop
          end
          answer
        end
        tp = TP["t", 0]
        consumer.assign([tp])
        consumer.fetcher.hold([tp]) # no background reset while held (as during on_assigned of a group member)
        resolved = nil
        lookup = task.async {resolved = consumer.position(TP["t", 0])}
        arrived.pop # the lookup reached the broker
        ct_log(broker).append(%w[d e]) # the end offset moves from 3 to 5 while the lookup is outstanding
        consumer.fetcher.release([tp]) # the manager starts the background reset for the same partition
        state = consumer.fetcher.positions[tp]
        expect(ct_until {state.reset_inflight}).to be == true
        release.push(true)
        lookup.wait

        expect(resolved).to be == 3
        expect(ct_until {!state.reset_inflight}).to be == true
        expect(consumer.position(TP["t", 0])).to be == 3 # the late reset did not move the partition
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[d e] # and nothing was skipped
      end
    end

    it "raises NoOffsetError from poll and position with auto_offset_reset: :none, until a seek" do
      ct_run(auto_offset_reset: :none) do |consumer, broker|
        ct_log(broker).append(%w[a b c])
        consumer.assign([TP["t", 0], TP["t", 1]])
        error = ct_outcome {consumer.poll(timeout: 0.1)}
        expect(error).to be_a(CK::NoOffsetError)
        expect(error.partition).to be == 0
        error = ct_outcome {consumer.poll(timeout: 0.1)}
        expect(error).to be_a(CK::NoOffsetError)
        expect(error.partition).to be == 1
        expect(ct_outcome {consumer.position(TP["t", 0])}).to be_a(CK::NoOffsetError)
        consumer.seek(TP["t", 0], 1)
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[b c]
      end
    end

    it "uses the offsets given to assign, and keeps positions of partitions that stay assigned" do
      ct_run do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a b c d])
        ct_log(broker, "t", 1).append(%w[x y z])
        consumer.assign([TP["t", 0], TP["t", 1]], offsets: {TP["t", 0] => 2})
        records = ct_collect(consumer, 5)
        expect(records.select {|r| r.partition == 0}.map(&:value)).to be == %w[c d]
        expect(records.select {|r| r.partition == 1}.map(&:value)).to be == %w[x y z]
        ct_log(broker, "t", 1).append(%w[w])
        consumer.assign([TP["t", 1], TP["t", 2]])
        expect(consumer.assignment).to be == [TP["t", 1], TP["t", 2]]
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[w]
        expect(consumer.position(TP["t", 1])).to be == 4
        expect(ct_outcome {consumer.position(TP["t", 0])}).to be_a(CK::NotAssignedError)
      end
    end
  end

  describe "seek" do
    it "discards buffered data and continues at the sought offset" do
      ct_run do |consumer, broker|
        ct_log(broker).append(Array.new(40) {|i| "v#{i}"})
        consumer.assign([TP["t", 0]])
        expect(ct_values(consumer.poll(max_records: 5))).to be == %w[v0 v1 v2 v3 v4]
        expect(ct_until {consumer.fetcher.positions.buffered_records == 35}).to be == true
        consumer.seek(TP["t", 0], 30)
        expect(consumer.fetcher.positions.buffered_records).to be == 0
        expect(consumer.position(TP["t", 0])).to be == 30
        expect(ct_values(ct_collect(consumer, 10))).to be == (30...40).map {|i| "v#{i}"}
        consumer.seek(TP["t", 0], 3)
        expect(ct_values(consumer.poll(max_records: 2))).to be == %w[v3 v4]
      end
    end

    it "seek_to_beginning and seek_to_end resolve lazily" do
      ct_run do |consumer, broker|
        ct_log(broker).append(%w[a b c d])
        ct_log(broker).delete_before(1)
        consumer.assign([TP["t", 0], TP["t", 1]], offsets: {TP["t", 0] => 3, TP["t", 1] => 0})
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[d]
        consumer.seek_to_beginning(TP["t", 0])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[b c d]
        consumer.seek_to_end(TP["t", 0], TP["t", 1])
        expect(consumer.poll(timeout: 0.1)).to be == []
        expect(consumer.position(TP["t", 0])).to be == 4
        ct_log(broker).append(%w[e])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[e]
        consumer.seek_to_beginning(TP["t", 0], TP["t", 1])
        expect(consumer.position(TP["t", 0])).to be == 1
      end
    end

    it "leaves every partition alone when seek_to_end / seek_to_beginning names an unassigned one" do
      ct_run(topics: {"t" => 1}, auto_offset_reset: :earliest) do |consumer, broker|
        ct_log(broker).append(%w[a b c])
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 2})
        state = consumer.fetcher.positions[TP["t", 0]]
        expect(state.position).to be == 2
        expect {consumer.seek_to_end(TP["t", 0], TP["t", 9])}.to raise_exception(CK::NotAssignedError)
        expect {consumer.seek_to_beginning(TP["t", 9], TP["t", 0])}.to raise_exception(CK::NotAssignedError)
        expect(state.position).to be == 2
        expect(state.reset_strategy).not.to be == :latest
        expect(state.reset_strategy).not.to be == :earliest
        expect(ct_values(consumer.poll(max_records: 1))).to be == %w[c]
      end
    end

    it "ignores an answer to a fetch that was in flight when the partition was sought" do
      ct_run do |consumer, broker|
        ct_log(broker).append(Array.new(10) {|i| "v#{i}"})
        slow = true
        broker.fetch_hook = ->(_call) {slow && (slow = false; FakeBroker::Delay.new(0.25, nil))}
        consumer.assign([TP["t", 0]])
        expect(ct_until {broker.fetch_calls.size == 1}).to be == true
        consumer.seek(TP["t", 0], 7)
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[v7 v8 v9]
        sleep 0.4
        expect(consumer.poll(timeout: 0)).to be == [] # the stale answer for offset 0 never shows up
        expect(consumer.position(TP["t", 0])).to be == 10
      end
    end

    it "ignores an answer for a partition that was revoked, and starts fresh when it is assigned again" do
      ct_run do |consumer, broker|
        ct_log(broker, "t", 0).append(%w[a b c])
        ct_log(broker, "t", 1).append(%w[x y])
        slow = true
        broker.fetch_hook = ->(_call) {slow && (slow = false; FakeBroker::Delay.new(0.25, nil))}
        consumer.assign([TP["t", 0]])
        expect(ct_until {broker.fetch_calls.size == 1}).to be == true
        consumer.assign([TP["t", 1]])
        expect(consumer.assignment).to be == [TP["t", 1]]
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[x y]
        sleep 0.35
        expect(consumer.poll(timeout: 0)).to be == []
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 1})
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[b c]
      end
    end
  end

  describe "pause and resume" do
    it "stops fetching and returning a paused partition, drops its buffer, and refetches from the position" do
      ct_run(fetch_sessions: false) do |consumer, broker|
        ct_log(broker, "t", 0).append(Array.new(100) {|i| "a#{i}"})
        ct_log(broker, "t", 1).append(Array.new(10) {|i| "b#{i}"})
        consumer.assign([TP["t", 0], TP["t", 1]])
        expect(ct_until {consumer.fetcher.positions.buffered_records == 110}).to be == true
        first = consumer.poll(max_records: 10)
        expect(first.map(&:partition).uniq).to be == [0]
        consumer.pause(TP["t", 0])
        expect(consumer.paused).to be == [TP["t", 0]]
        expect(consumer.fetcher.positions.buffered_records).to be == 10 # partition 1 only
        sleep 0.15 # a request that was already on its way may still name the partition
        mark = broker.fetch_calls.size
        rest = ct_collect(consumer, 10, seconds: 1)
        expect(rest.map(&:partition).uniq).to be == [1]
        sleep 0.2
        later = broker.fetch_calls[mark..]
        expect(later.flat_map(&:partitions).map(&:partition).uniq).to be == [1]
        expect(consumer.poll(timeout: 0.05)).to be == []

        consumer.resume(TP["t", 0])
        expect(consumer.paused).to be == []
        again = ct_collect(consumer, 90)
        expect(ct_values(first + again)).to be == (0...100).map {|i| "a#{i}"}
        expect(again.first.offset).to be == 10
      end
    end

    it "loses no record and delivers none twice across repeated pause and resume" do
      ct_run do |consumer, broker|
        ct_log(broker).append(Array.new(200) {|i| i.to_s})
        consumer.assign([TP["t", 0]])
        got = []
        10.times do
          got.concat(consumer.poll(timeout: 0.3, max_records: 7))
          consumer.pause(TP["t", 0])
          consumer.resume(TP["t", 0])
        end
        got.concat(ct_collect(consumer, 200 - got.size))
        expect(got.map(&:offset)).to be == (0...200).to_a
      end
    end

    it "ignores an answer that arrives while the partition is paused" do
      ct_run do |consumer, broker|
        ct_log(broker).append(%w[a b c])
        slow = true
        broker.fetch_hook = ->(_call) {slow && (slow = false; FakeBroker::Delay.new(0.2, nil))}
        consumer.assign([TP["t", 0]])
        expect(ct_until {broker.fetch_calls.size == 1}).to be == true
        consumer.pause(TP["t", 0])
        sleep 0.35
        expect(consumer.fetcher.positions.buffered_records).to be == 0
        consumer.resume(TP["t", 0])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
      end
    end
  end

  describe "offsets that hold no records" do
    it "does not stall on a control-only tail and moves the position past it without refetching it" do
      ct_run(fetch_sessions: false) do |consumer, broker|
        log = ct_log(broker)
        log.append(%w[a b], producer_id: 1, transactional: true)
        log.append_control(:commit, producer_id: 1)
        log.append_control(:commit, producer_id: 2)
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
        expect(consumer.poll(timeout: 0.15)).to be == []
        expect(consumer.position(TP["t", 0])).to be == 4
        sleep 0.2
        offsets = broker.fetch_calls.last.partitions.map(&:offset)
        expect(offsets).to be == [4]
        log.append(%w[c])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
      end
    end

    it "keeps the buffer bounded when only control batches arrive and nobody polls" do
      # One batch per response: the fetch size is grown to one batch, then falls back to one byte again.
      ct_run(isolation_level: :read_uncommitted, max_partition_fetch_bytes: 1) do |consumer, broker|
        log = ct_log(broker)
        60.times {|i| log.append_control(:commit, producer_id: 100 + i)}
        consumer.assign([TP["t", 0]])
        state = consumer.instance_variable_get(:@fetcher).positions[TP["t", 0]]
        expect(ct_until(5) {state.fetch_offset == 60}).to be == true
        expect(state.buffer.instance_variable_get(:@chunks).size).to be <= 2
        expect(consumer.poll(timeout: 0.1)).to be == []
        expect(consumer.position(TP["t", 0])).to be == 60
      end
    end

    it "starts fetching right after control records when sought onto them" do
      ct_run do |consumer, broker|
        log = ct_log(broker)
        log.append(%w[a], producer_id: 1, transactional: true)
        log.append_control(:abort, producer_id: 1)
        log.append(%w[b])
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 1})
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[b]
        expect(ct_collect(consumer, 1, seconds: 0.1)).to be == []
        expect(consumer.position(TP["t", 0])).to be == 3
      end
    end

    it "handles compacted offsets: batches that start after the position and records with holes" do
      ct_run(fetch_sessions: false) do |consumer, broker|
        log = ct_log(broker)
        log.append(%w[a c e], offsets: [0, 2, 4], last_offset: 6)
        log.append(%w[x], base_offset: 20)
        log.append(%w[y z], offsets: [30, 33])
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 1})
        records = ct_collect(consumer, 5)
        expect(records.map(&:offset)).to be == [2, 4, 20, 30, 33]
        expect(ct_values(records)).to be == %w[c e x y z]
        expect(consumer.poll(timeout: 0.1)).to be == []
        expect(consumer.position(TP["t", 0])).to be == 34
        offsets = broker.fetch_calls.last.partitions.map(&:offset)
        expect(offsets).to be == [34]
      end
    end

    it "skips the records of a batch below the position (a seek into the middle of a batch)" do
      ct_run do |consumer, broker|
        ct_log(broker).append(%w[a b c d e])
        consumer.assign([TP["t", 0]], offsets: {TP["t", 0] => 3})
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[d e]
      end
    end
  end

  describe "truncated batches" do
    it "refetches from the partial batch's offset and delivers every record once" do
      ct_run do |consumer, broker|
        log = ct_log(broker)
        4.times {|i| log.append(Array.new(5) {|j| "#{i}-#{j}"})}
        cuts = 2
        broker.fetch_hook = lambda do |_call|
          next nil if cuts.zero?
          cuts -= 1
          FakeBroker::FetchFault.new(codes: {}, cut: {["t", 0] => 7})
        end
        consumer.assign([TP["t", 0]])
        records = ct_collect(consumer, 20)
        expect(records.map(&:offset)).to be == (0...20).to_a
        offsets = broker.fetch_calls.map {|c| c.partitions.first.offset}
        expect(offsets.first(3)).to be == [0, 15, 15]
      end
    end

    it "grows the partition fetch size when even the first batch does not fit, then resets it" do
      ct_run(max_partition_fetch_bytes: 100, fetch_max_bytes: 1_000_000) do |consumer, broker|
        log = ct_log(broker)
        log.append(Array.new(20) {|i| "x" * 100 + i.to_s})
        log.append(%w[small])
        broker.fetch_hook = lambda do |_call|
          FakeBroker::FetchFault.new(codes: {}, cut: {["t", 0] => ->(part, size) {[size - part.max_bytes, 0].max}})
        end
        consumer.assign([TP["t", 0]])
        records = ct_collect(consumer, 21)
        expect(records.size).to be == 21
        sizes = broker.fetch_calls.map {|c| c.partitions.first.max_bytes}
        expect(sizes.first).to be == 100
        expect(sizes.max).to be > 2000
        expect(sizes.last).to be == 100 # back to the configured size once a batch came through
      end
    end

    it "raises RecordTooLargeError for a batch bigger than the largest fetch size, only for that partition" do
      ct_run(max_partition_fetch_bytes: 100, fetch_max_bytes: 300) do |consumer, broker|
        ct_log(broker, "t", 0).append(Array.new(20) {|i| "x" * 100 + i.to_s})
        ct_log(broker, "t", 1).append(%w[ok])
        broker.fetch_hook = lambda do |_call|
          FakeBroker::FetchFault.new(codes: {}, cut: {["t", 0] => ->(part, size) {[size - part.max_bytes, 0].max}})
        end
        consumer.assign([TP["t", 0], TP["t", 1]])
        error = nil
        records = []
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3
        until error || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
          begin
            records.concat(consumer.poll(timeout: 0.2))
          rescue CK::FetchError => e
            error = e
          end
        end
        expect(error).to be_a(CK::RecordTooLargeError)
        expect(error.message).to be(:include?, "t-0 at offset 0")
        expect(error.message).to be(:include?, "300")
        records.concat(ct_collect(consumer, 1 - records.size, seconds: 1))
        expect(ct_values(records)).to be == %w[ok]
      end
    end
  end
end
