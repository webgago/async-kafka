# frozen_string_literal: true

require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# Records every log line.
class TruncationLogger
  attr_reader :lines

  def initialize = @lines = []

  %i[debug info warn error].each do |level|
    define_method(level) {|*args, &block| @lines << [level, *args, block&.call]}
  end

  def warnings = @lines.select {|line| line[0] == :warn}.map {|line| line.drop(2).join(" ")}
end

# One batch per record, so that a log can be cut at any offset.
def tr_append(log, values, **options) = values.each {|value| log.append([value], **options)}

def tr_state(consumer) = consumer.fetcher.positions[TP["t", 0]]

# What the Fetch requests carried for "t"-0: [fetch offset, last_fetched_epoch].
def tr_fetches(broker)
  broker.fetch_calls.flat_map {|call| call.request.message.topics.flat_map(&:partitions)}.map {|p| [p.fetch_offset, p.last_fetched_epoch]}
end

describe "Async::Kafka::Consumer log truncation (KIP-320)" do
  with "a Fetch response that carries a diverging epoch" do
    # The log keeps its leader epoch in the metadata (0) while its tail is replaced by a batch of epoch 1, so the
    # consumer's fetch is not fenced and the broker's own divergence check answers.
    def truncate_tail(log, keep, values)
      log.truncate_to(keep, 0)
      tr_append(log, values, epoch: 1)
    end

    it "sends the epoch of the last batch it read as last_fetched_epoch, and none after a seek" do
      ct_run(topics: {"t" => 1}) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        expect(ct_until {tr_fetches(broker).last == [3, 0]}).to be == true
        expect(tr_fetches(broker).first).to be == [0, 0] # the epoch ListOffsets gave for the reset position
        consumer.seek(TP["t", 0], 1)
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[b c]
        expect(tr_fetches(broker)).to be(:include?, [1, -1])
      end
    end

    it "moves the position back to the end of the epoch and reads the new records" do
      logger = TruncationLogger.new
      ct_run(topics: {"t" => 1}, logger: logger) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        truncate_tail(ct_log(broker), 1, %w[x y])
        records = ct_collect(consumer, 2)
        expect(ct_values(records)).to be == %w[x y]
        expect(records.map(&:offset)).to be == [1, 2]
        expect(consumer.position(TP["t", 0])).to be == 3
        expect(logger.warnings.size).to be == 1
        expect(logger.warnings.first).to be(:include?, "moving back to 1")
        expect(logger.warnings.first).to be(:include?, "Up to 2 records")
      end
    end

    it "leaves the position alone when it is not beyond the end of the epoch" do
      ct_run(topics: {"t" => 1}) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 1, max_records: 1))).to be == %w[a]
        expect(ct_until {tr_state(consumer).fetch_offset == 3}).to be == true # b and c are buffered
        truncate_tail(ct_log(broker), 2, %w[x])
        # b is below the end of epoch 0 and stays; c was lost, so what was buffered ahead is fetched again.
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[b c x].first(2) + %w[x]
        expect(consumer.position(TP["t", 0])).to be == 3
      end
    end

    it "does not move the position when nothing was truncated" do
      logger = TruncationLogger.new
      ct_run(topics: {"t" => 1}, logger: logger) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        tr_append(ct_log(broker), %w[d])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[d]
        expect(logger.warnings).to be == []
        expect(consumer.position(TP["t", 0])).to be == 4
      end
    end

    it "raises LogTruncationError with auto_offset_reset :none" do
      ct_run(topics: {"t" => 1}, auto_offset_reset: :none) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        consumer.seek(TP["t", 0], 0)
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        truncate_tail(ct_log(broker), 1, %w[x y])
        error = ct_outcome {ct_collect(consumer, 1)}
        expect(error).to be_a(CK::LogTruncationError)
        expect(error).to be_a(CK::OffsetOutOfRangeError)
        expect(error.divergent_offset).to be == 1
        expect(error.offset).to be == 3
      end
    end

    it "keeps working against a broker without Fetch v12: no epoch is sent and nothing is detected" do
      ranges = CK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges[1] = (4..11)
      FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker|
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
        begin
          tr_append(ct_log(broker), %w[a b c])
          consumer.assign([TP["t", 0]])
          expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
          tr_append(ct_log(broker), %w[d])
          expect(ct_values(ct_collect(consumer, 1))).to be == %w[d]
          expect(tr_fetches(broker).map(&:last).uniq).to be == [-1]
        ensure
          consumer.close
        end
      end
    end
  end

  with "a leader epoch that changes in the metadata" do
    # The leader keeps the log; only its epoch goes up (a restart, or a broker that was elected again).
    def bump_epoch(broker, epoch = 1) = (ct_log(broker).leader_epoch = epoch)

    it "validates the position with OffsetsForLeaderEpoch and goes on when the log was not truncated" do
      ct_run(topics: {"t" => 1}) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        bump_epoch(broker)
        tr_append(ct_log(broker), %w[d])
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[d]
        expect(broker.epoch_calls.size).to be == 1
        partition = broker.epoch_calls.first.message.topics.first.partitions.first
        expect([partition.leader_epoch, partition.current_leader_epoch]).to be == [0, 1]
        expect(tr_state(consumer).validate).to be == false
        expect(consumer.position(TP["t", 0])).to be == 4
      end
    end

    it "moves the position back when the new leader's log ends below it" do
      logger = TruncationLogger.new
      ct_run(topics: {"t" => 1}, logger: logger) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        ct_log(broker).truncate_to(1, 1)
        tr_append(ct_log(broker), %w[x y z])
        records = ct_collect(consumer, 3)
        expect(ct_values(records)).to be == %w[x y z]
        expect(records.map(&:offset)).to be == [1, 2, 3]
        expect(logger.warnings.size).to be == 1
        expect(logger.warnings.first).to be(:include?, "moving back to 1")
      end
    end

    it "raises LogTruncationError after a leader change with auto_offset_reset :none" do
      ct_run(topics: {"t" => 1}, auto_offset_reset: :none) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        consumer.seek(TP["t", 0], 0)
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        ct_log(broker).truncate_to(1, 1)
        tr_append(ct_log(broker), %w[x])
        error = ct_outcome {ct_collect(consumer, 1)}
        expect(error).to be_a(CK::LogTruncationError)
        expect(error.divergent_offset).to be == 1
      end
    end

    it "resets by auto_offset_reset when the leader does not know the epoch of the position at all" do
      logger = TruncationLogger.new
      ct_run(topics: {"t" => 1}, logger: logger, auto_offset_reset: :earliest) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        # The new log has nothing of epoch 0 (and, being a different log, starts again at offset 0).
        ct_log(broker).truncate_to(0, 1)
        tr_append(ct_log(broker), %w[x y])
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[x y]
        expect(logger.warnings.first).to be(:include?, "no longer knows the epoch")
      end
    end

    it "validates when a follower answered OFFSET_OUT_OF_RANGE and the leader is asked" do
      directory = FakeBroker::Directory.new({"t" => [1]})
      directory.prefer_replica("t", 0, 2)
      FakeBroker.run(directory: directory, node_id: 1) do |one, task|
        two = FakeBroker.new(node_id: 2, directory: directory).start(task)
        consumer = CK::Consumer.new(bootstrap_servers: one.address, **ct_options(client_rack: "r1"))
        begin
          directory.log("t", 0).append(%w[a b])
          consumer.assign([TP["t", 0]])
          expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
          expect(ct_until {tr_state(consumer).preferred_replica == 2}).to be == true
          two.fetch_hook = ->(_call) {FakeBroker::FetchFault.new(codes: {["t", 0] => 1}, cut: {})}
          directory.log("t", 0).append(%w[c])
          expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
          expect(one.epoch_calls.size).to be >= 1
        ensure
          consumer.close
          two.stop
        end
      end
    end

    it "carries on without validation against a broker that has no OffsetsForLeaderEpoch" do
      ranges = CK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges.delete(23)
      FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker|
        consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
        begin
          tr_append(ct_log(broker), %w[a b])
          consumer.assign([TP["t", 0]])
          expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
          bump_epoch(broker)
          tr_append(ct_log(broker), %w[c])
          expect(ct_values(ct_collect(consumer, 1))).to be == %w[c]
          expect(broker.epoch_calls).to be == []
        ensure
          consumer.close
        end
      end
    end

    it "does not validate a partition that was seeked: the position has no epoch" do
      ct_run(topics: {"t" => 1}) do |consumer, broker|
        tr_append(ct_log(broker), %w[a b c])
        consumer.assign([TP["t", 0]])
        consumer.seek(TP["t", 0], 1)
        expect(tr_state(consumer).position_epoch).to be == nil
        bump_epoch(broker)
        expect(ct_values(ct_collect(consumer, 2))).to be == %w[b c]
      end
    end
  end
end
