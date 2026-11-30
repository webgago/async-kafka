# frozen_string_literal: true

require_relative "consumer_support"

TIDS_TP = Async::Kafka::TopicPartition unless defined?(TIDS_TP)

def tids_append(log, values) = values.each {|value| log.append([value])}

# [version, topic name, topic id] of every topic of every Fetch request the broker received.
def tids_requested(broker)
  broker.fetch_calls.flat_map do |call|
    call.request.message.topics.map {|t| [call.request.version, t.topic, t.topic_id]}
  end
end

describe "Async::Kafka::Consumer Fetch by topic id (KIP-516)" do
  it "names the topic by the id from Metadata, not by name, and maps the answer back" do
    ct_run(topics: {"t" => 1}) do |consumer, broker|
      tids_append(ct_log(broker), %w[a b c])
      consumer.assign([TIDS_TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
      id = broker.directory.topic_id("t")
      version, name, sent_id = tids_requested(broker).first
      expect(version).to be == 13
      expect(name).to be == ""
      expect(sent_id).to be == id
      expect(tids_requested(broker).map(&:last).uniq).to be == [id]
    end
  end

  it "follows a topic that was deleted and created again: refreshes the metadata, asks with the new id and starts over" do
    ct_run(topics: {"t" => 1}) do |consumer, broker|
      tids_append(ct_log(broker), %w[a b c])
      consumer.assign([TIDS_TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
      old_id = broker.directory.topic_id("t")
      broker.directory.recreate_topic("t")
      new_id = broker.directory.topic_id("t")
      expect(new_id).not.to be == old_id
      tids_append(ct_log(broker), %w[v0 v1 v2 v3 v4])
      # The position (3) belonged to the old topic: the new one is read from its start, none of it skipped.
      expect(ct_values(ct_collect(consumer, 5))).to be == %w[v0 v1 v2 v3 v4]
      expect(ct_until {tids_requested(broker).last.last == new_id}).to be == true
      # the old id is tried a bounded number of times, then dropped
      after = tids_requested(broker).drop_while {|r| r.last != new_id}
      expect(after.map(&:last).uniq).to be == [new_id]
    end
  end

  it "starts a recreated topic over even when it is shorter than the old position (not a log truncation)" do
    ct_run(topics: {"t" => 1}) do |consumer, broker|
      tids_append(ct_log(broker), %w[a b c d e])
      consumer.assign([TIDS_TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 5))).to be == %w[a b c d e]
      broker.directory.recreate_topic("t")
      tids_append(ct_log(broker), %w[v0 v1])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[v0 v1]
      expect(consumer.position(TIDS_TP["t", 0])).to be == 2
    end
  end

  it "raises LogTruncationError for a recreated topic with auto_offset_reset :none" do
    ct_run(topics: {"t" => 1}, auto_offset_reset: :none) do |consumer, broker|
      tids_append(ct_log(broker), %w[a b c])
      consumer.assign([TIDS_TP["t", 0]])
      consumer.seek(TIDS_TP["t", 0], 0)
      expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
      broker.directory.recreate_topic("t")
      tids_append(ct_log(broker), %w[v0 v1 v2 v3])
      error = ct_outcome {ct_collect(consumer, 1)}
      expect(error).to be_a(CK::LogTruncationError)
      expect(error.message).to be(:include?, "created again")
    end
  end

  it "recovers from INCONSISTENT_TOPIC_ID by refreshing the metadata" do
    ct_run(topics: {"t" => 1}) do |consumer, broker|
      tids_append(ct_log(broker), %w[a b])
      sent = 0
      broker.fetch_hook = lambda do |_call|
        sent += 1
        sent == 1 ? FakeBroker::FetchFault.new(codes: {["t", 0] => 103}, cut: {}) : nil
      end
      consumer.assign([TIDS_TP["t", 0]])
      expect(ct_values(ct_collect(consumer, 2))).to be == %w[a b]
    end
  end

  it "keeps naming topics on a broker without Fetch v13" do
    ranges = CK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
    ranges[1] = (4..12)
    FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker|
      consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
      begin
        tids_append(ct_log(broker), %w[a b c])
        consumer.assign([TIDS_TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        requested = tids_requested(broker)
        expect(requested.map(&:first).uniq).to be == [12]
        expect(requested.map {|r| r[1]}.uniq).to be == ["t"]
        expect(requested.map(&:last).uniq).to be == [Async::Kafka::Protocol::Message::ZERO_UUID]
      ensure
        consumer.close
      end
    end
  end

  it "names topics (Fetch v12) while the metadata has no topic ids, although the broker has Fetch v13" do
    ranges = CK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
    ranges[3] = (0..9) # Metadata before v10 carries no topic ids
    FakeBroker.run(topics: {"t" => 1}, ranges: ranges) do |broker|
      consumer = CK::Consumer.new(bootstrap_servers: broker.address, **ct_options)
      begin
        tids_append(ct_log(broker), %w[a b c])
        consumer.assign([TIDS_TP["t", 0]])
        expect(ct_values(ct_collect(consumer, 3))).to be == %w[a b c]
        expect(tids_requested(broker).map(&:first).uniq).to be == [12]
        expect(tids_requested(broker).map {|r| r[1]}.uniq).to be == ["t"]
      ensure
        consumer.close
      end
    end
  end
end
