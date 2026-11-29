# frozen_string_literal: true

# Deterministic repro of the acks=0 loss with the in-process fake broker (docs/dev/INVESTIGATIONS.md, section 2;
# backlog B-11). No real broker, no Docker.
#
# A real Kafka broker that fails a Produce with acks=0 (for example NOT_LEADER_OR_FOLLOWER right after the topic was
# created) cannot answer, so it drops the records and closes the connection. The fake broker's Disconnect action on
# the FIRST Produce emulates that. The producer then reports ALL handles as delivered (offset -1) and flush/close
# return normally, yet only 2 of the 3 batches are stored.
#
# Run from the repository root:
#
#   bundle exec ruby -Ilib docs/dev/repro/acks0_fake_repro.rb
#
# Expected output (exit status 1 because the loss is the point; 0 would mean "no loss"):
#
#   handles resolved ok: 15/15 (offsets [-1]); produce requests seen: 3
#   stored on broker:    10/15  [...]...
#   LOSS: producer acknowledged 15 records, broker stored 10
#
# `bundle exec` needs the Gemfile's optional group to resolve; if your environment points `gems.rb` at a local
# async-runner checkout, set ASYNC_RUNNER_PATH as described in docs/dev/STATUS.md.
require_relative "../../../test/async/kafka/producer_support"

Sync do
  FakeBroker.run(topics: {"t" => 1}) do |broker, _task|
    dropped = false
    broker.produce_hook = ->(_call) {dropped ? nil : (dropped = true; FakeBroker::Disconnect.new)}
    producer = PK::Producer.new(bootstrap_servers: broker.address, **pt_options(acks: 0, idempotent: false))
    results = []
    3.times do |round|
      handles = 5.times.map {|i| producer.produce("t", "r#{round}-#{i}", partition: 0)}
      results.concat(handles.map {|h| h.wait(timeout: 3).offset})
      producer.flush(timeout: 3)
      sleep 0.1 # let the broker's close be noticed, as a real round trip would
    end
    producer.close
    sleep 0.3
    stored = pt_log(broker, "t", 0).map(&:value)
    puts "handles resolved ok: #{results.size}/15 (offsets #{results.uniq.inspect}); produce requests seen: #{broker.requests_for(0).size}"
    puts "stored on broker:    #{stored.size}/15  #{stored.first(3).inspect}..."
    puts(stored.size == 15 ? "NO LOSS" : "LOSS: producer acknowledged #{results.size} records, broker stored #{stored.size}")
    exit(stored.size == 15 ? 0 : 1)
  end
end
