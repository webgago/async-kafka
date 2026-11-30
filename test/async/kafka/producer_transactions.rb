# frozen_string_literal: true

require_relative "producer_support"
require_relative "group_support"

# A transactional producer against the fake transaction coordinator (FakeBroker, see its FakeTxn).
def tx_run(topics: {"t" => 2}, **options, &block)
  pt_run(topics: topics, transactional_id: "tx-1", **options, &block)
end

# The same against a fake broker that finalized transaction.version 2 (transaction protocol v2, KIP-890 part 2).
def tx2_run(topics: {"t" => 2}, **options, &block)
  pt_run(topics: topics, transactional_id: "tx-1", fake: {transaction_version: 2}, **options, &block)
end

def tx_visible(broker, topic = "t", partition = 0, committed: true)
  broker.directory.visible_records(topic, partition, committed: committed).map(&:value)
end

# The API keys of the transaction requests the fake coordinator saw, in order.
def tx_calls(broker) = broker.directory.txn_requests.map(&:first)

def tx_group(group_id = "g", generation: 3, member: "m-1", instance: nil)
  CK::GroupMetadata.new(group_id: group_id, generation_id: generation, member_id: member, group_instance_id: instance)
end

CK = Async::Kafka unless defined?(CK)

describe "Async::Kafka::Producer transactions" do
  with "configuration" do
    it "implies idempotence" do
      config = PK::Producer::Config.build(transactional_id: "x", logger: Class.new {def info(*) = nil}.new)
      expect(config.idempotent).to be == true
      expect(config.transactional_id).to be == "x"
      expect(config.transaction_timeout).to be == 60
    end

    it "refuses settings that conflict with idempotence" do
      expect {PK::Producer::Config.build(transactional_id: "x", idempotent: false)}.to raise_exception(PK::ConfigError)
      expect {PK::Producer::Config.build(transactional_id: "x", acks: 1)}.to raise_exception(PK::ConfigError)
      expect {PK::Producer::Config.build(transactional_id: "x", retries: 0)}.to raise_exception(PK::ConfigError)
      expect {PK::Producer::Config.build(transactional_id: "x", max_in_flight: 6)}.to raise_exception(PK::ConfigError)
    end

    it "validates transactional_id and transaction_timeout" do
      expect {PK::Producer::Config.build(transactional_id: "")}.to raise_exception(PK::ConfigError)
      expect {PK::Producer::Config.build(transactional_id: "x", transaction_timeout: 0)}.to raise_exception(PK::ConfigError)
      expect(PK::Producer::Config.build(transactional_id: "x", transaction_timeout: 5).transaction_timeout).to be == 5
    end

    it "leaves a producer without a transactional_id non-transactional" do
      pt_run(topics: {"t" => 1}) do |producer, broker|
        expect(producer.transactional?).to be == false
        expect(producer.transaction_state).to be == nil
        expect(pt_outcome {producer.begin_transaction}).to be_a(PK::StateError)
        expect(producer.produce("t", "plain").wait(timeout: 3)).to be_a(PK::DeliveryReport)
        expect(broker.directory.init_requests.first.message.transactional_id).to be == nil
      end
    end
  end

  with "init_transactions" do
    it "asks the transaction coordinator (FindCoordinator key_type 1) for a producer id of the transactional id" do
      tx_run do |producer, broker|
        expect(producer.transaction_state).to be == :uninitialized
        producer.init_transactions
        expect(producer.transaction_state).to be == :ready
        find = broker.requests_for(10).map(&:message)
        expect(find.map(&:key_type)).to be(:include?, 1)
        init = broker.directory.init_requests.last.message
        expect(init.transactional_id).to be == "tx-1"
        expect(init.transaction_timeout_ms).to be == 60_000
        expect(init.producer_id).to be == -1
        expect(broker.directory.transaction("tx-1").epoch).to be == 0
      end
    end

    it "sends transaction_timeout in milliseconds and is a no-op the second time" do
      tx_run(transaction_timeout: 7.5) do |producer, broker|
        producer.init_transactions
        producer.init_transactions
        expect(broker.directory.init_requests.size).to be == 1
        expect(broker.directory.init_requests.first.message.transaction_timeout_ms).to be == 7500
      end
    end

    it "is done by begin_transaction when it was not called" do
      tx_run do |producer, broker|
        producer.begin_transaction
        expect(producer.transaction_state).to be == :in_transaction
        expect(broker.directory.init_requests.size).to be == 1
      end
    end

    it "retries CONCURRENT_TRANSACTIONS and a moved coordinator" do
      tx_run do |producer, broker|
        broker.fail_next(22, 51, 16, 15)
        producer.init_transactions(timeout: 5)
        expect(producer.transaction_state).to be == :ready
        expect(broker.directory.init_requests.size).to be == 4 # three failures were answered before the success
      end
    end

    it "times out with WaitTimeoutError, stays :initializing and can be repeated" do
      tx_run do |producer, broker|
        broker.on(22) {FakeBroker::Hang.new}
        expect(pt_outcome {producer.init_transactions(timeout: 0.3)}).to be_a(PK::WaitTimeoutError)
        expect(producer.transaction_state).to be == :initializing
        broker.on(22) {|request| broker.send(:init_producer_id, request)}
        producer.init_transactions(timeout: 5)
        expect(producer.transaction_state).to be == :ready
      end
    end

    it "fails the producer for good on TRANSACTIONAL_ID_AUTHORIZATION_FAILED" do
      tx_run do |producer, broker|
        broker.fail_next(22, 53)
        error = pt_outcome {producer.init_transactions}
        expect(error).to be_a(PK::ProducerFatalError)
        expect(error.cause).to be_a(PK::Errors::TransactionalIdAuthorizationFailed)
        expect(producer.transaction_state).to be == :fatal_error
        expect(pt_outcome {producer.begin_transaction}).to be == error
        expect(pt_outcome {producer.produce("t", "x")}).to be == error
      end
    end

    it "treats INVALID_TRANSACTION_TIMEOUT as fatal" do
      tx_run do |producer, broker|
        broker.fail_next(22, 50)
        error = pt_outcome {producer.init_transactions}
        expect(error).to be_a(PK::ProducerFatalError)
        expect(error.cause).to be_a(PK::Errors::InvalidTransactionTimeout)
      end
    end
  end

  with "producing" do
    it "refuses records outside a transaction" do
      tx_run do |producer, broker|
        expect(pt_outcome {producer.produce("t", "a")}).to be_a(PK::StateError)
        producer.init_transactions
        expect(pt_outcome {producer.produce("t", "a")}).to be_a(PK::StateError)
        expect(pt_outcome {producer.produce_many("t", [{value: "a"}])}).to be_a(PK::StateError)
        producer.begin_transaction
        producer.produce("t", "a", partition: 0)
        producer.commit_transaction
        expect(pt_outcome {producer.produce("t", "b")}).to be_a(PK::StateError)
        expect(broker.produce_calls.size).to be == 1
      end
    end

    it "registers a partition before the first record goes there, once per transaction, in one batched request" do
      tx_run do |producer, broker|
        producer.begin_transaction
        handles = [producer.produce("t", "a", partition: 0), producer.produce("t", "b", partition: 1),
          producer.produce("t", "c", partition: 0)]
        producer.flush
        expect(handles.map {|h| h.wait(timeout: 3)}.size).to be == 3
        adds = broker.directory.txn_requests.select {|key, _| key == 24}.map(&:last)
        topics = adds.flat_map(&:v3_and_below_topics)
        expect(topics.flat_map(&:partitions).sort).to be == [0, 1]
        # the Produce request came after the AddPartitionsToTxn that named its partition
        expect(broker.directory.transaction("tx-1").partitions.sort).to be == [["t", 0], ["t", 1]]
        producer.produce("t", "d", partition: 0).wait(timeout: 3)
        expect(broker.directory.txn_requests.count {|key, _| key == 24}).to be == adds.size
        producer.abort_transaction
      end
    end

    it "sends the transactional id and marks the batches transactional" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "a", partition: 0).wait(timeout: 3)
        call = broker.produce_calls.first
        expect(call.request.message.transactional_id).to be == "tx-1"
        expect(call.partitions.first.batches.first.transactional?).to be == true
        producer.commit_transaction
      end
    end

    it "does not send to a partition the broker has not confirmed" do
      tx_run do |producer, broker|
        released = false
        broker.on(24) do |request|
          sleep 0.05 until released
          broker.send(:transaction_request, request)
        end
        producer.begin_transaction
        handle = producer.produce("t", "a", partition: 0)
        sleep 0.15
        expect(broker.produce_calls.size).to be == 0
        expect(handle.done?).to be == false
        released = true
        expect(handle.wait(timeout: 3)).to be_a(PK::DeliveryReport)
        expect(broker.produce_calls.size).to be == 1
        producer.commit_transaction
      end
    end
  end

  with "commit_transaction" do
    it "makes the records visible to read_committed after EndTxn(commit)" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "a", partition: 0)
        producer.produce("t", "b", partition: 0)
        expect(tx_visible(broker)).to be == []
        producer.commit_transaction
        expect(producer.transaction_state).to be == :ready
        expect(tx_visible(broker)).to be == %w[a b]
        end_txn = broker.directory.txn_requests.select {|key, _| key == 26}.map(&:last)
        expect(end_txn.size).to be == 1
        expect(end_txn.first.committed).to be == true
        expect(end_txn.first.transactional_id).to be == "tx-1"
        expect(end_txn.first.producer_id).to be == broker.directory.transaction("tx-1").producer_id
        expect(tx_calls(broker).last).to be == 26
      end
    end

    it "flushes without a flush call and waits for in-flight records" do
      tx_run(linger: 30, delivery_timeout: 60) do |producer, broker|
        producer.begin_transaction
        handles = 5.times.map {|i| producer.produce("t", "v#{i}", partition: 0)}
        producer.commit_transaction
        expect(handles.all?(&:done?)).to be == true
        expect(tx_visible(broker)).to be == %w[v0 v1 v2 v3 v4]
      end
    end

    it "sends no EndTxn for a transaction that touched nothing" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.commit_transaction
        producer.begin_transaction
        producer.abort_transaction
        expect(tx_calls(broker)).to be == []
        expect(producer.transaction_state).to be == :ready
      end
    end

    it "supports one transaction after another, keeping sequence numbers" do
      tx_run(topics: {"t" => 1}) do |producer, broker|
        3.times do |round|
          producer.begin_transaction
          producer.produce("t", "r#{round}-a")
          producer.produce("t", "r#{round}-b")
          producer.commit_transaction
        end
        expect(tx_visible(broker)).to be == %w[r0-a r0-b r1-a r1-b r2-a r2-b]
        sequences = pt_log(broker, "t", 0).map(&:base_sequence).uniq
        expect(sequences.size).to be == 3
        expect(broker.directory.transaction("tx-1").number).to be == 3
      end
    end

    it "retries EndTxn on CONCURRENT_TRANSACTIONS and a coordinator that moved" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "a", partition: 0)
        broker.fail_next(26, 51, 51, 16)
        producer.commit_transaction(timeout: 5)
        expect(tx_visible(broker)).to be == ["a"]
        expect(broker.directory.txn_requests.count {|key, _| key == 26}).to be == 4
      end
    end

    it "retries AddPartitionsToTxn on CONCURRENT_TRANSACTIONS" do
      tx_run do |producer, broker|
        producer.begin_transaction
        broker.fail_next(24, 51, 51)
        handle = producer.produce("t", "a", partition: 0)
        expect(handle.wait(timeout: 5)).to be_a(PK::DeliveryReport)
        producer.commit_transaction
        expect(tx_visible(broker)).to be == ["a"]
      end
    end

    it "keeps the :committing state when it times out and finishes when called again" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "a", partition: 0)
        broker.on(26) {FakeBroker::Hang.new}
        expect(pt_outcome {producer.commit_transaction(timeout: 0.4)}).to be_a(PK::WaitTimeoutError)
        expect(producer.transaction_state).to be == :committing
        expect(pt_outcome {producer.produce("t", "b")}).to be_a(PK::StateError)
        broker.on(26) {|request| broker.send(:transaction_request, request)}
        producer.commit_transaction(timeout: 5)
        expect(producer.transaction_state).to be == :ready
        expect(tx_visible(broker)).to be == ["a"]
      end
    end

    it "is only allowed in a transaction" do
      tx_run do |producer, broker|
        producer.init_transactions
        expect(pt_outcome {producer.commit_transaction}).to be_a(PK::StateError)
        expect(pt_outcome {producer.abort_transaction}).to be_a(PK::StateError)
        producer.begin_transaction
        expect(pt_outcome {producer.begin_transaction}).to be_a(PK::StateError)
        expect(pt_outcome {producer.init_transactions}).to be_a(PK::StateError)
        producer.abort_transaction
      end
    end
  end

  with "abort_transaction" do
    it "keeps the records invisible, also for read_uncommitted-style inspection of the log" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "a", partition: 0).wait(timeout: 3)
        producer.abort_transaction
        expect(producer.transaction_state).to be == :ready
        expect(tx_visible(broker)).to be == []
        expect(tx_visible(broker, committed: false)).to be == ["a"]
        end_txn = broker.directory.txn_requests.select {|key, _| key == 26}.map(&:last)
        expect(end_txn.map(&:committed)).to be == [false]
      end
    end

    it "fails the records that were not sent yet with TransactionAbortedError" do
      tx_run(linger: 30, delivery_timeout: 60) do |producer, broker|
        producer.begin_transaction
        handles = 3.times.map {|i| producer.produce("t", "v#{i}", partition: 0)}
        producer.abort_transaction
        errors = handles.map {|h| pt_outcome {h.wait(timeout: 3)}}
        expect(errors).to be(:all?) {|e| e.is_a?(PK::TransactionAbortedError)}
        expect(broker.produce_calls.size).to be == 0
        expect(tx_calls(broker)).to be == [] # nothing was registered, so there is nothing to end
      end
    end

    it "lets the next transaction commit after an abort" do
      tx_run(topics: {"t" => 1}) do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "lost").wait(timeout: 3)
        producer.abort_transaction
        producer.begin_transaction
        producer.produce("t", "kept")
        producer.commit_transaction
        expect(tx_visible(broker)).to be == ["kept"]
        expect(tx_visible(broker, committed: false)).to be == %w[lost kept]
      end
    end
  end

  with "#transaction" do
    it "commits when the block returns and returns its value" do
      tx_run do |producer, broker|
        value = producer.transaction do |p|
          expect(p).to be == producer
          producer.produce("t", "a", partition: 0)
          :done
        end
        expect(value).to be == :done
        expect(tx_visible(broker)).to be == ["a"]
        expect(producer.transaction_state).to be == :ready
      end
    end

    it "aborts and re-raises when the block raises" do
      tx_run do |producer, broker|
        error = pt_outcome do
          producer.transaction do
            producer.produce("t", "a", partition: 0).wait(timeout: 3)
            raise "boom"
          end
        end
        expect(error.message).to be == "boom"
        expect(producer.transaction_state).to be == :ready
        expect(tx_visible(broker)).to be == []
        expect(tx_visible(broker, committed: false)).to be == ["a"]
      end
    end

    it "aborts when a record failed and the commit raises TransactionAbortableError" do
      tx_run do |producer, broker|
        broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => 29})}
        error = pt_outcome {producer.transaction {producer.produce("t", "a", partition: 0)}}
        expect(error).to be_a(PK::TransactionAbortableError)
        expect(producer.transaction_state).to be == :ready
        broker.produce_hook = nil
        producer.transaction {producer.produce("t", "b", partition: 0)}
        expect(tx_visible(broker)).to be == ["b"]
      end
    end
  end

  with "abortable errors" do
    it "fail the commit, refuse more records, and are cleared by abort_transaction" do
      tx_run do |producer, broker|
        broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => 29})}
        producer.begin_transaction
        handle = producer.produce("t", "a", partition: 0)
        expect(pt_outcome {handle.wait(timeout: 3)}).to be_a(PK::Errors::TopicAuthorizationFailed)
        expect(pt_until {producer.transaction_state == :abortable_error}).to be == true
        error = pt_outcome {producer.commit_transaction}
        expect(error).to be_a(PK::TransactionAbortableError)
        expect(error.cause).to be_a(PK::Errors::TopicAuthorizationFailed) if error.cause
        expect(pt_outcome {producer.produce("t", "b")}).to be_a(PK::TransactionAbortableError)
        expect(pt_outcome {producer.send_offsets_to_transaction({["t", 0] => 1}, tx_group)}).to be_a(PK::TransactionAbortableError)
        broker.produce_hook = nil
        producer.abort_transaction
        expect(producer.transaction_state).to be == :ready
        producer.begin_transaction
        producer.produce("t", "c", partition: 0)
        producer.commit_transaction
        expect(tx_visible(broker)).to be == ["c"]
      end
    end

    it "wake a commit that is waiting for records" do
      tx_run do |producer, broker|
        broker.fail_next(24, 29) # TOPIC_AUTHORIZATION_FAILED for the partition
        producer.begin_transaction
        handle = producer.produce("t", "a", partition: 0)
        error = pt_outcome {producer.commit_transaction(timeout: 5)}
        expect(error).to be_a(PK::TransactionAbortableError)
        expect(handle.done?).to be == false
        producer.abort_transaction
        expect(pt_outcome {handle.wait(timeout: 3)}).to be_a(PK::TransactionAbortedError)
        expect(producer.transaction_state).to be == :ready
      end
    end

    it "bump the epoch on abort when the producer id was lost (UNKNOWN_PRODUCER_ID)" do
      tx_run(topics: {"t" => 1}) do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "first", partition: 0).wait(timeout: 3)
        broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => 59})}
        handle = producer.produce("t", "second")
        expect(pt_outcome {handle.wait(timeout: 3)}).to be_a(PK::Errors::UnknownProducerId)
        expect(pt_outcome {producer.commit_transaction}).to be_a(PK::TransactionAbortableError)
        broker.produce_hook = nil
        producer.abort_transaction
        init = broker.directory.init_requests.last.message
        expect(init.producer_id).to be == broker.directory.transaction("tx-1").producer_id
        expect(init.producer_epoch).to be == 0
        expect(broker.directory.transaction("tx-1").epoch).to be == 1
        producer.begin_transaction
        producer.produce("t", "third").wait(timeout: 3)
        producer.commit_transaction
        expect(tx_visible(broker)).to be == ["third"]
        expect(pt_log(broker, "t", 0).last.producer_epoch).to be == 1
        expect(pt_log(broker, "t", 0).last.base_sequence).to be == 0
      end
    end

    it "treat a delivery timeout as abortable" do
      tx_run(delivery_timeout: 1.2, request_timeout: 0.3, linger: 0.01) do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "a", partition: 0).wait(timeout: 3)
        broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => 6})} # NOT_LEADER_OR_FOLLOWER, retried until the timeout
        handle = producer.produce("t", "b", partition: 0)
        expect(pt_outcome {handle.wait(timeout: 5)}).to be_a(PK::DeliveryTimeoutError)
        expect(pt_outcome {producer.commit_transaction}).to be_a(PK::TransactionAbortableError)
        broker.produce_hook = nil
        producer.abort_transaction
        expect(producer.transaction_state).to be == :ready
      end
    end
  end

  with "review fixes" do
    it "bounds a coordinator request by the call's timeout" do
      tx_run do |producer, broker|
        broker.on(22) {FakeBroker::Hang.new}
        started = pt_now
        expect(pt_outcome {producer.init_transactions(timeout: 0.3)}).to be_a(PK::WaitTimeoutError)
        expect(pt_now - started).to be < 0.9
      end
    end

    it "only makes the transaction abortable when the broker rejects a record (INVALID_RECORD)" do
      tx_run do |producer, broker|
        broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => 87})}
        producer.begin_transaction
        pt_outcome {producer.produce("t", "bad", partition: 0).wait(timeout: 3)}
        expect(pt_outcome {producer.commit_transaction}).to be_a(PK::TransactionAbortableError)
        broker.produce_hook = nil
        producer.abort_transaction
        expect(producer.transaction_state).to be == :ready
        producer.transaction {producer.produce("t", "ok", partition: 0)}
        expect(tx_visible(broker)).to be == ["ok"]
      end
    end
  end

  with "fencing" do
    def newer_producer(broker)
      other = PK::Producer.new(bootstrap_servers: broker.address, **pt_options, transactional_id: "tx-1")
      other.init_transactions
      other
    end

    it "fails a producer whose EndTxn is answered PRODUCER_FENCED, with ProducerFencedError" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "old", partition: 0).wait(timeout: 3)
        other = newer_producer(broker)
        begin
          error = pt_outcome {producer.commit_transaction(timeout: 5)}
          expect(error).to be_a(PK::ProducerFencedError)
          expect(error).to be_a(PK::ProducerFatalError)
          expect(producer.transaction_state).to be == :fatal_error
          expect(pt_outcome {producer.begin_transaction}).to be == error
          expect(pt_outcome {producer.produce("t", "x")}).to be == error
          expect(tx_visible(broker, committed: false)).to be == ["old"]
          expect(tx_visible(broker)).to be == [] # the newer producer aborted the transaction
          other.begin_transaction
          other.produce("t", "new", partition: 0)
          other.commit_transaction
          expect(tx_visible(broker)).to be == ["new"]
        ensure
          other.close(flush: false)
        end
      end
    end

    it "fails on INVALID_PRODUCER_EPOCH from a Produce, whose records fail too" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "old", partition: 0).wait(timeout: 3)
        other = newer_producer(broker)
        begin
          # the old producer still has its partition registered locally: its next Produce carries the old epoch
          handle = producer.produce("t", "late", partition: 0)
          error = pt_outcome {handle.wait(timeout: 5)}
          expect(error).to be_a(PK::ProducerFencedError)
          expect(error.cause).to be_a(PK::Errors::InvalidProducerEpoch)
          expect(pt_until {producer.transaction_state == :fatal_error}).to be == true
          expect(pt_outcome {producer.commit_transaction}).to be_a(PK::ProducerFencedError)
          expect(tx_visible(broker)).to be == []
        ensure
          other.close(flush: false)
        end
      end
    end

    it "fails an InitProducerId with a stale epoch (KIP-360) as fenced" do
      tx_run do |producer, broker|
        producer.init_transactions
        other = newer_producer(broker)
        begin
          producer.begin_transaction
          expect(pt_outcome {producer.send_offsets_to_transaction({["t", 0] => 1}, tx_group)}).to be_a(PK::ProducerFencedError)
          expect(producer.transaction_state).to be == :fatal_error
        ensure
          other.close(flush: false)
        end
      end
    end

    it "does not touch the state of a producer that was never fenced" do
      tx_run do |producer, broker|
        producer.transaction {producer.produce("t", "a", partition: 0)}
        expect(producer.transaction_state).to be == :ready
        expect(tx_visible(broker)).to be == ["a"]
      end
    end
  end

  with "send_offsets_to_transaction" do
    it "adds the group, commits the offsets to the group coordinator, and applies them on commit" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "out", partition: 0)
        producer.send_offsets_to_transaction({PK::TopicPartition.new("in", 0) => 11, ["in", 1] => 5}, tx_group("grp", generation: 7, member: "m-9", instance: "i-1"))
        expect(broker.directory.groups["grp"]).to be == nil
        producer.commit_transaction
        calls = tx_calls(broker)
        expect(calls.index(25)).to be < calls.index(28)
        expect(calls.index(28)).to be < calls.index(26)
        add = broker.directory.txn_requests.find {|key, _| key == 25}.last
        expect(add.group_id).to be == "grp"
        expect(add.transactional_id).to be == "tx-1"
        commit = broker.directory.txn_requests.find {|key, _| key == 28}.last
        expect([commit.group_id, commit.generation_id, commit.member_id, commit.group_instance_id]).to be == ["grp", 7, "m-9", "i-1"]
        expect(commit.topics.flat_map {|t| t.partitions.map {|p| [t.name, p.partition_index, p.committed_offset]}}.sort).to be == [["in", 0, 11], ["in", 1, 5]]
        expect(broker.directory.groups["grp"].offsets).to be == {["in", 0] => 11, ["in", 1] => 5}
      end
    end

    it "does not apply the offsets when the transaction aborts" do
      tx_run do |producer, broker|
        producer.begin_transaction
        producer.send_offsets_to_transaction({["in", 0] => 3}, tx_group("grp"))
        producer.abort_transaction
        expect(broker.directory.groups["grp"]).to be == nil
        expect(tx_calls(broker)).to be == [25, 28, 26]
      end
    end

    it "alone makes a transaction the broker knows of (EndTxn is sent)" do
      tx_run do |producer, broker|
        producer.transaction {producer.send_offsets_to_transaction({["in", 0] => 3}, tx_group("grp"))}
        expect(broker.directory.groups["grp"].offsets).to be == {["in", 0] => 3}
      end
    end

    it "retries the retriable answers of both requests" do
      tx_run do |producer, broker|
        producer.begin_transaction
        broker.fail_next(25, 51)
        broker.fail_next(28, 51, 16)
        producer.send_offsets_to_transaction({["in", 0] => 3}, tx_group("grp"), timeout: 5)
        producer.commit_transaction
        expect(broker.directory.groups["grp"].offsets).to be == {["in", 0] => 3}
      end
    end

    it "makes the transaction abortable when the group coordinator rejects the member (ILLEGAL_GENERATION)" do
      tx_run do |producer, broker|
        producer.begin_transaction
        broker.fail_next(28, 22)
        error = pt_outcome {producer.send_offsets_to_transaction({["in", 0] => 3}, tx_group("grp"))}
        expect(error).to be_a(PK::TransactionAbortableError)
        expect(producer.transaction_state).to be == :abortable_error
        producer.abort_transaction
        expect(producer.transaction_state).to be == :ready
      end
    end

    it "validates its arguments and the state" do
      tx_run do |producer, broker|
        expect(pt_outcome {producer.send_offsets_to_transaction({["in", 0] => 3}, tx_group)}).to be_a(PK::StateError)
        producer.begin_transaction
        expect(pt_outcome {producer.send_offsets_to_transaction({["in", 0] => 3}, "g")}).to be_a(ArgumentError)
        expect(pt_outcome {producer.send_offsets_to_transaction({["in", 0] => -1}, tx_group)}).to be_a(ArgumentError)
        expect(pt_outcome {producer.send_offsets_to_transaction([["in", 0, 1]], tx_group)}).to be_a(ArgumentError)
        expect(producer.send_offsets_to_transaction({}, tx_group)).to be == producer
        expect(tx_calls(broker)).to be == []
        producer.abort_transaction
      end
    end
  end

  with "transaction protocol selection" do
    def versions_of(broker, api_key) = broker.requests_for(api_key).map(&:version).uniq

    it "keeps protocol v1 on a broker that reports no finalized features" do
      tx_run do |producer, broker|
        producer.transaction {producer.produce("t", "a", partition: 0)}
        expect(producer.instance_variable_get(:@transaction).protocol_v2?).to be == false
        expect(versions_of(broker, 26)).to be == [4]
        expect(versions_of(broker, 0)).to be == [11]
        expect(tx_calls(broker)).to be == [24, 26]
        expect(broker.directory.transaction("tx-1").epoch).to be == 0
      end
    end

    it "keeps protocol v1 when transaction.version is finalized below 2" do
      tx_run(fake: {transaction_version: 1}) do |producer, broker|
        producer.transaction {producer.produce("t", "a", partition: 0)}
        expect(producer.instance_variable_get(:@transaction).protocol_v2?).to be == false
        expect(versions_of(broker, 26)).to be == [4]
        expect(versions_of(broker, 0)).to be == [11]
        expect(tx_calls(broker)).to be == [24, 26]
      end
    end

    it "keeps protocol v1 when transaction.version is 2 but the broker does not offer EndTxn v5" do
      ranges = PK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges[26] = (0..4)
      tx_run(fake: {transaction_version: 2, ranges: ranges}) do |producer, broker|
        producer.transaction {producer.produce("t", "a", partition: 0)}
        expect(producer.instance_variable_get(:@transaction).protocol_v2?).to be == false
        expect(versions_of(broker, 26)).to be == [4]
        expect(tx_calls(broker)).to be == [24, 26]
      end
    end

    it "uses protocol v2 when transaction.version 2 is finalized" do
      tx2_run do |producer, broker|
        producer.transaction {producer.produce("t", "a", partition: 0)}
        expect(producer.instance_variable_get(:@transaction).protocol_v2?).to be == true
        expect(versions_of(broker, 26)).to be == [5]
        expect(versions_of(broker, 0)).to be == [12]
      end
    end

    it "does not use Produce v12 for a producer that is not transactional" do
      pt_run(topics: {"t" => 1}, fake: {transaction_version: 2}) do |producer, broker|
        producer.produce("t", "plain").wait(timeout: 3)
        expect(versions_of(broker, 0)).to be == [11]
      end
    end
  end

  with "transaction protocol v2" do
    def versions_of(broker, api_key) = broker.requests_for(api_key).map(&:version).uniq

    def txn_epoch(broker) = broker.directory.transaction("tx-1").epoch

    def idempotence_epoch(producer) = producer.instance_variable_get(:@idempotence).epoch

    it "adds partitions through Produce, with no AddPartitionsToTxn, and bumps the epoch on every commit" do
      tx2_run do |producer, broker|
        producer.init_transactions
        expect(txn_epoch(broker)).to be == 0
        3.times do |round|
          producer.begin_transaction
          handles = [producer.produce("t", "a#{round}", partition: 0), producer.produce("t", "b#{round}", partition: 1)]
          expect(pt_wait_all(handles).map(&:class).uniq).to be == [PK::DeliveryReport]
          expect(broker.directory.transaction("tx-1").partitions.sort).to be == [["t", 0], ["t", 1]]
          producer.commit_transaction
          expect(txn_epoch(broker)).to be == round + 1
          expect(idempotence_epoch(producer)).to be == round + 1
          expect(producer.transaction_state).to be == :ready
        end
        expect(tx_calls(broker)).to be == [26, 26, 26] # no AddPartitionsToTxn, no AddOffsetsToTxn
        expect(broker.directory.init_requests.size).to be == 1
        expect(tx_visible(broker, "t", 0)).to be == %w[a0 a1 a2]
        expect(tx_visible(broker, "t", 1)).to be == %w[b0 b1 b2]
        # every transaction wrote with the epoch the previous EndTxn handed out, the sequence numbers restarted at 0
        expect(pt_log(broker, "t", 0).map(&:producer_epoch)).to be == [0, 1, 2]
        expect(pt_log(broker, "t", 0).map(&:base_sequence)).to be == [0, 0, 0]
      end
    end

    it "sends EndTxn with the epoch it holds and keeps the producer id the broker answers with" do
      tx2_run do |producer, broker|
        producer.transaction {producer.produce("t", "a", partition: 0)}
        producer.transaction {producer.produce("t", "b", partition: 0)}
        ends = broker.directory.txn_requests.select {|key, _| key == 26}.map(&:last)
        expect(ends.map(&:producer_epoch)).to be == [0, 1]
        expect(ends.map(&:producer_id).uniq).to be == [broker.directory.transaction("tx-1").producer_id]
      end
    end

    it "switches to a new producer id when EndTxn answers one (epoch exhausted)" do
      tx2_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "a", partition: 0).wait(timeout: 3)
        txn = broker.directory.transaction("tx-1")
        old_id = txn.producer_id
        new_id = broker.directory.new_producer_id
        broker.on(26) do |request|
          reply = broker.send(:transaction_request, request)
          reply.producer_id = new_id
          reply.producer_epoch = 0
          txn.producer_id = new_id
          txn.epoch = 0
          reply
        end
        producer.commit_transaction
        expect(producer.instance_variable_get(:@idempotence).id).to be == new_id
        expect(idempotence_epoch(producer)).to be == 0
        expect(new_id).to be != old_id
        producer.begin_transaction
        producer.produce("t", "b", partition: 0).wait(timeout: 3)
        producer.commit_transaction
        expect(tx_visible(broker)).to be == %w[a b]
        expect(pt_log(broker, "t", 0).last.producer_id).to be == new_id
        expect(pt_log(broker, "t", 0).last.base_sequence).to be == 0
      end
    end

    it "makes nothing visible on abort, bumps the epoch, and lets the next transaction commit" do
      tx2_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "lost", partition: 0).wait(timeout: 3)
        producer.abort_transaction
        expect(tx_visible(broker)).to be == []
        expect(tx_visible(broker, committed: false)).to be == ["lost"]
        expect(txn_epoch(broker)).to be == 1
        expect(idempotence_epoch(producer)).to be == 1
        producer.begin_transaction
        producer.produce("t", "kept", partition: 0).wait(timeout: 3)
        producer.commit_transaction
        expect(tx_visible(broker)).to be == ["kept"]
        expect(pt_log(broker, "t", 0).last.producer_epoch).to be == 1
        expect(pt_log(broker, "t", 0).last.base_sequence).to be == 0
        expect(tx_calls(broker)).to be == [26, 26]
        expect(broker.directory.init_requests.size).to be == 1
      end
    end

    it "does not need an InitProducerId bump after an abort that lost the producer id (UNKNOWN_PRODUCER_ID)" do
      tx2_run(topics: {"t" => 1}) do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "first", partition: 0).wait(timeout: 3)
        broker.produce_hook = ->(_call) {FakeBroker::Fail.new({["t", 0] => 59})}
        handle = producer.produce("t", "second")
        expect(pt_outcome {handle.wait(timeout: 3)}).to be_a(PK::Errors::UnknownProducerId)
        expect(pt_outcome {producer.commit_transaction}).to be_a(PK::TransactionAbortableError)
        broker.produce_hook = nil
        producer.abort_transaction
        expect(broker.directory.init_requests.size).to be == 1 # the EndTxn bump is the only one
        expect(txn_epoch(broker)).to be == 1
        expect(idempotence_epoch(producer)).to be == 1
        producer.begin_transaction
        producer.produce("t", "third").wait(timeout: 3)
        producer.commit_transaction
        expect(tx_visible(broker)).to be == ["third"]
        expect(pt_log(broker, "t", 0).last.base_sequence).to be == 0
      end
    end

    it "sends no EndTxn and does not bump the epoch for a transaction that wrote nothing" do
      tx2_run do |producer, broker|
        producer.transaction {}
        producer.begin_transaction
        producer.abort_transaction
        expect(tx_calls(broker)).to be == []
        expect(txn_epoch(broker)).to be == 0
      end
    end

    it "fences a producer whose EndTxn names an epoch below the current one" do
      tx2_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "old", partition: 0).wait(timeout: 3)
        other = PK::Producer.new(bootstrap_servers: broker.address, **pt_options, transactional_id: "tx-1")
        begin
          other.init_transactions
          error = pt_outcome {producer.commit_transaction(timeout: 5)}
          expect(error).to be_a(PK::ProducerFencedError)
          expect(producer.transaction_state).to be == :fatal_error
          expect(tx_visible(broker)).to be == []
          other.begin_transaction
          other.produce("t", "new", partition: 0)
          other.commit_transaction
          expect(tx_visible(broker)).to be == ["new"]
        ensure
          other.close(flush: false)
        end
      end
    end

    it "fails the records of a fenced producer on INVALID_PRODUCER_EPOCH from the Produce" do
      tx2_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "old", partition: 0).wait(timeout: 3)
        other = PK::Producer.new(bootstrap_servers: broker.address, **pt_options, transactional_id: "tx-1")
        begin
          other.init_transactions
          error = pt_outcome {producer.produce("t", "late", partition: 0).wait(timeout: 5)}
          expect(error).to be_a(PK::ProducerFencedError)
          expect(pt_until {producer.transaction_state == :fatal_error}).to be == true
        ensure
          other.close(flush: false)
        end
      end
    end

    it "sends offsets with TxnOffsetCommit v5 only, and applies them on commit" do
      tx2_run do |producer, broker|
        producer.begin_transaction
        producer.produce("t", "out", partition: 0)
        producer.send_offsets_to_transaction({["in", 0] => 11, ["in", 1] => 5}, tx_group("grp", generation: 7, member: "m-9"))
        expect(broker.directory.groups["grp"]).to be == nil
        producer.commit_transaction
        expect(tx_calls(broker)).to be == [28, 26]
        expect(versions_of(broker, 28)).to be == [5]
        expect(broker.directory.groups["grp"].offsets).to be == {["in", 0] => 11, ["in", 1] => 5}
        expect(txn_epoch(broker)).to be == 1
        expect(tx_visible(broker)).to be == ["out"]
      end
    end

    it "does not apply the offsets when the transaction aborts, and still ends the transaction at the coordinator" do
      tx2_run do |producer, broker|
        producer.begin_transaction
        producer.send_offsets_to_transaction({["in", 0] => 3}, tx_group("grp"))
        producer.abort_transaction
        expect(broker.directory.groups["grp"]).to be == nil
        expect(tx_calls(broker)).to be == [28, 26]
        expect(txn_epoch(broker)).to be == 1
      end
    end

    it "alone makes a transaction the broker knows of" do
      tx2_run do |producer, broker|
        producer.transaction {producer.send_offsets_to_transaction({["in", 0] => 3}, tx_group("grp"))}
        expect(broker.directory.groups["grp"].offsets).to be == {["in", 0] => 3}
      end
    end

    it "makes the transaction abortable when the group coordinator rejects the member (ILLEGAL_GENERATION)" do
      tx2_run do |producer, broker|
        producer.begin_transaction
        broker.fail_next(28, 22)
        error = pt_outcome {producer.send_offsets_to_transaction({["in", 0] => 3}, tx_group("grp"))}
        expect(error).to be_a(PK::TransactionAbortableError)
        producer.abort_transaction # the broker may know of the transaction: EndTxn is sent
        expect(producer.transaction_state).to be == :ready
        expect(tx_calls(broker)).to be == [28, 26]
      end
    end
  end

  with "closing" do
    it "does not flush or wait for an open transaction" do
      tx_run(linger: 30, delivery_timeout: 60) do |producer, broker|
        producer.begin_transaction
        handle = producer.produce("t", "a", partition: 0)
        started = pt_now
        producer.close
        expect(pt_now - started).to be < 2
        expect(pt_outcome {handle.wait(timeout: 3)}).to be_a(PK::ProducerClosedError)
        expect(tx_visible(broker)).to be == []
      end
    end
  end

  with "Consumer#group_metadata" do
    it "needs a group_id" do
      ct_run(topics: {"t" => 1}) do |consumer, _broker|
        expect(pt_outcome {consumer.group_metadata}).to be_a(PK::ConfigError)
      end
    end

    it "is a snapshot of the membership" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, events, _task|
        consumer = gt_consumer(broker, "c1", group_instance_id: "inst-1")
        begin
          gt_subscribe(consumer, "c1", events)
          expect(gt_stable(consumer)).to be == true
          metadata = consumer.group_metadata
          expect(metadata).to be_a(CK::GroupMetadata)
          expect(metadata.group_id).to be == "g"
          expect(metadata.generation_id).to be == consumer.generation
          expect(metadata.generation_id).to be > 0
          expect(metadata.member_id).to be == consumer.member_id
          expect(metadata.group_instance_id).to be == "inst-1"
        ensure
          consumer.close
        end
      end
    end
  end
end
