# frozen_string_literal: true

# Transactional producer integration tests against a real Kafka broker. Inert unless KAFKA_BOOTSTRAP is set (see
# broker.rb). They use only this library's own clients (no Docker container needed). The broker needs the transaction
# state log to work with one broker: transaction.state.log.replication.factor=1 and transaction.state.log.min.isr=1
# (the repo's docker-compose.yml sets both).
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"]

  ITX_TP = Async::Kafka::TopicPartition unless defined?(ITX_TP)

  def itx_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"
  def itx_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def itx_topic(prefix, partitions = 1)
    name = itx_unique(prefix)
    Sync do
      cluster = it_cluster
      begin
        cluster.refresh_metadata!
        topic = IT_MESSAGES::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions,
          replication_factor: 1)
        request = IT_MESSAGES::CreateTopicsRequest.new(topics: [topic], timeout_ms: 10_000)
        cluster.request(cluster.brokers.first.node_id, request).topics.each do |result|
          IT::Errors.raise_for(result.error_code, "CreateTopics #{result.name}")
        end
      ensure
        cluster.close
      end
    end
    name
  end

  # The finalized transaction.version of the broker (0 when it reports none).
  def itx_transaction_version
    Sync do
      cluster = it_cluster
      begin
        cluster.refresh_metadata!
        cluster.connection(cluster.brokers.first.node_id).broker_versions.feature_level("transaction.version")
      ensure
        cluster.close
      end
    end
  end

  def itx_producer(transactional_id, **options)
    IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, transactional_id: transactional_id, linger: 0.005, **options)
  end

  def itx_consumer(isolation, **options)
    IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, auto_offset_reset: :earliest, isolation_level: isolation, **options)
  end

  # Values read from partition 0 until `count` arrived or `seconds` passed.
  def itx_read(topic, isolation, count, seconds: 20)
    consumer = itx_consumer(isolation)
    begin
      consumer.assign([ITX_TP.new(topic, 0)])
      values = []
      deadline = itx_clock + seconds
      while values.size < count && itx_clock < deadline
        values.concat(consumer.poll(timeout: 1.0).map(&:value))
      end
      values
    ensure
      consumer.close
    end
  end

  describe "Async::Kafka::Producer transactions against a real broker" do
    it "commits: a read_committed consumer sees the records (and read_uncommitted too)" do
      topic = itx_topic("tx-commit")
      Sync do
        producer = itx_producer(itx_unique("tx"))
        begin
          producer.init_transactions
          producer.begin_transaction
          3.times {|i| producer.produce(topic, "c#{i}", partition: 0)}
          producer.commit_transaction
          expect(producer.transaction_state).to be == :ready
        ensure
          producer.close
        end
        expect(itx_read(topic, :read_committed, 3)).to be == %w[c0 c1 c2]
        expect(itx_read(topic, :read_uncommitted, 3)).to be == %w[c0 c1 c2]
      end
    end

    it "runs the transaction protocol the broker finalized (v2 bumps the epoch on every transaction)" do
      topic = itx_topic("tx-proto")
      level = itx_transaction_version
      puts "  broker transaction.version=#{level}"
      Sync do
        producer = itx_producer(itx_unique("tx"))
        begin
          producer.init_transactions
          idempotence = producer.instance_variable_get(:@idempotence)
          expect(producer.instance_variable_get(:@transaction).protocol_v2?).to be == (level >= 2)
          epoch = idempotence.epoch
          3.times do |i|
            producer.transaction {producer.produce(topic, "p#{i}", partition: 0)}
            epoch += 1 if level >= 2
            expect(idempotence.epoch).to be == epoch
          end
          producer.begin_transaction
          producer.produce(topic, "dropped", partition: 0).wait(timeout: 20)
          producer.abort_transaction
          epoch += 1 if level >= 2
          expect(idempotence.epoch).to be == epoch
          producer.transaction {producer.produce(topic, "after", partition: 0)}
        ensure
          producer.close
        end
        expect(itx_read(topic, :read_committed, 4)).to be == %w[p0 p1 p2 after]
        expect(itx_read(topic, :read_uncommitted, 5)).to be == %w[p0 p1 p2 dropped after]
      end
    end

    it "aborts: read_committed never sees the records, read_uncommitted does" do
      topic = itx_topic("tx-abort")
      Sync do
        producer = itx_producer(itx_unique("tx"))
        begin
          producer.transaction {3.times {|i| producer.produce(topic, "kept#{i}", partition: 0)}}
          begin
            producer.transaction do
              2.times {|i| producer.produce(topic, "aborted#{i}", partition: 0).wait(timeout: 20)}
              raise "give up"
            end
          rescue RuntimeError => e
            expect(e.message).to be == "give up"
          end
          producer.transaction {producer.produce(topic, "after", partition: 0)}
        ensure
          producer.close
        end
        expect(itx_read(topic, :read_committed, 4)).to be == %w[kept0 kept1 kept2 after]
        expect(itx_read(topic, :read_uncommitted, 6)).to be == %w[kept0 kept1 kept2 aborted0 aborted1 after]
      end
    end

    it "spreads one transaction over several partitions and topics" do
      one = itx_topic("tx-multi-a", 2)
      two = itx_topic("tx-multi-b", 1)
      Sync do
        producer = itx_producer(itx_unique("tx"))
        begin
          reports = producer.transaction do
            [producer.produce(one, "a", partition: 0), producer.produce(one, "b", partition: 1),
              producer.produce(two, "c", partition: 0)]
          end
          expect(reports.map {|h| h.wait(timeout: 20).topic}).to be == [one, one, two]
        ensure
          producer.close
        end
        expect(itx_read(two, :read_committed, 1)).to be == ["c"]
      end
    end

    it "fences the older producer when a second one starts with the same transactional_id" do
      topic = itx_topic("tx-fence")
      id = itx_unique("tx")
      Sync do
        first = itx_producer(id)
        second = nil
        begin
          first.init_transactions
          first.begin_transaction
          first.produce(topic, "old", partition: 0).wait(timeout: 20)
          second = itx_producer(id)
          second.init_transactions # aborts the transaction of `first` and bumps the epoch
          error = begin
            first.commit_transaction(timeout: 30)
            nil
          rescue IT::Error => e
            e
          end
          expect(error).to be_a(IT::ProducerFencedError)
          expect(first.transaction_state).to be == :fatal_error
          second.transaction {second.produce(topic, "new", partition: 0)}
        ensure
          first.close(flush: false)
          second&.close
        end
        expect(itx_read(topic, :read_committed, 1)).to be == ["new"]
        expect(itx_read(topic, :read_uncommitted, 2)).to be == %w[old new]
      end
    end

    it "commits consumed offsets with the transaction (send_offsets_to_transaction)" do
      input = itx_topic("tx-eos-in")
      output = itx_topic("tx-eos-out")
      group = itx_unique("tx-group")
      Sync do
        seed = itx_producer(itx_unique("tx"))
        begin
          seed.transaction {4.times {|i| seed.produce(input, "in#{i}", partition: 0)}}
        ensure
          seed.close
        end
        consumer = itx_consumer(:read_committed, group_id: group, enable_auto_commit: false)
        producer = itx_producer(itx_unique("tx"))
        begin
          consumer.subscribe([input])
          records = []
          deadline = itx_clock + 30
          while records.size < 4 && itx_clock < deadline
            records.concat(consumer.poll(timeout: 1.0))
          end
          expect(records.size).to be == 4
          # An aborted read-process-write cycle commits no offsets ...
          begin
            producer.transaction do
              records.each {|r| producer.produce(output, "x-#{r.value}", partition: 0)}
              producer.send_offsets_to_transaction({ITX_TP.new(input, 0) => 2}, consumer.group_metadata)
              raise "abort this one"
            end
          rescue RuntimeError
            nil
          end
          expect(consumer.committed([ITX_TP.new(input, 0)])[ITX_TP.new(input, 0)]).to be_nil
          # ... a committed one commits the records and the offsets together.
          producer.transaction do
            records.each {|r| producer.produce(output, "y-#{r.value}", partition: 0)}
            producer.send_offsets_to_transaction({ITX_TP.new(input, 0) => 4}, consumer.group_metadata)
          end
          committed = consumer.committed([ITX_TP.new(input, 0)])[ITX_TP.new(input, 0)]
          expect(committed).to be == 4
        ensure
          producer.close
          consumer.close
        end
        expect(itx_read(output, :read_committed, 4)).to be == %w[y-in0 y-in1 y-in2 y-in3]
      end
    end
  end
end
