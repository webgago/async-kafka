# frozen_string_literal: true

# B-12: a transactional producer rides out the stop of its transaction coordinator in the middle of a transaction on a
# real three-broker cluster (the transaction state log has three replicas, so another broker takes the partition over).
# The producer either commits after the failover or reports an error and aborts cleanly; either way a read_committed
# consumer sees each record at most once, and exactly the committed ones. Inert unless KAFKA_CLUSTER is set; needs
# test/integration/cluster/docker-compose.yml.
require_relative "support"

if ENV["KAFKA_CLUSTER"]
  # The node id of the transaction coordinator of `transactional_id` (FindCoordinator, key type 1).
  def cl_txn_coordinator(transactional_id)
    # The transaction state topic is created on first use: ask until the answer names a broker.
    cl_wait("a transaction coordinator for #{transactional_id}", seconds: 120, every: 1) do
      Sync do
        cluster = IT::Cluster.new(bootstrap_servers: CL_BOOTSTRAP)
        begin
          cluster.refresh_metadata!
          request = IT_MESSAGES::FindCoordinatorRequest.new(key: transactional_id, key_type: 1)
          response = cluster.request(cluster.brokers.first.node_id, request, version: 3)
          response.error_code.zero? && response.node_id >= 0 ? response.node_id : nil
        ensure
          cluster.close
        end
      end
    end
  end

  describe "Transactional producer on a three-broker cluster" do
    it "commits or aborts cleanly, with no duplicates, when its transaction coordinator is stopped mid-transaction" do
      topic = cl_create_topic("cl-txn-failover", partitions: 3)
      id = cl_unique("tx")
      victim = cl_txn_coordinator(id)
      puts "  transaction coordinator of #{id} is node #{victim}; stopping #{cl_container(victim)} mid-transaction"
      outcomes = []
      stopper = nil
      Sync do
        producer = cl_producer(transactional_id: id, linger: 0.005, delivery_timeout: 120, request_timeout: 10,
          retry_backoff_max: 1.0, transaction_timeout: 60)
        begin
          producer.init_transactions(timeout: 60)
          puts "  transaction protocol v2: #{producer.instance_variable_get(:@transaction).protocol_v2?}"
          # Three transactions: before the stop (commits), across the stop (commits after failover or aborts), after it.
          producer.transaction {20.times {|i| producer.produce(topic, "before-#{i}", key: "k#{i}")}}
          outcomes << [:committed, "before"]

          begin
            producer.begin_transaction
            40.times {|i| producer.produce(topic, "during-#{i}", key: "k#{i}")}
            producer.flush(timeout: 60)
            stopper = cl_async {cl_stop(victim)}
            sleep 0.5
            40.times {|i| producer.produce(topic, "during-#{40 + i}", key: "k#{i}")}
            producer.commit_transaction(timeout: 120)
            outcomes << [:committed, "during"]
          rescue IT::TransactionAbortableError, IT::WaitTimeoutError, IT::KafkaError => e
            puts "  the transaction across the stop failed with #{e.class}: #{e.message[0, 160]}"
            raise if producer.transaction_state == :fatal_error
            producer.abort_transaction(timeout: 120) unless producer.transaction_state == :ready
            outcomes << [:aborted, "during"]
          end
          puts "  transaction across the stop: #{outcomes.last.first}"

          producer.transaction(timeout: 120) {20.times {|i| producer.produce(topic, "after-#{i}", key: "k#{i}")}}
          outcomes << [:committed, "after"]
        ensure
          producer.close(flush: false)
        end
      end
      stopper&.join

      begin
        cl_wait_partition(topic, 0, seconds: 90)
        committed = Sync do
          consumer = cl_consumer(auto_offset_reset: :earliest, isolation_level: :read_committed)
          tps = 3.times.map {|p| TP[topic, p]}
          consumer.assign(tps)
          values = []
          deadline = cl_clock + 60
          quiet = 0
          # Nothing says when a read_committed consumer has everything, so read until a few polls in a row are empty.
          while quiet < 4 && cl_clock < deadline
            batch = consumer.poll(timeout: 1.0)
            quiet = batch.empty? ? quiet + 1 : 0
            values.concat(batch.map(&:value))
          end
          consumer.close
          values
        end
        expect(committed.tally.values.uniq).to be == [1] # no duplicates
        expected = outcomes.select {|state, _| state == :committed}.flat_map do |_, label|
          (label == "during" ? 80 : 20).times.map {|i| "#{label}-#{i}"}
        end
        expect(committed.sort).to be == expected.sort
        expect(committed.grep(/\Aduring-/).empty?).to be == (outcomes.assoc(:aborted) ? true : false) if outcomes.any? {|s, l| l == "during"}
      ensure
        cl_restore(topic, partitions: 3)
      end
    end
  end
end
