# frozen_string_literal: true

require_relative "producer_support"
require_relative "consumer_support"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# Several clients on one injected Cluster: closing (or cancelling) one of them must not fail or duplicate the
# in-flight requests of the others. Cancelling a request closes its connection, so a Produce or Fetch connection
# that two clients shared would take the other client's in-flight request down with it.

# Runs the block with a broker and a shared cluster, in the reactor.
def sct_run(topics:)
  FakeBroker.run(topics: topics) do |broker, task|
    cluster = PK::Cluster.new(bootstrap_servers: [broker.address], request_timeout_overhead: 1)
    begin
      yield broker, cluster, task
    ensure
      cluster.close
    end
  end
end

# The first Produce is stored at once and answered only when the returned gate gets a token (the broker applied
# the request and the response is slow: a client that loses the connection meanwhile cannot know the outcome).
# The broker serves one connection's requests one at a time, so whatever is sent behind it on the same
# connection is queued at the broker but already in flight for the client.
def sct_hold_first_produce(broker)
  gate = Async::Queue.new
  calls = []
  broker.produce_hook = lambda do |call|
    calls << call
    next unless calls.size == 1
    call.partitions.each {|pc| call.broker.directory.append(pc.topic, pc.partition, pc.batches)}
    gate.pop
    FakeBroker::Fail.new(call.partitions.to_h {|pc| [[pc.topic, pc.partition], 0]})
  end
  [gate, calls]
end

describe "Async::Kafka clients sharing one Cluster" do
  describe "two producers" do
    [[:idempotent, true], [:not_idempotent, false]].each do |name, idempotent|
      [["close(flush: false)", ->(producer) {producer.close(flush: false)}],
       ["close with a cancelled closer", ->(producer) {
         closer = Async::Task.current.async {producer.close}
         sleep 0.01
         closer.stop
         producer.close(flush: false)
       }]].each do |how, closer|
        it "closing A (#{how}) does not fail or duplicate B's in-flight Produce (#{name})" do
          sct_run(topics: {"a" => 1, "b" => 1}) do |broker, cluster|
            opts = pt_options(idempotent: idempotent, cluster: cluster)
            a = PK::Producer.new(**opts)
            b = PK::Producer.new(**opts)
            gate, calls = sct_hold_first_produce(broker)
            handle_b = b.produce("b", "vb") # held at the broker
            expect(pt_until {calls.size == 1}).to be == true
            a.produce("a", "va") # in flight behind B's request, on the Produce connection if it were shared
            sleep 0.1
            closer.call(a)
            gate.enqueue(:go)
            report = pt_outcome {handle_b.wait(timeout: 5)}
            expect(report).to be_a(PK::DeliveryReport)
            sleep 0.1
            expect(pt_log(broker, "b", 0).map(&:value)).to be == %w[vb]
            expect(calls.count {|c| c.partitions.any? {|p| p.topic == "b"}}).to be == 1 # B's request was not resent
            expect(cluster).not.to be(:closed?)
            b.close(flush: false)
          end
        end
      end
    end
  end
  describe "two consumers" do
    [["close", ->(consumer) {consumer.close}],
     ["close with a cancelled closer", ->(consumer) {
       closer = Async::Task.current.async {consumer.close}
       closer.stop
       consumer.close
     }]].each do |how, closer|
      it "closing A (#{how}) does not fail or resend B's in-flight Fetch" do
        sct_run(topics: {"a" => 1, "b" => 1}) do |broker, cluster|
          broker.directory.log("b", 0).append(%w[vb])
          gate = Async::Queue.new
          calls = []
          broker.fetch_hook = lambda do |call|
            calls << call
            gate.pop if calls.size == 1 # B's Fetch is answered late; A's is queued behind it on the same connection
            nil
          end
          b = PK::Consumer.new(cluster: cluster, **ct_options)
          a = PK::Consumer.new(cluster: cluster, **ct_options)
          b.assign([TP["b", 0]])
          expect(ct_until {calls.size == 1}).to be == true
          a.assign([TP["a", 0]])
          sleep 0.1
          closer.call(a)
          gate.enqueue(:go)
          expect(ct_values(ct_collect(b, 1))).to be == %w[vb]
          first_fetches = calls.select {|c| c.partitions.any? {|p| p.topic == "b" && p.offset.zero?}}
          expect(first_fetches.size).to be == 1 # B's request was not resent
          expect(cluster).not.to be(:closed?)
          b.close
        end
      end
    end
  end

  describe "a producer and a consumer" do
    it "closing the consumer does not fail or resend the producer's in-flight Produce" do
      sct_run(topics: {"a" => 1, "b" => 1}) do |broker, cluster|
        gate, calls = sct_hold_first_produce(broker)
        producer = PK::Producer.new(cluster: cluster, **pt_options(idempotent: false))
        consumer = CK::Consumer.new(cluster: cluster, **ct_options)
        consumer.assign([TP["a", 0]])
        handle = producer.produce("b", "vb")
        expect(pt_until {calls.size == 1}).to be == true
        sleep 0.1
        consumer.close
        gate.enqueue(:go)
        expect(pt_outcome {handle.wait(timeout: 5)}).to be_a(PK::DeliveryReport)
        sleep 0.1
        expect(pt_log(broker, "b", 0).map(&:value)).to be == %w[vb]
        expect(calls.size).to be == 1
        producer.close(flush: false)
      end
    end

    it "closing the producer does not fail or resend the consumer's in-flight Fetch" do
      sct_run(topics: {"a" => 1, "b" => 1}) do |broker, cluster|
        broker.directory.log("b", 0).append(%w[vb])
        gate = Async::Queue.new
        calls = []
        broker.fetch_hook = lambda do |call|
          calls << call
          gate.pop if calls.size == 1
          nil
        end
        consumer = CK::Consumer.new(cluster: cluster, **ct_options)
        producer = PK::Producer.new(cluster: cluster, **pt_options(idempotent: false))
        consumer.assign([TP["b", 0]])
        expect(ct_until {calls.size == 1}).to be == true
        producer.produce("a", "va")
        sleep 0.1
        producer.close(flush: false)
        gate.enqueue(:go)
        expect(ct_values(ct_collect(consumer, 1))).to be == %w[vb]
        expect(calls.count {|c| c.partitions.any? {|p| p.topic == "b" && p.offset.zero?}}).to be == 1
        consumer.close
      end
    end
  end
  it "releases the Produce and Fetch connections of a closed client but keeps the cluster open" do
    sct_run(topics: {"t" => 1}) do |broker, cluster|
      producer = PK::Producer.new(cluster: cluster, **pt_options)
      consumer = CK::Consumer.new(cluster: cluster, **ct_options)
      broker.directory.log("t", 0).append(%w[v])
      consumer.assign([TP["t", 0]])
      producer.produce_sync("t", "p", timeout: 3)
      expect(ct_values(ct_collect(consumer, 1))).to be == %w[v]
      before = cluster.connections.size
      producer.close
      consumer.close
      expect(cluster.connections.size).to be < before
      # What stays is at most the cluster's own shared metadata connection ([node, :normal], no owner): a metadata
      # refresh that ran after the first one (any client's, timing dependent) keeps it open, as the cluster is.
      expect(cluster.connections.size).to be <= 1
      expect(ct_until {broker.open_connections == cluster.connections.size}).to be == true
      expect(cluster).not.to be(:closed?)
    end
  end
end
