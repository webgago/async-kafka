# frozen_string_literal: true

# B-02: a producer rides out a change of partition leader on a real three-broker cluster (the unit tests only had the
# fake broker). Inert unless KAFKA_CLUSTER is set; needs test/integration/cluster/docker-compose.yml.
require_relative "support"

if ENV["KAFKA_CLUSTER"]
  # B-50: counts what the producer still sends to the broker that went away. A "checkout" is every time a sender asks
  # the cluster for its leader connection (a dial that fails is counted too); a "Produce" is a request written on a
  # connection. Counted from the moment the broker is gone (the container exited) on.
  module ClCheckoutLog
    LOG = []
    MUTEX = Mutex.new

    def connection(node_id, purpose: :normal, owner: nil)
      MUTEX.synchronize {LOG << [node_id, purpose]}
      super
    end

    def self.install = (Async::Kafka::Cluster.prepend(self) unless Async::Kafka::Cluster < self)
    def self.clear = MUTEX.synchronize {LOG.clear}
    def self.produce_checkouts(node) = MUTEX.synchronize {LOG.count {|n, purpose| n == node && purpose == :produce}}
  end

  describe "Producer on a three-broker cluster" do
    # `how` is how the leader goes away: :stop (docker stop, a controlled shutdown that moves the leadership first) or :kill (the
    # process dies, connections break with no warning: the Sender#connection_failed path).
    def self.leader_change_test(how)
      it "loses and duplicates nothing when the leader of a partition is #{how == :kill ? "killed" : "stopped"} (acks=all, idempotence)" do
        run_leader_change(how)
      end
    end

    def run_leader_change(how)
      topic = cl_create_topic("cl-leader-change", partitions: 3)
      victim = cl_partition(topic, 0).leader
      led = 3.times.count {|p| cl_partition(topic, p).leader == victim}
      port = CL_PORTS.fetch(victim)
      puts "  partition 0 is led by node #{victim} (#{led} of 3 partitions); #{how == :kill ? "killing" : "stopping"} #{cl_container(victim)}"
      ClCheckoutLog.install
      ClCheckoutLog.clear
      ClRequestLog.install
      ClRequestLog.clear
      sent = 0
      handles = []
      resets = nil
      metadata_before = nil
      stopper = nil
      stopped_at = nil
      at_stop = nil
      Sync do
        producer = cl_producer(acks: :all, idempotent: true, linger: 0.005, delivery_timeout: 120, request_timeout: 10,
          retry_backoff_max: 1.0)
        started = cl_clock
        # About 200 records/s for as long as the stop takes, plus a tail on the surviving brokers.
        loop do
          i = sent
          handles << producer.produce(topic, "n-#{i}", key: "key-#{i % 11}")
          sent += 1
          if sent == 300
            metadata_before = ClRequestLog.count("MetadataRequest")
            stopper = cl_async {how == :kill ? cl_docker("kill", cl_container(victim)) : cl_stop(victim)}
          end
          if stopper && !stopper.alive? && stopped_at.nil?
            stopped_at = cl_clock
            at_stop = [ClCheckoutLog.produce_checkouts(victim), ClRequestLog.count("ProduceRequest", port)]
          end
          # keep producing for a few seconds after the broker is gone: that is the window B-50 is about
          break if stopped_at && sent >= 800 && cl_clock - stopped_at > 4 || cl_clock - started > 90
          sleep 0.005
        end
        handles.each {|h| h.wait(timeout: 110)}
        resets = producer.instance_variable_get(:@idempotence).resets_total
        producer.close
      end
      stopper.join
      checkouts = ClCheckoutLog.produce_checkouts(victim) - at_stop[0]
      produces = ClRequestLog.count("ProduceRequest", port) - at_stop[1]
      metadata_after = ClRequestLog.count("MetadataRequest")
      puts "  #{sent} records acknowledged; Metadata requests: #{metadata_before} before the stop, #{metadata_after - metadata_before} " \
        "from it on; producer id resets: #{resets}"
      puts "  B-50 (#{how}): after node #{victim} was gone: #{checkouts} Produce connection checkouts and #{produces} Produce " \
        "requests sent to it (#{led} partition(s) led by it)"
      expect(handles.size).to be == sent
      expect(sent).to be >= 800
      # Bound (B-50): a send to a dead leader fails fast and backs off; a handful of attempts per partition is expected.
      expect(checkouts).to be <= 20 * led

      begin
        # Wait for the new leaders, then read everything back: each value exactly once, in offset order per partition.
        cl_wait_partition(topic, 0, seconds: 60)
        records = cl_read_all(topic, 3)
        expect(records.map(&:value).sort).to be == sent.times.map {|i| "n-#{i}"}.sort
        records.group_by(&:partition).each_value do |rs|
          expect(rs.map(&:offset)).to be == rs.map(&:offset).sort
        end
        expect(resets).to be == 0
      ensure
        cl_restore(topic, partitions: 3)
      end
    end

    leader_change_test(:stop)
    leader_change_test(:kill)
  end
end
