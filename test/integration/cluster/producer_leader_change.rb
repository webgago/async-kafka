# frozen_string_literal: true

# B-02: a producer rides out a change of partition leader on a real three-broker cluster (the unit tests only had the
# fake broker). Inert unless KAFKA_CLUSTER is set; needs test/integration/cluster/docker-compose.yml.
require_relative "support"

if ENV["KAFKA_CLUSTER"]
  describe "Producer on a three-broker cluster" do
    it "loses and duplicates nothing when the leader of a partition is stopped (acks=all, idempotence)" do
      topic = cl_create_topic("cl-leader-change", partitions: 3)
      victim = cl_partition(topic, 0).leader
      puts "  partition 0 is led by node #{victim}; stopping #{cl_container(victim)}"
      ClRequestLog.install
      ClRequestLog.clear
      sent = 0
      handles = []
      resets = nil
      metadata_before = nil
      stopper = nil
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
            stopper = cl_async {cl_stop(victim)}
          end
          break if stopper && !stopper.alive? && sent >= 800 || cl_clock - started > 90
          sleep 0.005
        end
        handles.each {|h| h.wait(timeout: 110)}
        resets = producer.instance_variable_get(:@idempotence).resets_total
        producer.close
      end
      stopper.join
      metadata_after = ClRequestLog.count("MetadataRequest")
      puts "  #{sent} records acknowledged; Metadata requests: #{metadata_before} before the stop, #{metadata_after - metadata_before} " \
        "from it on; producer id resets: #{resets}"
      expect(handles.size).to be == sent
      expect(sent).to be >= 800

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
  end
end
