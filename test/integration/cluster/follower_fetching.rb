# frozen_string_literal: true

# B-03: follower fetching (KIP-392) against brokers that run RackAwareReplicaSelector. Inert unless KAFKA_CLUSTER is set.
require_relative "support"

if ENV["KAFKA_CLUSTER"]
  describe "Consumer with client_rack on a three-broker cluster" do
    it "reads from the follower of its rack and falls back when that broker stops" do
      topic = cl_create_topic("cl-follower-fetch")
      info = cl_partition(topic)
      leader = info.leader
      follower = (info.replicas - [leader]).min
      port = CL_PORTS.fetch(follower)
      leader_port = CL_PORTS.fetch(leader)
      puts "  #{topic}-0: leader node #{leader} (#{CL_RACKS[leader]}), consumer in rack #{CL_RACKS[follower]} (node #{follower})"

      cl_produce(topic, Array.new(200) {|i| "a-#{i}"})

      ClRequestLog.install
      stopper = nil
      Sync do
        consumer = cl_consumer(client_rack: CL_RACKS[follower], auto_offset_reset: :earliest, fetch_max_wait: 0.3)
        tp = TP[topic, 0]
        consumer.assign([tp])
        got = []
        deadline = cl_clock + 60
        got.concat(consumer.poll(timeout: 1.0)) while got.size < 200 && cl_clock < deadline
        expect(got.map(&:value)).to be == Array.new(200) {|i| "a-#{i}"}

        # The leader named the follower (preferred_read_replica) and the later fetches went there.
        state = consumer.instance_variable_get(:@fetcher).positions.states.find {|s| s.tp == tp}
        expect(state.preferred_replica).to be == follower

        # New records: they must arrive through the follower, not the leader.
        # The log is cleared before producing: the fetcher may take the records while the producer still waits for its
        # acknowledgements, so the Fetch that carries them has to be inside the measured window.
        ClRequestLog.clear
        cl_produce(topic, Array.new(50) {|i| "b-#{i}"})
        more = []
        deadline = cl_clock + 30
        more.concat(consumer.poll(timeout: 1.0)) while more.size < 50 && cl_clock < deadline
        expect(more.size).to be == 50
        via_follower = ClRequestLog.count("FetchRequest", port)
        via_leader = ClRequestLog.count("FetchRequest", leader_port)
        puts "  Fetch requests while reading 50 more records: #{via_follower} to the follower, #{via_leader} to the leader"
        expect(via_follower).to be > 0
        expect(via_leader).to be == 0

        # Stop the follower: the consumer must carry on, from the leader. The log is cleared before the stop, not after it:
        # a Fetch to the leader may already be in flight (and carry the new records) when the stop returns, so counting
        # from after the stop races with it.
        ClRequestLog.clear
        stopper = cl_async {cl_stop(follower)}
        stopper.join
        cl_produce(topic, Array.new(50) {|i| "c-#{i}"})
        after = []
        deadline = cl_clock + 60
        after.concat(consumer.poll(timeout: 1.0)) while after.size < 50 && cl_clock < deadline
        expect(after.map(&:value)).to be == Array.new(50) {|i| "c-#{i}"}
        puts "  after the stop: #{ClRequestLog.count("FetchRequest", leader_port)} Fetch requests to the leader, " \
          "#{ClRequestLog.count("FetchRequest", port)} to the stopped follower"
        expect(ClRequestLog.count("FetchRequest", leader_port)).to be > 0
        consumer.close
      end
    ensure
      cl_restore(topic)
    end
  end
end
