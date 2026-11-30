# frozen_string_literal: true

# B-01/B-04 follow-up: a consumer with incremental fetch sessions (KIP-227) rides out the loss of a partition leader on a
# real three-broker cluster. The sessions of the lost broker die with its connection; the partitions it led move to the
# surviving brokers, whose sessions have to grow (or start) with them. Inert unless KAFKA_CLUSTER is set; needs
# test/integration/cluster/docker-compose.yml.
require_relative "support"

if ENV["KAFKA_CLUSTER"]
  describe "Consumer with fetch sessions on a three-broker cluster" do
    # Longest wait for the next record that is accepted while the leader is gone (controlled shutdown, election and the
    # metadata refresh take a few seconds; the bound only has to catch a consumer that is stuck).
    MAX_STALL = 40

    # `how` is how the leader goes away: :stop (docker stop: controlled shutdown, the leadership moves first) or :kill
    # (the process dies and the connections break with no warning).
    def self.leader_change_test(how)
      it "reads every record once and in order, on incremental fetches, when a leader is #{how == :kill ? "killed" : "stopped"}" do
        run_fetch_session_leader_change(how)
      end
    end

    def run_fetch_session_leader_change(how)
      topic = cl_create_topic("cl-fetch-session", partitions: 3)
      victim = cl_partition(topic, 0).leader
      survivors = CL_PORTS.reject {|node, _| node == victim}.values
      puts "  partition 0 is led by node #{victim}; #{how == :kill ? "killing" : "stopping"} #{cl_container(victim)}"
      ClFetchLog.install
      ClFetchLog.clear
      sent = 0
      expected = Hash.new {|h, k| h[k] = []} # partition => values in the order they were produced
      got = Hash.new {|h, k| h[k] = []}
      stopper = nil
      stopped_at = nil
      during = nil
      incremental_before = nil
      max_gap = 0.0
      Sync do
        producer = cl_producer(acks: :all, idempotent: true, linger: 0.005, delivery_timeout: 120, request_timeout: 10,
          retry_backoff_max: 1.0)
        consumer = cl_consumer(fetch_sessions: true, auto_offset_reset: :earliest, fetch_max_wait: 0.3)
        consumer.assign(3.times.map {|p| TP[topic, p]})
        handles = []
        started = cl_clock
        last_record_at = started
        receive = lambda do
          records = consumer.poll(timeout: 0)
          unless records.empty?
            now = cl_clock
            max_gap = [max_gap, now - last_record_at].max
            last_record_at = now
            records.each {|r| got[r.partition] << r.value}
          end
        end
        loop do
          partition = sent % 3
          expected[partition] << "n-#{sent}"
          handles << producer.produce(topic, "n-#{sent}", partition: partition)
          sent += 1
          receive.call
          if sent == 300
            incremental_before = ClFetchLog.incremental.size
            ClFetchLog.clear
            stopper = cl_async {how == :kill ? cl_docker("kill", cl_container(victim)) : cl_stop(victim)}
          end
          if stopper && !stopper.alive? && stopped_at.nil?
            stopped_at = cl_clock
            during = ClFetchLog.entries # from the start of the stop until the broker is gone
            ClFetchLog.clear
          end
          break if stopped_at && sent >= 800 && cl_clock - stopped_at > 5 || cl_clock - started > 120
          sleep 0.005
        end
        handles.each {|h| h.wait(timeout: 110)}
        producer.close
        # Drain: everything that was acknowledged must arrive.
        deadline = cl_clock + 60
        until got.values.sum(&:size) >= sent || cl_clock > deadline
          before = got.values.sum(&:size)
          receive.call
          consumer.poll(timeout: 0.2).each {|r| got[r.partition] << r.value} if got.values.sum(&:size) == before
        end
        consumer.close
      end
      stopper.join
      after = ClFetchLog.entries
      incremental_after = ClFetchLog.incremental(survivors).size
      full_after = ClFetchLog.full(survivors).size
      puts "  #{sent} records; #{incremental_before} incremental Fetches before the stop; after it #{incremental_after} incremental " \
        "and #{full_after} full ones to the surviving brokers (#{after.size} in all); longest gap between records #{max_gap.round(2)}s"
      expect(sent).to be >= 800
      3.times {|p| expect(got[p]).to be == expected[p]}
      expect(max_gap).to be < MAX_STALL
      # The sessions came back on the surviving brokers: incremental requests went on (not a permanent fallback to full ones).
      expect(incremental_before).to be > 0
      # ... both while the broker went away and in the steady state afterwards (the last seconds of the run).
      expect(during.count {|port, _, epoch, _| epoch.positive? && survivors.include?(port)}).to be > 0
      expect(incremental_after).to be > 0
      expect(incremental_after).to be > full_after
    ensure
      cl_restore(topic, partitions: 3)
    end

    leader_change_test :stop
    leader_change_test :kill
  end
end
