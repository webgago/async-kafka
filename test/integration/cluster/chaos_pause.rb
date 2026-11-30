# frozen_string_literal: true

# Chaos: a frozen broker. `docker pause` stops every process of the broker container while its TCP connections stay open and
# nothing answers: what a long GC pause or a network black hole looks like to a client. An idempotent acks=all producer
# and a two-member consumer group run against a 3-partition, 3-replica topic (min.insync.replicas=2) while the broker that
# leads partition 0 is frozen, once for longer than the request timeout and the session timeout (a failover has to happen
# and the zombie must be fenced when it wakes up), once for a short time that must not cause any error. See
# chaos_workload.rb for what is checked. Inert unless KAFKA_CLUSTER is set; needs test/integration/cluster/docker-compose.yml.
require_relative "chaos_support"

if ENV["KAFKA_CLUSTER"]
  describe "Clients while a broker is frozen" do
    LONG_PAUSE = 25  # s; above request_timeout (8) and the session timeout (6)
    SHORT_PAUSE = 2  # s; below both

    def run_pause(seconds, protocol:)
      topic = cl_create_topic("cl-chaos-pause", partitions: 3)
      victim = cl_partition(topic, 0).leader
      puts "  partition 0 is led by node #{victim}; freezing #{cl_container(victim)} for #{seconds}s (#{protocol} group protocol)"
      result = nil
      quiet = nil
      begin
        Sync do
          work = ClChaosWorkload.new(topic: topic, bootstrap: CL_BOOTSTRAP, group_protocol: protocol)
          begin
            work.start
            work.wait_until(60, "the warm-up") {work.acked >= 300 && work.delivered_unique >= 300}
            work.sample(:steady_before)
            before = [work.rebalance_events, work.consumer_error_count, work.warning_count, work.failed]
            cl_pause(victim)
            sleep seconds
            cl_unpause(victim)
            cl_wait_partition(topic, 0, seconds: 120) # a leader again (the thawed broker or a new one)
            3.times {|p| cl_wait_partition(topic, p, isr: [1, 2, 3], seconds: 180)}
            work.wait_progress(400)
            quiet = [work.rebalance_events - before[0], work.consumer_error_count - before[1], work.warning_count - before[2],
              work.failed - before[3]]
            work.sample(:steady_after)
            result = work.finish
          ensure
            work.shutdown
          end
        end
      ensure
        cl_restore(topic, partitions: 3)
      end
      cl_print_chaos("#{seconds}s pause, #{protocol}", result)
      [result, quiet]
    end

    # The bound on a stall: the freeze, then the broker is fenced by the controller (broker.session.timeout.ms, 9 s), the
    # leaders move, the clients notice (request_timeout 8 s), the consumers rejoin; 30 s on top (18 s and 15 s measured: the clients notice before the freeze is over).
    [:classic, :consumer].each do |protocol|
      it "loses nothing and recovers when a broker is frozen for longer than the timeouts (#{protocol} group protocol)" do
        result, = run_pause(LONG_PAUSE, protocol: protocol)
        cl_check_chaos(result, max_ack_latency: LONG_PAUSE + 30, max_consume_gap: LONG_PAUSE + 30)
      end
    end

    it "causes no error at all when a broker is frozen for less than the timeouts" do
      result, quiet = run_pause(SHORT_PAUSE, protocol: :classic)
      rebalances, consumer_errors, warnings, failed = quiet
      puts "  during the freeze and the minutes after it: #{rebalances} rebalances, #{consumer_errors} consumer errors, #{warnings} warnings, #{failed} failed records"
      expect(rebalances).to be == 0
      expect(consumer_errors).to be == 0
      expect(failed).to be == 0
      expect(warnings).to be == 0
      cl_check_chaos(result, max_ack_latency: 15, max_consume_gap: 15)
    end
  end
end
