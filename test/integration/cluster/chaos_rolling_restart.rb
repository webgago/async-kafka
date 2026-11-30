# frozen_string_literal: true

# Chaos: a rolling restart. The three brokers are restarted one by one (`docker restart`, a controlled shutdown first), each
# one only after the previous is back in every ISR, the way an operator or a Kubernetes StatefulSet does it, while an
# idempotent acks=all producer and a two-member consumer group run against a 3-partition, 3-replica topic
# (min.insync.replicas=2). Every broker leads partitions and one of them is the group coordinator, so leaders, the
# coordinator and every connection move at least once. See chaos_workload.rb for what is checked. Inert unless
# KAFKA_CLUSTER is set; needs test/integration/cluster/docker-compose.yml.
require_relative "chaos_support"

if ENV["KAFKA_CLUSTER"]
  describe "Clients during a rolling restart of the brokers" do
    def run_rolling_restart(protocol)
      topic = cl_create_topic("cl-chaos-rolling", partitions: 3)
      puts "  restarting kafka-cluster-b1, b2, b3 one by one (#{protocol} group protocol)"
      result = nil
      restart_times = []
      begin
        Sync do
          work = ClChaosWorkload.new(topic: topic, bootstrap: CL_BOOTSTRAP, group_protocol: protocol)
          begin
            work.start
            work.wait_until(60, "the warm-up") {work.acked >= 300 && work.delivered_unique >= 300}
            work.sample(:steady_before)
            (1..3).each do |node|
              started = cl_clock
              cl_during {cl_docker("restart", "-t", "30", cl_container(node))}
              3.times {|p| cl_wait_partition(topic, p, isr: [1, 2, 3], seconds: 180)}
              restart_times << (cl_clock - started).round(1)
              work.wait_progress(200) # traffic flows again before the next broker goes
            end
            work.wait_progress(400)
            work.sample(:steady_after)
            result = work.finish
          ensure
            work.shutdown
          end
        end
      ensure
        cl_restore(topic, partitions: 3)
      end
      puts "  restart of node 1, 2, 3 until back in every ISR: #{restart_times}s"
      cl_print_chaos("rolling restart, #{protocol}", result)
      result
    end

    # A stall is one broker's restart plus the election and rejoin: 20 s is generous (1.5 s and 3 s measured).
    [:classic, :consumer].each do |protocol|
      it "loses nothing, recovers and does not grow while the brokers are restarted one by one (#{protocol} group protocol)" do
        result = run_rolling_restart(protocol)
        cl_check_chaos(result, max_ack_latency: 20, max_consume_gap: 20)
      end
    end
  end
end
