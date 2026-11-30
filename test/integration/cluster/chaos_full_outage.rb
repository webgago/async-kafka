# frozen_string_literal: true

# Chaos: a full cluster outage. All three brokers are stopped for about 20 seconds and started again while an idempotent
# acks=all producer and a two-member consumer group run against a 3-partition, 3-replica topic (min.insync.replicas=2).
# The producer keeps accepting records meanwhile (200 per second, buffered) and has to deliver every one of them within
# delivery_timeout (120 s: the outage, the start of the brokers and the elections take about a minute, the backlog is
# then written in a few seconds); the consumers have to find the group again and resume from the committed positions.
# See chaos_workload.rb for what is checked. Inert unless KAFKA_CLUSTER is set; needs
# test/integration/cluster/docker-compose.yml.
require_relative "chaos_support"

if ENV["KAFKA_CLUSTER"]
  describe "Clients across a full outage of the cluster" do
    OUTAGE = 20 # seconds between the last broker being gone and the first one started again

    def run_full_outage(protocol)
      topic = cl_create_topic("cl-chaos-outage", partitions: 3)
      puts "  stopping all three brokers for #{OUTAGE}s (#{protocol} group protocol)"
      result = nil
      timings = {}
      begin
        Sync do
          work = ClChaosWorkload.new(topic: topic, bootstrap: CL_BOOTSTRAP, group_protocol: protocol)
          begin
            work.start
            work.wait_until(60, "the warm-up") {work.acked >= 300 && work.delivered_unique >= 300}
            work.sample(:steady_before)
            started = cl_clock
            (1..3).map {|node| cl_async {cl_docker("stop", "-t", "15", cl_container(node))}}.each {|thread| sleep 0.05 while thread.alive?}
            timings[:stopping] = (cl_clock - started).round(1)
            sleep OUTAGE
            backlog = work.produced - work.acked
            timings[:backlog] = backlog
            started = cl_clock
            (1..3).map {|node| cl_async {cl_docker("start", cl_container(node))}}.each {|thread| sleep 0.05 while thread.alive?}
            3.times {|p| cl_wait_partition(topic, p, isr: [1, 2, 3], seconds: 180)}
            timings[:back] = (cl_clock - started).round(1)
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
      puts "  outage: all brokers stopped in #{timings[:stopping]}s, #{timings[:backlog]} records unacknowledged at the end of the #{OUTAGE}s, " \
        "brokers started to every partition back in its full ISR: #{timings[:back]}s"
      cl_print_chaos("full outage, #{protocol}", result)
      result
    end

    # Everything buffered during the outage is acknowledged within delivery_timeout; the stall is the outage, the start of the
    # brokers (40 and 46 s measured) and the rejoin of the consumers.
    [:classic, :consumer].each do |protocol|
      it "delivers everything accepted during a full outage and resumes the group (#{protocol} group protocol)" do
        result = run_full_outage(protocol)
        cl_check_chaos(result, max_ack_latency: OUTAGE + 60, max_consume_gap: OUTAGE + 60)
      end
    end
  end
end
