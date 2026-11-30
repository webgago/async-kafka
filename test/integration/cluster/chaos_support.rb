# frozen_string_literal: true

# Shared by the chaos cluster tests (chaos_*.rb): the assertions on what ClChaosWorkload measured. Needs the same
# environment as support.rb (KAFKA_CLUSTER, the three-broker cluster). Inert unless KAFKA_CLUSTER is set.
require_relative "support"
require_relative "chaos_workload"

if ENV["KAFKA_CLUSTER"]
  # How much the process may grow across a scenario (after a GC): between the steady state before the disturbance and the
  # one after it, and between before the clients existed and after they were closed.
  CL_GROWTH = {
    # After a leader moves, the clients also connect to the new leaders while their connections to the others stay
    # pooled, so the steady count can rise by a connection per broker and purpose (3 brokers; producer, two group
    # members with fetch, coordinator and metadata connections): 7 seen after a 25 s pause. The pool bounds it; the
    # check after close (below) is the tight one.
    "steady" => {"threads" => 2, "fibers" => 20, "sockets" => 12},
    "closed" => {"threads" => 1, "fibers" => 4, "sockets" => 1}
  }.freeze

  # Runs the block (a slow docker command) in a thread while the reactor goes on serving the clients; returns its value.
  def cl_during(&block)
    thread = cl_async(&block)
    sleep 0.05 while thread.alive?
    thread.value
  end

  # Prints what a chaos run measured.
  def cl_print_chaos(label, result)
    r = result
    puts "  [#{label}] produced #{r["produced"]}, acked #{r["acked"]}, failed #{r["failed"]}, hung #{r["hung"]}; delivered #{r["delivered"]} " \
      "(#{r["delivered_unique"]} distinct, #{r["redelivered"]} redelivered, allowance #{r["redelivery_allowance"]}); rebalances #{r["rebalances"]}"
    puts "  [#{label}] stalls: longest acknowledgement #{r["max_ack_latency"]}s, longest gap between new records reaching the " \
      "application #{r["max_consume_gap"]}s"
    puts "  [#{label}] slowest acknowledgements: #{r["slowest_acks"]}"
    puts "  [#{label}] consumer errors #{r["consumer_error_count"]} #{r["consumer_errors"]}, commit errors #{r["commit_errors"]}, " \
      "produce errors #{r["produce_errors"]}, warnings #{r["warnings"]} #{r["warning_sample"].first(2)}"
    r["resources"].each {|name, sample| puts "  [#{label}] resources #{name}: #{sample}"}
  end

  # The checks every chaos scenario shares. max_ack_latency / max_consume_gap are the stall bounds in seconds; failures:
  # :none means no handle may fail (the scenario is sized so that every record is delivered), :allowed that a handle may
  # fail with a delivery error (and then must not hang).
  def cl_check_chaos(result, max_ack_latency:, max_consume_gap:, failures: :none)
    r = result
    expect(r["produce_errors"]).to be == {}
    expect(r["hung"]).to be == 0                 # every handle settled
    expect(r["acked"] + r["failed"].values.sum).to be == r["produced"]
    expect(r["acked"]).to be > 0
    if failures == :none
      expect(r["failed"]).to be == {}
    else
      r["failed"].each_key {|name| expect(name).to be =~ /Error\z/}
      expect(r["failed_messages"].all? {|message| !message.empty?}).to be == true
    end
    # Delivery: everything acknowledged was read, nothing was skipped, nothing came twice into the log, nothing unknown.
    expect(r["lost_count"]).to be == 0
    expect(r["gaps"]).to be == []
    expect(r["conflicts"]).to be == []
    expect(r["unknown"]).to be == []
    expect(r["twice_in_log"]).to be == []
    expect(r["wrong_place"]).to be == []
    expect(r["disordered"]).to be == []
    # The group may hand a record out again after it lost or gave up a partition (at most the batch not committed yet).
    expect(r["redelivered"]).to be <= r["redelivery_allowance"]
    expect(r["unexplained_redelivered"]).to be == 0
    expect(r["errors_logged"]).to be == 0
    # Stalls are bounded.
    expect(r["max_ack_latency"]).to be < max_ack_latency
    expect(r["max_consume_gap"]).to be < max_consume_gap
    # No growth: threads, fibers and sockets.
    res = r["resources"]
    CL_GROWTH["steady"].each do |what, slack|
      expect(res["steady_after"][what] - res["steady_before"][what]).to be <= slack
    end
    CL_GROWTH["closed"].each do |what, slack|
      expect(res["closed"][what] - res["baseline"][what]).to be <= slack
    end
  end
end
