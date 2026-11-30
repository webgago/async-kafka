# frozen_string_literal: true

# Network faults between the clients and a real broker: Toxiproxy sits between them (the broker advertises the proxy's
# address, so the clients cannot bypass it). Every scenario runs an idempotent producer and a consumer group member
# through the proxy, injects a fault in the middle of the run, removes it, and then checks that
#   * nothing is lost or duplicated in the log (read back through the direct listener), in order per partition,
#   * the consumer saw every record, in order (duplicates only after a rebalance that lost or revoked the partitions),
#   * every delivery handle was resolved and no call hung (the whole run has a time limit),
#   * the same client objects work again afterwards (records produced a few seconds after the fault ended are
#     acknowledged and consumed within a bound), and
#   * closing both clients leaves no more sockets and fibers than there were before they were created.
# The measured stalls are printed. Inert unless KAFKA_NETWORK is set; see docs/TESTING.md ("The network suite").
require_relative "support"

if ENV["KAFKA_NETWORK"]
  # What a scenario's plan block gets: the proxy, a way to mark a new phase in the report, and sleep.
  class NfControl
    attr_reader :proxy, :marks, :rng

    def initialize(proxy, marks, rng)
      @proxy = proxy
      @marks = marks
      @rng = rng
    end

    def phase(name) = @marks << [nf_clock, name]
  end

  # Runs one scenario and returns what was measured; the scenario's own expectations are made by the caller.
  # rate: records per second, size: bytes per record. The clients get short timeouts (request_timeout 3 s plus an
  # overhead of 3 s, so a request is given up after 6 s and a Fetch after 3.5 s) unless the options say otherwise.
  def nf_run(name, rate: 100, size: 200, steady: 3, tail: 8, session_timeout: 10, producer: {}, consumer: {}, limit: 300, &plan)
    topic = nf_topic("nf-#{name}")
    proxy = NfProxy.new
    proxy.reset!
    events = NfEvents.new
    sent_at = {}
    acked_at = {}
    failures = []
    received = []
    first_seen = {}
    corrupt = []
    poll_errors = []
    marks = [[nf_clock, "steady"]]
    seed = rand(1 << 30)
    out = {topic: topic, seed: seed}
    timeouts = {request_timeout: 3, request_timeout_overhead: 3}

    Sync do |task|
      task.with_timeout(limit) do
        before = nf_resources
        prod = cons = nil
        prod = NF::Producer.new(bootstrap_servers: NF_PROXIED, client_id: "nf-producer", idempotent: true, acks: :all, linger: 0.005,
          delivery_timeout: 200, retry_backoff_max: 0.5, instrumentation: events, **timeouts, **producer)
        cons = NF::Consumer.new(bootstrap_servers: NF_PROXIED, client_id: "nf-consumer", group_id: "#{topic}-g", auto_offset_reset: :earliest,
          session_timeout: session_timeout, heartbeat_interval: 1, fetch_max_wait: 0.5, instrumentation: events, **timeouts, **consumer)
        cons.subscribe([topic])
        stop = false
        closed = false
        poller = task.async do
          until stop
            begin
              cons.poll(timeout: 0.5).each do |r|
                now = nf_clock
                if (seq = nf_seq(r.value, size))
                  received << [r.partition, r.offset, seq]
                  first_seen[seq] ||= now
                else
                  corrupt << [r.partition, r.offset]
                end
              end
            rescue NF::Error => e
              poll_errors << "#{e.class}: #{e.message}"
              sleep 0.2
            end
          end
        end
        deadline = nf_clock + 30
        sleep 0.2 until cons.assignment.size == NF_PARTITIONS || nf_clock > deadline
        raise "the consumer got no assignment before the fault" unless cons.assignment.size == NF_PARTITIONS
        generation_before = cons.generation
        member_before = cons.member_id
        prod_cluster = prod.instance_variable_get(:@cluster)
        started = nf_clock
        marks[0][0] = started

        plan_done = nil
        ctl = NfControl.new(proxy, marks, Random.new(seed))
        plan_task = task.async do
          sleep steady
          plan.call(ctl)
        ensure
          plan_done = nf_clock
          marks << [plan_done, "recovered"] unless marks.last.last == "recovered"
        end

        seq = 0
        loop do
          if plan_done && nf_clock - plan_done >= tail
            break
          end
          wait = started + seq.fdiv(rate) - nf_clock
          sleep wait if wait > 0
          s = seq
          seq += 1
          sent_at[s] = nf_clock
          prod.produce(topic, nf_payload(s, size), partition: s % NF_PARTITIONS) do |handle|
            acked_at[s] = nf_clock
            failures << [s, handle.error] if handle.failed?
          end
        end
        plan_task.wait
        out[:total] = seq
        prod.flush(timeout: 120)
        until first_seen.size == seq
          raise "the consumer got #{first_seen.size} of #{seq} records" if nf_clock > acked_at.values.max + 90
          sleep 0.2
        end
        out[:consumed_at] = nf_clock
        out[:assignment] = cons.assignment.size
        out[:generation] = [generation_before, cons.generation]
        out[:member_changed] = member_before != cons.member_id
        out[:producer_connections] = prod_cluster.connections.size
        out[:consumer_connections] = cons.cluster.connections.size
        out[:producer_resets] = prod.instance_variable_get(:@idempotence).resets_total
        stop = true
        poller.wait
        cons.close
        prod.close
        closed = true
        out[:before] = before
      ensure
        # a failed scenario must not leave the clients (and their fibers) behind to block the reactor's shutdown
        unless closed
          stop = true
          proxy.reset!
          [cons, prod].each {|client| client&.close(**(client.is_a?(NF::Producer) ? {flush: false, timeout: 10} : {}))}
        end
      end
    end
    # Clients are closed and the reactor is gone: what is left is what the process held before plus what a closed
    # client leaves behind.
    out[:after] = nf_resources
    proxy.reset!
    out.merge!(events: events, sent_at: sent_at, acked_at: acked_at, failures: failures, received: received,
      first_seen: first_seen, corrupt: corrupt, poll_errors: poll_errors, marks: marks, size: size)
  end

  # Prints the per-phase numbers of a run.
  def nf_report(name, r)
    marks = r[:marks]
    bounds = marks.each_with_index.map {|(at, label), i| [label, at, marks[i + 1]&.first || r[:sent_at].values.max + 0.001]}
    puts "  [#{name}] #{r[:total]} records (#{r[:size]} B), seed #{r[:seed]}"
    bounds.each do |label, from, to|
      seqs = r[:sent_at].select {|_, t| t >= from && t < to}.keys
      next puts("    #{label.ljust(22)} no records produced") if seqs.empty?
      acks = seqs.filter_map {|s| r[:acked_at][s] && r[:acked_at][s] - r[:sent_at][s]}
      e2e = seqs.filter_map {|s| r[:first_seen][s] && r[:first_seen][s] - r[:sent_at][s]}
      acked_in = r[:acked_at].values.count {|t| t >= from && t < to}
      puts format("    %<l>s %<n>5d produced, %<a>5.0f acked/s | ack latency p50 %<p50>5.2fs p99 %<p99>5.2fs max %<max>5.2fs | consumed latency p50 %<c50>5.2fs max %<cmax>5.2fs",
        l: label.ljust(22), n: seqs.size, a: acked_in / [to - from, 0.001].max, p50: nf_percentile(acks, 0.5), p99: nf_percentile(acks, 0.99),
        max: acks.max.to_f, c50: nf_percentile(e2e, 0.5), cmax: e2e.max.to_f)
    end
    ev = r[:events]
    dups = r[:received].size - r[:first_seen].size
    puts "    request errors: #{nf_summary(ev.request_errors)}; producer retries: #{nf_summary(ev.retries)}; producer id resets: #{r[:producer_resets]}"
    puts "    connections made #{ev.connects}, lost #{nf_summary(ev.disconnects)}, failed dials #{nf_summary(ev.connect_errors)}"
    puts "    consumer: #{r[:received].size} delivered, #{dups} redelivered, rebalances #{ev.rebalances.inspect}, generation #{r[:generation].inspect}, " \
      "poll errors #{r[:poll_errors].size}"
    puts "    sockets #{r[:before][:sockets]} -> #{r[:after][:sockets]}, fibers #{r[:before][:fibers]} -> #{r[:after][:fibers]}; open at the end: " \
      "producer #{r[:producer_connections]}, consumer #{r[:consumer_connections]}"
  end

  # The expectations every scenario shares. `bound` is the longest a record may wait for its acknowledgement.
  def nf_check(r, bound:, settle: 6.0, recovered_ack: 3.0, recovered_consume: 5.0, redelivery: false, min_records: 100, min_late: 20)
    total = r[:total]
    expect(total).to be > min_records
    expect(r[:failures]).to be == []
    expect(r[:acked_at].size).to be == total # every handle resolved

    # the broker's log, through the direct listener: exactly once, intact, in order per partition
    log = nf_read_all(r[:topic])
    expect(log.size).to be == total
    seqs = log.map {|_, _, value| nf_seq(value, r[:size])}
    expect(seqs.compact.size).to be == total
    expect(seqs.uniq.size).to be == total
    expect(seqs.sort).to be == (0...total).to_a
    log.group_by(&:first).each do |partition, rows|
      values = rows.sort_by {|_, offset, _| offset}.map {|_, _, value| nf_seq(value, r[:size])}
      expect(values).to be == values.sort
      expect(values.all? {|s| s % NF_PARTITIONS == partition}).to be == true
    end

    # the consumer: everything, intact, in order
    expect(r[:corrupt]).to be == []
    expect(r[:poll_errors]).to be == []
    expect(r[:first_seen].size).to be == total
    dups = r[:received].size - total
    rebalanced = r[:events].real_rebalances.positive?
    unless redelivery
      expect(dups).to be == 0
      expect(rebalanced).to be == false
    end
    expect(dups.zero? || rebalanced).to be == true
    r[:received].group_by(&:first).each_value do |rows|
      offsets = rows.map {|_, offset, _| offset}
      expect(offsets.uniq.sort).to be == (0..offsets.max).to_a # no gap
      regressions = offsets.each_cons(2).count {|a, b| b <= a}
      expect(regressions).to be <= r[:events].real_rebalances
    end
    expect(r[:assignment]).to be == NF_PARTITIONS

    # stalls are bounded, and the clients are healthy once the fault is over
    waits = r[:sent_at].keys.map {|s| r[:acked_at][s] - r[:sent_at][s]}
    expect(waits.max).to be < bound
    recovered_from = r[:marks].find {|_, label| label == "recovered"}.first + settle
    late = r[:sent_at].select {|_, t| t >= recovered_from}.keys
    expect(late.size).to be > min_late
    expect(late.map {|s| r[:acked_at][s] - r[:sent_at][s]}.max).to be < recovered_ack
    expect(late.map {|s| r[:first_seen][s] - r[:sent_at][s]}.max).to be < recovered_consume

    # no socket or fiber growth: closing the clients gives back everything they took
    expect(r[:after][:sockets]).to be <= r[:before][:sockets]
    expect(r[:after][:fibers]).to be <= r[:before][:fibers]
    expect(r[:producer_connections]).to be <= 4
    expect(r[:consumer_connections]).to be <= 6
  end

  def nf_scenario(name, check: {}, **options, &plan)
    result = nf_run(name, **options, &plan)
    nf_report(name, result)
    nf_check(result, **check)
    result
  end

  describe "Network faults between the clients and a real broker (proxied through Toxiproxy)" do
    it "works with +200 ms and then +1 s (with jitter) on both directions, and gets back to normal speed" do
      r = nf_scenario("latency", check: {bound: 6.0}) do |ctl|
        ctl.phase("+200 ms (jitter 50)")
        ctl.proxy.add_both("lat", :latency, latency: 200, jitter: 50)
        sleep 8
        ctl.proxy.remove_both("lat")
        ctl.phase("+1 s (jitter 300)")
        ctl.proxy.add_both("lat", :latency, latency: 1000, jitter: 300)
        sleep 12
        ctl.proxy.remove_both("lat")
      end
      expect(r[:events].timeouts).to be == 0 # a round trip of 2 s stays inside the 6 s request deadline
    end

    it "times requests out and retries them when the latency is above request_timeout, and recovers when it is removed" do
      r = nf_scenario("latency-over", check: {bound: 40.0}, session_timeout: 30) do |ctl|
        ctl.phase("+4 s each way")
        ctl.proxy.add_both("lat", :latency, latency: 4000, jitter: 200)
        sleep 16
        ctl.proxy.remove_both("lat")
      end
      expect(r[:events].timeouts).to be > 0
      expect(r[:events].retries.values.sum).to be > 0
    end

    it "keeps every record intact on a lossy link (random stalls, small slices, jitter)" do
      # Toxiproxy works on the TCP stream: it cannot drop a packet, and TCP would retransmit one anyway, so the visible
      # effect of packet loss is what is injected here: stalls of a few hundred ms to over a second (retransmission
      # timeouts), small segments and jitter. About a fifth of the time the link is stalled.
      nf_scenario("lossy", check: {bound: 8.0}) do |ctl|
        ctl.phase("lossy (about 20% stalled)")
        ctl.proxy.add_both("jit", :latency, latency: 30, jitter: 100)
        ctl.proxy.add_both("slice", :slicer, average_size: 200, size_variation: 100, delay: 500)
        stalls = 0
        deadline = nf_clock + 16
        while nf_clock < deadline
          sleep ctl.rng.rand(1.0..3.0)
          ctl.proxy.add_both("stall", :timeout, timeout: 0)
          sleep ctl.rng.rand(0.2..1.2)
          ctl.proxy.remove_both("stall")
          stalls += 1
        end
        puts "    (#{stalls} stalls)"
        ctl.proxy.clear_toxics
      end
    end

    it "survives connections that are closed late (slow_close) while the proxy is flapped" do
      nf_scenario("slow-close", check: {bound: 20.0}, session_timeout: 20) do |ctl|
        ctl.phase("slow_close 2 s + flaps")
        ctl.proxy.add_both("slow", :slow_close, delay: 2000)
        3.times do
          ctl.proxy.enabled = false
          sleep 1
          ctl.proxy.enabled = true
          sleep 4
        end
        ctl.proxy.clear_toxics
      end
    end

    it "carries large batches over a 64 KB/s link without corrupting a frame or timing out" do
      # A request has request_timeout + overhead (here 10 + 5 s) to be sent and answered, and a link of 64 KB/s moves
      # 960 KB in 15 s: batches (max_batch_bytes 100 KB), Produce requests (max_request_bytes 300 KB) and Fetch
      # responses (fetch_max_bytes 150 KB) are sized well below that. With the defaults (a 1 MB batch, a 50 MB fetch
      # response, a 30 s timeout) a single request would not fit its deadline: see docs/TESTING.md.
      sizes = {max_batch_bytes: 100_000, max_request_bytes: 300_000}
      fetch = {fetch_max_bytes: 150_000, max_partition_fetch_bytes: 100_000}
      slow = {request_timeout: 10, request_timeout_overhead: 5}
      r = nf_scenario("bandwidth", rate: 3, size: 40_000, tail: 12, limit: 420, session_timeout: 20, producer: sizes.merge(slow),
        consumer: fetch.merge(slow), check: {bound: 30.0, recovered_ack: 4.0, recovered_consume: 8.0, min_records: 50, min_late: 10}) do |ctl|
        ctl.phase("64 KB/s each way")
        ctl.proxy.add_both("bw", :bandwidth, rate: 64)
        sleep 12
        ctl.proxy.remove_both("bw")
      end
      expect(r[:events].timeouts).to be == 0
    end

    it "reconnects after connections cut in the middle of a frame (limit_data), resends without duplicates and resumes the position" do
      r = nf_scenario("limit-data", size: 1000, rate: 150, check: {bound: 20.0}) do |ctl|
        ctl.phase("cut after 120 KB up / 80 KB down")
        ctl.proxy.add("cut_up", :limit_data, stream: :upstream, bytes: 120_000)
        ctl.proxy.add("cut_down", :limit_data, stream: :downstream, bytes: 80_000)
        sleep 15
        ctl.proxy.clear_toxics
      end
      expect(r[:events].disconnects.values.sum).to be > 5 # the cuts happened
    end

    it "recovers from TCP resets (reset_peer) that hit every connection at once" do
      r = nf_scenario("reset-peer", check: {bound: 20.0}) do |ctl|
        ctl.phase("6 reset storms")
        6.times do
          ctl.proxy.add_both("rst", :reset_peer, timeout: 0)
          sleep 0.3
          ctl.proxy.remove_both("rst")
          sleep 2
        end
      end
      expect(r[:events].disconnects.values.sum).to be > 5
    end

    it "replaces connections to a black hole after request_timeout, and the group member regains its assignment" do
      r = nf_scenario("black-hole", check: {bound: 40.0, redelivery: true}, session_timeout: 6) do |ctl|
        ctl.phase("black hole (both ways) 15 s")
        ctl.proxy.add_both("hole", :timeout, timeout: 0)
        sleep 15
        ctl.proxy.remove_both("hole")
      end
      expect(r[:events].timeouts).to be > 0
    end

    it "survives a half-open link (requests go out, no answer comes back) and keeps the membership inside a long session timeout" do
      r = nf_scenario("half-open", check: {bound: 40.0}, session_timeout: 30) do |ctl|
        ctl.phase("downstream black hole 8 s")
        ctl.proxy.add("hole", :timeout, stream: :downstream, timeout: 0)
        sleep 8
        ctl.proxy.remove("hole")
      end
      expect(r[:events].timeouts).to be > 0
      expect(r[:member_changed]).to be == false
    end

    it "rides out a proxy that is down for 15 s (connection refused) and comes back" do
      r = nf_scenario("proxy-down", check: {bound: 40.0, redelivery: true}, session_timeout: 10) do |ctl|
        ctl.phase("proxy down 15 s")
        ctl.proxy.enabled = false
        sleep 15
        ctl.proxy.enabled = true
      end
      expect(r[:events].connect_errors.values.sum).to be > 0
    end
  end
end
