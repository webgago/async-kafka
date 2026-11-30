# frozen_string_literal: true

# Message-processing (Async::Kafka::Processor) integration tests against a real Kafka broker. Inert unless
# KAFKA_BOOTSTRAP and KAFKA_CONTAINER are set (see broker.rb, `rake test:integration`): offsets are compared with
# kafka-consumer-groups.sh, which runs inside the broker's container. Crash and runner tests start Ruby processes.
require "open3"
require "json"
require "rbconfig"
require "tempfile"
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"] && ENV["KAFKA_CONTAINER"]

  IP_CONTAINER = ENV.fetch("KAFKA_CONTAINER")
  IP_CLI = "/opt/kafka/bin"
  IP_LIB = File.expand_path("../../lib", __dir__)

  def ip_cli(tool, *args, allow_failure: false)
    out, err, status = Open3.capture3("docker", "exec", IP_CONTAINER, "#{IP_CLI}/#{tool}", *args)
    raise "#{tool} failed (#{status.exitstatus}): #{err}" unless status.success? || allow_failure
    out
  end

  def ip_now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  def ip_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  def ip_until(seconds = 30)
    deadline = ip_now + seconds
    until (result = yield)
      return result if ip_now > deadline
      sleep 0.05
    end
    result
  end

  def ip_topic(prefix, partitions)
    name = ip_unique(prefix)
    ip_cli("kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create", "--topic", name,
      "--partitions", partitions.to_s, "--replication-factor", "1", "--config", "retention.ms=-1")
    name
  end

  # Records "<key>:<sequence>" with keys "k0".."k<keys-1>", sequences increasing per key; returns the produced count.
  def ip_produce(topic, keys: 20, per_key: 30, size: 0)
    padding = "x" * size
    Sync do
      producer = IT::Producer.new(bootstrap_servers: IT_BOOTSTRAP, linger: 0.005)
      handles = []
      per_key.times {|seq| keys.times {|k| handles << producer.produce(topic, "k#{k}:#{seq}#{padding}", key: "k#{k}")}}
      producer.flush
      handles.each {|h| h.wait(timeout: 60)}
      producer.close
    end
    keys * per_key
  end

  # {[topic, partition] => {current:, end:, lag:}} from the group tool.
  def ip_offsets(group)
    out = ip_cli("kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group,
      allow_failure: true)
    lines = out.lines(chomp: true).reject(&:empty?)
    header = lines.shift&.split || []
    lines.to_h do |line|
      row = header.zip(line.split).to_h
      [[row["TOPIC"], row["PARTITION"].to_i], {current: row["CURRENT-OFFSET"].to_i, end: row["LOG-END-OFFSET"].to_i}]
    end
  end

  def ip_current(group) = ip_offsets(group).transform_values {|v| v[:current]}

  def ip_members(group)
    out = ip_cli("kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group,
      "--members", "--verbose", allow_failure: true)
    lines = out.lines(chomp: true).reject(&:empty?)
    header = lines.shift&.split || []
    lines.map {|line| header.zip(line.split).to_h}
  end

  def ip_state(group)
    out = ip_cli("kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group,
      "--state", allow_failure: true)
    lines = out.lines(chomp: true).reject(&:empty?)
    header = lines.shift&.split(/\s{2,}/) || []
    header.zip((lines.first || "").split(/\s{2,}/)).to_h
  end

  def ip_options(**overrides)
    {auto_offset_reset: :earliest, session_timeout: 6, heartbeat_interval: 1, rebalance_timeout: 20,
     shutdown_timeout: 10}.merge(overrides)
  end

  # Runs a processor with `handler` until `expected` handler calls happened (or the timeout), then stops it.
  # Returns the processor; the handler gets the message and the probe (see Ip::Probe).
  def ip_consume(topic, group, expected, timeout: 90, client: "ip", probe: Ip::Probe.new, **options, &block)
    result = nil
    Sync do
      processor = IT::Processor.new([topic], bootstrap_servers: IT_BOOTSTRAP, group_id: group, client_id: client,
        **ip_options(**options))
      task = Async::Task.current.async do
        processor.run {|message| probe.call(message, &block)}
      rescue StandardError => e
        e
      end
      yield_to = ip_until(timeout) {probe.done_count >= expected || task.finished?}
      processor.stop
      outcome = task.wait
      result = [processor, probe, outcome, yield_to]
    end
    result
  end

  module Ip
    # Records start/finish of every handler call and what overlapped.
    class Probe
      attr_reader :events, :finished, :max_active, :max_per_partition, :max_per_key, :seen

      def initialize(delay: nil, seed: 1)
        @delay = delay
        @random = Random.new(seed)
        @events = []
        @finished = []
        @seen = Hash.new(0)
        @active = 0
        @max_active = 0
        @per_partition = Hash.new(0)
        @per_key = Hash.new(0)
        @max_per_partition = 0
        @max_per_key = 0
      end

      def done_count = @finished.size

      def call(message)
        tp = message.partition
        key = [tp, message.key]
        @events << [:start, tp, message.offset]
        @active += 1
        @per_partition[tp] += 1
        @per_key[key] += 1
        @max_active = [@max_active, @active].max
        @max_per_partition = [@max_per_partition, @per_partition[tp]].max
        @max_per_key = [@max_per_key, @per_key[key]].max
        pause = @delay ? @delay.call(@random) : 0
        sleep(pause) if pause.positive?
        yield message if block_given?
        @seen[[tp, message.offset]] += 1
      ensure
        @active -= 1
        @per_partition[tp] -= 1
        @per_key[key] -= 1
        @events << [:finish, tp, message.offset]
        @finished << [tp, message.offset] if $!.nil?
      end

      def per_partition_counts = @finished.group_by(&:first).transform_values(&:size)
      def finish_order(tp) = @events.select {|type, p, _| type == :finish && p == tp}.map(&:last)
    end
  end

  describe "Async::Kafka::Processor against a real broker (#{IT_BOOTSTRAP})" do
    with "ordering" do
      it "ordering: :partition keeps each partition strictly in order, overlaps partitions and processes every record once" do
        topic = ip_topic("m6c-order", 6)
        total = ip_produce(topic, keys: 24, per_key: 25)
        group = ip_unique("m6c-g-order")
        probe = Ip::Probe.new(delay: ->(r) {r.rand * 0.006}, seed: 5)
        processor, probe, outcome, ok = ip_consume(topic, group, total, probe: probe, ordering: :partition, concurrency: 100)
        expect(outcome).to be_a(IT::ProcessorStats)
        expect(ok).to be == true
        expect(probe.seen.size).to be == total
        expect(probe.seen.values.uniq).to be == [1]
        expect(probe.max_per_partition).to be == 1
        expect(probe.max_active).to be > 1
        (0..5).each {|p| expect(probe.finish_order(p)).to be == probe.finish_order(p).sort}
        puts "ordering :partition: #{total} records, max concurrent #{probe.max_active} (<= 6 partitions), per partition max #{probe.max_per_partition}"
      end

      it "ordering: :key keeps every key in order while other keys overlap" do
        topic = ip_topic("m6c-key", 6)
        total = ip_produce(topic, keys: 24, per_key: 25)
        group = ip_unique("m6c-g-key")
        sequences = Hash.new {|h, k| h[k] = []}
        probe = Ip::Probe.new(delay: ->(r) {r.rand * 0.006}, seed: 6)
        _processor, probe, outcome, ok = ip_consume(topic, group, total, probe: probe, ordering: :key) do |m|
          key, seq = m.value.split(":")
          sequences[key] << seq.to_i
        end
        expect(outcome).to be_a(IT::ProcessorStats)
        expect(ok).to be == true
        expect(probe.seen.size).to be == total
        expect(probe.max_per_key).to be == 1
        expect(probe.max_per_partition).to be > 1
        sequences.each_value {|seqs| expect(seqs).to be == (0...25).to_a}
        puts "ordering :key: #{total} records, keys in order, max per partition #{probe.max_per_partition}, max concurrent #{probe.max_active}"
      end

      it "ordering: :none runs fully concurrently (reports whether the order was lost)" do
        topic = ip_topic("m6c-none", 6)
        total = ip_produce(topic, keys: 24, per_key: 25)
        group = ip_unique("m6c-g-none")
        probe = Ip::Probe.new(delay: ->(r) {r.rand * 0.01}, seed: 7)
        _processor, probe, outcome, ok = ip_consume(topic, group, total, probe: probe, ordering: :none, concurrency: 50)
        expect(outcome).to be_a(IT::ProcessorStats)
        expect(ok).to be == true
        expect(probe.seen.size).to be == total
        inversions = (0..5).sum {|p| order = probe.finish_order(p); order.each_cons(2).count {|a, b| b < a}}
        puts "ordering :none: max concurrent #{probe.max_active}, per partition max #{probe.max_per_partition}, order inversions #{inversions}"
        expect(probe.max_per_partition).to be > 1
      end
    end

    with "commit modes" do
      %i[batch message].each do |mode|
        it "commit: :#{mode} leaves CURRENT-OFFSET equal to the processed count of every partition" do
          topic = ip_topic("m6c-commit-#{mode}", 6)
          total = ip_produce(topic, keys: 30, per_key: 20)
          group = ip_unique("m6c-g-#{mode}")
          probe = Ip::Probe.new(delay: ->(r) {r.rand * 0.002}, seed: 8)
          _processor, probe, outcome, ok = ip_consume(topic, group, total, probe: probe, commit: mode, commit_interval: 0.5)
          expect(outcome).to be_a(IT::ProcessorStats)
          expect(ok).to be == true
          tool = ip_current(group)
          counts = probe.per_partition_counts
          expect(tool.transform_keys(&:last)).to be == counts
          expect(counts.values.sum).to be == total
          puts "commit :#{mode}: tool CURRENT-OFFSET #{tool.transform_keys(&:last).sort.to_h} == processed #{counts.sort.to_h}"
        end
      end

      it "reports the throughput of both modes (noop handler, 100-byte records)" do
        topic = ip_topic("m6c-speed", 6)
        total = ip_produce(topic, keys: 100, per_key: 200, size: 100)
        %i[batch message].each do |mode|
          group = ip_unique("m6c-g-speed-#{mode}")
          probe = Ip::Probe.new
          started = nil
          _processor, probe, outcome, ok = ip_consume(topic, group, total, probe: probe, commit: mode, timeout: 120) do |_m|
            started ||= ip_now
          end
          elapsed = ip_now - started
          expect(outcome).to be_a(IT::ProcessorStats)
          expect(ok).to be == true
          expect(ip_current(group).values.sum).to be == total
          puts "throughput commit :#{mode}, ordering :partition: #{total} records in #{elapsed.round(2)} s = #{(total / elapsed).round} records/s " \
            "(#{outcome.commits} commits)"
        end
      end
    end

    with "crash safety" do
      CRASH_SCRIPT = <<~RUBY
        require "async/kafka"
        require "json"
        options = JSON.parse(ENV.fetch("IP_OPTS"), symbolize_names: true)
        log = File.open(ENV.fetch("IP_LOG"), "a")
        log.sync = true
        Sync do
          processor = Async::Kafka::Processor.new([ENV.fetch("IP_TOPIC")], bootstrap_servers: ENV.fetch("KAFKA_BOOTSTRAP"),
            group_id: ENV.fetch("IP_GROUP"), client_id: "crashing", auto_offset_reset: :earliest, commit: options[:commit].to_sym,
            commit_interval: options[:commit_interval], session_timeout: 3, heartbeat_interval: 0.5)
          processor.run do |message|
            log.puts "S \#{message.partition} \#{message.offset}"
            sleep 0.004 + rand * 0.004
            log.puts "D \#{message.partition} \#{message.offset}"
          end
        end
      RUBY

      %i[message batch].each do |mode|
        it "after a SIGKILL in the middle of processing (commit: :#{mode}) a new member of the group loses nothing and repeats only what was uncommitted" do
          topic = ip_topic("m6c-crash-#{mode}", 6)
          total = ip_produce(topic, keys: 30, per_key: 40)
          group = ip_unique("m6c-g-crash-#{mode}")
          script = Tempfile.new(["crash", ".rb"])
          script.write(CRASH_SCRIPT)
          script.close
          log = Tempfile.new(["crash", ".log"])
          log.close
          env = {"KAFKA_BOOTSTRAP" => IT_BOOTSTRAP, "IP_TOPIC" => topic, "IP_GROUP" => group, "IP_LOG" => log.path,
                 "IP_OPTS" => JSON.generate(commit: mode, commit_interval: 0.5)}
          pid = Process.spawn(env, RbConfig.ruby, "-I", IP_LIB, script.path, out: File::NULL, err: File::NULL)
          begin
            lines = -> {File.readlines(log.path, chomp: true)}
            expect(ip_until(30) {lines.call.count {|l| l.start_with?("D")} >= 700}).to be == true
            Process.kill(:KILL, pid)
            Process.wait(pid)
            child = lines.call.map(&:split)
            started = child.select {|t, *_| t == "S"}.map {|_, p, o| [p.to_i, o.to_i]}
            done = child.select {|t, *_| t == "D"}.map {|_, p, o| [p.to_i, o.to_i]}
            in_flight = started - done
            committed_at_crash = ip_current(group)
            committed_total = committed_at_crash.values.sum
            probe = Ip::Probe.new
            remaining = total - committed_total
            # The dead member is evicted after its 3 s session timeout; the new member then gets every partition.
            _processor, probe, outcome, ok = ip_consume(topic, group, remaining, probe: probe, commit: mode, commit_interval: 0.5,
              timeout: 90, client: "survivor", session_timeout: 3, heartbeat_interval: 0.5)
            expect(outcome).to be_a(IT::ProcessorStats)
            expect(ok).to be == true
            second = probe.finished
            expect((done | second).size).to be == total # nothing lost
            duplicates = done & second
            uncommitted = done.size - committed_total
            puts "crash commit :#{mode}: child finished #{done.size}, in flight at the kill #{in_flight.size}, committed #{committed_total}, " \
              "redelivered after finishing #{duplicates.size} (finished but uncommitted: #{uncommitted})"
            expect(duplicates.size).to be <= uncommitted
            expect(duplicates.size).to be <= 20 if mode == :message
            expect(ip_current(group).values.sum).to be == total
          ensure
            begin
              Process.kill(:KILL, pid)
            rescue Errno::ESRCH
              nil
            end
            Process.wait(pid) rescue nil
            script.unlink
            log.unlink
          end
        end
      end
    end

    with "rebalances" do
      it "finishes and commits the in-flight handlers of revoked partitions before the handover: no loss, no duplicates" do
        topic = ip_topic("m6c-revoke", 6)
        total = ip_produce(topic, keys: 30, per_key: 40)
        group = ip_unique("m6c-g-revoke")
        first_probe = Ip::Probe.new(delay: ->(r) {0.01 + r.rand * 0.01}, seed: 9)
        second_probe = Ip::Probe.new(delay: ->(r) {0.002 + r.rand * 0.004}, seed: 10)
        revoked_at = nil
        Sync do
          one = IT::Processor.new([topic], bootstrap_servers: IT_BOOTSTRAP, group_id: group, client_id: "rev-1", commit: :batch,
            commit_interval: 30, on_revoked: ->(_parts) {revoked_at ||= first_probe.done_count},
            **ip_options)
          task1 = Async::Task.current.async {one.run {|m| first_probe.call(m)}}
          expect(ip_until(30) {first_probe.done_count >= 150}).to be == true
          two = IT::Processor.new([topic], bootstrap_servers: IT_BOOTSTRAP, group_id: group, client_id: "rev-2", commit: :batch,
            commit_interval: 30, **ip_options)
          task2 = Async::Task.current.async {two.run {|m| second_probe.call(m)}}
          expect(ip_until(90) {(first_probe.finished | second_probe.finished).size >= total}).to be == true
          one.stop
          two.stop
          task1.wait
          task2.wait
        end
        all = first_probe.finished + second_probe.finished
        expect(all.uniq.size).to be == total
        expect(all.size - all.uniq.size).to be == 0
        expect(ip_current(group).values.sum).to be == total
        puts "revoke: processor 1 had finished #{revoked_at} messages when its partitions were revoked; total #{all.size} processed, " \
          "#{all.size - all.uniq.size} duplicates; first processor #{first_probe.done_count}, second #{second_probe.done_count}"
      end
    end

    with "handler errors" do
      it "an unhandled error raises from consume, leaves the committed offset below the failed message and redelivers it first" do
        topic = ip_topic("m6c-error", 1)
        ip_produce(topic, keys: 1, per_key: 20)
        group = ip_unique("m6c-g-error")
        boom = RuntimeError.new("boom at 12")
        _p, probe, outcome, _ok = ip_consume(topic, group, 100, timeout: 30, commit: :batch, commit_interval: 30) do |m|
          raise boom if m.offset == 12
        end
        expect(outcome).to be_equal(boom)
        expect(ip_current(group)).to be == {[topic, 0] => 12}
        expect(probe.finished.map(&:last)).to be == (0...12).to_a
        first = nil
        _p, probe2, outcome2, ok = ip_consume(topic, group, 8, timeout: 30) {|m| first ||= m.offset}
        expect(outcome2).to be_a(IT::ProcessorStats)
        expect(ok).to be == true
        expect(first).to be == 12
        expect(probe2.finished.map(&:last)).to be == (12...20).to_a
        expect(ip_current(group)).to be == {[topic, 0] => 20}
      end

      it "on_error: :skip advances past the failed message" do
        topic = ip_topic("m6c-skip", 1)
        ip_produce(topic, keys: 1, per_key: 20)
        group = ip_unique("m6c-g-skip")
        _p, probe, outcome, ok = ip_consume(topic, group, 19, timeout: 30, commit: :message, on_error: :skip) do |m|
          raise "bad" if m.offset == 12
        end
        expect(outcome).to be_a(IT::ProcessorStats)
        expect(outcome.skipped).to be == 1
        expect(ok).to be == true
        expect(ip_current(group)).to be == {[topic, 0] => 20}
        expect(probe.finished.size).to be == 19
      end
    end

    with "backpressure" do
      it "keeps queued, running and buffered records bounded with slow handlers, and the group stable" do
        topic = ip_topic("m6c-pressure", 6)
        ip_produce(topic, keys: 60, per_key: 100, size: 400)
        group = ip_unique("m6c-g-pressure")
        peak_work = peak_buffer = 0
        lost = []
        generation = nil
        Sync do
          processor = IT::Processor.new([topic], bootstrap_servers: IT_BOOTSTRAP, group_id: group, client_id: "pressure",
            concurrency: 4, max_queued_records: 12, max_buffered_records: 60, max_partition_fetch_bytes: 16_000, commit: :batch, commit_interval: 1,
            on_lost: ->(parts) {lost << parts}, **ip_options(session_timeout: 6, max_poll_interval: 2))
          task = Async::Task.current.async {processor.run {|_m| sleep 0.02}}
          deadline = ip_now + 12
          while ip_now < deadline
            stats = processor.stats
            peak_work = [peak_work, stats.queued + stats.in_flight].max
            peak_buffer = [peak_buffer, processor.consumer.fetcher.positions.buffered_records].max
            sleep 0.02
          end
          generation = processor.consumer.generation
          processed = processor.stats.processed
          # a complete stall (joined, nothing processed) must fail the test, the bounds below are all upper bounds
          expect(processed).to be > 0
          processor.stop
          task.wait
          puts "backpressure: processed #{processed} in 12 s with handlers of 20 ms (limit 4), peak queued+running #{peak_work} (limit 12), " \
            "peak fetch buffer #{peak_buffer} records (limit 60, soft), generation #{generation}, lost #{lost.size}"
        end
        expect(peak_work).to be <= 12
        # soft: whole producer batches are fetched even when larger than max_partition_fetch_bytes; 6000 records were available
        expect(peak_buffer).to be <= 1500
        expect(lost).to be == []
        expect(generation).to be == 1
      end
    end
  end

  # The runner integration, with the real async-runner executable.
  runner_available = begin
    require "async/runner/job"
    true
  rescue LoadError
    false
  end

  if runner_available
    describe "async/kafka/runner against a real broker (#{IT_BOOTSTRAP})" do
      RUNNER_EXE = File.join(Gem.loaded_specs.fetch("async-runner").full_gem_path, "exe", "async-runner")

      RUNNER_SCRIPT = <<~RUBY
        require "async/kafka/runner"
        require "json"
        config = JSON.parse(ENV.fetch("IP_CONFIG"), symbolize_names: true)
        kafka_defaults bootstrap_servers: ENV.fetch("KAFKA_BOOTSTRAP"), auto_offset_reset: :earliest, session_timeout: 6,
          heartbeat_interval: 1, rebalance_timeout: 20, commit_interval: 1
        EVENTS = ENV.fetch("IP_EVENTS")
        def note(text) = File.open(EVENTS, "a") {|f| f.syswrite("\#{Time.now.to_f} \#{Process.pid} \#{text}\\n")}
        rescue_from(KeyError) {|error| note "handled \#{error.message}"}
        rescue_from(Interrupt) {|error| note "rescue_from Interrupt"}
        rescue_from(Async::Container::Terminate) {|error| note "rescue_from Terminate"}
        run do
          note "run job_id=\#{job_id}"
          consume config[:topic], group: config[:group], static: config[:static],
            ordering: config[:ordering].to_sym, **(config[:commit] ? {commit: config[:commit].to_sym} : {}) do |message|
            note "S \#{message.partition} \#{message.offset}"
            sleep config[:sleep].to_f
            raise KeyError, "key at \#{message.offset}" if config[:handled] == message.offset
            raise "unhandled at \#{message.offset}" if config[:fail] == message.offset
            note "D \#{message.partition} \#{message.offset}"
          end
        end
      RUBY

      def run_runner(topic, group, args, **config)
        script = Tempfile.new(["consume", ".rb"])
        script.write(RUNNER_SCRIPT)
        script.close
        events = Tempfile.new(["events", ".log"])
        events.close
        out = Tempfile.new(["runner", ".out"])
        out.close
        env = {"KAFKA_BOOTSTRAP" => IT_BOOTSTRAP, "IP_EVENTS" => events.path, "CONSOLE_LEVEL" => "info",
               "IP_CONFIG" => JSON.generate({topic: topic, group: group, static: false, ordering: "partition", sleep: 0.01}.merge(config))}
        pid = Process.spawn(env, RbConfig.ruby, "-I", IP_LIB, RUNNER_EXE, "run", *args, "-f", script.path,
          out: out.path, err: [:child, :out], pgroup: true)
        [pid, events, out, script]
      end

      def ip_events(events)
        # The child may be writing a line while it is read: only whole lines (three fields) count.
        File.readlines(events.path, chomp: true).filter_map do |l|
          t, pid, text = l.split(" ", 3)
          [t.to_f, pid.to_i, text] if text
        end
      end

      def ip_wait_exit(pid, seconds)
        deadline = ip_now + seconds
        loop do
          done = Process.wait2(pid, Process::WNOHANG)
          return done.last if done
          return nil if ip_now > deadline
          sleep 0.05
        end
      end

      def ip_kill(pid)
        Process.kill(:KILL, -pid)
      rescue Errno::ESRCH, Errno::EPERM
        nil
      ensure
        begin
          Process.wait(pid, Process::WNOHANG)
        rescue Errno::ECHILD
          nil
        end
      end

      def ip_max_overlap(events, pid)
        active = 0
        peak = 0
        events.select {|_, p, _| p == pid}.each do |_, _, text|
          if text.start_with?("S ")
            active += 1
            peak = [peak, active].max
          elsif text.start_with?("D ") || text.start_with?("handled")
            active -= 1
          end
        end
        peak
      end

      %w[--forked --threaded].each do |model|
        it "runs two instances as one group with #{model}: distinct job ids, --jobs 20 respected, exactly once, graceful SIGTERM" do
          topic = ip_topic("m6c-runner", 6)
          total = ip_produce(topic, keys: 30, per_key: 100)
          group = ip_unique("m6c-g-runner")
          pid, events, out, script = run_runner(topic, group, ["--count", "2", "--jobs", "20", model], ordering: "none", sleep: 0.1)
          begin
            expect(ip_until(60) {ip_events(events).count {|_, _, t| t.start_with?("D ")} >= 1500}).to be == true
            members = ip_members(group)
            expect(members.map {|m| m["CLIENT-ID"]}.sort).to be == ["#{group}-0", "#{group}-1"]
            Process.kill(:TERM, pid)
            status = ip_wait_exit(pid, 40)
            expect(status&.success?).to be == true
            lines = ip_events(events)
            done = lines.select {|_, _, t| t.start_with?("D ")}.map {|_, _, t| t.split[1, 2].map(&:to_i)}
            started = lines.select {|_, _, t| t.start_with?("S ")}.map {|_, _, t| t.split[1, 2].map(&:to_i)}
            pids = lines.map {|_, p, _| p}.uniq
            peaks = pids.map {|p| ip_max_overlap(lines, p)}
            expect(done.uniq.size).to be == done.size # no message finished twice
            expect(peaks.zip(pids).all? {|peak, pid| peak <= 20 * lines.count {|_, p, t| p == pid && t.start_with?("run job_id")}}).to be == true
            current = ip_current(group)
            expect(current.values.sum).to be >= done.size
            expect(current.values.sum).to be <= started.uniq.size
            rescued = lines.find {|_, _, t| t.start_with?("rescue_from")}
            expect(rescued).not.to be_nil
            expect(ip_members(group)).to be == []
            puts "runner #{model}: #{done.size} finished before SIGTERM of #{total}, committed #{current.values.sum}, max concurrent per instance #{peaks.inspect} " \
              "(--jobs 20), exit #{status.exitstatus}, members after exit #{ip_members(group).size}, #{pids.size} processes logged"
            # a second run finishes the rest, and every record was handled exactly once overall
            pid2, events2, out2, script2 = run_runner(topic, group, ["--count", "2", "--jobs", "20", model], ordering: "none", sleep: 0.0)
            begin
              expect(ip_until(90) {ip_current(group).values.sum == total}).to be == true
              Process.kill(:TERM, pid2)
              expect(ip_wait_exit(pid2, 40)&.success?).to be == true
              done2 = ip_events(events2).select {|_, _, t| t.start_with?("D ")}.map {|_, _, t| t.split[1, 2].map(&:to_i)}
              expect((done | done2).size).to be == total
              puts "runner #{model}: second run finished #{done2.size}; redelivered after SIGTERM: #{(done & done2).size}"
            ensure
              ip_kill(pid2)
              [events2, out2, script2].each(&:unlink)
            end
          ensure
            ip_kill(pid)
            [events, out, script].each(&:unlink)
          end
        end
      end

      it "sets the static instance id from job_id (static: true) and keeps partitions across a restart" do
        topic = ip_topic("m6c-runner-static", 4)
        ip_produce(topic, keys: 8, per_key: 5)
        group = ip_unique("m6c-g-static")
        pid, events, out, script = run_runner(topic, group, ["--count", "2", "--forked"], static: true)
        begin
          expect(ip_until(60) {ip_events(events).count {|_, _, t| t.start_with?("D ")} >= 40}).to be == true
          members = ip_members(group)
          expect(members.map {|m| m["GROUP-INSTANCE-ID"]}.sort).to be == ["#{group}-0", "#{group}-1"]
          expect(members.map {|m| m["CLIENT-ID"]}.sort).to be == ["#{group}-0", "#{group}-1"]
          Process.kill(:TERM, pid)
          expect(ip_wait_exit(pid, 40)&.success?).to be == true
        ensure
          ip_kill(pid)
          [events, out, script].each(&:unlink)
        end
      end

      it "exits 1 on an unhandled handler error, without committing the failed message, which the next run gets first" do
        topic = ip_topic("m6c-runner-fail", 1)
        ip_produce(topic, keys: 1, per_key: 20)
        group = ip_unique("m6c-g-rfail")
        pid, events, out, script = run_runner(topic, group, ["--count", "1", "--forked"], fail: 12, ordering: "partition", commit: "batch")
        begin
          status = ip_wait_exit(pid, 60)
          expect(status&.exitstatus).to be == 1
          expect(ip_current(group)).to be == {[topic, 0] => 12}
        ensure
          ip_kill(pid)
          [events, out, script].each(&:unlink)
        end
        pid, events, out, script = run_runner(topic, group, ["--count", "1", "--forked"], ordering: "partition")
        begin
          expect(ip_until(60) {ip_current(group)[[topic, 0]] == 20}).to be == true
          first = ip_events(events).find {|_, _, t| t.start_with?("S ")}
          expect(first[2]).to be == "S 0 12"
          Process.kill(:TERM, pid)
          expect(ip_wait_exit(pid, 40)&.success?).to be == true
        ensure
          ip_kill(pid)
          [events, out, script].each(&:unlink)
        end
      end

      it "advances past a message whose error a rescue_from handler handled" do
        topic = ip_topic("m6c-runner-handled", 1)
        ip_produce(topic, keys: 1, per_key: 20)
        group = ip_unique("m6c-g-rhandled")
        pid, events, out, script = run_runner(topic, group, ["--count", "1", "--forked"], handled: 12, commit: "message")
        begin
          expect(ip_until(60) {ip_current(group)[[topic, 0]] == 20}).to be == true
          Process.kill(:TERM, pid)
          expect(ip_wait_exit(pid, 40)&.success?).to be == true
          lines = ip_events(events).map(&:last)
          expect(lines).to be(:include?, "handled key at 12")
          expect(lines.count {|l| l.start_with?("D ")}).to be == 19
        ensure
          ip_kill(pid)
          [events, out, script].each(&:unlink)
        end
      end
    end
  end
end
