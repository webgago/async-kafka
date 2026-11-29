# frozen_string_literal: true

require_relative "processing_support"
require_relative "security_support"
require "tempfile"
require "json"
require "rbconfig"

TP = Async::Kafka::TopicPartition unless defined?(TP)

RT_AVAILABLE = begin
  require "async/runner/job"
  require "async/kafka/runner"
  true
rescue LoadError => e
  warn "SKIPPED test/async/kafka/runner_integration.rb: async-runner is not installed (#{e.message}); " \
    "run `bundle config set --local with runner && bundle install` to run the runner integration tests"
  false
end

# A coordinator log that remembers when each entry was added (wall clock, comparable with other processes).
class RtTimedLog < Array
  def times = (@times ||= [])

  def <<(entry)
    times << Time.now.to_f
    super
  end
end

if RT_AVAILABLE
  describe "async/kafka/runner (in process)" do
    def committed(coordinator, partition = 0) = pt_offsets(coordinator)[["t", partition]]

    def job_for(source, id: 0, **options)
      file = Tempfile.new(["consume", ".rb"])
      file.write(source)
      file.close
      (@files ||= []) << file
      Async::Runner::Job.new(file.path, count: 2, **options).for_instance(id)
    end

    def after(error = nil)
      @files&.each(&:unlink)
      %w[RT_OPTIONS RT_HANDLER RT_LOG RT_SECURITY].each {|name| Object.send(:remove_const, name) if Object.const_defined?(name)}
      ENV.delete("ASYNC_KAFKA_COMMIT")
      ENV.delete("KAFKA_BOOTSTRAP_SERVERS")
      super
    end

    SCRIPT = <<~RUBY
      rescue_from(KeyError) {|error| RT_LOG << [:rescued, error.message]}
      run do
        consume "t", group: "g", static: RT_OPTIONS[:static], commit: RT_OPTIONS[:commit], **RT_OPTIONS[:consumer] do |message|
          RT_HANDLER.call(message)
        end
      end
    RUBY

    def configure(broker, handler, static: false, commit: nil, **consumer)
      ENV["KAFKA_BOOTSTRAP_SERVERS"] = broker.address
      Object.const_set(:RT_OPTIONS, {static: static, commit: commit, consumer: gt_options(**consumer)})
      Object.const_set(:RT_HANDLER, handler)
      Object.const_set(:RT_LOG, [])
    end

    def execute(job)
      Async::Task.current.async do
        job.execute
      rescue StandardError => e
        e
      end
    end

    it "derives client.id and the static group instance id from job_id, and builds the consumer in the instance" do
      gt_run(topics: {"t" => 2}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 2, 1 => 2})
        configure(broker, ->(_m) {}, static: true)
        job = job_for(SCRIPT, id: 3)
        task = execute(job)
        expect(ct_until {job.kafka_processor&.stats&.processed == 4}).to be == true
        member = coordinator.group("g").members.values.first
        expect([member.client_id, member.instance_id]).to be == ["g-3", "g-3"]
        expect(broker.requests_for(11).map {|r| r.message.group_instance_id}.uniq).to be == ["g-3"]
        job.kafka_processor.stop
        task.wait
        expect(job.kafka_processor).to be_nil
      end
    end

    SECURE_SCRIPT = <<~RUBY
      kafka_defaults security_protocol: RT_SECURITY[:protocol], ssl: RT_SECURITY[:ssl], sasl: RT_SECURITY[:sasl]
      run do
        consume "t", group: "g", commit: :message, **RT_OPTIONS[:consumer] do |message|
          RT_HANDLER.call(message)
        end
      end
    RUBY

    it "passes security options from kafka_defaults to the consumer: TLS + SASL (SCRAM) end to end" do
      sasl = FakeSasl.new(users: sec_users)
      FakeBroker.run(topics: {"t" => 1}, tls: TestPki.server_context, sasl: sasl) do |broker, task|
        coordinator = FakeGroupCoordinator.new([broker], parent: task, log: [], initial_delay: 0.02)
        pt_fill(broker, {0 => 5})
        seen = []
        configure(broker, ->(m) {seen << m.value}, request_timeout_overhead: 2)
        Object.const_set(:RT_SECURITY, {protocol: :sasl_ssl, ssl: TestPki.client_options,
          sasl: sec_sasl(mechanism: :scram_sha_256)})
        job = job_for(SECURE_SCRIPT)
        runner = execute(job)
        expect(ct_until(5) {committed(coordinator) == 5}).to be == true
        expect(seen.size).to be == 5
        expect(sasl.authentications.map(&:mechanism).uniq).to be == ["SCRAM-SHA-256"]
        job.kafka_processor.stop
        runner.wait
        coordinator.stop
      end
    end

    STATIC_DEFAULT_SCRIPT = <<~RUBY
      kafka_defaults static: true
      run do
        consume "t", group: "g", **RT_OPTIONS[:consumer] do |message|
          RT_HANDLER.call(message)
        end
      end
    RUBY

    OVERRIDE_STATIC_SCRIPT = <<~RUBY
      kafka_defaults static: true
      run do
        consume "t", group: "g", static: false, **RT_OPTIONS[:consumer] do |message|
          RT_HANDLER.call(message)
        end
      end
    RUBY

    it "takes static: true from kafka_defaults as the static instance id, without passing it on as an option" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 1})
        configure(broker, ->(_m) {})
        job = job_for(STATIC_DEFAULT_SCRIPT, id: 4)
        task = execute(job)
        expect(ct_until {job.kafka_processor&.stats&.processed == 1}).to be == true
        member = coordinator.group("g").members.values.first
        expect([member.client_id, member.instance_id]).to be == ["g-4", "g-4"]
        job.kafka_processor.stop
        expect(task.wait).to be_a(Async::Kafka::ProcessorStats).or be_nil
      end
    end

    it "lets a per-call static: false override static: true of kafka_defaults" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 1})
        configure(broker, ->(_m) {})
        job = job_for(OVERRIDE_STATIC_SCRIPT, id: 4)
        task = execute(job)
        expect(ct_until {job.kafka_processor&.stats&.processed == 1}).to be == true
        member = coordinator.group("g").members.values.first
        expect([member.client_id, member.instance_id]).to be == ["g-4", nil]
        job.kafka_processor.stop
        expect(task.wait).to be_a(Async::Kafka::ProcessorStats).or be_nil
      end
    end

    it "uses a dynamic member (no instance id) unless static: true" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 1})
        configure(broker, ->(_m) {})
        job = job_for(SCRIPT, id: 1)
        task = execute(job)
        expect(ct_until {job.kafka_processor&.stats&.processed == 1}).to be == true
        member = coordinator.group("g").members.values.first
        expect([member.client_id, member.instance_id]).to be == ["g-1", nil]
        job.kafka_processor.stop
        task.wait
      end
    end

    it "bounds the concurrent handlers by the job's --jobs limit" do
      gt_run(topics: {"t" => 6}) do |broker, _coordinator, _events|
        pt_fill(broker, (0..5).to_h {|p| [p, 10]})
        probe = PtProbe.new(delay: 0.01, seed: 8)
        configure(broker, probe)
        job = job_for(SCRIPT, jobs: 3)
        task = execute(job)
        expect(ct_until(10) {probe.count == 60}).to be == true
        expect(probe.max_active).to be == 3
        expect(probe.max_per_partition).to be == 1
        job.kafka_processor.stop
        task.wait
      end
    end

    it "counts a message as handled when a rescue_from handler matches: the offset advances" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 6})
        configure(broker, ->(m) {raise KeyError, "missing #{m.offset}" if m.offset.odd?}, commit: :message)
        job = job_for(SCRIPT)
        task = execute(job)
        expect(ct_until {committed(coordinator) == 6}).to be == true
        expect(RT_LOG).to be == [[:rescued, "missing 1"], [:rescued, "missing 3"], [:rescued, "missing 5"]]
        expect(job.kafka_processor.stats.skipped).to be == 3
        job.kafka_processor.stop
        expect(task.wait).to be_a(Async::Kafka::ProcessorStats).or be_nil
      end
    end

    it "fails the instance when no rescue_from matches, without committing the failed message" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 6})
        configure(broker, ->(m) {raise ArgumentError, "unhandled #{m.offset}" if m.offset == 3}, commit: :batch, commit_interval: 60)
        job = job_for(SCRIPT)
        error = execute(job).wait
        expect(error).to be_a(ArgumentError)
        expect(error.message).to be == "unhandled 3"
        expect(committed(coordinator)).to be == 3
        expect(RT_LOG).to be == []
      end
    end

    it "shuts down gracefully when the run block is cancelled: drains, commits and leaves before anything else sees it" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, events|
        pt_fill(broker, {0 => 5})
        configure(broker, ->(m) {sleep 0.2 if m.offset == 4}, commit: :batch, commit_interval: 60)
        job = job_for(SCRIPT)
        task = execute(job)
        expect(ct_until {job.kafka_processor&.stats&.in_flight == 1}).to be == true
        processor = job.kafka_processor
        task.stop
        expect(ct_until {processor.finished?}).to be == true
        expect(committed(coordinator)).to be == 5
        expect(events.index {|e| e[0] == :commit}).to be < events.index {|e| e[0] == :leave}
        expect(processor.consumer.closed?).to be == true
      end
    end

    it "honours ASYNC_KAFKA_COMMIT only when the script does not pass commit:" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        pt_fill(broker, {0 => 1})
        ENV["ASYNC_KAFKA_COMMIT"] = "message"
        configure(broker, ->(_m) {})
        job = job_for(SCRIPT)
        task = execute(job)
        expect(ct_until {job.kafka_processor&.stats&.processed == 1}).to be == true
        expect(job.kafka_processor.commit_mode).to be == :message
        job.kafka_processor.stop
        task.wait

        pt_fill(broker, {0 => 1}) # the first run committed the first record
        configure(broker, ->(_m) {}, commit: :batch)
        job = job_for(SCRIPT)
        task = execute(job)
        expect(ct_until {job.kafka_processor&.stats&.processed == 1}).to be == true
        expect(job.kafka_processor.commit_mode).to be == :batch
        job.kafka_processor.stop
        task.wait
      end
    end

    it "rejects a bad ASYNC_KAFKA_COMMIT and a missing bootstrap server list with clear errors" do
      gt_run(topics: {"t" => 1}) do |broker, _coordinator, _events|
        configure(broker, ->(_m) {})
        ENV["ASYNC_KAFKA_COMMIT"] = "sometimes"
        error = execute(job_for(SCRIPT)).wait
        expect(error).to be_a(Async::Kafka::ConfigError)
        expect(error.message).to be(:include?, "ASYNC_KAFKA_COMMIT")
        ENV.delete("ASYNC_KAFKA_COMMIT")
        ENV.delete("KAFKA_BOOTSTRAP_SERVERS")
        error = execute(job_for(SCRIPT)).wait
        expect(error).to be_a(Async::Kafka::ConfigError)
        expect(error.message).to be(:include?, "bootstrap_servers")
      end
    end

    # (RT_OPTIONS[:consumer] carries group_id: "g" itself, so these scripts drop it to control group: / group_id:)
    def alias_script(group_arguments)
      <<~RUBY
        run do
          consume "t", #{group_arguments}, commit: :message, **RT_OPTIONS[:consumer].except(:group_id) do |message|
            RT_HANDLER.call(message)
          end
        end
      RUBY
    end

    it "accepts group_id: as an alias of group:, and refuses two different ones or none" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 2})
        configure(broker, ->(_m) {})
        job = job_for(alias_script('group_id: "g"'))
        task = execute(job)
        expect(ct_until {committed(coordinator) == 2}).to be == true
        expect(coordinator.group("g")).not.to be == nil
        job.kafka_processor.stop
        task.wait
        both = execute(job_for(alias_script('group: "g", group_id: "other"'))).wait
        expect(both).to be_a(ArgumentError)
        expect(both.message).to be(:include?, "differ")
        neither = execute(job_for(alias_script("**{}"))).wait
        expect(neither).to be_a(ArgumentError)
        expect(neither.message).to be(:include?, "group:")
      end
    end

    it "checks the kafka_defaults names when they are set, with a did-you-mean hint" do
      job = job_for(SCRIPT)
      error = begin
        job.kafka_defaults(comit: :message)
      rescue Async::Kafka::ConfigError => e
        e
      end
      expect(error).to be_a(Async::Kafka::ConfigError)
      expect(error.message).to be(:include?, "commit:")
      # nothing was stored, and the runner's own keys and every option of the consumer and cluster are accepted
      expect {job.kafka_defaults(bootstrap_servers: "a:1", static: true, commit: :message, ordering: :key,
        on_error: :skip, session_timeout: 10, security_protocol: :plaintext)}.not.to raise_exception
    end

    it "takes bootstrap servers and other options from kafka_defaults" do
      gt_run(topics: {"t" => 1}) do |broker, coordinator, _events|
        pt_fill(broker, {0 => 2})
        configure(broker, ->(_m) {})
        ENV.delete("KAFKA_BOOTSTRAP_SERVERS")
        source = "kafka_defaults bootstrap_servers: #{broker.address.inspect}, commit: :message\n#{SCRIPT}"
        job = job_for(source)
        task = execute(job)
        expect(ct_until {committed(coordinator) == 2}).to be == true
        expect(job.kafka_processor.commit_mode).to be == :message
        job.kafka_processor.stop
        task.wait
      end
    end
  end

  describe "async/kafka/runner (real runner executable against the fake broker)" do
    EXE = File.join(Gem.loaded_specs.fetch("async-runner").full_gem_path, "exe", "async-runner")

    SIGNAL_SCRIPT = <<~RUBY
      require "async/kafka/runner"
      require "json"
      kafka_defaults(**JSON.parse(ENV.fetch("PT_OPTS"), symbolize_names: true))
      def note(text) = File.open(ENV.fetch("PT_LOG"), "a") {|f| f.puts "\#{Time.now.to_f} \#{text}"}
      rescue_from(Interrupt) {|e| note "rescue_from Interrupt"}
      rescue_from(Async::Container::Terminate) {|e| note "rescue_from Terminate"}
      run do
        note "run job_id=\#{job_id}"
        consume "t", group: "g", static: ENV["PT_STATIC"] == "1" do |message|
          note "message \#{message.partition}:\#{message.offset}"
          raise "boom" if message.offset.to_s == ENV["PT_FAIL"]
          sleep 0.3 if message.offset == 4
        end
      end
    RUBY

    def start_runner(broker, args, extra_env = {})
      script = Tempfile.new(["consume", ".rb"])
      script.write(SIGNAL_SCRIPT)
      script.close
      log = Tempfile.new(["runner", ".log"])
      log.close
      options = gt_options(session_timeout: 3, commit_interval: 60, close_timeout: 3)
      env = {"KAFKA_BOOTSTRAP_SERVERS" => broker.address, "PT_OPTS" => JSON.generate(options.transform_values {|v| v.is_a?(Symbol) ? v.to_s : v}),
             "PT_LOG" => log.path, "CONSOLE_LEVEL" => "fatal"}.merge(extra_env)
      out = Tempfile.new(["runner", ".out"])
      pid = Process.spawn(env, RbConfig.ruby, EXE, "run", *args, "-f", script.path, out: out.path, err: [:child, :out], pgroup: true)
      [pid, script, log, out]
    end

    def wait_exit(pid, seconds)
      deadline = PT_NOW.call + seconds
      loop do
        done = Process.wait2(pid, Process::WNOHANG)
        return done.last if done
        return nil if PT_NOW.call > deadline
        sleep 0.05
      end
    end

    def cleanup(pid, *files)
      begin
        Process.kill(:KILL, -pid)
      rescue Errno::ESRCH, Errno::EPERM
        nil
      end
      begin
        Process.wait(pid, Process::WNOHANG)
      rescue Errno::ECHILD
        nil
      end
      files.each(&:unlink)
    end

    def notes(log) = File.readlines(log.path).map {|l| t, text = l.chomp.split(" ", 2); [t.to_f, text]}

    %w[--forked --threaded].each do |model|
      it "stops gracefully on SIGTERM with #{model}: commit and LeaveGroup are seen before rescue_from sees the signal" do
        log = RtTimedLog.new
        FakeBroker.run(topics: {"t" => 2}) do |broker, task|
          coordinator = FakeGroupCoordinator.new([broker], parent: task, log: log, initial_delay: 0.05)
          pt_fill(broker, {0 => 6, 1 => 6})
          pid, script, runner_log, out = start_runner(broker, ["-n", "1", model, "-j", "5"])
          begin
            expect(ct_until(15) {notes(runner_log).count {|_, t| t.start_with?("message")} == 12}).to be == true
            Process.kill(:TERM, pid)
            status = wait_exit(pid, 15)
            expect(status&.success?).to be == true
            expect(pt_offsets(coordinator)).to be == {["t", 0] => 6, ["t", 1] => 6}
            commit_at = log.each_index.select {|i| log[i][0] == :commit}.map {|i| log.times[i]}.max
            leave_at = log.each_index.select {|i| log[i][0] == :leave}.map {|i| log.times[i]}.max
            rescued = notes(runner_log).find {|_, t| t.start_with?("rescue_from")}
            expect(rescued).not.to be_nil
            expect(commit_at).to be < leave_at
            expect(leave_at).to be < rescued[0]
            expect(coordinator.group("g").members.size).to be == 0
            expect(notes(runner_log).first[1]).to be == "run job_id=0"
          ensure
            cleanup(pid, script, runner_log, out)
            coordinator.stop
          end
        end
      end
    end

    it "gives every instance of a hybrid container its own job_id, client id and static instance id" do
      FakeBroker.run(topics: {"t" => 2}) do |broker, task|
        events = []
        coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: 0.05)
        pt_fill(broker, {0 => 3, 1 => 3})
        pid, script, runner_log, out = start_runner(broker, ["-n", "2", "--hybrid", "--forks", "1", "--threads", "2"],
          "PT_STATIC" => "1")
        begin
          expect(ct_until(15) {notes(runner_log).count {|_, t| t.start_with?("message")} == 6}).to be == true
          members = coordinator.group("g").members.values
          expect(members.map(&:client_id).sort).to be == %w[g-0 g-1]
          expect(members.map(&:instance_id).sort).to be == %w[g-0 g-1]
          expect(coordinator.assignments("g").values.map(&:size)).to be == [1, 1]
          Process.kill(:TERM, pid)
          expect(wait_exit(pid, 15)&.success?).to be == true
          expect(pt_offsets(coordinator)).to be == {["t", 0] => 3, ["t", 1] => 3}
        ensure
          cleanup(pid, script, runner_log, out)
          coordinator.stop
        end
      end
    end

    it "exits with 1 on an unhandled handler error and leaves the failed message uncommitted" do
      FakeBroker.run(topics: {"t" => 1}) do |broker, task|
        events = []
        coordinator = FakeGroupCoordinator.new([broker], parent: task, log: events, initial_delay: 0.05)
        pt_fill(broker, {0 => 8})
        pid, script, runner_log, out = start_runner(broker, ["-n", "1", "--forked"], "PT_FAIL" => "5")
        begin
          status = wait_exit(pid, 20)
          expect(status&.exitstatus).to be == 1
          expect(pt_offsets(coordinator)).to be == {["t", 0] => 5}
          expect(events.index {|e| e[0] == :commit}).to be < events.index {|e| e[0] == :leave}
        ensure
          cleanup(pid, script, runner_log, out)
          coordinator.stop
        end
      end
    end

    it "lets a per-call on_error override the on_error of kafka_defaults, and falls back to the defaults" do
      seen = []
      fake = Struct.new(:run).new(nil)
      processor_class = Async::Kafka::Processor
      original = processor_class.method(:new)
      processor_class.define_singleton_method(:new) do |*_args, **options|
        seen << options[:on_error]
        fake
      end
      job = Class.new do
        include Async::Kafka::Runner::JobExtension
        def job_id = 0
        def options = {jobs: 2}
        def logger = nil
        def handle_exception(_error) = nil
        def async(&block) = block.call
      end.new
      begin
        job.kafka_defaults(bootstrap_servers: "127.0.0.1:1", on_error: :skip)
        job.consume("t", group: "g", on_error: :raise) {|_m| nil}
        job.consume("t", group: "g") {|_m| nil}
      ensure
        processor_class.define_singleton_method(:new, original)
      end
      expect(seen).to be == [:raise, :skip]
    end
  end
end
