# frozen_string_literal: true

require "bundler/gem_tasks"

Dir[File.join(__dir__, "tasks", "*.rake")].each {|f| load f}

desc "Run the test suite"
task :test do
  sh "bundle exec sus"
end

namespace :test do
  desc "Run integration tests against a real broker (KAFKA_BOOTSTRAP, default localhost:9092)"
  task :integration do
    ENV["KAFKA_BOOTSTRAP"] ||= "localhost:9092"
    # The producer tests read back through the broker's CLI tools inside its container. The local compose
    # container is only auto-discovered for the default local bootstrap; for any other KAFKA_BOOTSTRAP it could
    # be a different broker than the one under test, so KAFKA_CONTAINER must then be given explicitly.
    if ENV["KAFKA_CONTAINER"].to_s.empty? && ENV["KAFKA_BOOTSTRAP"] == "localhost:9092"
      ENV["KAFKA_CONTAINER"] = begin
        `docker compose ps -q kafka 2>/dev/null`.strip.then {|id| id.empty? ? nil : id}
      rescue SystemCallError
        nil
      end
    end
    sh "bundle exec sus test/integration"
  end

  namespace :integration do
    desc "TLS/SASL integration tests; start the broker with test/integration/security/up.sh DIR and pass KAFKA_SECURITY_DIR=DIR"
    task :security do
      ENV["KAFKA_BOOTSTRAP"] ||= "localhost:9092"
      ENV["KAFKA_CONTAINER"] ||= "asynckafka-m8"
      abort "KAFKA_SECURITY_DIR must name the directory test/integration/security/up.sh wrote the certificates to" if
        ENV["KAFKA_SECURITY_DIR"].to_s.empty?
      sh "bundle exec sus test/integration/security.rb"
    end

    desc "Run every script in examples/ against a broker (KAFKA_BOOTSTRAP_SERVERS or KAFKA_PORT, default localhost:9092); EXAMPLES_RUNNER=1 adds examples/consume.rb (needs the runner bundler group)"
    task :examples do
      require "timeout"
      ruby = ["bundle", "exec", "ruby"]

      # Runs a command, fails the task on a non-zero exit. With stop_after: the process is a long-running consumer;
      # it gets SIGTERM after that many seconds and must then shut down gracefully (exit status 0).
      run = lambda do |*command, env: {}, stop_after: nil, limit: 180|
        puts "\n== #{command.join(" ")}"
        pid = Process.spawn(env, *command)
        begin
          if stop_after
            sleep(stop_after)
            Process.kill("TERM", pid)
          end
          Timeout.timeout(limit) {Process.wait(pid)}
        rescue Timeout::Error
          Process.kill("KILL", pid)
          Process.wait(pid)
          abort "#{command.join(" ")} did not finish in #{limit}s"
        end
        abort "#{command.join(" ")} failed: #{$?.inspect}" unless $?.success?
      end

      run.call(*ruby, "examples/01_setup_topics.rb")
      run.call(*ruby, "examples/02_producer.rb", "50")
      run.call(*ruby, "examples/03_consumer_assign.rb")
      run.call(*ruby, "examples/04_consumer_group.rb", stop_after: 20)
      run.call(*ruby, "examples/05_processor.rb", env: {"MAX_MESSAGES" => "20"})
      run.call(*ruby, "examples/06_pipeline.rb", env: {"MAX_MESSAGES" => "20"})
      run.call(*ruby, "examples/07_benchmark.rb", env: {"COUNT" => "5000"})
      run.call(*ruby, "examples/08_codec_benchmark.rb")
      # consume_standalone.rb turns SIGTERM into a graceful shutdown, so it is stopped like example 04. (A "stop"
      # record on the shared orders topic would be left behind and break the next run: the examples parse every value
      # as JSON.)
      run.call(*ruby, "examples/consume_standalone.rb",
        env: {"KAFKA_BOOTSTRAP_SERVERS" => ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:#{ENV.fetch("KAFKA_PORT", "9092")}")},
        stop_after: 20)
      if ENV["EXAMPLES_RUNNER"] == "1"
        run.call("bundle", "exec", "async-runner", "run", "--count", "1", "-f", "examples/consume.rb",
          env: {"KAFKA_BOOTSTRAP_SERVERS" => ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:#{ENV.fetch("KAFKA_PORT", "9092")}")},
          stop_after: 20)
      end
    end

    cluster_files = %w[producer_leader_change fetch_session_leader_change topic_id_recreate follower_fetching log_truncation transaction_coordinator_failover group_coordinator_kill]
    chaos_files = %w[chaos_pause chaos_rolling_restart chaos_full_outage chaos_new_ip]
    run_cluster_files = lambda do |files|
      ENV["KAFKA_CLUSTER"] = "1"
      # Each file leaves all three brokers running; separate processes keep one from leaking state into the next.
      files.each {|file| sh "bundle exec sus test/integration/cluster/#{file}.rb"}
    end

    desc "Multi-broker tests, functional and chaos (cluster:basic and cluster:chaos); start the cluster with docker compose -f test/integration/cluster/docker-compose.yml up -d --wait, they stop and start its containers"
    task cluster: %w[cluster:basic cluster:chaos]

    namespace :cluster do
      desc "Multi-broker tests (leader change, fetch sessions across a leader change, topic ids across delete and recreate, follower fetching, KIP-320 truncation, transaction coordinator failover, group coordinator kill)"
      task(:basic) {run_cluster_files.call(cluster_files)}

      desc "Chaos tests on the cluster, with a producer and a consumer group running throughout (frozen broker, rolling restart, full outage, broker on a new IP; the last one runs its client in a ruby container); about 7 minutes"
      task(:chaos) {run_cluster_files.call(chaos_files)}
    end

    desc "Network fault tests (latency, loss, bandwidth, resets, black holes, a proxy that goes down); start the broker and Toxiproxy with docker compose -f test/integration/network/docker-compose.yml up -d --wait"
    task :network do
      ENV["KAFKA_NETWORK"] = "1"
      sh "bundle exec sus test/integration/network/faults.rb"
    end

    desc "Integration tests including the ones that restart the broker's container (KAFKA_CONTAINER required), one file per process"
    task :restart do
      ENV["KAFKA_BOOTSTRAP"] ||= "localhost:9092"
      # Same rule as test:integration: the local compose container is only auto-discovered for the default local
      # bootstrap; restarting it while testing another broker would restart the wrong one.
      if ENV["KAFKA_CONTAINER"].to_s.empty? && ENV["KAFKA_BOOTSTRAP"] == "localhost:9092"
        ENV["KAFKA_CONTAINER"] = begin
          `docker compose ps -q kafka 2>/dev/null`.strip
        rescue SystemCallError
          ""
        end
      end
      abort "KAFKA_CONTAINER must name the broker's container (it is only auto-discovered for KAFKA_BOOTSTRAP=localhost:9092)" if ENV["KAFKA_CONTAINER"].to_s.empty?
      ENV["KAFKA_RESTART_TEST"] = "1"
      # Each file ends with the broker ready again; separate processes keep a restart from leaking into the next file.
      %w[broker consumer consumer_groups producer].each {|file| sh "bundle exec sus test/integration/#{file}.rb"}
    end
  end
end

desc "Leak soak against a real broker (KAFKA_BOOTSTRAP, SOAK_DURATION seconds, default 300); see docs/TESTING.md"
task :soak do
  ENV["KAFKA_BOOTSTRAP"] ||= "localhost:9092"
  sh "bundle exec ruby soak/run.rb"
end

task default: :test
