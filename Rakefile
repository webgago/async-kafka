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

task default: :test
