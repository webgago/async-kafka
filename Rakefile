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
    # The producer tests read back through the broker's CLI tools in its container; find the compose one.
    ENV["KAFKA_CONTAINER"] ||= begin
      `docker compose ps -q kafka 2>/dev/null`.strip.then {|id| id.empty? ? nil : id}
    rescue SystemCallError
      nil
    end
    sh "bundle exec sus test/integration"
  end
end

task default: :test
