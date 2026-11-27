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
    sh "bundle exec sus test/integration"
  end
end

task default: :test
