# frozen_string_literal: true

require_relative "lib/async/kafka/version"

Gem::Specification.new do |spec|
  spec.name = "async-kafka"
  spec.version = Async::Kafka::VERSION

  spec.summary = "A pure-Ruby, fiber-based Kafka client built on async."
  spec.description = <<~DESCRIPTION
    async-kafka implements the Kafka wire protocol from scratch in Ruby and runs all I/O on the
    async fiber scheduler. It does not depend on librdkafka.
  DESCRIPTION
  spec.authors = ["webgago"]
  spec.license = "MIT"

  spec.homepage = "https://github.com/webgago/async-kafka"
  spec.metadata = {
    "source_code_uri" => "https://github.com/webgago/async-kafka",
    "rubygems_mfa_required" => "true"
  }

  spec.files = Dir.glob("lib/**/*", base: __dir__).select {|path| File.file?(File.join(__dir__, path))} +
    %w[README.md CHANGELOG.md LICENSE NOTICE LICENSES/Apache-2.0.txt]
  spec.required_ruby_version = ">= 3.3"

  spec.add_dependency "async", "~> 2.46"

  spec.add_development_dependency "rake", "~> 13.0"
  spec.add_development_dependency "sus", "~> 0.38"
end
