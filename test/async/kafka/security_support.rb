# frozen_string_literal: true

require "async/kafka"
require_relative "fake_broker"
require_relative "test_pki"

AKS = Async::Kafka unless defined?(AKS)

def sec_metadata_request(*names)
  klass = Async::Kafka::Protocol::Messages::MetadataRequest
  klass.new(topics: names.map {|n| klass::MetadataRequestTopic.new(name: n)})
end

def sec_outcome
  yield
rescue Exception => e # rubocop:disable Lint/RescueException
  e
end

def sec_tls(protocol: :ssl, sasl: nil, **ssl)
  AKS::Security.new(protocol: protocol, ssl: TestPki.client_options.merge(ssl), sasl: sasl)
end

def sec_client_cert(name) = {cert_file: TestPki.pem(name), key_file: TestPki.key_pem(name)}

def sec_connection(broker, security:, host: "127.0.0.1", random: nil, **options)
  options[:runtime] = AKS::Runtime.new(random: random) if random
  AKS::Connection.new(host, broker.port, security: security, connect_timeout: 3, request_timeout_overhead: 2, **options)
end

def sec_sasl(**options) = {username: "alice", password: "alice-secret-pw"}.merge(options)

def sec_users = {"alice" => "alice-secret-pw", "bob" => "bob-secret-pw"}

def sec_now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

def sec_until(seconds = 3)
  deadline = sec_now + seconds
  until yield
    return false if sec_now > deadline
    sleep 0.005
  end
  true
end

# A logger that keeps everything it is given, for "no secret in the logs" checks.
class SecLog
  attr_reader :lines

  def initialize = @lines = []

  %i[debug info warn error fatal].each do |level|
    define_method(level) do |subject = nil, *args, **_options, &block|
      @lines << [level, subject.to_s, args.map(&:to_s), block&.call.to_s].flatten.join(" ")
    end
  end

  def text = @lines.join("\n")
end
