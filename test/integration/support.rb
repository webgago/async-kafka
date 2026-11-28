# frozen_string_literal: true

# Shared by the integration tests; defines nothing unless KAFKA_BOOTSTRAP is set.
require "async/kafka"

if ENV["KAFKA_BOOTSTRAP"]
  IT = Async::Kafka unless defined?(IT)
  IT_BOOTSTRAP = ENV.fetch("KAFKA_BOOTSTRAP") unless defined?(IT_BOOTSTRAP)
  IT_TOPIC = ENV.fetch("KAFKA_TEST_TOPIC", "async-kafka-it") unless defined?(IT_TOPIC)
  IT_MESSAGES = Async::Kafka::Protocol::Messages unless defined?(IT_MESSAGES)

  def it_cluster(**options) = IT::Cluster.new(bootstrap_servers: IT_BOOTSTRAP, **options)
end
