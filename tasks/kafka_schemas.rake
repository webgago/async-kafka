# frozen_string_literal: true

$LOAD_PATH.unshift(File.expand_path("../lib", __dir__))

namespace :kafka do
  namespace :schemas do
    tag = -> { ENV.fetch("KAFKA_TAG", "4.0.0") }
    cache = -> { ENV.fetch("KAFKA_SCHEMA_CACHE", File.expand_path("../tmp/kafka-schemas", __dir__)) }

    desc "Download Kafka message definitions (KAFKA_TAG, default 4.0.0) into tmp/kafka-schemas/<tag>"
    task :fetch do
      require "async/kafka/protocol/codegen/fetcher"
      Async::Kafka::Protocol::Codegen::Fetcher.new(tag: tag.call, cache_dir: cache.call).fetch_all
    end

    desc "Generate lib/async/kafka/protocol/messages from the cached definitions"
    task :generate do
      require "async/kafka/protocol/codegen/generator"
      Async::Kafka::Protocol::Codegen::Generator.new(
        tag: tag.call,
        schema_dir: File.join(cache.call, tag.call),
        output_dir: File.expand_path("../lib/async/kafka/protocol/messages", __dir__)
      ).generate
    end
  end
end
