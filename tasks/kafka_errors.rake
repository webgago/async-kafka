# frozen_string_literal: true

$LOAD_PATH.unshift(File.expand_path("../lib", __dir__))

namespace :kafka do
  namespace :errors do
    tag = -> { ENV.fetch("KAFKA_TAG", "4.0.0") }
    cache = -> { ENV.fetch("KAFKA_ERRORS_CACHE", File.expand_path("../tmp/kafka-errors", __dir__)) }
    generator = lambda do
      require "async/kafka/protocol/codegen/errors_generator"
      Async::Kafka::Protocol::Codegen::ErrorsGenerator.new(tag: tag.call, cache_dir: cache.call)
    end

    desc "Download Errors.java and the exception classes it references (KAFKA_TAG, default 4.0.0)"
    task(:fetch) { generator.call.fetch }

    desc "Generate lib/async/kafka/errors/codes.rb from the cached Errors.java"
    task :generate do
      generator.call.generate(File.expand_path("../lib/async/kafka/errors/codes.rb", __dir__))
    end
  end
end
