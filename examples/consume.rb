#!/usr/bin/env -S bundle exec async-runner run -f
# frozen_string_literal: true

# The -S in the shebang is required on Linux (env would look for one program named after the whole line).

# A consumer group member per runner instance:
#
#   bundle exec async-runner run --count 2 --jobs 50 -f examples/consume.rb
#   ASYNC_KAFKA_COMMIT=message bundle exec async-runner run --count 2 -f examples/consume.rb
#
# --count instances join the group "billing" (client id "billing-<job_id>", static instance id the same, so a
# restart gets its partitions back), --jobs bounds the concurrent handlers of each instance. SIGINT/SIGTERM stop
# gracefully: running handlers finish, offsets are committed, the group is left.
require "json"
require "async/kafka/runner"

kafka_defaults bootstrap_servers: ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), auto_offset_reset: :earliest

# A handler error that matches counts as handled: the message is skipped and its offset advances. Any other
# error fails the instance (exit code 1), and the message is redelivered on the next run.
rescue_from JSON::ParserError do |error|
  logger.warn("skipping a message that is not JSON: #{error.message}")
end

run do
  # :batch (default) commits every 5 s or 1000 messages, :message after every message; the ASYNC_KAFKA_COMMIT
  # environment variable switches the mode when `commit:` is not given here.
  consume "orders", group: "billing", static: true, ordering: :key do |message|
    order = JSON.parse(message.value)
    logger.info("job #{job_id}: order #{order["id"]} (#{message.topic}-#{message.partition}@#{message.offset})")
  end
end
