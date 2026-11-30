#!/usr/bin/env ruby
# frozen_string_literal: true

# The same without async-runner: the core API in a plain Async block. Ctrl-C (Interrupt) or stopping the task
# cancels `consume`, which first finishes the running handlers, commits, leaves the group and closes. SIGTERM is
# turned into an Interrupt below: Ruby's default SIGTERM would end the process without that shutdown (the broker
# would only drop the member after its session timeout).
#
#   bundle exec ruby examples/consume_standalone.rb
require "async"
require "async/kafka"

$stdout.sync = true
Signal.trap(:TERM) {Thread.main.raise(Interrupt)}

begin
  Sync do
    processor = Async::Kafka::Processor.new(["orders"],
      bootstrap_servers: ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), group_id: "billing",
      auto_offset_reset: :earliest,
      commit: :batch,          # or :message: commit after every finished message
      ordering: :partition,    # or :key / :none
      concurrency: 50,
      on_error: ->(error, message) {warn "skipping #{message.topic}-#{message.partition}@#{message.offset}: #{error.message}"}
    )
    stats = processor.run do |message|
      puts "#{message.topic}-#{message.partition}@#{message.offset}: #{message.value}"
      processor.stop if message.value == "stop"
    end
    puts "processed #{stats.processed} messages, committed #{stats.committed_offsets}"
  end
rescue Interrupt
  # Ctrl-C or SIGTERM: the processor has already shut down gracefully (handlers finished, offsets committed, group
  # left) by the time the Interrupt reaches here; this is what Async::Kafka.consume does for you outside a reactor.
  # Without it the script would die with the Interrupt backtrace and a signal exit status.
end
