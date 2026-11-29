#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 5: the high-level API most applications want. Async::Kafka::Processor joins a group, runs the block for
# every message with a concurrency limit and an ordering rule, and commits the offsets of finished messages.
# (Async::Kafka.consume is the same in one call, for handlers that never need the processor itself.)
#
#   bundle exec ruby examples/05_processor.rb
#   MAX_MESSAGES=20 bundle exec ruby examples/05_processor.rb     # stop after ~20 (running handlers finish)
#
# Each handler "works" for a random 0-200 ms. With ordering: :key, orders of the same customer run one after
# another while different customers run in parallel, so the whole batch takes far less than the sum.
require_relative "support"

Signal.trap(:TERM) {Thread.main.raise(Interrupt)}

max = ENV["MAX_MESSAGES"]&.then {Integer(_1)}
started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
handled = 0

begin
  Sync do
    processor = Async::Kafka::Processor.new([Examples::ORDERS],
      bootstrap_servers: Examples::BOOTSTRAP,
      group_id: ENV.fetch("GROUP", "examples-processor"),
      auto_offset_reset: :earliest,
      ordering: :key,       # :partition (default, safest), :key, or :none
      concurrency: 20,      # at most 20 handlers at once
      commit: :batch,       # every 5 s / 1000 messages, on rebalance and on shutdown; or :message
      # A handler error: log it and move on. The default (:raise) drains, commits what finished and re-raises.
      on_error: ->(error, message) {warn "skipping #{message.topic}-#{message.partition}@#{message.offset}: #{error.message}"}
    )
    stats = processor.run do |message| # the block takes the message only; `processor` is the object above
      order = JSON.parse(message.value)
      sleep(rand * 0.2) # stands for real IO (an HTTP call, a DB write); it yields to the other handlers
      handled += 1
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
      puts format("%6.2fs  p%d@%-4d %-8s order %s", elapsed, message.partition, message.offset, order["customer"], order["id"])
      processor.stop if max && handled >= max # graceful: running handlers finish, offsets are committed
    end
    puts "processed #{stats.processed}, failed #{stats.failed}, commits #{stats.commits}"
    puts "committed offsets: #{stats.committed_offsets.inspect}"
  end
rescue Interrupt
  puts "\nstopped: running handlers finished, offsets committed, group left"
end
