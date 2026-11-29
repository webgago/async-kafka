#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 4: a consumer group member with explicit commits. Start it in two or three terminals to watch the group
# spread the partitions; stop one (Ctrl-C) and the others take its partitions over.
#
#   bundle exec ruby examples/04_consumer_group.rb
#   GROUP=other bundle exec ruby examples/04_consumer_group.rb     # a separate group reads everything again
require_relative "support"

Signal.trap(:TERM) {Thread.main.raise(Interrupt)} # make `kill` shut down as gracefully as Ctrl-C

group = ENV.fetch("GROUP", "examples-group")

begin
  Sync do
    Async::Kafka::Consumer.open(bootstrap_servers: Examples::BOOTSTRAP, group_id: group,
      auto_offset_reset: :earliest, # where to start in partitions the group has never committed
      enable_auto_commit: false,    # we commit ourselves, after each record is handled
      session_timeout: 10) do |consumer|
      consumer.subscribe([Examples::ORDERS],
        on_assigned: ->(partitions) {puts "assigned: #{partitions.map(&:to_s).join(", ")}"},
        on_revoked: ->(partitions) {puts "revoked:  #{partitions.map(&:to_s).join(", ")}"},
        on_lost: ->(partitions) {puts "lost:     #{partitions.map(&:to_s).join(", ")}"})

      puts "member of #{group}; waiting for records (Ctrl-C to leave the group)"
      consumer.each_record do |record|
        order = JSON.parse(record.value)
        puts "#{record.topic}-#{record.partition}@#{record.offset}: order #{order["id"]} for #{order["customer"]}"
        # The committed offset is the *next* one to read.
        consumer.commit({Async::Kafka::TopicPartition[record.topic, record.partition] => record.offset + 1})
      end
    end
  end
rescue Interrupt
  puts "\nstopped: Consumer.open closed the consumer (on_revoked ran, the group was left)"
end
