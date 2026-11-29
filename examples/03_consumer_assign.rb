#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 3: read a topic from the beginning with manual partition assignment (no consumer group, nothing is
# committed), stop once every partition is caught up, then show seek and offset lookups.
#
#   bundle exec ruby examples/03_consumer_assign.rb
require_relative "support"

Sync do
  Async::Kafka::Consumer.open(bootstrap_servers: Examples::BOOTSTRAP, auto_offset_reset: :earliest) do |consumer|
    partitions = Examples.partitions_of(consumer.cluster, Examples::ORDERS)
    consumer.assign(partitions)

    # Snapshot of where each partition ends right now: read up to there and stop.
    ends = consumer.end_offsets(partitions)
    puts "end offsets: #{ends.map {|tp, offset| "#{tp}=#{offset}"}.join(", ")}"
    remaining = ends.select {|_tp, offset| offset.positive?}

    seen = 0
    unless remaining.empty?
      consumer.each_record(timeout: 1.0) do |record|
        seen += 1
        puts Examples.describe(record) if seen <= 10
        tp = Async::Kafka::TopicPartition[record.topic, record.partition]
        remaining.delete(tp) if record.offset + 1 >= ends.fetch(tp)
        break if remaining.empty?
      end
    end
    puts seen > 10 ? "... read #{seen} records in total" : "read #{seen} records"

    # Rewind one partition and read a single batch again.
    tp = partitions.first
    consumer.seek(tp, 0)
    again = consumer.poll(timeout: 2.0, max_records: 3)
    puts "after seek(#{tp}, 0): offsets #{again.map(&:offset).inspect}"

    # Which offset was written at or after a point in time? (milliseconds since the epoch)
    an_hour_ago = ((Time.now.to_f - 3600) * 1000).to_i
    consumer.offsets_for_times(partitions.to_h {|p| [p, an_hour_ago]}).each do |p, found|
      puts "first offset in #{p} since an hour ago: #{found ? found.offset : "none"}"
    end
  end
end
