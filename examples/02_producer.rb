#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 2: produce JSON orders. Shows the three ways to get a delivery result: a handle you wait on later, a
# callback block, and produce_sync.
#
#   bundle exec ruby examples/02_producer.rb          # 20 orders
#   bundle exec ruby examples/02_producer.rb 1000     # as many as you like
require_relative "support"

count = Integer(ARGV.fetch(0, "20"))
customers = %w[alice bob carol dave erin]

Sync do
  # `open` closes the producer (flushing what is buffered) when the block ends, also on an exception.
  Async::Kafka::Producer.open(bootstrap_servers: Examples::BOOTSTRAP, linger: 0.005, compression: :gzip) do |producer|
    # 1. Fire and forget, keep the handles. produce only appends to an in-memory buffer; batches go out in the
    #    background, one request per broker. The key decides the partition (murmur2, like the Java client), so
    #    all orders of one customer land in one partition, in order.
    handles = count.times.map do |i|
      order = {id: i + 1, customer: customers[i % customers.size], amount: ((i * 7.3) % 100).round(2)}
      producer.produce(Examples::ORDERS, JSON.generate(order), key: order[:customer],
        headers: {"content-type" => "application/json", "source" => "02_producer"})
    end

    # 2. A callback runs (in its own fiber) when the record is delivered or failed.
    producer.produce(Examples::ORDERS, JSON.generate(id: 0, customer: "callback", amount: 1.0), key: "callback") do |handle|
      if handle.succeeded?
        puts "callback: delivered to #{handle.report.topic}-#{handle.report.partition}@#{handle.report.offset}"
      else
        puts "callback: failed with #{handle.error.class}: #{handle.error.message}"
      end
    end

    # Waiting on a handle returns the DeliveryReport or raises the delivery error.
    reports = handles.map(&:wait)
    reports.group_by(&:partition).sort.each do |partition, list|
      puts "partition #{partition}: #{list.size} orders, offsets #{list.map(&:offset).minmax.join("..")}"
    end

    # 3. produce_sync = produce + wait.
    report = producer.produce_sync(Examples::ORDERS, JSON.generate(id: -1, customer: "sync", amount: 0.0), key: "sync")
    puts "produce_sync: #{report.topic}-#{report.partition}@#{report.offset} at #{Time.at(report.timestamp / 1000.0)}"
    puts "idempotent producer: #{producer.idempotent?}"
  end
end
