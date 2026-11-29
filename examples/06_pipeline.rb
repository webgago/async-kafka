#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 6: consume -> transform -> produce. Reads orders, keeps a running total per customer and publishes it to
# `order-totals`, keyed by customer. One producer is shared by all handlers.
#
#   bundle exec ruby examples/06_pipeline.rb            # Ctrl-C to stop
#   MAX_MESSAGES=20 bundle exec ruby examples/06_pipeline.rb
#
# Watch the output topic with Kafka's own console consumer:
#   docker compose -f examples/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
#     --bootstrap-server localhost:9092 --topic order-totals --from-beginning --property print.key=true
#
# Delivery is at-least-once: the input offset is committed only after the handler (and so the produce_sync)
# finished, so a crash can publish a total twice but never lose one. The totals live in memory, so they start
# from zero on every run; a real application would keep them in a database or a compacted topic.
require_relative "support"

Signal.trap(:TERM) {Thread.main.raise(Interrupt)}

max = ENV["MAX_MESSAGES"]&.then {Integer(_1)}
totals = Hash.new(0.0)
handled = 0

begin
  Sync do
    Async::Kafka::Producer.open(bootstrap_servers: Examples::BOOTSTRAP) do |producer|
      processor = Async::Kafka::Processor.new([Examples::ORDERS],
        bootstrap_servers: Examples::BOOTSTRAP,
        group_id: ENV.fetch("GROUP", "examples-pipeline"),
        auto_offset_reset: :earliest,
        ordering: :key,  # one customer's orders in order, so its running total is too
        concurrency: 10)
      processor.run do |message|
        order = JSON.parse(message.value)
        customer = order.fetch("customer")
        total = (totals[customer] += order.fetch("amount").to_f).round(2)

        producer.produce_sync(Examples::TOTALS, JSON.generate(customer: customer, total: total, last_order: order["id"]),
          key: customer, headers: {"source-offset" => "#{message.partition}:#{message.offset}"})
        puts "#{customer.ljust(8)} total #{total} (order #{order["id"]})"

        handled += 1
        processor.stop if max && handled >= max
      end
    end
  end
rescue Interrupt
  puts "\nstopped: running handlers finished, offsets committed, group left"
end
