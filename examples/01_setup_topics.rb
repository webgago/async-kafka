#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 1: create the topics the other examples use. Topics are not auto-created by this client, so this uses
# Async::Kafka::Admin (support.rb has the same in a helper for the other examples).
#
#   bundle exec ruby examples/01_setup_topics.rb
require_relative "support"

Sync do
  Async::Kafka::Admin.open(bootstrap_servers: Examples::BOOTSTRAP) do |admin|
    [Examples::ORDERS, Examples::TOTALS].each do |name|
      admin.create_topic(name, partitions: 3, if_not_exists: true)
      puts "topic #{name} is ready"
    end

    admin.topics.each do |topic|
      puts "  #{topic.name}: #{topic.partitions} partitions" unless topic.internal
    end
  end
end
