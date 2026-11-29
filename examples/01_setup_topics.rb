#!/usr/bin/env ruby
# frozen_string_literal: true

# Step 1: create the topics the other examples use. Topics are not auto-created by this client, and the gem has
# no admin API yet, so this goes through the low-level Cluster (see support.rb).
#
#   bundle exec ruby examples/01_setup_topics.rb
require_relative "support"

Sync do
  cluster = Async::Kafka::Cluster.new(bootstrap_servers: Examples::BOOTSTRAP)
  begin
    metadata = cluster.metadata
    puts "connected to cluster #{metadata.cluster_id}, brokers: #{metadata.brokers.values.map(&:address).join(", ")}"

    Examples.create_topics(cluster, {Examples::ORDERS => 3, Examples::TOTALS => 3})

    cluster.refresh_metadata!(force: true).topics.each_value do |topic|
      next if topic.is_internal
      puts "  #{topic.name}: #{topic.partitions.size} partitions"
    end
  ensure
    cluster.close
  end
end
