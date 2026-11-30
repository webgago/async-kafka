# frozen_string_literal: true

# Admin integration tests against a real Kafka broker. Inert unless KAFKA_BOOTSTRAP is set (see broker.rb). They
# need nothing but the broker: the topics are created, listed, produced to and deleted through the client itself.
require "open3"
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"]

  def ia_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  # The broker's own tools run inside its container; without KAFKA_CONTAINER those cross-checks are skipped.
  IA_CONTAINER = ENV["KAFKA_CONTAINER"].to_s.empty? ? nil : ENV.fetch("KAFKA_CONTAINER")

  def ia_cli(tool, *args)
    out, err, status = Open3.capture3("docker", "exec", IA_CONTAINER, "/opt/kafka/bin/#{tool}", *args)
    raise "#{tool} failed (#{status.exitstatus}): #{err}" unless status.success?
    out
  end

  describe "Async::Kafka::Admin (real broker #{IT_BOOTSTRAP})" do
    it "creates a topic with a config, lists it, accepts it again with if_not_exists, and deletes it" do
      name = ia_unique("admin-basic")
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          expect(admin.create_topic(name, partitions: 3, replication_factor: 1, config: {"retention.ms" => "86400000"})).to be == nil
          topic = admin.topics.find {|t| t.name == name}
          expect(topic).to be_a(IT::Admin::TopicInfo)
          expect(topic.partitions).to be == 3
          expect(topic.internal).to be == false

          expect {admin.create_topic(name)}.to raise_exception(IT::Errors::TopicAlreadyExists)
          expect(admin.create_topic(name, partitions: 3, if_not_exists: true)).to be == nil

          expect(admin.delete_topic(name)).to be == nil
          expect(admin.topics.map(&:name)).not.to be(:include?, name)
          expect {admin.delete_topic(name)}.to raise_exception(IT::Errors::UnknownTopicOrPartition)
        end
      end
    end

    it "lists, alters, resets and deletes the committed offsets of an empty group" do
      topic = ia_unique("admin-offsets")
      group = ia_unique("admin-offsets-group")
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          admin.create_topic(topic, partitions: 2)
          begin
            tp0 = IT::TopicPartition.new(topic, 0)
            tp1 = IT::TopicPartition.new(topic, 1)
            expect(admin.list_group_offsets(group)).to be == {}
            expect(admin.alter_group_offsets(group, {tp0 => 0, tp1 => 0})).to be == nil
            expect(admin.list_group_offsets(group).transform_values(&:offset)).to be == {tp0 => 0, tp1 => 0}
            expect(admin.reset_group_offsets(group, topic, to: :latest)).to be == {tp0 => 0, tp1 => 0}
            expect(admin.delete_group_offsets(group, [tp1])).to be == nil
            expect(admin.list_group_offsets(group).keys).to be == [tp0]
            expect(admin.list_group_offsets(group, partitions: [tp1])).to be == {}
          ensure
            admin.delete_group_offsets(group, [tp0]) rescue nil
            admin.delete_group(group) rescue nil
            admin.delete_topic(topic)
          end
        end
      end
    end

    it "lists the broker's internal topics with the internal flag" do
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          internal = admin.topics.select(&:internal).map(&:name)
          # __consumer_offsets exists once any consumer group has been used on the broker
          internal.each {|name| expect(name).to be(:start_with?, "__")}
        end
      end
    end

    it "refuses a replication factor larger than the cluster with an Errors class" do
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          name = ia_unique("admin-rf")
          expect {admin.create_topic(name, replication_factor: 99)}.to raise_exception(IT::Errors::InvalidReplicationFactor)
          expect(admin.topics.map(&:name)).not.to be(:include?, name)
        end
      end
    end

    it "makes a created topic usable by a producer straight away" do
      name = ia_unique("admin-produce")
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          admin.create_topic(name, partitions: 2)
          IT::Producer.open(bootstrap_servers: IT_BOOTSTRAP, metadata_wait: 5) do |producer|
            report = producer.produce(name, "hello", key: "k").wait(timeout: 30)
            expect(report.topic).to be == name
          end
        ensure
          admin.delete_topic(name) rescue nil
        end
      end
    end

    it "grows a topic from 1 to 3 partitions with create_partitions, checks with validate_only, and refuses shrinking" do
      name = ia_unique("admin-grow")
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          admin.create_topic(name, partitions: 1)
          expect(admin.create_partitions(name, 5, validate_only: true)).to be == nil
          expect(admin.topics.find {|t| t.name == name}.partitions).to be == 1 # validate_only changed nothing

          expect(admin.create_partitions(name, 3)).to be == nil
          expect(admin.topics.find {|t| t.name == name}.partitions).to be == 3
          if IA_CONTAINER
            described = ia_cli("kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--describe", "--topic", name)
            expect(described).to be(:include?, "PartitionCount: 3")
            expect(described.lines.grep(/\tPartition: \d+\t/).size).to be == 3
          end
          expect {admin.create_partitions(name, 3)}.to raise_exception(IT::Errors::InvalidPartitions)
          expect {admin.create_partitions(name, 2)}.to raise_exception(IT::Errors::InvalidPartitions)
          expect {admin.create_partitions(ia_unique("admin-grow-missing"), 2)}.to raise_exception(IT::Errors::UnknownTopicOrPartition)

          # the producer sees the new partitions: keys spread over all three
          IT::Producer.open(bootstrap_servers: IT_BOOTSTRAP, metadata_wait: 5) do |producer|
            reports = Array.new(60) {|i| producer.produce(name, "v#{i}", key: "k#{i}")}.map {|h| h.wait(timeout: 30)}
            expect(reports.map(&:partition).uniq.sort).to be == [0, 1, 2]
          end
        ensure
          admin.delete_topic(name) rescue nil
        end
      end
    end

    it "sets and deletes retention.ms with alter_configs; describe_configs and kafka-configs.sh agree" do
      name = ia_unique("admin-configs")
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          admin.create_topic(name, partitions: 1, config: {"cleanup.policy" => "delete"})
          entry = ->(key) {admin.describe_configs(:topic, name, keys: [key]).find {|c| c.name == key}}
          default = entry.call("retention.ms")
          expect(default.source).to be == :default

          expect(admin.alter_configs(:topic, name, set: {"retention.ms" => 123_456_789, "max.message.bytes" => "20000"})).to be == nil
          changed = entry.call("retention.ms")
          expect(changed.value).to be == "123456789"
          expect(changed.source).to be == :dynamic_topic
          expect(entry.call("max.message.bytes").value).to be == "20000"
          if IA_CONTAINER
            shown = ia_cli("kafka-configs.sh", "--bootstrap-server", "localhost:9092", "--describe", "--entity-type", "topics",
              "--entity-name", name)
            expect(shown).to be(:include?, "retention.ms=123456789")
            expect(shown).to be(:include?, "max.message.bytes=20000")
            expect(shown).to be(:include?, "cleanup.policy=delete")
          end

          expect(admin.alter_configs(:topic, name, delete: ["retention.ms"])).to be == nil
          reverted = entry.call("retention.ms")
          expect(reverted.source).to be == :default
          expect(reverted.value).to be == default.value
          expect(entry.call("max.message.bytes").value).to be == "20000" # not named: untouched
          if IA_CONTAINER
            shown = ia_cli("kafka-configs.sh", "--bootstrap-server", "localhost:9092", "--describe", "--entity-type", "topics",
              "--entity-name", name)
            expect(shown).not.to be(:include?, "retention.ms")
            expect(shown).to be(:include?, "max.message.bytes=20000")
          end

          # a change made with the broker's tool shows up in describe_configs
          if IA_CONTAINER
            ia_cli("kafka-configs.sh", "--bootstrap-server", "localhost:9092", "--alter", "--entity-type", "topics",
              "--entity-name", name, "--add-config", "retention.ms=555000")
            expect(entry.call("retention.ms").value).to be == "555000"
          end

          expect {admin.alter_configs(:topic, name, set: {"retention.ms" => "not-a-number"})}.to raise_exception(IT::Errors::InvalidConfig)
          expect {admin.alter_configs(:topic, ia_unique("admin-configs-missing"), set: {"retention.ms" => "1000"})}.to raise_exception(IT::Errors::UnknownTopicOrPartition)
        ensure
          admin.delete_topic(name) rescue nil
        end
      end
    end

    it "makes the unknown-topic error point to Admin#create_topic" do
      name = ia_unique("admin-missing")
      Sync do
        IT::Producer.open(bootstrap_servers: IT_BOOTSTRAP, metadata_wait: 1) do |producer|
          error = begin
            producer.produce(name, "v")
          rescue IT::Errors::UnknownTopicOrPartition => e
            e
          end
          expect(error).to be_a(IT::Errors::UnknownTopicOrPartition)
          expect(error.message).to be(:include?, "Admin#create_topic")
        end
      end
    end
  end
end
