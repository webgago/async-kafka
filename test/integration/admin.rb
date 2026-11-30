# frozen_string_literal: true

# Admin integration tests against a real Kafka broker. Inert unless KAFKA_BOOTSTRAP is set (see broker.rb). They
# need nothing but the broker: the topics are created, listed, produced to and deleted through the client itself.
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"]

  def ia_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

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
