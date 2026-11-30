# frozen_string_literal: true

# Admin integration tests against a real Kafka broker. Inert unless KAFKA_BOOTSTRAP is set (see broker.rb). They
# need nothing but the broker: the topics are created, listed, produced to and deleted through the client itself.
require "open3"
require "async/kafka"

require_relative "support"

if ENV["KAFKA_BOOTSTRAP"]

  def ia_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  # A config change is acknowledged by the controller before every broker serves it, so a describe right after an
  # alter can still return the old value (seen once on Kafka 4.1.2). Read again until `expected` or `timeout` passes.
  def ia_eventually(expected, timeout: 10)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    loop do
      value = yield
      return value if value == expected || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.2
    end
  end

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

    it "describes the cluster: its id, the controller and the brokers" do
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          cluster = admin.describe_cluster
          expect(cluster.cluster_id).not.to be(:empty?)
          expect(cluster.cluster_id).to be == admin.cluster.metadata.cluster_id
          expect(cluster.brokers).not.to be(:empty?)
          expect(cluster.brokers.map(&:node_id)).to be(:include?, cluster.controller_id)
          expect(cluster.brokers.map(&:node_id)).to be == admin.cluster.metadata.brokers.keys.sort
          expect(cluster.authorized_operations).to be == nil
          expect(admin.describe_cluster(include_authorized_operations: true).authorized_operations).to be_a(Array)
        end
      end
    end

    it "has no authorizer here, so the ACL calls answer SecurityDisabled (the security suite runs them against one)" do
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          expect {admin.describe_acls}.to raise_exception(IT::Errors::SecurityDisabled)
          result = admin.create_acls([{resource_type: :topic, resource_name: "t", principal: "User:a", operation: :read, permission: :allow}])
          expect(result.first.error).to be_a(IT::Errors::SecurityDisabled)
          expect(admin.delete_acls([{principal: "User:a"}]).first.error).to be_a(IT::Errors::SecurityDisabled)
        end
      end
    end

    it "appends to and subtracts from cleanup.policy" do
      name = ia_unique("admin-append")
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          admin.create_topic(name, config: {"cleanup.policy" => "delete"})
          policy = -> {admin.describe_configs(:topic, name, keys: ["cleanup.policy"]).first.value.split(",").sort}
          expect(admin.alter_configs(:topic, name, append: {"cleanup.policy" => "compact"})).to be == nil
          expect(ia_eventually(%w[compact delete]) {policy.call}).to be == %w[compact delete]
          admin.alter_configs(:topic, name, subtract: {"cleanup.policy" => ["delete"]})
          expect(ia_eventually(%w[compact]) {policy.call}).to be == %w[compact]
          expect {admin.alter_configs(:topic, name, append: {"retention.ms" => "5"})}.to raise_exception(IT::Errors::InvalidConfig)
          if IA_CONTAINER
            shown = ia_cli("kafka-configs.sh", "--bootstrap-server", "localhost:9092", "--describe", "--entity-type", "topics", "--entity-name", name)
            expect(shown).to be(:include?, "cleanup.policy=compact")
          end
        ensure
          admin.delete_topic(name) rescue nil
        end
      end
    end

    it "deletes the records of a partition before an offset, reports a partition error on its own, and takes -1 as the end" do
      name = ia_unique("admin-delete-records")
      Sync do
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          admin.create_topic(name, partitions: 2)
          IT::Producer.open(bootstrap_servers: IT_BOOTSTRAP, metadata_wait: 5) do |producer|
            10.times {|i| producer.produce_sync(name, "v#{i}", partition: 0)}
          end
          tp0 = IT::TopicPartition.new(name, 0)
          tp1 = IT::TopicPartition.new(name, 1)
          result = admin.delete_records({tp0 => 4})
          expect(result.keys).to be == [tp0]
          expect(result[tp0].ok?).to be == true
          expect(result[tp0].low_watermark).to be == 4
          if IA_CONTAINER
            starts = ia_cli("kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", name, "--time", "-2")
            expect(starts).to be(:include?, "#{name}:0:4")
          end
          IT::Consumer.open(bootstrap_servers: IT_BOOTSTRAP, group_id: ia_unique("admin-dr-group"), auto_offset_reset: :earliest) do |consumer|
            consumer.subscribe([name])
            records = []
            deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30
            records.concat(consumer.poll(timeout: 0.5)) while records.size < 6 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
            expect(records.map(&:offset).sort).to be == (4..9).to_a
          end

          # below the start is no error; past the end is one, and the other partitions still go through
          expect(admin.delete_records({tp0 => 2})[tp0].low_watermark).to be == 4
          ghost = IT::TopicPartition.new("no-such-#{name}", 0)
          mixed = admin.delete_records({tp0 => 99, tp1 => 0, ghost => 1})
          expect(mixed.transform_values(&:ok?)).to be == {tp0 => false, tp1 => true, ghost => false}
          expect(mixed[tp0].error).to be_a(IT::Errors::OffsetOutOfRange)
          expect(mixed[ghost].error).to be_a(IT::Errors::UnknownTopicOrPartition)
          expect(mixed[tp1].low_watermark).to be == 0

          expect(admin.delete_records({tp0 => -1})[tp0].low_watermark).to be == 10
        ensure
          admin.delete_topic(name) rescue nil
        end
      end
    end

    # The consumers stay up and join the group again: this is about what the broker accepts as an identifier.
    [[:classic, {}], [:consumer, {group_protocol: :consumer}]].each do |protocol, options|
      it "removes members from a group of the #{protocol} protocol by member id and reports an unknown one on its own" do
        topic = ia_unique("admin-members")
        group = ia_unique("admin-members-group")
        Sync do |task|
          IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
            # Kafka 4.0 serves the consumer protocol by default; a 3.x broker does not (see consumer_groups.rb)
            if protocol == :consumer
              node = admin.describe_cluster.controller_id
              rebalance = admin.describe_configs(:broker, node, keys: ["group.coordinator.rebalance.protocols"]).first&.value.to_s
              unless rebalance.include?("consumer")
                warn "skipped: the broker does not serve the consumer group protocol"
                next
              end
            end
            admin.create_topic(topic, partitions: 2)
            consumers = []
            begin
              consumers = 2.times.map do |i|
                consumer = IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, group_id: group, client_id: "ia-members-#{i}",
                  auto_offset_reset: :earliest, **options)
                consumer.subscribe([topic])
                task.async do
                  loop {consumer.poll(timeout: 0.2)}
                rescue IT::ConsumerClosedError
                  nil
                end
                consumer
              end
              deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 60
              sleep 0.2 until consumers.all? {|c| c.group_state == :stable && c.assignment.size == 1} || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
              expect(consumers.all? {|c| c.group_state == :stable}).to be == true
              results = admin.remove_group_members(group, member_ids: [consumers.first.member_id, "no-such-member"])
              expect(results.map(&:ok?)).to be == [true, false]
              expect(results.last.error).to be_a(IT::Errors::UnknownMemberId)
              expect(admin.remove_group_members(group, group_instance_ids: ["no-such-instance"]).first.error).to be_a(IT::Errors::UnknownMemberId)
              expect(admin.remove_group_members("no-such-group-#{group}", member_ids: ["m"]).first.error).to be_a(IT::Errors::UnknownMemberId)
            ensure
              consumers.each {|c| c.close rescue nil}
              admin.delete_topic(topic) rescue nil
            end
          end
        end
      end
    end

    it "removes a static member of a classic group by its group.instance.id" do
      topic = ia_unique("admin-static")
      group = ia_unique("admin-static-group")
      Sync do |task|
        IT::Admin.open(bootstrap_servers: IT_BOOTSTRAP) do |admin|
          admin.create_topic(topic, partitions: 1)
          consumer = IT::Consumer.new(bootstrap_servers: IT_BOOTSTRAP, group_id: group, client_id: "ia-static", group_instance_id: "#{group}-i0",
            auto_offset_reset: :earliest)
          begin
            consumer.subscribe([topic])
            poller = task.async do
              loop {consumer.poll(timeout: 0.2)}
            rescue IT::ConsumerClosedError
              nil
            end
            deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 60
            sleep 0.2 until consumer.group_state == :stable && consumer.assignment.size == 1 || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
            member = admin.describe_group(group).members.first
            expect(member.group_instance_id).to be == "#{group}-i0"
            result = admin.remove_group_members(group, group_instance_ids: ["#{group}-i0"]).first
            expect(result.ok?).to be == true
            expect([result.group_instance_id, result.member_id]).to be == ["#{group}-i0", nil]
            poller.stop
          ensure
            consumer.close rescue nil
            admin.delete_topic(topic) rescue nil
          end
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
