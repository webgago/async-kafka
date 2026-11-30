# frozen_string_literal: true

require_relative "producer_support"

# api_timeout: a call that retries something that never goes away fails in seconds, not in the default minute.
def ad_options(**overrides) = {request_timeout_overhead: 1, metadata_min_age: 0, api_timeout: 5}.merge(overrides)

# A fake broker plus an Admin on it (which owns its cluster).
def ad_run(**broker_options)
  FakeBroker.run(**broker_options) do |broker, task|
    PK::Admin.open(bootstrap_servers: broker.address, **ad_options) {|admin| yield admin, broker, task}
  end
end

def ad_offsets_directory(**groups)
  directory = FakeBroker::Directory.new({"orders" => 3, "audit" => 1})
  groups.each {|id, options| directory.add_group(id, state: "Empty", **options)}
  directory
end

describe "Async::Kafka::Admin" do
  describe "lifecycle" do
    it "must be created inside a reactor" do
      error = pt_outcome {PK::Admin.new(bootstrap_servers: "127.0.0.1:1")}
      expect(error).to be_a(PK::ReactorRequiredError)
      expect(error.message).to be(:include?, "Async reactor")
    end

    it "needs bootstrap servers or a cluster, not both" do
      Sync do
        expect {PK::Admin.new}.to raise_exception(PK::ConfigError, message: be(:include?, "bootstrap_servers"))
        cluster = PK::Cluster.new(bootstrap_servers: "127.0.0.1:1")
        expect {PK::Admin.new(bootstrap_servers: "a:1", cluster: cluster)}.to raise_exception(PK::ConfigError)
        cluster.close
      end
    end

    it "closes the cluster it created, but not one it was given" do
      FakeBroker.run(topics: {}) do |broker|
        owned = nil
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          owned = admin.cluster
          expect(owned.closed?).to be == false
        end
        expect(owned.closed?).to be == true

        cluster = PK::Cluster.new(bootstrap_servers: broker.address, **ad_options.except(:api_timeout))
        admin = PK::Admin.new(cluster: cluster)
        admin.close
        expect(cluster.closed?).to be == false
        expect(admin.closed?).to be == true
        expect {admin.topics}.to raise_exception(PK::StateError)
        cluster.close
      end
    end

    def with_env(value)
      saved = ENV["KAFKA_BOOTSTRAP_SERVERS"]
      value.nil? ? ENV.delete("KAFKA_BOOTSTRAP_SERVERS") : ENV["KAFKA_BOOTSTRAP_SERVERS"] = value
      yield
    ensure
      saved.nil? ? ENV.delete("KAFKA_BOOTSTRAP_SERVERS") : ENV["KAFKA_BOOTSTRAP_SERVERS"] = saved
    end

    it "takes the bootstrap servers from KAFKA_BOOTSTRAP_SERVERS when none or a cluster are given" do
      with_env("one.invalid:9092,two.invalid:9093") do
        Sync do
          admin = PK::Admin.new
          expect(admin.cluster.bootstrap_servers).to be == [["one.invalid", 9092], ["two.invalid", 9093]]
          admin.close
          explicit = PK::Admin.new(bootstrap_servers: "three.invalid:9094")
          expect(explicit.cluster.bootstrap_servers).to be == [["three.invalid", 9094]]
          explicit.close
        end
      end
    end

    it "names the environment variable when nothing gives the servers (an empty value counts as unset)" do
      [nil, ""].each do |value|
        with_env(value) do
          Sync do
            expect {PK::Admin.new}.to raise_exception(PK::ConfigError, message: be(:include?, "KAFKA_BOOTSTRAP_SERVERS"))
          end
        end
      end
    end

    it "rejects an unknown option with a did-you-mean hint naming Admin" do
      Sync do
        error = pt_outcome {PK::Admin.new(bootstrap_servers: "127.0.0.1:1", request_timout: 5)}
        expect(error).to be_a(PK::ConfigError)
        expect(error.message).to be(:include?, "for Admin")
        expect(error.message).to be(:include?, "did you mean request_timeout:")
        expect(pt_outcome {PK::Admin.new(bootstrap_servers: "127.0.0.1:1", connect_timout: 5)}.message).to be(:include?, "connect_timeout:")
      end
    end

    it "checks the values of its options and names the option" do
      Sync do
        {request_timeout: 0, metadata_wait: -1, retry_backoff: "x", retry_backoff_max: 0}.each do |name, value|
          error = pt_outcome {PK::Admin.new(bootstrap_servers: "127.0.0.1:1", name => value)}
          expect(error).to be_a(PK::ConfigError)
          expect(error.message).to be(:include?, name.to_s)
        end
      end
    end

    it "passes the cluster's own options and client_id on to the cluster it creates, and ignores them with cluster:" do
      Sync do
        admin = PK::Admin.new(bootstrap_servers: "127.0.0.1:1", metadata_min_age: 7, client_id: "mine")
        expect(admin.cluster.metadata_min_age).to be == 7
        expect(admin.cluster.client_id).to be == "mine"
        admin.close
        default = PK::Admin.new(bootstrap_servers: "127.0.0.1:1")
        expect(default.cluster.client_id).to be == "async-kafka-admin"
        default.close
        cluster = PK::Cluster.new(bootstrap_servers: "127.0.0.1:1")
        given = PK::Admin.new(cluster: cluster, metadata_min_age: 99)
        expect(given.cluster.equal?(cluster)).to be == true
        expect(cluster.metadata_min_age).to be == 5
        given.close
        cluster.close
      end
    end

    it "is declared in the options reference with its own defaults" do
      expect(PK::Admin::OPTIONS.default(:request_timeout)).to be == 30
      expect(PK::Admin::OPTIONS.default(:metadata_wait)).to be == 30
      expect(PK::Admin::OPTIONS.default(:api_timeout)).to be == 60
      expect(PK::Admin::OPTIONS.default(:client_id)).to be == "async-kafka-admin"
      expect(File.read(File.expand_path("../../../docs/OPTIONS.md", __dir__))).to be(:include?, "Async::Kafka::Admin.new(")
    end

    it "uses retry_backoff for the coordinator lookups of a group call" do
      FakeBroker.run(topics: {}) do |broker|
        directory = broker.directory
        directory.add_group("g", coordinator: 1)
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options(retry_backoff: 0.01, retry_backoff_max: 0.02, api_timeout: 0.3)) do |admin|
          broker.on(15) do |request|
            PK::Protocol::Messages::DescribeGroupsResponse.new(groups: [
              PK::Protocol::Messages::DescribeGroupsResponse::DescribedGroup.new(error_code: 14, group_id: request.message.groups.first)
            ])
          end
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          error = pt_outcome {admin.describe_group("g")}
          expect(error).to be_a(PK::Deadline::Exceeded)
          expect(error.cause).to be_a(PK::Errors::CoordinatorLoadInProgress)
          expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1.0 # the budget, not the default minute
          expect(broker.requests_for(15).size).to be > 3 # many short backoffs fit in 0.3 s
        end
      end
    end

    it "refuses calls outside a reactor" do
      admin = nil
      FakeBroker.run(topics: {}) do |broker|
        admin = PK::Admin.new(bootstrap_servers: broker.address, **ad_options)
        admin.close
      end
      expect(pt_outcome {admin.topics}).to be_a(PK::ReactorRequiredError)
    end
  end

  describe "#create_topic" do
    it "creates a topic with partitions, replication factor and configs" do
      ad_run(topics: {}) do |admin, broker|
        admin.create_topic("orders", partitions: 3, config: {"retention.ms" => 86_400_000, retention: "x"})
        expect(broker.directory.topics["orders"].size).to be == 3
        expect(broker.directory.topic_configs["orders"]).to be == {"retention.ms" => "86400000", "retention" => "x"}
        request = broker.requests_for(19).last.message.topics.first
        expect(request.replication_factor).to be == 1
        expect(admin.topics.map(&:name)).to be == ["orders"]
      end
    end

    it "makes the topic visible in the cluster metadata before it returns" do
      ad_run(topics: {}) do |admin|
        admin.create_topic("orders", partitions: 2)
        expect(admin.cluster.cached_metadata.topics["orders"].partitions.size).to be == 2
      end
    end

    it "raises TopicAlreadyExists, or swallows it with if_not_exists" do
      ad_run(topics: {"orders" => 1}) do |admin|
        error = pt_outcome {admin.create_topic("orders")}
        expect(error).to be_a(PK::Errors::TopicAlreadyExists)
        expect(error.message).to be(:include?, "orders")
        expect(admin.create_topic("orders", if_not_exists: true)).to be == nil
      end
    end

    it "maps the broker's error codes to Errors classes" do
      ad_run(topics: {}) do |admin|
        expect(pt_outcome {admin.create_topic("t", replication_factor: 3)}).to be_a(PK::Errors::InvalidReplicationFactor)
      end
    end

    it "does not swallow other errors with if_not_exists" do
      ad_run(topics: {}) do |admin|
        error = pt_outcome {admin.create_topic("t", replication_factor: 3, if_not_exists: true)}
        expect(error).to be_a(PK::Errors::InvalidReplicationFactor)
      end
    end

    it "retries once against a refreshed controller after NOT_CONTROLLER" do
      ad_run(topics: {}) do |admin, broker|
        calls = 0
        broker.on(19) do |request|
          calls += 1
          if calls == 1
            PK::Protocol::Messages::CreateTopicsResponse.new(topics: request.message.topics.map do |t|
              PK::Protocol::Messages::CreateTopicsResponse::CreatableTopicResult.new(name: t.name, error_code: 41)
            end)
          else
            broker.send(:default_response, request)
          end
        end
        admin.create_topic("orders")
        expect(calls).to be == 2
        expect(broker.directory.topics.key?("orders")).to be == true
      end
    end

    it "validates its arguments before sending anything" do
      ad_run(topics: {}) do |admin, broker|
        [
          ["ok", {partitions: 0}], ["ok", {partitions: -1}], ["ok", {partitions: 1.5}],
          ["ok", {replication_factor: 0}], ["ok", {replication_factor: "1"}], ["ok", {config: [["a", "b"]]}],
          ["", {}], [".", {}], ["..", {}], ["a b", {}], ["a" * 250, {}], [nil, {}], [:sym, {}]
        ].each do |name, options|
          expect {admin.create_topic(name, **options)}.to raise_exception(PK::ConfigError)
        end
        expect(broker.requests_for(19)).to be(:empty?)
      end
    end
  end

  describe "#topics" do
    it "lists topics with their partition count and internal flag, sorted by name" do
      directory = FakeBroker::Directory.new({"b" => 3, "a" => 1, "__consumer_offsets" => 50})
      directory.internal_topics << "__consumer_offsets"
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          list = admin.topics
          expect(list.map(&:name)).to be == %w[__consumer_offsets a b]
          expect(list.map(&:partitions)).to be == [50, 1, 3]
          expect(list.map(&:internal)).to be == [true, false, false]
          expect(list.first).to be_a(PK::Admin::TopicInfo)
        end
      end
    end

    it "sees topics created after the previous call" do
      ad_run(topics: {}) do |admin, broker|
        expect(admin.topics).to be == []
        broker.directory.topics["late"] = [broker.node_id]
        expect(admin.topics.map(&:name)).to be == ["late"]
      end
    end
  end

  describe "#delete_topic" do
    it "deletes a topic" do
      ad_run(topics: {"orders" => 1, "keep" => 1}) do |admin, broker|
        expect(admin.delete_topic("orders")).to be == nil
        expect(broker.directory.topics.keys).to be == ["keep"]
        expect(admin.topics.map(&:name)).to be == ["keep"]
      end
    end

    it "raises UnknownTopicOrPartition for a topic that does not exist" do
      ad_run(topics: {}) do |admin|
        error = pt_outcome {admin.delete_topic("ghost")}
        expect(error).to be_a(PK::Errors::UnknownTopicOrPartition)
        expect(error.message).to be(:include?, "ghost")
      end
    end

    it "validates the name" do
      ad_run(topics: {}) do |admin|
        expect {admin.delete_topic("a b")}.to raise_exception(PK::ConfigError)
      end
    end

    # DeleteTopics v1-v5 carry names in `topic_names`; v6+ carry `topics` states. The generated request refuses
    # the wrong field for the version, so the request must be built for the version the broker negotiates.
    [5, 1].each do |max|
      it "deletes a topic on a broker that only speaks DeleteTopics up to v#{max}" do
        ranges = PK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
        ranges[20] = (0..max)
        ad_run(topics: {"orders" => 1, "keep" => 1}, ranges: ranges) do |admin, broker|
          expect(admin.delete_topic("orders")).to be == nil
          expect(broker.directory.topics.keys).to be == ["keep"]
          expect(broker.requests_for(20).map(&:version)).to be == [max]
        end
      end
    end
  end

  # ---- consumer groups ----

  def ad_member(id, partitions: [], **fields)
    assignment = Async::Kafka::Protocol::ConsumerProtocol.encode_assignment(partitions)
    FakeBroker::FakeMember.new(member_id: id, client_id: "client-#{id}", client_host: "/10.0.0.1", assignment: assignment, **fields)
  end

  # Two brokers on one directory; node 2 coordinates the groups that name it.
  def ad_two_brokers(**admin_options)
    Sync do |task|
      directory = FakeBroker::Directory.new({"orders" => 1})
      one = FakeBroker.new(node_id: 1, directory: directory).start(task)
      two = FakeBroker.new(node_id: 2, directory: directory).start(task)
      begin
        PK::Admin.open(bootstrap_servers: one.address, **ad_options(**admin_options)) {|admin| yield admin, directory, one, two}
      ensure
        two.stop
        one.stop
      end
    end
  end

  describe "#describe_group" do
    it "does not keep a connection per group it has inspected" do
      directory = FakeBroker::Directory.new({"orders" => 1})
      groups = (0...6).map {|i| "g#{i}"}
      groups.each {|g| directory.add_group(g, members: [ad_member("m", partitions: [["orders", 0]])])}
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          admin.describe_group(groups.first)
          sleep(0.1)
          baseline = broker.open_connections
          groups.drop(1).each {|g| admin.describe_group(g)}
          sleep(0.1)
          expect(broker.open_connections).to be <= baseline
        end
      end
    end

    it "describes a consumer group with its members and their assignments" do
      directory = FakeBroker::Directory.new({"orders" => 2})
      directory.add_group("billing", members: [
        ad_member("m1", partitions: [["orders", 0]], group_instance_id: "static-1"),
        ad_member("m2", partitions: [["orders", 1]])
      ])
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          group = admin.describe_group("billing")
          expect(group).to be_a(PK::Admin::GroupDescription)
          expect(group.group_id).to be == "billing"
          expect(group.state).to be == "Stable"
          expect(group.protocol_type).to be == "consumer"
          expect(group.protocol).to be == "range"
          expect(group.members.map(&:member_id)).to be == %w[m1 m2]
          expect(group.members.first).to be_a(PK::Admin::GroupMember)
          expect(group.members.first.group_instance_id).to be == "static-1"
          expect(group.members.first.client_id).to be == "client-m1"
          expect(group.members.first.client_host).to be == "/10.0.0.1"
          expect(group.members.map(&:assignment)).to be == [
            [PK::TopicPartition.new(topic: "orders", partition: 0)], [PK::TopicPartition.new(topic: "orders", partition: 1)]
          ]
          expect(broker.requests_for(15).last.message.groups).to be == ["billing"]
        end
      end
    end

    it "reports an empty assignment and a nil one for another protocol type" do
      directory = FakeBroker::Directory.new({})
      directory.add_group("c", state: "Empty", members: [ad_member("m")])
      directory.add_group("connect", protocol_type: "connect", members: [FakeBroker::FakeMember.new(member_id: "w", client_id: "w", client_host: "h")])
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          expect(admin.describe_group("c").members.first.assignment).to be == []
          expect(admin.describe_group("connect").members.first.assignment).to be == nil
        end
      end
    end

    it "raises GroupIdNotFound for a group that does not exist (the broker calls it Dead)" do
      ad_run(topics: {}) do |admin|
        error = pt_outcome {admin.describe_group("ghost")}
        expect(error).to be_a(PK::Errors::GroupIdNotFound)
        expect(error.message).to be(:include?, "ghost")
      end
    end

    describe "a group on the KIP-848 protocol" do
      CGD = PK::Protocol::Messages::ConsumerGroupDescribeResponse unless defined?(CGD)

      def ad_tps(topic, *partitions) = CGD::TopicPartitions.new(topic_id: "\x01".b * 16, topic_name: topic, partitions: partitions)

      def ad_consumer_group(id = "kip", **fields)
        members = [
          CGD::Member.new(member_id: "m1", instance_id: "static-1", rack_id: "r1", member_epoch: 7, client_id: "c1", client_host: "/10.0.0.1",
            subscribed_topic_names: %w[orders audit], subscribed_topic_regex: "", member_type: 1,
            assignment: CGD::Assignment.new(topic_partitions: [ad_tps("orders", 1, 0)]),
            target_assignment: CGD::Assignment.new(topic_partitions: [ad_tps("orders", 0), ad_tps("audit", 0)])),
          CGD::Member.new(member_id: "m2", member_epoch: 6, client_id: "c2", client_host: "/10.0.0.2", subscribed_topic_names: [],
            subscribed_topic_regex: "^(?:(?:ev.*))$", member_type: 0,
            assignment: CGD::Assignment.new(topic_partitions: []), target_assignment: CGD::Assignment.new(topic_partitions: []))
        ]
        CGD::DescribedGroup.new(group_id: id, group_state: "Reconciling", group_epoch: 9, assignment_epoch: 8, assignor_name: "uniform",
          members: members, **fields)
      end

      it "describes it with ConsumerGroupDescribe when DescribeGroups reports it Dead, with the extra fields" do
        ad_run(topics: {}) do |admin, broker|
          broker.directory.consumer_groups["kip"] = ad_consumer_group
          group = admin.describe_group("kip")
          expect(group).to be_a(PK::Admin::GroupDescription)
          expect(group.group_id).to be == "kip"
          expect(group.state).to be == "Reconciling"
          expect(group.protocol_type).to be == "consumer"
          expect(group.protocol).to be == "uniform"
          expect(group.group_protocol).to be == :consumer
          expect([group.group_epoch, group.assignment_epoch]).to be == [9, 8]
          one, two = group.members
          expect(one).to be_a(PK::Admin::GroupMember)
          expect([one.member_id, one.group_instance_id, one.client_id, one.client_host]).to be == ["m1", "static-1", "c1", "/10.0.0.1"]
          expect(one.assignment).to be == [PK::TopicPartition.new(topic: "orders", partition: 0), PK::TopicPartition.new(topic: "orders", partition: 1)]
          expect(one.target_assignment).to be == [PK::TopicPartition.new(topic: "audit", partition: 0), PK::TopicPartition.new(topic: "orders", partition: 0)]
          expect([one.member_epoch, one.rack_id, one.subscribed_topics, one.subscribed_topic_regex, one.classic_member]).to be ==
            [7, "r1", %w[audit orders], nil, false]
          expect([two.member_epoch, two.rack_id, two.subscribed_topics, two.subscribed_topic_regex, two.classic_member, two.assignment, two.target_assignment]).to be ==
            [6, nil, [], "^(?:(?:ev.*))$", true, [], []]
          expect(broker.requests_for(15).size).to be == 1
          expect(broker.requests_for(69).map {|r| r.message.group_ids}).to be == [["kip"]]
        end
      end

      it "leaves a classic group on DescribeGroups alone (no ConsumerGroupDescribe, classic fields only)" do
        directory = FakeBroker::Directory.new({"orders" => 1})
        directory.add_group("billing", members: [ad_member("m1", partitions: [["orders", 0]])])
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            group = admin.describe_group("billing")
            expect(broker.requests_for(69)).to be(:empty?)
            expect([group.group_protocol, group.group_epoch, group.assignment_epoch]).to be == [:classic, nil, nil]
            member = group.members.first
            expect([member.member_epoch, member.target_assignment, member.rack_id, member.subscribed_topics, member.subscribed_topic_regex, member.classic_member]).to be ==
              [nil, nil, nil, nil, nil, nil]
          end
        end
      end

      it "takes timeout: for both requests: a ConsumerGroupDescribe that never answers ends the call at the budget" do
        ad_run(topics: {}) do |admin, broker|
          broker.on(69) {FakeBroker::Hang.new}
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          error = pt_outcome {admin.describe_group("kip", timeout: 0.5)}
          expect(error).to be_a(StandardError)
          expect(error).not.to be_a(PK::Errors::GroupIdNotFound)
          expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 3
        end
      end

      it "still raises GroupIdNotFound for a group neither API knows" do
        ad_run(topics: {}) do |admin, broker|
          error = pt_outcome {admin.describe_group("ghost")}
          expect(error).to be_a(PK::Errors::GroupIdNotFound)
          expect(broker.requests_for(69).size).to be == 1
        end
      end

      it "raises GroupIdNotFound when the broker does not speak ConsumerGroupDescribe" do
        ranges = PK::Protocol::Messages::REGISTRY.reject {|key, _| key == 69}.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
        FakeBroker.run(topics: {}, ranges: ranges) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(pt_outcome {admin.describe_group("ghost")}).to be_a(PK::Errors::GroupIdNotFound)
          end
        end
      end

      it "maps the group errors of ConsumerGroupDescribe to Errors classes" do
        ad_run(topics: {}) do |admin, broker|
          broker.directory.consumer_groups["kip"] = ad_consumer_group(error_code: 30, error_message: "no")
          expect(pt_outcome {admin.describe_group("kip")}).to be_a(PK::Errors::GroupAuthorizationFailed)
        end
      end
    end

    it "maps the broker's group errors to Errors classes" do
      ad_run(topics: {}) do |admin, broker|
        broker.on(15) do |request|
          PK::Protocol::Messages::DescribeGroupsResponse.new(groups: [
            PK::Protocol::Messages::DescribeGroupsResponse::DescribedGroup.new(error_code: 30, group_id: request.message.groups.first)
          ])
        end
        expect(pt_outcome {admin.describe_group("g")}).to be_a(PK::Errors::GroupAuthorizationFailed)
      end
    end

    it "asks the coordinator the FindCoordinator lookup names, not the bootstrap broker" do
      ad_two_brokers do |admin, directory, one, two|
        directory.add_group("g", coordinator: 2)
        expect(admin.describe_group("g").group_id).to be == "g"
        expect(one.requests_for(15)).to be(:empty?)
        expect(two.requests_for(15).size).to be == 1
        expect(one.requests_for(10).size).to be == 1
      end
    end

    it "looks the coordinator up again and retries after NOT_COORDINATOR" do
      ad_two_brokers do |admin, directory, one, two|
        directory.add_group("g", coordinator: 1)
        lookups = 0
        # The first lookup names node 2, which does not coordinate the group (NOT_COORDINATOR), the next names node 1.
        one.on(10) do |request|
          lookups += 1
          one.send(:find_coordinator, request, naming: lookups == 1 ? 2 : 1)
        end
        expect(admin.describe_group("g").group_id).to be == "g"
        expect(lookups).to be == 2
        expect(two.requests_for(15).size).to be == 1
        expect(one.requests_for(15).size).to be == 1
      end
    end

    it "gives up when the budget is spent on NOT_COORDINATOR answers, with the last one as the cause" do
      ad_two_brokers(retry_backoff: 0.01, retry_backoff_max: 0.02, api_timeout: 0.3) do |admin, directory, one, two|
        directory.add_group("g", coordinator: 1)
        one.on(10) {|request| one.send(:find_coordinator, request, naming: 2)} # always names node 2, which is not the coordinator
        error = pt_outcome {admin.describe_group("g")}
        expect(error).to be_a(PK::Deadline::Exceeded)
        expect(error.message).to be(:include?, "DescribeGroups")
        expect(error.cause).to be_a(PK::Errors::NotCoordinator)
        expect(two.requests_for(15).size).to be > 3
      end
    end

    it "validates the group id before sending anything" do
      ad_run(topics: {}) do |admin, broker|
        [nil, "", :sym, 3].each {|id| expect {admin.describe_group(id)}.to raise_exception(PK::ConfigError)}
        expect(broker.requests_for(10)).to be(:empty?)
      end
    end

    it "speaks the version the broker negotiates, down to non-flexible v0" do
      ranges = PK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      ranges[15] = (0..0)
      directory = FakeBroker::Directory.new({})
      directory.add_group("g", members: [ad_member("m")])
      FakeBroker.run(directory: directory, ranges: ranges) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          expect(admin.describe_group("g").members.map(&:member_id)).to be == ["m"]
          expect(broker.requests_for(15).map(&:version)).to be == [0]
        end
      end
    end
  end

  describe "#delete_group" do
    it "deletes an empty group" do
      directory = FakeBroker::Directory.new({})
      directory.add_group("old", state: "Empty")
      directory.add_group("keep", state: "Empty")
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          expect(admin.delete_group("old")).to be == nil
          expect(directory.groups.keys).to be == ["keep"]
          expect(broker.requests_for(42).last.message.groups_names).to be == ["old"]
        end
      end
    end

    it "raises NonEmptyGroup for a group that still has members" do
      directory = FakeBroker::Directory.new({})
      directory.add_group("busy", members: [ad_member("m")])
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          error = pt_outcome {admin.delete_group("busy")}
          expect(error).to be_a(PK::Errors::NonEmptyGroup)
          expect(error.message).to be(:include?, "busy")
          expect(directory.groups.key?("busy")).to be == true
        end
      end
    end

    it "raises GroupIdNotFound for a group that does not exist" do
      ad_run(topics: {}) do |admin|
        expect(pt_outcome {admin.delete_group("ghost")}).to be_a(PK::Errors::GroupIdNotFound)
      end
    end

    it "sends the request to the group's coordinator" do
      ad_two_brokers do |admin, directory, one, two|
        directory.add_group("g", coordinator: 2, state: "Empty")
        admin.delete_group("g")
        expect(one.requests_for(42)).to be(:empty?)
        expect(two.requests_for(42).size).to be == 1
        expect(directory.groups).to be(:empty?)
      end
    end

    it "validates the group id" do
      ad_run(topics: {}) do |admin|
        expect {admin.delete_group("")}.to raise_exception(PK::ConfigError)
      end
    end
  end

  describe "#list_groups" do
    it "asks every broker and merges the groups, sorted by id" do
      ad_two_brokers do |admin, directory, one, two|
        directory.add_group("b", coordinator: 2, state: "Empty")
        directory.add_group("a", coordinator: 1)
        directory.add_group("c", coordinator: 1, protocol_type: "connect")
        groups = admin.list_groups
        expect(groups).to be == [
          PK::Admin::GroupInfo.new(group_id: "a", protocol_type: "consumer", state: "Stable"),
          PK::Admin::GroupInfo.new(group_id: "b", protocol_type: "consumer", state: "Empty"),
          PK::Admin::GroupInfo.new(group_id: "c", protocol_type: "connect", state: "Stable")
        ]
        expect(one.requests_for(16).size).to be == 1
        expect(two.requests_for(16).size).to be == 1
      end
    end

    it "filters by state" do
      ad_two_brokers do |admin, directory, one, two|
        directory.add_group("a", coordinator: 1)
        directory.add_group("b", coordinator: 2, state: "Empty")
        expect(admin.list_groups(states: ["Empty"]).map(&:group_id)).to be == ["b"]
        expect(admin.list_groups(states: "Stable").map(&:group_id)).to be == ["a"]
        expect(one.requests_for(16).last.message.states_filter).to be == ["Stable"]
      end
    end

    it "returns an empty list when there are no groups" do
      ad_run(topics: {}) {|admin| expect(admin.list_groups).to be == []}
    end

    it "raises the broker's error instead of returning a partial list" do
      ad_two_brokers do |admin, directory, one, two|
        directory.add_group("a", coordinator: 1)
        two.on(16) {PK::Protocol::Messages::ListGroupsResponse.new(error_code: 14)}
        error = pt_outcome {admin.list_groups(timeout: 0.3)}
        expect(error).to be_a(PK::Deadline::Exceeded)
        expect(error.cause).to be_a(PK::Errors::CoordinatorLoadInProgress)
      end
    end

    [3, 1].each do |max|
      it "works on a broker that speaks ListGroups only up to v#{max}, but cannot filter there" do
        ranges = PK::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
        ranges[16] = (0..max)
        directory = FakeBroker::Directory.new({})
        directory.add_group("a")
        FakeBroker.run(directory: directory, ranges: ranges) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(admin.list_groups.map(&:group_id)).to be == ["a"]
            expect(admin.list_groups.first.state).to be == ""
            expect(broker.requests_for(16).map(&:version)).to be == [max, max]
            expect(pt_outcome {admin.list_groups(states: ["Stable"])}).to be_a(PK::UnsupportedVersionError)
          end
        end
      end
    end
  end

  describe "#describe_configs" do
    it "reads a topic's configs, with their source, sorted by name" do
      FakeBroker.run(topics: {"orders" => 1}) do |broker|
        broker.directory.topic_configs["orders"] = {"retention.ms" => "86400000"}
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          configs = admin.describe_configs(:topic, "orders")
          expect(configs.map(&:name)).to be == %w[cleanup.policy retention.ms]
          expect(configs.first).to be_a(PK::Admin::ConfigEntry)
          expect(configs.last.value).to be == "86400000"
          expect(configs.last.source).to be == :dynamic_topic
          expect(configs.last.default?).to be == false
          expect(configs.first.source).to be == :default
          expect(configs.first.default?).to be == true
          request = broker.requests_for(32).last.message.resources.first
          expect([request.resource_type, request.resource_name, request.configuration_keys]).to be == [2, "orders", nil]
        end
      end
    end

    it "limits the answer to the given keys" do
      FakeBroker.run(topics: {"orders" => 1}) do |broker|
        broker.directory.topic_configs["orders"] = {"retention.ms" => "1", "segment.ms" => "2"}
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          expect(admin.describe_configs(:topic, "orders", keys: ["segment.ms"]).map(&:name)).to be == ["segment.ms"]
          expect(broker.requests_for(32).last.message.resources.first.configuration_keys).to be == ["segment.ms"]
        end
      end
    end

    it "reads a broker's configs from that broker, hiding sensitive values" do
      ad_two_brokers do |admin, directory, one, two|
        directory.broker_configs[2] = {"log.dirs" => "/data", "ssl.keystore.password" => "secret"}
        configs = admin.describe_configs(:broker, 2)
        expect(configs.map(&:name)).to be == %w[log.dirs ssl.keystore.password]
        expect(configs.map(&:value)).to be == ["/data", nil]
        expect(configs.map(&:sensitive)).to be == [false, true]
        expect(configs.first.source).to be == :static_broker
        expect(one.requests_for(32)).to be(:empty?)
        expect(two.requests_for(32).last.message.resources.first.resource_name).to be == "2"
        expect(admin.describe_configs(:broker, "2").size).to be == 2
      end
    end

    it "raises the broker's error for a topic that does not exist" do
      ad_run(topics: {}) do |admin|
        error = pt_outcome {admin.describe_configs(:topic, "ghost")}
        expect(error).to be_a(PK::Errors::UnknownTopicOrPartition)
        expect(error.message).to be(:include?, "ghost")
      end
    end

    it "validates its arguments before sending anything" do
      ad_run(topics: {"t" => 1}) do |admin, broker|
        expect {admin.describe_configs(:group, "g")}.to raise_exception(PK::ConfigError)
        expect {admin.describe_configs(:topic, "a b")}.to raise_exception(PK::ConfigError)
        expect {admin.describe_configs(:broker, "one")}.to raise_exception(PK::ConfigError)
        expect {admin.describe_configs(:topic, "t", keys: "x")}.to raise_exception(PK::ConfigError)
        expect(broker.requests_for(32)).to be(:empty?)
      end
    end
  end

  describe "#create_partitions" do
    it "grows a topic to the new total and waits for the metadata" do
      FakeBroker.run(topics: {"orders" => 2}) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          expect(admin.create_partitions("orders", 5)).to be == nil
          expect(admin.topics.find {|t| t.name == "orders"}.partitions).to be == 5
          message = broker.requests_for(37).last.message
          expect(message.topics.map {|t| [t.name, t.count]}).to be == [["orders", 5]]
          expect(message.validate_only).to be == false
        end
      end
    end

    it "only validates with validate_only" do
      FakeBroker.run(topics: {"orders" => 2}) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          expect(admin.create_partitions("orders", 4, validate_only: true)).to be == nil
          expect(broker.requests_for(37).last.message.validate_only).to be == true
          expect(admin.topics.find {|t| t.name == "orders"}.partitions).to be == 2
          expect(pt_outcome {admin.create_partitions("orders", 2, validate_only: true)}).to be_a(PK::Errors::InvalidPartitions)
        end
      end
    end

    it "raises the broker's error for a count that is not larger, and for a missing topic" do
      ad_run(topics: {"orders" => 3}) do |admin|
        error = pt_outcome {admin.create_partitions("orders", 3)}
        expect(error).to be_a(PK::Errors::InvalidPartitions)
        expect(error.message).to be(:include?, "orders")
        expect(pt_outcome {admin.create_partitions("ghost", 3)}).to be_a(PK::Errors::UnknownTopicOrPartition)
        expect(admin.topics.find {|t| t.name == "orders"}.partitions).to be == 3
      end
    end

    it "validates its arguments before sending anything" do
      ad_run(topics: {"t" => 1}) do |admin, broker|
        [["t", 0], ["t", -1], ["t", 2.5], ["t", "3"], ["", 2], ["a b", 2], [nil, 2]].each do |topic, count|
          expect {admin.create_partitions(topic, count)}.to raise_exception(PK::ConfigError)
        end
        expect {admin.create_partitions("t", 2, validate_only: "yes")}.to raise_exception(PK::ConfigError)
        expect(broker.requests_for(37)).to be(:empty?)
      end
    end
  end

  describe "#alter_configs" do
    it "sets and deletes topic configs" do
      FakeBroker.run(topics: {"orders" => 1}) do |broker|
        broker.directory.topic_configs["orders"] = {"segment.ms" => "9"}
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
          expect(admin.alter_configs(:topic, "orders", set: {"retention.ms" => 60_000, max_message_bytes: "10"}, delete: ["segment.ms"])).to be == nil
          resource = broker.requests_for(44).last.message.resources.first
          expect([resource.resource_type, resource.resource_name]).to be == [2, "orders"]
          expect(resource.configs.map {|c| [c.name, c.config_operation, c.value]}).to be ==
            [["retention.ms", 0, "60000"], ["max_message_bytes", 0, "10"], ["segment.ms", 1, nil]]
          expect(admin.describe_configs(:topic, "orders").to_h {|c| [c.name, c.value]}).to be ==
            {"cleanup.policy" => "delete", "max_message_bytes" => "10", "retention.ms" => "60000"}
        end
      end
    end

    it "raises the broker's error for a refused config and changes nothing" do
      ad_run(topics: {"orders" => 1}) do |admin, broker|
        error = pt_outcome {admin.alter_configs(:topic, "orders", set: {"retention.ms" => 1, "bad.config" => "x"})}
        expect(error).to be_a(PK::Errors::InvalidConfig)
        expect(error.message).to be(:include?, "orders")
        expect(broker.directory.topic_configs["orders"]).to be == {}
        expect(pt_outcome {admin.alter_configs(:topic, "ghost", set: {"a" => "b"})}).to be_a(PK::Errors::UnknownTopicOrPartition)
      end
    end

    it "changes a broker's configs on that broker" do
      ad_two_brokers do |admin, directory, one, two|
        directory.broker_configs[2] = {"log.cleaner.threads" => "1"}
        admin.alter_configs(:broker, 2, set: {"log.retention.ms" => 5}, delete: [:"log.cleaner.threads"])
        expect(one.requests_for(44)).to be(:empty?)
        resource = two.requests_for(44).last.message.resources.first
        expect([resource.resource_type, resource.resource_name]).to be == [4, "2"]
        expect(directory.broker_configs[2]).to be == {"log.retention.ms" => "5"}
        admin.alter_configs(:broker, "2", delete: ["log.retention.ms"])
        expect(directory.broker_configs[2]).to be == {}
      end
    end

    it "validates its arguments before sending anything" do
      ad_run(topics: {"t" => 1}) do |admin, broker|
        expect {admin.alter_configs(:group, "g", set: {"a" => "b"})}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "a b", set: {"a" => "b"})}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:broker, "one", set: {"a" => "b"})}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t")}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", set: [["a", "b"]])}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", delete: "a")}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", set: {"" => "b"})}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", set: {"a" => "b"}, delete: ["a"])}.to raise_exception(PK::ConfigError)
        expect(broker.requests_for(44)).to be(:empty?)
      end
    end
  end

  # ---- group offsets ----

  def tp(topic, partition) = PK::TopicPartition.new(topic, partition)

  describe "group offsets" do
    describe "#list_group_offsets" do
      it "lists every committed offset of a group, sorted, and nothing for an uncommitted partition" do
        directory = ad_offsets_directory("g" => {offsets: {["orders", 1] => 7, ["audit", 0] => 3, ["orders", 0] => 5}})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            result = admin.list_group_offsets("g")
            expect(result.keys).to be == [tp("audit", 0), tp("orders", 0), tp("orders", 1)]
            expect(result.values.map(&:offset)).to be == [3, 5, 7]
            expect(result[tp("orders", 0)]).to be == PK::Admin::CommittedOffset.new(offset: 5, leader_epoch: nil, metadata: "")
            expect(broker.requests_for(9).last.message.groups.first.topics).to be == nil
          end
        end
      end

      it "limits the answer to the given partitions (TopicPartitions or pairs)" do
        directory = ad_offsets_directory("g" => {offsets: {["orders", 1] => 7, ["orders", 0] => 5}})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            result = admin.list_group_offsets("g", partitions: [tp("orders", 1), ["orders", 2]])
            expect(result.transform_values(&:offset)).to be == {tp("orders", 1) => 7}
          end
        end
      end

      it "works for an active group" do
        directory = ad_offsets_directory
        directory.add_group("live", members: [ad_member("m", partitions: [["orders", 0]])], offsets: {["orders", 0] => 9})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(admin.list_group_offsets("live").transform_values(&:offset)).to be == {tp("orders", 0) => 9}
          end
        end
      end

      it "answers an empty Hash for a group without commits" do
        ad_run(topics: {"orders" => 1}) {|admin| expect(admin.list_group_offsets("nobody")).to be == {}}
      end

      it "asks the coordinator, looking it up again when it moved" do
        ad_two_brokers do |admin, directory, one, two|
          directory.add_group("g", coordinator: 1, offsets: {["orders", 0] => 4})
          lookups = 0
          one.on(10) do |request|
            lookups += 1
            one.send(:find_coordinator, request, naming: lookups == 1 ? 2 : 1)
          end
          expect(admin.list_group_offsets("g").transform_values(&:offset)).to be == {tp("orders", 0) => 4}
          expect(lookups).to be == 2
        end
      end

      it "retries when a partition answers NOT_COORDINATOR" do
        directory = ad_offsets_directory("g" => {offsets: {["orders", 0] => 4}})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            calls = 0
            broker.on(9) do |request|
              calls += 1
              response = broker.send(:offset_fetch, request)
              if calls == 1
                part = response.groups.first.topics.first.partitions.first
                part.error_code = 16
              end
              response
            end
            expect(admin.list_group_offsets("g", partitions: [tp("orders", 0)]).transform_values(&:offset)).to be == {tp("orders", 0) => 4}
            expect(calls).to be == 2
          end
        end
      end

      it "retries when the group answers NOT_COORDINATOR, as a fresh __consumer_offsets partition does for seconds" do
        directory = ad_offsets_directory("g" => {offsets: {["orders", 0] => 4}})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options(retry_backoff: 0.01, retry_backoff_max: 0.02)) do |admin|
            calls = 0
            broker.on(9) do |request|
              calls += 1
              response = broker.send(:offset_fetch, request)
              response.groups.first.error_code = 16 if calls <= 5 # OffsetFetch v8+: the error is the group's, not a partition's
              response
            end
            expect(admin.list_group_offsets("g").transform_values(&:offset)).to be == {tp("orders", 0) => 4}
            expect(calls).to be == 6
          end
        end
      end

      it "validates the arguments" do
        ad_run(topics: {}) do |admin, broker|
          expect {admin.list_group_offsets("")}.to raise_exception(PK::ConfigError)
          expect {admin.list_group_offsets("g", partitions: "orders-0")}.to raise_exception(PK::ConfigError)
          expect {admin.list_group_offsets("g", partitions: [["orders", -1]])}.to raise_exception(PK::ConfigError)
          expect(broker.requests_for(9)).to be(:empty?)
        end
      end
    end

    describe "#alter_group_offsets" do
      it "commits the offsets of an empty group as a simple commit and returns nil" do
        directory = ad_offsets_directory("g" => {offsets: {["orders", 0] => 5}})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(admin.alter_group_offsets("g", {tp("orders", 0) => 1, ["orders", 2] => 8, tp("audit", 0) => 0})).to be == nil
            expect(directory.groups["g"].offsets).to be == {["orders", 0] => 1, ["orders", 2] => 8, ["audit", 0] => 0}
            message = broker.requests_for(8).last.message
            expect(message.generation_id_or_member_epoch).to be == -1
            expect(message.member_id).to be == ""
            expect(message.group_instance_id).to be == nil
          end
        end
      end

      it "creates the group when it has no commits yet" do
        directory = ad_offsets_directory
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            admin.alter_group_offsets("fresh", {tp("orders", 0) => 2})
            expect(directory.groups["fresh"].offsets).to be == {["orders", 0] => 2}
          end
        end
      end

      it "raises UnknownMemberId, saying the group must be empty, for a group with members" do
        directory = ad_offsets_directory
        directory.add_group("live", members: [ad_member("m", partitions: [["orders", 0]])], offsets: {["orders", 0] => 9})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            error = pt_outcome {admin.alter_group_offsets("live", {tp("orders", 0) => 1})}
            expect(error).to be_a(PK::Errors::UnknownMemberId)
            expect(error.message).to be(:include?, "live")
            expect(error.message).to be(:include?, "stop its consumers")
            expect(directory.groups["live"].offsets).to be == {["orders", 0] => 9}
          end
        end
      end

      it "raises the error of a failed partition, naming it, after the others were committed" do
        directory = ad_offsets_directory("g" => {})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            error = pt_outcome {admin.alter_group_offsets("g", {tp("orders", 0) => 1, tp("ghost", 0) => 1})}
            expect(error).to be_a(PK::Errors::UnknownTopicOrPartition)
            expect(error.message).to be(:include?, "ghost-0")
            expect(error.message).not.to be(:include?, "orders-0")
            expect(directory.groups["g"].offsets).to be == {["orders", 0] => 1}
          end
        end
      end

      it "retries while the coordinator answers NOT_COORDINATOR for the partitions" do
        directory = ad_offsets_directory("g" => {})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options(retry_backoff: 0.01, retry_backoff_max: 0.02)) do |admin|
            calls = 0
            broker.on(8) do |request|
              calls += 1
              response = broker.send(:offset_commit, request)
              response.topics.each {|t| t.partitions.each {|part| part.error_code = 16}} if calls <= 5
              response
            end
            admin.alter_group_offsets("g", {tp("orders", 0) => 6})
            expect(calls).to be == 6
            expect(directory.groups["g"].offsets).to be == {["orders", 0] => 6}
          end
        end
      end

      it "retries on the new coordinator when it moved" do
        ad_two_brokers do |admin, directory, one, two|
          directory.add_group("g", coordinator: 1, state: "Empty")
          lookups = 0
          one.on(10) do |request|
            lookups += 1
            one.send(:find_coordinator, request, naming: lookups == 1 ? 2 : 1)
          end
          admin.alter_group_offsets("g", {tp("orders", 0) => 6})
          expect(directory.groups["g"].offsets).to be == {["orders", 0] => 6}
          expect(lookups).to be == 2
        end
      end

      it "sends the request to the group's coordinator" do
        ad_two_brokers do |admin, directory, one, two|
          directory.add_group("g", coordinator: 2, state: "Empty")
          admin.alter_group_offsets("g", {tp("orders", 0) => 6})
          expect(one.requests_for(8)).to be(:empty?)
          expect(two.requests_for(8).size).to be == 1
        end
      end

      it "validates the arguments before sending anything" do
        ad_run(topics: {}) do |admin, broker|
          expect {admin.alter_group_offsets("", {tp("t", 0) => 1})}.to raise_exception(PK::ConfigError)
          expect {admin.alter_group_offsets("g", {})}.to raise_exception(PK::ConfigError)
          expect {admin.alter_group_offsets("g", [[tp("t", 0), 1]])}.to raise_exception(PK::ConfigError)
          expect {admin.alter_group_offsets("g", {tp("t", 0) => -1})}.to raise_exception(PK::ConfigError)
          expect {admin.alter_group_offsets("g", {tp("t", 0) => "1"})}.to raise_exception(PK::ConfigError)
          expect {admin.alter_group_offsets("g", {"t-0" => 1})}.to raise_exception(PK::ConfigError)
          expect(broker.requests_for(8)).to be(:empty?)
        end
      end
    end

    describe "#delete_group_offsets" do
      it "deletes the offsets of the given partitions and returns nil" do
        directory = ad_offsets_directory("g" => {offsets: {["orders", 0] => 5, ["orders", 1] => 6, ["audit", 0] => 1}})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(admin.delete_group_offsets("g", [tp("orders", 0), ["audit", 0]])).to be == nil
            expect(directory.groups["g"].offsets).to be == {["orders", 1] => 6}
            message = broker.requests_for(47).last.message
            expect(message.group_id).to be == "g"
            expect(message.topics.map(&:name).sort).to be == ["audit", "orders"]
          end
        end
      end

      it "fails the partitions of a subscribed topic with GroupSubscribedToTopic and deletes the others" do
        directory = ad_offsets_directory
        directory.add_group("live", members: [ad_member("m", partitions: [["orders", 0]])],
          offsets: {["orders", 0] => 5, ["audit", 0] => 1})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            error = pt_outcome {admin.delete_group_offsets("live", [tp("orders", 0), tp("audit", 0)])}
            expect(error).to be_a(PK::Errors::GroupSubscribedToTopic)
            expect(error.message).to be(:include?, "orders-0")
            expect(error.message).not.to be(:include?, "audit-0")
            expect(directory.groups["live"].offsets.keys).to be == [["orders", 0]]
          end
        end
      end

      it "raises GroupIdNotFound for an unknown group and the partition error for an uncommitted partition" do
        directory = ad_offsets_directory("g" => {offsets: {["orders", 0] => 5}})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(pt_outcome {admin.delete_group_offsets("ghost", [tp("orders", 0)])}).to be_a(PK::Errors::GroupIdNotFound)
            expect(pt_outcome {admin.delete_group_offsets("g", [tp("orders", 2)])}).to be_a(PK::Errors::UnknownTopicOrPartition)
          end
        end
      end

      it "retries while the coordinator answers NOT_COORDINATOR or COORDINATOR_LOAD_IN_PROGRESS" do
        directory = ad_offsets_directory("g" => {offsets: {["orders", 0] => 4}})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options(retry_backoff: 0.01, retry_backoff_max: 0.02)) do |admin|
            calls = 0
            broker.on(47) do |request|
              calls += 1
              # the real handler deletes as a side effect, so it only runs for the answer that succeeds
              next PK::Protocol::Messages::OffsetDeleteResponse.new(error_code: [16, 14][calls % 2], topics: []) if calls <= 5
              broker.send(:offset_delete, request)
            end
            admin.delete_group_offsets("g", [tp("orders", 0)])
            expect(calls).to be == 6
            expect(directory.groups["g"].offsets).to be(:empty?)
          end
        end
      end

      it "looks the coordinator up again when it moved" do
        ad_two_brokers do |admin, directory, one, two|
          directory.add_group("g", coordinator: 1, state: "Empty", offsets: {["orders", 0] => 4})
          lookups = 0
          one.on(10) do |request|
            lookups += 1
            one.send(:find_coordinator, request, naming: lookups == 1 ? 2 : 1)
          end
          admin.delete_group_offsets("g", [tp("orders", 0)])
          expect(directory.groups["g"].offsets).to be(:empty?)
          expect(lookups).to be == 2
        end
      end

      it "validates the arguments before sending anything" do
        ad_run(topics: {}) do |admin, broker|
          expect {admin.delete_group_offsets("", [tp("t", 0)])}.to raise_exception(PK::ConfigError)
          expect {admin.delete_group_offsets("g", [])}.to raise_exception(PK::ConfigError)
          expect {admin.delete_group_offsets("g", nil)}.to raise_exception(PK::ConfigError)
          expect {admin.delete_group_offsets("g", ["t-0"])}.to raise_exception(PK::ConfigError)
          expect(broker.requests_for(47)).to be(:empty?)
        end
      end
    end

    describe "#reset_group_offsets" do
      def reset_directory
        directory = ad_offsets_directory("g" => {offsets: {["orders", 0] => 5, ["orders", 1] => 5, ["orders", 2] => 5}})
        directory.log("orders", 0).append([{value: "a", timestamp: 1000}, {value: "b", timestamp: 2000}, {value: "c", timestamp: 3000}, {value: "d", timestamp: 4000}])
        directory.log("orders", 1).append([{value: "a", timestamp: 500}, {value: "b", timestamp: 900}])
        directory
      end

      it "moves the group to the earliest or latest offsets of every partition of the topic" do
        directory = reset_directory
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(admin.reset_group_offsets("g", "orders", to: :latest)).to be == {tp("orders", 0) => 4, tp("orders", 1) => 2, tp("orders", 2) => 0}
            expect(directory.groups["g"].offsets).to be == {["orders", 0] => 4, ["orders", 1] => 2, ["orders", 2] => 0}
            expect(admin.reset_group_offsets("g", "orders", to: :earliest).values).to be == [0, 0, 0]
            expect(directory.groups["g"].offsets.values).to be == [0, 0, 0]
          end
        end
      end

      it "moves the group to the first record at or after a Time, or to the end where there is none" do
        directory = reset_directory
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(admin.reset_group_offsets("g", "orders", to: Time.at(2.5)).transform_values {|o| o}).to be == {
              tp("orders", 0) => 2, tp("orders", 1) => 2, tp("orders", 2) => 0}
            expect(directory.groups["g"].offsets).to be == {["orders", 0] => 2, ["orders", 1] => 2, ["orders", 2] => 0}
          end
        end
      end

      it "refuses an active group" do
        directory = reset_directory
        directory.add_group("live", members: [ad_member("m", partitions: [["orders", 0]])])
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options) do |admin|
            expect(pt_outcome {admin.reset_group_offsets("live", "orders", to: :earliest)}).to be_a(PK::Errors::UnknownMemberId)
          end
        end
      end

      it "validates its arguments and refuses an unknown topic" do
        ad_run(topics: {"orders" => 1}) do |admin|
          expect {admin.reset_group_offsets("g", "orders", to: :middle)}.to raise_exception(PK::ConfigError)
          expect {admin.reset_group_offsets("g", "orders", to: 5)}.to raise_exception(PK::ConfigError)
          expect {admin.reset_group_offsets("", "orders", to: :latest)}.to raise_exception(PK::ConfigError)
          expect {admin.reset_group_offsets("g", "a b", to: :latest)}.to raise_exception(PK::ConfigError)
          expect(pt_outcome {admin.reset_group_offsets("g", "ghost", to: :latest)}).to be_a(PK::Errors::UnknownTopicOrPartition)
        end
      end
    end
  end

  describe "the retry budget" do
    AD_TIMED_OUT = 7
    AD_FAST = {retry_backoff: 0.01, retry_backoff_max: 0.02}.freeze

    # A CreateTopics answer with `code` for every topic, for `broker.on(19)`.
    def ad_create_answer(request, code)
      PK::Protocol::Messages::CreateTopicsResponse.new(topics: request.message.topics.map do |t|
        PK::Protocol::Messages::CreateTopicsResponse::CreatableTopicResult.new(name: t.name, error_code: code)
      end)
    end

    def ad_describe_answer(request, code)
      PK::Protocol::Messages::DescribeGroupsResponse.new(groups: [
        PK::Protocol::Messages::DescribeGroupsResponse::DescribedGroup.new(error_code: code, group_id: request.message.groups.first)
      ])
    end

    it "retries a retriable answer for the resource of a controller call until it succeeds" do
      ad_run(topics: {}) do |admin, broker|
        calls = 0
        broker.on(19) do |request|
          calls += 1
          calls <= 2 ? ad_create_answer(request, AD_TIMED_OUT) : broker.send(:default_response, request)
        end
        admin.create_topic("orders")
        expect(calls).to be == 3
        expect(broker.directory.topics.key?("orders")).to be == true
      end
    end

    it "retries a retriable answer of a group call until it succeeds" do
      FakeBroker.run(topics: {}) do |broker|
        broker.directory.add_group("g", coordinator: 1)
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options(**AD_FAST)) do |admin|
          calls = 0
          broker.on(15) do |request|
            calls += 1
            calls <= 2 ? ad_describe_answer(request, AD_TIMED_OUT) : broker.send(:default_response, request)
          end
          expect(admin.describe_group("g").group_id).to be == "g"
          expect(calls).to be == 3
        end
      end
    end

    it "raises Deadline::Exceeded with the last error as its cause when the budget is spent" do
      ad_run(topics: {}) do |admin, broker|
        broker.on(19) {|request| ad_create_answer(request, AD_TIMED_OUT)}
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        error = pt_outcome {admin.create_topic("orders", timeout: 0.3)}
        expect(error).to be_a(PK::Deadline::Exceeded)
        expect(error.message).to be(:include?, "CreateTopics")
        expect(error.message).to be(:include?, "0.3s")
        expect(error.cause).to be_a(PK::Errors::RequestTimedOut)
        expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 2.0
        expect(broker.requests_for(19).size).to be > 1
      end
    end

    it "takes the budget from api_timeout, and `timeout:` overrides it for one call" do
      FakeBroker.run(topics: {}) do |broker|
        broker.on(19) {|request| ad_create_answer(request, AD_TIMED_OUT)}
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options(api_timeout: 0.2, **AD_FAST)) do |admin|
          error = pt_outcome {admin.create_topic("a")}
          expect(error).to be_a(PK::Deadline::Exceeded)
          expect(error.message).to be(:include?, "0.2s")
          expect(pt_outcome {admin.create_topic("b", timeout: 0.4)}.message).to be(:include?, "0.4s")
        end
      end
    end

    it "cuts a slow attempt off when the budget ends, instead of waiting for the broker" do
      FakeBroker.run(topics: {}) do |broker|
        broker.directory.add_group("g", coordinator: 1)
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options(request_timeout: 20, **AD_FAST)) do |admin|
          broker.on(15) {FakeBroker::Hang.new}
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          error = pt_outcome {admin.describe_group("g", timeout: 0.3)}
          expect(error).to be_a(PK::Deadline::Exceeded)
          expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 2.0
        end
      end
    end

    it "rejects a timeout that is not a positive number before sending anything" do
      ad_run(topics: {"orders" => 1}) do |admin, broker|
        [0, -1, "5", :x].each do |timeout|
          expect {admin.topics(timeout: timeout)}.to raise_exception(PK::ConfigError, message: be(:include?, "timeout"))
          expect {admin.describe_group("g", timeout: timeout)}.to raise_exception(PK::ConfigError)
        end
        expect(broker.requests_for(3)).to be(:empty?)
      end
    end

    it "raises a non-retriable error at once, without a second request" do
      ad_run(topics: {"orders" => 1}) do |admin, broker|
        expect(pt_outcome {admin.create_topic("orders")}).to be_a(PK::Errors::TopicAlreadyExists)
        expect(broker.requests_for(19).size).to be == 1
        # UNKNOWN_TOPIC_OR_PARTITION is retriable in the error table but an answer here
        expect(pt_outcome {admin.delete_topic("missing")}).to be_a(PK::Errors::UnknownTopicOrPartition)
        expect(broker.requests_for(20).size).to be == 1
        expect(pt_outcome {admin.describe_configs(:topic, "missing")}).to be_a(PK::Errors::UnknownTopicOrPartition)
        expect(broker.requests_for(32).size).to be == 1
      end
    end

    it "raises a non-retriable group error at once" do
      ad_run(topics: {}) do |admin, broker|
        broker.on(15) {|request| ad_describe_answer(request, 30)}
        expect(pt_outcome {admin.describe_group("g")}).to be_a(PK::Errors::GroupAuthorizationFailed)
        expect(broker.requests_for(15).size).to be == 1
      end
    end

    it "looks the coordinator up again when the coordinator it asked answers NOT_COORDINATOR" do
      ad_two_brokers(**AD_FAST) do |admin, directory, one, two|
        directory.add_group("g", coordinator: 1)
        lookups = 0
        one.on(10) do |request|
          lookups += 1
          one.send(:find_coordinator, request, naming: lookups == 1 ? 2 : 1)
        end
        # node 2 is asked first and says it is not the coordinator; node 1, named by the second lookup, answers
        expect(admin.describe_group("g").group_id).to be == "g"
        expect(lookups).to be == 2
        expect(two.requests_for(15).size).to be == 1
        expect(one.requests_for(15).size).to be == 1
      end
    end

    it "repeats a read after a connection failure, but not a request that may have been applied" do
      FakeBroker.run(topics: {}) do |broker|
        broker.directory.add_group("g", coordinator: 1)
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options(**AD_FAST)) do |admin|
          calls = 0
          broker.on(15) do |request|
            calls += 1
            calls == 1 ? FakeBroker::Disconnect.new : broker.send(:default_response, request)
          end
          expect(admin.describe_group("g").group_id).to be == "g"
          expect(calls).to be == 2

          broker.on(42) {FakeBroker::Disconnect.new}
          error = pt_outcome {admin.delete_group("g")}
          expect(error).to be_a(PK::ConnectionError)
          expect(error.maybe_delivered?).to be == true
          expect(broker.requests_for(42).size).to be == 1
        end
      end
    end

    it "retries a controller that cannot be reached, and gives up with the connection failure as the cause" do
      FakeBroker.run(topics: {}) do |broker, task|
        PK::Admin.open(bootstrap_servers: broker.address, **ad_options(api_timeout: 0.5, connect_timeout: 0.2, **AD_FAST)) do |admin|
          admin.topics # metadata known
          broker.stop
          error = pt_outcome {admin.create_topic("orders")}
          expect(error).to be_a(PK::Deadline::Exceeded)
          expect(error.cause).to be_a(PK::Error)
        end
      end
    end

    describe "a request for several partitions" do
      it "retries the whole request when every failed partition is retriable" do
        directory = ad_offsets_directory("g" => {})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options(**AD_FAST)) do |admin|
            calls = 0
            broker.on(8) do |request|
              calls += 1
              response = broker.send(:offset_commit, request)
              response.topics.each {|t| t.partitions.each {|part| part.error_code = AD_TIMED_OUT}} if calls == 1
              response
            end
            admin.alter_group_offsets("g", {tp("orders", 0) => 6, tp("orders", 1) => 7})
            expect(calls).to be == 2
            expect(directory.groups["g"].offsets).to be == {["orders", 0] => 6, ["orders", 1] => 7}
          end
        end
      end

      it "raises at once when any failed partition is not retriable" do
        directory = ad_offsets_directory("g" => {})
        FakeBroker.run(directory: directory) do |broker|
          PK::Admin.open(bootstrap_servers: broker.address, **ad_options(**AD_FAST)) do |admin|
            broker.on(8) do |request|
              response = broker.send(:offset_commit, request)
              codes = [AD_TIMED_OUT, 12] # OFFSET_METADATA_TOO_LARGE
              response.topics.each {|t| t.partitions.each_with_index {|part, i| part.error_code = codes[i % 2]}}
              response
            end
            error = pt_outcome {admin.alter_group_offsets("g", {tp("orders", 0) => 6, tp("orders", 1) => 7})}
            expect(error).to be_a(PK::Errors::OffsetMetadataTooLarge)
            expect(error.message).to be(:include?, "orders-0")
            expect(broker.requests_for(8).size).to be == 1
          end
        end
      end
    end
  end

  it "refuses the group and config calls once closed" do
    ad_run(topics: {"t" => 1}) do |admin|
      admin.close
      expect {admin.describe_group("g")}.to raise_exception(PK::StateError)
      expect {admin.delete_group("g")}.to raise_exception(PK::StateError)
      expect {admin.list_groups}.to raise_exception(PK::StateError)
      expect {admin.list_group_offsets("g")}.to raise_exception(PK::StateError)
      expect {admin.alter_group_offsets("g", {PK::TopicPartition.new("t", 0) => 1})}.to raise_exception(PK::StateError)
      expect {admin.delete_group_offsets("g", [["t", 0]])}.to raise_exception(PK::StateError)
      expect {admin.reset_group_offsets("g", "t", to: :latest)}.to raise_exception(PK::StateError)
      expect {admin.describe_configs(:topic, "t")}.to raise_exception(PK::StateError)
      expect {admin.create_partitions("t", 2)}.to raise_exception(PK::StateError)
      expect {admin.alter_configs(:topic, "t", set: {"a" => "b"})}.to raise_exception(PK::StateError)
    end
  end
end
