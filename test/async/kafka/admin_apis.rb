# frozen_string_literal: true

require_relative "producer_support"

# The Admin calls beyond topics, groups and configs (BACKLOG B-37): describe_cluster, the ACL calls, the APPEND and
# SUBTRACT config operations, delete_records and remove_group_members, against the fake broker.

M_AM = Async::Kafka::Protocol::Messages

def am_options(**overrides) = {request_timeout_overhead: 1, metadata_min_age: 0, api_timeout: 5, retry_backoff: 0.01, retry_backoff_max: 0.02}.merge(overrides)

def am_run(**broker_options)
  FakeBroker.run(**broker_options) do |broker, task|
    PK::Admin.open(bootstrap_servers: broker.address, **am_options) {|admin| yield admin, broker, task}
  end
end

# Two brokers on one directory (topics: the Directory's topics argument).
def am_two_brokers(topics: {"orders" => 1}, **admin_options)
  Sync do |task|
    directory = FakeBroker::Directory.new(topics)
    one = FakeBroker.new(node_id: 1, directory: directory).start(task)
    two = FakeBroker.new(node_id: 2, directory: directory).start(task)
    begin
      PK::Admin.open(bootstrap_servers: one.address, **am_options(**admin_options)) {|admin| yield admin, directory, one, two}
    ensure
      two.stop
      one.stop
    end
  end
end

def am_member(id, **fields)
  FakeBroker::FakeMember.new(member_id: id, client_id: "client-#{id}", client_host: "/10.0.0.1", **fields)
end

def am_tp(topic, partition) = PK::TopicPartition.new(topic, partition)

def am_ranges(**overrides)
  M_AM::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}.merge(overrides.transform_keys(&:to_i))
end

describe "Async::Kafka::Admin, more calls" do
  describe "#describe_cluster" do
    it "returns the cluster id, the controller and the brokers sorted by node id" do
      am_two_brokers do |admin, directory, one, two|
        cluster = admin.describe_cluster
        expect(cluster).to be_a(PK::Admin::ClusterDescription)
        expect(cluster.cluster_id).to be == "fake"
        expect(cluster.controller_id).to be == 1
        expect(cluster.brokers.map(&:node_id)).to be == [1, 2]
        expect(cluster.brokers.map(&:host)).to be == ["127.0.0.1", "127.0.0.1"]
        expect(cluster.brokers.map(&:port)).to be == [one.port, two.port]
        expect(cluster.brokers.map(&:rack)).to be == ["r1", nil]
        expect(cluster.authorized_operations).to be == nil
        expect(one.requests_for(60).last.message.include_cluster_authorized_operations).to be == false
      end
    end

    it "asks for the authorized operations and names them" do
      am_run do |admin, broker|
        cluster = admin.describe_cluster(include_authorized_operations: true)
        expect(cluster.authorized_operations).to be == %i[alter describe]
        expect(broker.requests_for(60).last.message.include_cluster_authorized_operations).to be == true
      end
    end

    it "reports no controller when the cluster names none" do
      am_run do |admin, broker|
        broker.on(60) {M_AM::DescribeClusterResponse.new(cluster_id: "c", controller_id: -1, brokers: [])}
        cluster = admin.describe_cluster
        expect(cluster.controller_id).to be == nil
        expect(cluster.brokers).to be == []
      end
    end

    it "retries a retriable answer and raises any other error at once" do
      am_run do |admin, broker|
        calls = 0
        broker.on(60) do |request|
          calls += 1
          calls == 1 ? M_AM::DescribeClusterResponse.new(error_code: 7, error_message: "slow") : broker.send(:default_response, request)
        end
        expect(admin.describe_cluster.cluster_id).to be == "fake"
        expect(calls).to be == 2

        broker.on(60) {M_AM::DescribeClusterResponse.new(error_code: 31)}
        expect(pt_outcome {admin.describe_cluster}).to be_a(PK::Errors::ClusterAuthorizationFailed)
      end
    end

    it "says so when the broker has no DescribeCluster" do
      am_run(ranges: am_ranges.except(60)) do |admin|
        expect {admin.describe_cluster}.to raise_exception(PK::UnsupportedVersionError)
      end
    end

    it "validates its arguments" do
      am_run do |admin, broker|
        expect {admin.describe_cluster(include_authorized_operations: "yes")}.to raise_exception(PK::ConfigError)
        expect {admin.describe_cluster(timeout: 0)}.to raise_exception(PK::ConfigError)
        expect(broker.requests_for(60)).to be(:empty?)
      end
    end
  end

  describe "ACLs" do
    def binding(**fields)
      {resource_type: :topic, resource_name: "orders", principal: "User:alice", operation: :read, permission: :allow}.merge(fields).then do |f|
        PK::Admin::AclBinding.new(**f)
      end
    end

    it "creates, describes and deletes ACLs" do
      am_run do |admin, broker|
        read = binding
        write = binding(operation: :write, host: "10.0.0.1")
        group = binding(resource_type: :group, resource_name: "billing-", pattern_type: :prefixed, principal: "User:bob", permission: :deny)
        results = admin.create_acls([read, write, group])
        expect(results.map(&:ok?)).to be == [true, true, true]
        expect(results.map(&:binding)).to be == [read, write, group]
        expect(broker.directory.acls.size).to be == 3
        sent = broker.requests_for(30).last.message.creations
        expect(sent.map {|c| [c.resource_type, c.resource_pattern_type, c.operation, c.permission_type, c.host]}).to be ==
          [[2, 3, 3, 3, "*"], [2, 3, 4, 3, "10.0.0.1"], [3, 4, 3, 2, "*"]]

        expect(admin.describe_acls).to be == [read, write, group]
        expect(admin.describe_acls(PK::Admin::AclFilter.new(resource_type: :topic))).to be == [read, write]
        expect(admin.describe_acls(principal: "User:bob")).to be == [group]
        expect(admin.describe_acls(PK::Admin::AclFilter.new(resource_type: :group, resource_name: "billing-x", pattern_type: :match))).to be == [group]
        expect(admin.describe_acls(operation: :all)).to be == []

        deleted = admin.delete_acls([read.to_filter, PK::Admin::AclFilter.new(resource_type: :group), PK::Admin::AclFilter.new(principal: "User:nobody")])
        expect(deleted.map(&:ok?)).to be == [true, true, true]
        expect(deleted.map(&:deleted)).to be == [[read], [group], []]
        expect(admin.describe_acls).to be == [write]
      end
    end

    it "sends a filter's nil and :any fields as the wildcards the protocol knows" do
      am_run do |admin, broker|
        admin.describe_acls
        f = broker.requests_for(29).last.message
        expect([f.resource_type_filter, f.resource_name_filter, f.pattern_type_filter, f.principal_filter, f.host_filter, f.operation, f.permission_type]).to be ==
          [1, nil, 1, nil, nil, 1, 1]
      end
    end

    it "gives a binding a literal pattern and every host by default, and turns it into the filter that matches it" do
      b = PK::Admin::AclBinding.new(resource_type: :topic, resource_name: "t", principal: "User:a", operation: :read, permission: :allow)
      expect([b.pattern_type, b.host]).to be == [:literal, "*"]
      expect(b.to_filter.to_h).to be == b.to_h
      expect(PK::Admin::AclFilter.new.to_h).to be == {resource_type: :any, resource_name: nil, pattern_type: :any, principal: nil, host: nil,
                                                       operation: :any, permission: :any}
    end

    it "reports the answer of every binding on its own" do
      am_run do |admin, broker|
        results = admin.create_acls([binding, binding(resource_name: "bad"), binding(resource_name: "forbidden"), binding(operation: :write)])
        expect(results.map(&:ok?)).to be == [true, false, false, true]
        expect(results[1].error).to be_a(PK::Errors::InvalidRequest)
        expect(results[1].error.message).to be(:include?, "fake broker says no")
        expect(results[2].error).to be_a(PK::Errors::ClusterAuthorizationFailed)
        expect(results[0].error).to be == nil
        expect(broker.directory.acls.size).to be == 2
      end
    end

    it "reports the answer of every filter of delete_acls on its own" do
      am_run do |admin, broker|
        admin.create_acls([binding, binding(operation: :write)])
        results = admin.delete_acls([{resource_name: "forbidden"}, {operation: :write}])
        expect(results[0].ok?).to be == false
        expect(results[0].error).to be_a(PK::Errors::ClusterAuthorizationFailed)
        expect(results[0].deleted).to be == []
        expect(results[1].deleted).to be == [binding(operation: :write)]
        expect(broker.directory.acls.size).to be == 1
      end
    end

    it "keeps the ACLs a filter deleted and names the one that failed" do
      am_run do |admin, broker|
        admin.create_acls([binding])
        broker.on(31) do |request|
          match = M_AM::DeleteAclsResponse::DeleteAclsMatchingAcl
          ok = match.new(resource_type: 2, resource_name: "orders", pattern_type: 3, principal: "User:alice", host: "*", operation: 3, permission_type: 3)
          bad = match.new(error_code: 31, error_message: "no", resource_type: 2, resource_name: "other", pattern_type: 3, principal: "User:alice", host: "*", operation: 3, permission_type: 3)
          M_AM::DeleteAclsResponse.new(filter_results: [M_AM::DeleteAclsResponse::DeleteAclsFilterResult.new(matching_acls: [ok, bad])])
        end
        result = admin.delete_acls([{}]).first
        expect(result.deleted).to be == [binding]
        expect(result.error).to be_a(PK::Errors::ClusterAuthorizationFailed)
        expect(result.error.message).to be(:include?, "a matching ACL was not deleted")
      end
    end

    it "raises the error of the whole describe (no authorizer)" do
      am_run do |admin|
        error = pt_outcome {admin.describe_acls(resource_name: "deny-all")}
        expect(error).to be_a(PK::Errors::SecurityDisabled)
        expect(error.message).to be(:include?, "no authorizer")
      end
    end

    it "treats a retriable answer for a binding as a reason to send the request again" do
      am_run do |admin, broker|
        calls = 0
        broker.on(30) do |request|
          calls += 1
          if calls == 1 then M_AM::CreateAclsResponse.new(results: [M_AM::CreateAclsResponse::AclCreationResult.new(error_code: 7)])
          else broker.send(:default_response, request)
          end
        end
        expect(admin.create_acls([binding]).map(&:ok?)).to be == [true]
        expect(calls).to be == 2

        deletes = 0
        broker.on(31) do |request|
          deletes += 1
          if deletes == 1 then M_AM::DeleteAclsResponse.new(filter_results: [M_AM::DeleteAclsResponse::DeleteAclsFilterResult.new(error_code: 7)])
          else broker.send(:default_response, request)
          end
        end
        expect(admin.delete_acls([{}]).first.deleted).to be == [binding]
        expect(deletes).to be == 2
      end
    end

    it "repeats the calls after a connection failure: they can be repeated" do
      am_run do |admin, broker|
        {30 => -> {admin.create_acls([binding])}, 29 => -> {admin.describe_acls}, 31 => -> {admin.delete_acls([{}])}}.each do |key, call|
          calls = 0
          broker.on(key) do |request|
            calls += 1
            calls == 1 ? FakeBroker::Disconnect.new : broker.send(:default_response, request)
          end
          call.call
          expect(calls).to be == 2
        end
      end
    end

    it "gives up with Deadline::Exceeded when every answer is retriable" do
      am_run do |admin, broker|
        broker.on(30) {M_AM::CreateAclsResponse.new(results: [M_AM::CreateAclsResponse::AclCreationResult.new(error_code: 7)])}
        error = pt_outcome {admin.create_acls([binding], timeout: 0.3)}
        expect(error).to be_a(PK::Deadline::Exceeded)
        expect(error.cause).to be_a(PK::Errors::RequestTimedOut)
      end
    end

    it "checks bindings and filters before sending anything" do
      am_run do |admin, broker|
        [[], nil, [binding(resource_type: :any)], [binding(operation: :any)], [binding(permission: :any)], [binding(pattern_type: :match)],
          [binding(resource_name: nil)], [binding(principal: "")], [binding(host: nil)], [binding(operation: :frobnicate)], ["User:a"]].each do |bad|
          expect {admin.create_acls(bad)}.to raise_exception(PK::ConfigError)
        end
        [[], nil, [{resource_type: :nope}], [{operation: :frobnicate}], [{principal: 5}], [{resource_name: ""}], [:x]].each do |bad|
          expect {admin.delete_acls(bad)}.to raise_exception(PK::ConfigError)
        end
        expect {admin.describe_acls(PK::Admin::AclFilter.new(pattern_type: :both))}.to raise_exception(PK::ConfigError)
        expect {admin.describe_acls("topic")}.to raise_exception(PK::ConfigError)
        expect(broker.requests_for(30) + broker.requests_for(31) + broker.requests_for(29)).to be(:empty?)
      end
    end

    it "decodes a resource or operation it does not know as :unknown" do
      am_run do |admin, broker|
        broker.on(29) do
          acl = M_AM::DescribeAclsResponse::AclDescription.new(principal: "User:a", host: "*", operation: 99, permission_type: 3)
          resource = M_AM::DescribeAclsResponse::DescribeAclsResource.new(resource_type: 42, resource_name: "x", pattern_type: 3, acls: [acl])
          M_AM::DescribeAclsResponse.new(resources: [resource])
        end
        found = admin.describe_acls.first
        expect([found.resource_type, found.operation]).to be == %i[unknown unknown]
      end
    end
  end

  describe "#alter_configs with append: and subtract:" do
    def operations(broker) = broker.requests_for(44).last.message.resources.first.configs.map {|c| [c.name, c.config_operation, c.value]}

    it "appends to and subtracts from a list config" do
      FakeBroker.run(topics: {"orders" => 1}) do |broker|
        broker.directory.topic_configs["orders"] = {"cleanup.policy" => "delete", "retention.ms" => "5"}
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          expect(admin.alter_configs(:topic, "orders", append: {"cleanup.policy" => "compact"})).to be == nil
          expect(operations(broker)).to be == [["cleanup.policy", 2, "compact"]]
          expect(broker.directory.topic_configs["orders"]["cleanup.policy"]).to be == "delete,compact"

          admin.alter_configs(:topic, "orders", subtract: {"cleanup.policy" => ["delete"]}, set: {"retention.ms" => 9}, delete: ["x.y"])
          expect(operations(broker)).to be == [["retention.ms", 0, "9"], ["x.y", 1, nil], ["cleanup.policy", 3, "delete"]]
          expect(broker.directory.topic_configs["orders"]).to be == {"cleanup.policy" => "compact", "retention.ms" => "9"}
        end
      end
    end

    it "joins an Array of values with commas and accepts Symbols as names" do
      am_run(topics: {"orders" => 1}) do |admin, broker|
        admin.alter_configs(:topic, "orders", append: {:"cleanup.policy" => ["compact", :delete]}, subtract: {"x.list" => %w[a b]})
        expect(operations(broker)).to be == [["cleanup.policy", 2, "compact,delete"], ["x.list", 3, "a,b"]]
      end
    end

    it "applies to a broker's configs too" do
      am_two_brokers do |admin, directory, one, two|
        directory.broker_configs[2] = {"log.cleaner.threads" => "1"}
        admin.alter_configs(:broker, 2, append: {"listeners" => "X://:1"})
        expect(directory.broker_configs[2]["listeners"]).to be == "X://:1"
        expect(one.requests_for(44)).to be(:empty?)
      end
    end

    it "refuses a config named twice and an empty value, before sending anything" do
      am_run(topics: {"t" => 1}) do |admin, broker|
        expect {admin.alter_configs(:topic, "t", set: {"a" => "1"}, append: {"a" => "2"})}.to raise_exception(PK::ConfigError, message: be(:include?, "a"))
        expect {admin.alter_configs(:topic, "t", append: {"a" => "2"}, subtract: {"a" => "2"})}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", delete: ["a"], subtract: {"a" => "2"})}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", append: {"a" => ""})}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", append: {"a" => []})}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", append: [["a", "b"]])}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", subtract: "a")}.to raise_exception(PK::ConfigError)
        expect {admin.alter_configs(:topic, "t", append: {})}.to raise_exception(PK::ConfigError, message: be(:include?, "nothing to change"))
        expect(broker.requests_for(44)).to be(:empty?)
      end
    end

    it "raises the broker's error for a config it refuses to append to" do
      am_run(topics: {"t" => 1}) do |admin, broker|
        error = pt_outcome {admin.alter_configs(:topic, "t", append: {"bad.config" => "x"})}
        expect(error).to be_a(PK::Errors::InvalidConfig)
      end
    end

    it "does not repeat an append after a connection failure, but repeats a set and a subtract" do
      am_run(topics: {"t" => 1}) do |admin, broker|
        broker.on(44) {FakeBroker::Disconnect.new}
        error = pt_outcome {admin.alter_configs(:topic, "t", append: {"cleanup.policy" => "compact"})}
        expect(error).to be_a(PK::ConnectionError)
        expect(error.maybe_delivered?).to be == true
        expect(broker.requests_for(44).size).to be == 1

        [{set: {"a" => "1"}}, {subtract: {"cleanup.policy" => "compact"}}, {delete: ["a"]}].each do |change|
          calls = 0
          broker.on(44) do |request|
            calls += 1
            calls == 1 ? FakeBroker::Disconnect.new : broker.send(:default_response, request)
          end
          admin.alter_configs(:topic, "t", **change)
          expect(calls).to be == 2
        end
      end
    end
  end

  describe "#delete_records" do
    def log_with(broker, topic, partition, count)
      log = broker.directory.log(topic, partition)
      log.append(Array.new(count) {|i| "v#{i}"})
      log
    end

    it "moves the start of the partitions and returns their low watermarks" do
      am_run(topics: {"orders" => 2, "audit" => 1}) do |admin, broker|
        log_with(broker, "orders", 0, 10)
        log_with(broker, "orders", 1, 4)
        log_with(broker, "audit", 0, 3)
        result = admin.delete_records({am_tp("orders", 1) => 4, ["orders", 0] => 6, am_tp("audit", 0) => 2})
        expect(result.keys).to be == [am_tp("audit", 0), am_tp("orders", 0), am_tp("orders", 1)]
        expect(result.values.map(&:low_watermark)).to be == [2, 6, 4]
        expect(result.values.map(&:ok?)).to be == [true, true, true]
        expect(broker.directory.log("orders", 0).start_offset).to be == 6
        sent = broker.requests_for(21).last.message
        expect(sent.topics.map {|t| [t.name, t.partitions.map {|p| [p.partition_index, p.offset]}]}.sort).to be ==
          [["audit", [[0, 2]]], ["orders", [[0, 6], [1, 4]]]]
        expect(sent.timeout_ms).to be > 0
      end
    end

    it "takes -1 as the high watermark" do
      am_run(topics: {"orders" => 1}) do |admin, broker|
        log_with(broker, "orders", 0, 5)
        expect(admin.delete_records({am_tp("orders", 0) => -1}).values.map(&:low_watermark)).to be == [5]
      end
    end

    it "sends each partition to its leader" do
      am_two_brokers(topics: {"orders" => [1, 2, 2]}) do |admin, directory, one, two|
        3.times {|i| directory.log("orders", i).append(%w[a b c])}
        result = admin.delete_records({am_tp("orders", 0) => 1, am_tp("orders", 1) => 2, am_tp("orders", 2) => 3})
        expect(result.values.map(&:low_watermark)).to be == [1, 2, 3]
        partitions = ->(broker) {broker.requests_for(21).flat_map {|r| r.message.topics.flat_map {|t| t.partitions.map(&:partition_index)}}.sort}
        expect(partitions.call(one)).to be == [0]
        expect(partitions.call(two)).to be == [1, 2]
      end
    end

    it "reports an error per partition and keeps the partitions that worked" do
      am_run(topics: {"orders" => 2}) do |admin, broker|
        log_with(broker, "orders", 0, 5)
        log_with(broker, "orders", 1, 5)
        result = admin.delete_records({am_tp("orders", 0) => 3, am_tp("orders", 1) => 99, am_tp("ghost", 0) => 1})
        expect(result.transform_values(&:ok?)).to be == {am_tp("ghost", 0) => false, am_tp("orders", 0) => true, am_tp("orders", 1) => false}
        expect(result[am_tp("orders", 0)].low_watermark).to be == 3
        expect(result[am_tp("orders", 1)].low_watermark).to be == nil
        expect(result[am_tp("orders", 1)].error).to be_a(PK::Errors::OffsetOutOfRange)
        expect(result[am_tp("orders", 1)].error.message).to be(:include?, "orders-1")
        expect(result[am_tp("ghost", 0)].error).to be_a(PK::Errors::UnknownTopicOrPartition)
        expect(broker.directory.log("orders", 0).start_offset).to be == 3
        expect(broker.directory.log("orders", 1).start_offset).to be == 0
      end
    end

    it "reports the error of the topic's metadata, not an unknown partition, when the topic is not allowed" do
      am_run(topics: {"orders" => 1}) do |admin, broker|
        # the topic's own metadata answer carries the error and no partitions
        admin.topics
        broker.on(3) do |request|
          topic = M_AM::MetadataResponse::MetadataResponseTopic.new(error_code: 29, name: "orders", partitions: [])
          M_AM::MetadataResponse.new(brokers: [M_AM::MetadataResponse::MetadataResponseBroker.new(node_id: 1, host: "127.0.0.1", port: broker.port)],
            cluster_id: "fake", controller_id: 1, topics: request.message.topics ? [topic] : [])
        end
        result = admin.delete_records({am_tp("orders", 0) => 1})
        expect(result[am_tp("orders", 0)].error).to be_a(PK::Errors::TopicAuthorizationFailed)
        expect(broker.requests_for(21)).to be(:empty?)
      end
    end

    it "sends a partition again when its leader moved, and only that partition" do
      am_two_brokers(topics: {"orders" => [1, 1]}) do |admin, directory, one, two|
        2.times {|i| directory.log("orders", i).append(%w[a b c d])}
        moved = false
        one.on(21) do |request|
          response = one.send(:default_response, request)
          unless moved
            moved = true
            directory.move_leader("orders", 1, 2)
            part = response.topics.first.partitions.find {|p| p.partition_index == 1}
            part.error_code = 6
          end
          response
        end
        result = admin.delete_records({am_tp("orders", 0) => 2, am_tp("orders", 1) => 3})
        expect(result.values.map(&:ok?)).to be == [true, true]
        expect(two.requests_for(21).flat_map {|r| r.message.topics.flat_map {|t| t.partitions.map(&:partition_index)}}).to be == [1]
        expect(one.requests_for(21).size).to be == 1
      end
    end

    it "retries a partition without a leader until it has one" do
      FakeBroker.run(topics: {"orders" => [-1]}) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          broker.directory.log("orders", 0).append(%w[a b])
          Async do |task|
            task.sleep(0.1)
            broker.directory.topics["orders"][0] = broker.node_id
          end
          expect(admin.delete_records({am_tp("orders", 0) => 1}).values.map(&:low_watermark)).to be == [1]
        end
      end
    end

    it "reports what is left with the last error when the budget ends after some answers" do
      am_two_brokers(topics: {"orders" => [1, 2]}) do |admin, directory, one, two|
        directory.log("orders", 0).append(%w[a b])
        two.on(21) do
          M_AM::DeleteRecordsResponse.new(topics: [M_AM::DeleteRecordsResponse::DeleteRecordsTopicResult.new(name: "orders",
            partitions: [M_AM::DeleteRecordsResponse::DeleteRecordsPartitionResult.new(partition_index: 1, error_code: 6)])])
        end
        result = admin.delete_records({am_tp("orders", 0) => 1, am_tp("orders", 1) => 1}, timeout: 0.4)
        expect(result[am_tp("orders", 0)].ok?).to be == true
        expect(result[am_tp("orders", 1)].error).to be_a(PK::Errors::NotLeaderOrFollower)
      end
    end

    it "raises Deadline::Exceeded when no partition was answered at all" do
      am_run(topics: {"orders" => 1}) do |admin, broker|
        broker.on(21) do
          M_AM::DeleteRecordsResponse.new(topics: [M_AM::DeleteRecordsResponse::DeleteRecordsTopicResult.new(name: "orders",
            partitions: [M_AM::DeleteRecordsResponse::DeleteRecordsPartitionResult.new(partition_index: 0, error_code: 6)])])
        end
        error = pt_outcome {admin.delete_records({am_tp("orders", 0) => 1}, timeout: 0.3)}
        expect(error).to be_a(PK::Deadline::Exceeded)
        expect(error.cause).to be_a(PK::Errors::NotLeaderOrFollower)
      end
    end

    it "repeats after a connection failure for plain offsets, not for -1" do
      am_run(topics: {"orders" => 1}) do |admin, broker|
        log_with(broker, "orders", 0, 5)
        calls = 0
        broker.on(21) do |request|
          calls += 1
          calls == 1 ? FakeBroker::Disconnect.new : broker.send(:default_response, request)
        end
        expect(admin.delete_records({am_tp("orders", 0) => 2}).values.map(&:low_watermark)).to be == [2]
        expect(calls).to be == 2

        broker.on(21) {FakeBroker::Disconnect.new}
        error = pt_outcome {admin.delete_records({am_tp("orders", 0) => -1})}
        expect(error).to be_a(PK::ConnectionError)
        expect(error.maybe_delivered?).to be == true
      end
    end

    it "validates the offsets before sending anything" do
      am_run(topics: {"orders" => 1}) do |admin, broker|
        [{}, nil, [["orders", 0]], {am_tp("orders", 0) => -2}, {am_tp("orders", 0) => "1"}, {am_tp("orders", 0) => 1.5}, {"orders" => 1}].each do |bad|
          expect {admin.delete_records(bad)}.to raise_exception(PK::ConfigError)
        end
        expect(broker.requests_for(21)).to be(:empty?)
      end
    end
  end

  describe "#remove_group_members" do
    def directory_with_group(**options)
      FakeBroker::Directory.new({"orders" => 1}).tap do |directory|
        directory.add_group("g", members: [am_member("m1"), am_member("m2", group_instance_id: "i2"), am_member("m3", group_instance_id: "i3")], **options)
      end
    end

    it "removes members by member id and static members by group instance id" do
      directory = directory_with_group
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          results = admin.remove_group_members("g", member_ids: ["m1"], group_instance_ids: ["i2"])
          expect(results.map(&:class).uniq).to be == [PK::Admin::MemberRemoval]
          expect(results.map {|r| [r.member_id, r.group_instance_id, r.ok?]}).to be == [["m1", nil, true], [nil, "i2", true]]
          expect(directory.left_members).to be == [["g", "m1", nil], ["g", "m2", "i2"]]
          expect(directory.groups["g"].members.map(&:member_id)).to be == ["m3"]
          request = broker.requests_for(13).last
          expect(request.version).to be >= 3
          expect(request.message.members.map {|m| [m.member_id, m.group_instance_id]}).to be == [["m1", nil], ["", "i2"]]
          expect(request.message.group_id).to be == "g"
        end
      end
    end

    it "reports a member the group does not have, and one whose instance id is held by another member, per member" do
      directory = directory_with_group
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          results = admin.remove_group_members("g", member_ids: ["ghost", "m1"], group_instance_ids: ["nobody", "i3"])
          expect(results.map(&:ok?)).to be == [false, true, false, true]
          expect(results[0].error).to be_a(PK::Errors::UnknownMemberId)
          expect(results[0].error.message).to be(:include?, "ghost")
          expect(results[2].error).to be_a(PK::Errors::UnknownMemberId)
          expect(results[2].error.message).to be(:include?, "nobody")
          expect(directory.groups["g"].members.map(&:member_id)).to be == ["m2"]
        end
      end
    end

    it "reports FencedInstanceId for an instance id held under another member id" do
      directory = directory_with_group
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          broker.on(13) do |request|
            request.message.members.each {|m| m.member_id = "stale" if m.group_instance_id}
            broker.send(:default_response, request)
          end
          result = admin.remove_group_members("g", group_instance_ids: ["i2"]).first
          expect(result.error).to be_a(PK::Errors::FencedInstanceId)
        end
      end
    end

    it "removes the last member and leaves the group Empty" do
      directory = FakeBroker::Directory.new({}).tap {|d| d.add_group("g", members: [am_member("only")])}
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          admin.remove_group_members("g", member_ids: ["only"])
          expect(directory.groups["g"].state).to be == "Empty"
        end
      end
    end

    it "answers UnknownMemberId for every member of an unknown group, as the broker does" do
      am_run do |admin|
        results = admin.remove_group_members("ghost", member_ids: ["m"], group_instance_ids: ["i"])
        expect(results.map(&:ok?)).to be == [false, false]
        expect(results.map {|r| r.error.class}).to be == [PK::Errors::UnknownMemberId, PK::Errors::UnknownMemberId]
      end
    end

    it "asks the coordinator of the group, looking it up again when it moved" do
      am_two_brokers do |admin, directory, one, two|
        directory.add_group("g", coordinator: 2, members: [am_member("m1")])
        admin.remove_group_members("g", member_ids: ["m1"])
        expect(one.requests_for(13)).to be(:empty?)
        expect(two.requests_for(13).size).to be == 1

        directory.add_group("h", coordinator: 1, members: [am_member("m")])
        calls = 0
        one.on(13) do |request|
          calls += 1
          if calls == 1
            directory.groups["h"].coordinator = 2
            M_AM::LeaveGroupResponse.new(error_code: 16)
          else
            one.send(:default_response, request)
          end
        end
        expect(admin.remove_group_members("h", member_ids: ["m"]).map(&:ok?)).to be == [true]
        expect(calls).to be == 1
        expect(two.requests_for(13).size).to be == 2
      end
    end

    it "does not repeat the request after a connection failure that may have delivered it" do
      directory = directory_with_group
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          broker.on(13) {FakeBroker::Disconnect.new}
          error = pt_outcome {admin.remove_group_members("g", member_ids: ["m1"])}
          expect(error).to be_a(PK::ConnectionError)
          expect(error.maybe_delivered?).to be == true
          expect(broker.requests_for(13).size).to be == 1
        end
      end
    end

    it "needs a broker that speaks LeaveGroup v3 or newer" do
      directory = directory_with_group
      FakeBroker.run(directory: directory, ranges: am_ranges(13 => (0..2))) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          expect {admin.remove_group_members("g", member_ids: ["m1"])}.to raise_exception(PK::UnsupportedVersionError, message: be(:include?, "LeaveGroup v3"))
          expect(directory.groups["g"].members.size).to be == 3
        end
      end
    end

    it "validates its arguments before sending anything" do
      directory = directory_with_group
      FakeBroker.run(directory: directory) do |broker|
        PK::Admin.open(bootstrap_servers: broker.address, **am_options) do |admin|
          expect {admin.remove_group_members("", member_ids: ["m"])}.to raise_exception(PK::ConfigError)
          expect {admin.remove_group_members("g")}.to raise_exception(PK::ConfigError, message: be(:include?, "nothing to remove"))
          expect {admin.remove_group_members("g", member_ids: "m1")}.to raise_exception(PK::ConfigError)
          expect {admin.remove_group_members("g", member_ids: [""])}.to raise_exception(PK::ConfigError)
          expect {admin.remove_group_members("g", group_instance_ids: [nil])}.to raise_exception(PK::ConfigError)
          expect {admin.remove_group_members("g", member_ids: ["m"], timeout: -1)}.to raise_exception(PK::ConfigError)
          expect(broker.requests_for(13)).to be(:empty?)
        end
      end
    end
  end

  it "refuses the new calls once closed" do
    am_run(topics: {"t" => 1}) do |admin|
      admin.close
      expect {admin.describe_cluster}.to raise_exception(PK::StateError)
      expect {admin.describe_acls}.to raise_exception(PK::StateError)
      expect {admin.create_acls([])}.to raise_exception(PK::StateError)
      expect {admin.delete_acls([])}.to raise_exception(PK::StateError)
      expect {admin.delete_records({am_tp("t", 0) => 1})}.to raise_exception(PK::StateError)
      expect {admin.remove_group_members("g", member_ids: ["m"])}.to raise_exception(PK::StateError)
    end
  end
end
