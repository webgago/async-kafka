# frozen_string_literal: true

require "async"

require_relative "errors"
require_relative "options"
require_relative "client_lifecycle"
require_relative "cluster"
require_relative "producer"
require_relative "retry"
require_relative "runtime"
require_relative "consumer/group/coordinator"
require_relative "consumer/offsets"
require_relative "protocol/consumer_protocol"
require_relative "admin/acl"
require_relative "admin/delegation_tokens"

module Async
  module Kafka
    # Administration: create, list and delete topics, describe, list and delete consumer groups, read topic and
    # broker configs. Topics are never auto-created by this client, so a first script usually starts here:
    #
    #   Async::Kafka::Admin.open(bootstrap_servers: "localhost:9092") do |admin|
    #     admin.create_topic("orders", partitions: 3, if_not_exists: true)
    #     admin.topics   # => [#<data Async::Kafka::Admin::TopicInfo name="orders", partitions=3, internal=false>, ...]
    #   end
    #
    # Like the other clients it must be used inside an Async reactor (`Sync { ... }`), and it closes the Cluster it
    # created itself (with `bootstrap_servers:`) but not one it was given (`cluster:`). Requests go to the cluster's
    # controller; group requests go to the group's coordinator (FindCoordinator), `list_groups` asks every broker.
    #
    # Every call retries what is worth retrying until a deadline, like the Java AdminClient (`default.api.timeout.ms`):
    # retriable broker errors (NOT_CONTROLLER, NOT_COORDINATOR, COORDINATOR_LOAD_IN_PROGRESS, REQUEST_TIMED_OUT,
    # LEADER_NOT_AVAILABLE, ... as the error table flags them), connection failures and a cluster that cannot be
    # reached are repeated with jittered exponential backoff (`retry_backoff` up to `retry_backoff_max`), refreshing
    # the metadata or looking the coordinator up again between attempts, for `api_timeout` seconds (60) or the call's
    # own `timeout:`. When the budget is spent the call raises Deadline::Exceeded, whose `cause` is the last error. Any
    # other error, and the answer for a resource (TOPIC_ALREADY_EXISTS, UNKNOWN_TOPIC_OR_PARTITION, ...), is raised at
    # once. A request that may already have been applied (sent, then the connection failed) is repeated only for calls
    # that are safe to repeat: the reads, `alter_configs` (unless it appends), `alter_group_offsets`,
    # `delete_group_offsets`, `reset_group_offsets`, `create_acls`, `delete_acls` and `delete_records` (unless an
    # offset is -1); `create_topic`, `delete_topic`, `create_partitions`, `delete_group`, `remove_group_members` and
    # an appending `alter_configs` raise instead.
    class Admin
      include ClientLifecycle
      include DelegationTokens

      # `partitions` is the partition count.
      TopicInfo = Data.define(:name, :partitions, :internal)

      # One group of `list_groups`. `protocol_type` is "consumer" for consumer groups; `state` is the broker's own
      # name ("Stable", "Empty", "PreparingRebalance", ...; "" from a broker older than ListGroups v4).
      GroupInfo = Data.define(:group_id, :protocol_type, :state)

      # One member of a described group. `assignment` is an Array of TopicPartition for a consumer group (empty while
      # the member has none), nil for other protocol types or an assignment that cannot be read. The remaining fields
      # are filled for a group on the KIP-848 protocol (`group_protocol: :consumer`, ConsumerGroupDescribe) and nil
      # for a classic group: `member_epoch`, `target_assignment` (what the broker wants the member to own; the
      # difference to `assignment` is a rebalance in progress), `rack_id`, `subscribed_topics` (sorted names),
      # `subscribed_topic_regex` (nil without a regex subscription) and `classic_member` (true for a member that joined
      # with the classic protocol, false for one on the new protocol, nil when the broker does not say).
      GroupMember = Data.define(:member_id, :group_instance_id, :client_id, :client_host, :assignment, :member_epoch,
        :target_assignment, :rack_id, :subscribed_topics, :subscribed_topic_regex, :classic_member) do
        def initialize(member_epoch: nil, target_assignment: nil, rack_id: nil, subscribed_topics: nil,
          subscribed_topic_regex: nil, classic_member: nil, **fields) = super
      end

      # `describe_group` result: `protocol` is the partition assignment strategy ("range", ...; the broker-side
      # assignor, "uniform" or "range", for a group on the new protocol) once the group has chosen one.
      # `group_protocol` is :classic or :consumer (KIP-848); `group_epoch` and `assignment_epoch` are the group's
      # epochs on the new protocol and nil for a classic group.
      GroupDescription = Data.define(:group_id, :state, :protocol_type, :protocol, :members, :group_protocol,
        :group_epoch, :assignment_epoch) do
        def initialize(group_protocol: :classic, group_epoch: nil, assignment_epoch: nil, **fields) = super
      end

      # One config of `describe_configs`. `value` is nil for a sensitive config; `source` is one of :dynamic_topic,
      # :dynamic_broker, :dynamic_default_broker, :static_broker, :default, :dynamic_broker_logger, :client_metrics,
      # :group_config, or :unknown.
      ConfigEntry = Data.define(:name, :value, :source, :read_only, :sensitive) do
        def default? = source == :default
      end

      CONFIG_SOURCES = {1 => :dynamic_topic, 2 => :dynamic_broker, 3 => :dynamic_default_broker, 4 => :static_broker,
                        5 => :default, 6 => :dynamic_broker_logger, 7 => :client_metrics, 8 => :group_config}.freeze
      CONFIG_RESOURCE_TYPES = {topic: 2, broker: 4}.freeze
      # IncrementalAlterConfigs operations: SET writes a value, DELETE reverts the config to its default.
      # APPEND adds values to a list config and SUBTRACT removes them. APPEND is not repeatable: the broker appends
      # again (cleanup.policy "compact,compact").
      CONFIG_SET = 0
      CONFIG_DELETE = 1
      CONFIG_APPEND = 2
      CONFIG_SUBTRACT = 3

      # One committed offset of `list_group_offsets`: `offset` is the next offset the group will read, `leader_epoch`
      # the epoch of the leader when it was committed (nil when none was recorded), `metadata` the string committed
      # with it ("" when none).
      CommittedOffset = Data.define(:offset, :leader_epoch, :metadata)

      # `describe_cluster` result: `controller_id` is nil when the cluster does not name one; `brokers` are Broker
      # entries (node_id, host, port, rack) sorted by node id; `authorized_operations` are the AclOperation names
      # (:describe, :alter, ...) the principal may do on the cluster, nil unless asked for.
      ClusterDescription = Data.define(:cluster_id, :controller_id, :brokers, :authorized_operations)

      # The answer for one partition of `delete_records`: `low_watermark` is the new first offset of the partition,
      # nil when `error` (the exception the broker's answer maps to) is set.
      DeletedRecords = Data.define(:low_watermark, :error) do
        def ok? = error.nil?
      end

      # The answer for one member of `remove_group_members`: `error` is nil when the member was removed. Either
      # `member_id` or `group_instance_id` is the identifier that was given (the other is nil).
      MemberRemoval = Data.define(:member_id, :group_instance_id, :error) do
        def ok? = error.nil?
      end

      # What Consumer::Group::Coordinator reads from its settings.
      CoordinatorSettings = Struct.new(:logger, :retry_backoff, :retry_backoff_max, :clock, :random)

      # The retry budget of one call: `seconds` it may take in all, ending at `deadline` on the admin's clock.
      Budget = Struct.new(:seconds, :deadline)
      # Retriable according to the error table, but an answer, not a transient condition, for an admin call: the
      # topic is not there (delete_topic, describe_configs of a missing topic, ...), repeating does not create it.
      NOT_RETRIED = [Errors::Code::UNKNOWN_TOPIC_OR_PARTITION].freeze

      # The options of an Admin (docs/OPTIONS.md lists them). The Cluster's own options (connect_timeout:,
      # security_protocol:, ...) are accepted as well and passed on to the Cluster the admin creates.
      OPTIONS = Options::Schema.new("Admin").tap do |schema|
        schema.option :client_id, default: "async-kafka-admin", unit: "string", java: "client.id",
          doc: "sent to the brokers in every request"
        schema.import Options::COMMON, :request_timeout, :retry_backoff, :retry_backoff_max, :metadata_wait, :clock,
          :random, :logger, :instrumentation
        schema.option :api_timeout, default: 60, check: Validate::POSITIVE, unit: "seconds", java: "default.api.timeout.ms",
          doc: "how long one admin call keeps retrying retriable errors (retries included; each call can override it with `timeout:`); the call then raises Deadline::Exceeded with the last error as its cause"
        schema.amend :request_timeout, doc: "how long the broker may take to carry out one request"
        schema.amend :retry_backoff, doc: "first delay between the attempts of an admin call (jittered, exponential up " \
          "to retry_backoff_max)"
        schema.amend :metadata_wait, default: 30,
          doc: "how long `create_topic`, `delete_topic` and `create_partitions` wait for the change to show in the metadata; the call then fails with the topic's own error"
      end
      # The group errors that mean "the coordinator is not ready or has moved": look it up again and send once more.
      COORDINATOR_TROUBLE = Consumer::Group::Codes::COORDINATOR_TROUBLE

      attr_reader :cluster

      # Either `bootstrap_servers:` ("host:port,host:port" or an Array; with neither it is read from
      # ENV["KAFKA_BOOTSTRAP_SERVERS"]) or an existing `cluster:` (which the admin then does not close). The options
      # are those of OPTIONS (docs/OPTIONS.md lists them with their units and defaults) plus the Cluster's own
      # (request_timeout_overhead:, connect_timeout:, security_protocol:, ..., see Cluster::OPTIONS), which go to the
      # Cluster; they are ignored when combined with `cluster:`. An unknown option raises ConfigError (with a "did
      # you mean" hint). `clock:`, `random:` and `logger:` are @api private test hooks.
      #
      # request_timeout::  seconds the broker may take to carry out one request (default 30)
      # api_timeout::      seconds one call keeps retrying retriable errors, retries included (default 60; each call takes
      #                    `timeout:` to override it)
      # metadata_wait::    seconds `create_topic`, `delete_topic` and `create_partitions` wait for the change to show in the metadata
      #                    (default 30); the call fails with the topic's own error when it does not
      def initialize(bootstrap_servers: nil, cluster: nil, **options)
        resolved = setup_cluster!("Admin", OPTIONS, bootstrap_servers: bootstrap_servers, cluster: cluster,
          options: options, forward: %i[client_id clock random logger instrumentation])
        @request_timeout = resolved[:request_timeout]
        @api_timeout = resolved[:api_timeout]
        @metadata_wait = resolved[:metadata_wait]
        @coordinator_settings = CoordinatorSettings.new(resolved[:logger], resolved[:retry_backoff],
          resolved[:retry_backoff_max], resolved[:clock], resolved[:random])
        @backoff = Retry::Backoff.from(@coordinator_settings)
        @closed = false
        @coordinators = {}
        Teardown.watch(self, @parent)
      end

      # Creates a topic and returns nil once it shows in the metadata. Raises Errors::TopicAlreadyExists when it
      # exists, unless `if_not_exists: true`. `config` is a Hash of topic configs ({"retention.ms" => 86_400_000}).
      # Every call takes `timeout:` (seconds, default `api_timeout`): the budget for its retries, see the class comment.
      def create_topic(name, partitions: 1, replication_factor: 1, config: {}, if_not_exists: false, timeout: nil)
        check_open!
        budget = budget_for(timeout)
        validate_name!(name)
        validate_count!(:partitions, partitions)
        validate_count!(:replication_factor, replication_factor)
        raise ConfigError, "config must be a Hash of topic configs" unless config.is_a?(Hash)

        configs = config.map do |key, value|
          Protocol::Messages::CreateTopicsRequest::CreatableTopicConfig.new(name: key.to_s, value: value.to_s)
        end
        topic = Protocol::Messages::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions,
          replication_factor: replication_factor, configs: configs)
        begin
          with_controller("CreateTopics #{name.inspect}", budget, idempotent: false) do |node, left|
            response = @cluster.request(node, Protocol::Messages::CreateTopicsRequest.new(topics: [topic], timeout_ms: milliseconds(left)))
            check_result(response.topics.first, "CreateTopics #{name.inspect}")
          end
        rescue Errors::TopicAlreadyExists
          raise unless if_not_exists
        end
        wait_for_metadata(name) {|info| info&.partitions&.any?}
        nil
      end

      # Every topic of the cluster, internal ones included, sorted by name.
      def topics(timeout: nil)
        check_open!
        snapshot = retrying("topics", budget_for(timeout)) {@cluster.refresh_metadata!(force: true)}
        snapshot.topics.values.sort_by(&:name).map do |info|
          TopicInfo.new(name: info.name, partitions: info.partitions.size, internal: info.is_internal ? true : false)
        end
      end

      # Deletes a topic and returns nil once it is gone from the metadata. Raises Errors::UnknownTopicOrPartition
      # when it does not exist.
      def delete_topic(name, timeout: nil)
        check_open!
        validate_name!(name)
        with_controller("DeleteTopics #{name.inspect}", budget_for(timeout), idempotent: false) do |node, left|
          version = @cluster.connection(node).version_for(Protocol::Messages::DeleteTopicsRequest)
          response = @cluster.request(node, delete_topics_request(name, version, milliseconds(left)))
          check_result(response.responses.first, "DeleteTopics #{name.inspect}")
        end
        wait_for_metadata(name) {|info| info.nil? || info.error_code == Errors::Code::UNKNOWN_TOPIC_OR_PARTITION}
        nil
      end

      # Every consumer group of the cluster (asks every broker and merges, so a group shows once), sorted by id.
      # `states:` (e.g. ["Stable"]) lists only groups in those states; brokers older than ListGroups v4 cannot
      # filter and raise UnsupportedVersionError for it. A broker that cannot answer (down, still loading its groups)
      # fails the call with its error: the list would otherwise be silently incomplete.
      def list_groups(states: nil, timeout: nil)
        check_open!
        states = Array(states).map(&:to_s)
        listed = retrying("ListGroups", budget_for(timeout)) do |_attempt, left|
          snapshot = @cluster.refresh_metadata!(force: true)
          snapshot.brokers.keys.flat_map do |node|
            version = @cluster.connection(node).version_for(Protocol::Messages::ListGroupsRequest)
            raise UnsupportedVersionError, "the broker does not support filtering ListGroups by state (needs v4, has v#{version})" if
              !states.empty? && version < 4
            message = Protocol::Messages::ListGroupsRequest.new(states_filter: states)
            response = @cluster.request(node, message, version: version, timeout: left)
            Errors.raise_for(response.error_code, "ListGroups on node #{node}")
            response.groups
          end
        end
        listed.uniq(&:group_id).sort_by(&:group_id).map do |group|
          GroupInfo.new(group_id: group.group_id, protocol_type: group.protocol_type, state: group.group_state)
        end
      end

      # Describes one consumer group, asking its coordinator. Raises Errors::GroupIdNotFound for a group the
      # coordinator does not know (it reports those as state "Dead"). A group on the new protocol of KIP-848
      # (`group_protocol: :consumer`) is Dead to DescribeGroups on Kafka 4.0, so the call then asks ConsumerGroupDescribe
      # and returns that group with the extra fields of GroupDescription and GroupMember (see docs/admin.md). Both
      # requests share the one `timeout:` budget.
      def describe_group(group_id, timeout: nil)
        check_open!
        validate_group!(group_id)
        budget = budget_for(timeout)
        described = with_group_coordinator(group_id, "DescribeGroups #{group_id.inspect}", budget) do |coordinator, left|
          version = coordinator.version_for(Protocol::Messages::DescribeGroupsRequest)
          message = Protocol::Messages::DescribeGroupsRequest.new(groups: [group_id])
          group = coordinator.request(message, version: version, timeout: left).groups.find {|g| g.group_id == group_id}
          raise Errors.exception_for(Errors::Code::COORDINATOR_NOT_AVAILABLE, "DescribeGroups #{group_id.inspect}: no answer for the group") unless group
          check_group(group, "DescribeGroups #{group_id.inspect}")
          group.group_state == "Dead" ? (consumer_group_described(coordinator, group_id, [@request_timeout, time_left(budget)].min) || group) : group
        end
        return consumer_group_description(described) if described.is_a?(Protocol::Messages::ConsumerGroupDescribeResponse::DescribedGroup)
        raise Errors.exception_for(Errors::Code::GROUP_ID_NOT_FOUND, "DescribeGroups #{group_id.inspect}: the group is Dead") if
          described.group_state == "Dead"
        GroupDescription.new(group_id: group_id, state: described.group_state, protocol_type: described.protocol_type,
          protocol: described.protocol_data, members: described.members.map {|m| group_member(m, described.protocol_type)})
      end

      # Deletes a group and returns nil. Raises Errors::NonEmptyGroup while it has members and
      # Errors::GroupIdNotFound when it does not exist.
      def delete_group(group_id, timeout: nil)
        check_open!
        validate_group!(group_id)
        with_group_coordinator(group_id, "DeleteGroups #{group_id.inspect}", budget_for(timeout), idempotent: false) do |coordinator, left|
          version = coordinator.version_for(Protocol::Messages::DeleteGroupsRequest)
          message = Protocol::Messages::DeleteGroupsRequest.new(groups_names: [group_id])
          result = coordinator.request(message, version: version, timeout: left).results.find {|r| r.group_id == group_id}
          raise Errors.exception_for(Errors::Code::COORDINATOR_NOT_AVAILABLE, "DeleteGroups #{group_id.inspect}: no answer for the group") unless result
          check_group(result, "DeleteGroups #{group_id.inspect}")
        end
        nil
      end

      # The configs of a topic (`:topic`, name) or a broker (`:broker`, node id), as ConfigEntry objects sorted by
      # name, default and sensitive ones included (their `value` is nil for the latter). `keys:` limits the answer
      # to those configs. A broker's configs are read from that broker.
      def describe_configs(resource_type, resource_name, keys: nil, timeout: nil)
        check_open!
        type = CONFIG_RESOURCE_TYPES.fetch(resource_type) do
          raise ConfigError, "resource_type must be :topic or :broker (got #{resource_type.inspect})"
        end
        raise ConfigError, "keys must be an Array of config names" unless keys.nil? || keys.is_a?(Array)
        context = "DescribeConfigs #{resource_type} #{resource_name.inspect}"
        result = retrying(context, budget_for(timeout)) do |_attempt, left|
          node, name = config_target(resource_type, resource_name)
          version = @cluster.connection(node).version_for(Protocol::Messages::DescribeConfigsRequest)
          resource = Protocol::Messages::DescribeConfigsRequest::DescribeConfigsResource.new(resource_type: type,
            resource_name: name, configuration_keys: keys&.map(&:to_s))
          response = @cluster.request(node, Protocol::Messages::DescribeConfigsRequest.new(resources: [resource]),
            version: version, timeout: left)
          answer = response.results.first or
            raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "#{context}: no answer")
          check_result(answer, context)
        end
        result.configs.sort_by(&:name).map do |c|
          ConfigEntry.new(name: c.name, value: c.value, source: CONFIG_SOURCES.fetch(c.config_source, :unknown),
            read_only: c.read_only, sensitive: c.is_sensitive)
        end
      end

      # Raises the topic's error (Errors::InvalidPartitions when `count` is not above the current number,
      # Errors::UnknownTopicOrPartition for a missing topic) and returns nil once the metadata shows the new count.
      # `count` is the NEW TOTAL number of partitions (a topic can only grow). With `validate_only: true` the broker
      # checks the request without changing anything and the call returns right after its answer.
      def create_partitions(topic, count, validate_only: false, timeout: nil)
        check_open!
        validate_name!(topic)
        validate_count!(:count, count)
        raise ConfigError, "validate_only must be true or false (got #{validate_only.inspect})" unless [true, false].include?(validate_only)

        context = "CreatePartitions #{topic.inspect}"
        entry = Protocol::Messages::CreatePartitionsRequest::CreatePartitionsTopic.new(name: topic, count: count, assignments: nil)
        with_controller(context, budget_for(timeout), idempotent: false) do |node, left|
          request = Protocol::Messages::CreatePartitionsRequest.new(topics: [entry], timeout_ms: milliseconds(left), validate_only: validate_only)
          result = @cluster.request(node, request, timeout: left).results.find {|r| r.name == topic}
          raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "#{context}: no answer for the topic") unless result
          check_result(result, context)
        end
        wait_for_metadata(topic) {|info| info&.partitions && info.partitions.size >= count} unless validate_only
        nil
      end

      # Changes configs of a topic (`:topic`, name) or a broker (`:broker`, node id) and returns nil. `set:` is a Hash
      # of config => value (values are sent as strings), `delete:` an Array of configs to revert to their defaults;
      # for a list config (cleanup.policy, ...) `append:` is a Hash of config => value to add to the list and
      # `subtract:` one of values to take out of it (a value may be an Array of values; `append: {"cleanup.policy" =>
      # "compact"}` turns "delete" into "delete,compact"). The broker refuses APPEND and SUBTRACT for a config that is
      # not a list (Errors::InvalidConfig). Configs that are not named keep their value, and a config can be named in
      # only one of the four. Raises the resource's error (Errors::InvalidConfig for a config or value the broker
      # refuses, Errors::UnknownTopicOrPartition for a missing topic); the broker applies all of the resource's
      # changes or none. A broker's configs are changed on that broker. A call with `append:` is not repeated after a
      # connection failure that may have delivered it (the broker would append twice); the others are.
      def alter_configs(resource_type, resource_name, set: {}, delete: [], append: {}, subtract: {}, timeout: nil)
        check_open!
        type = CONFIG_RESOURCE_TYPES.fetch(resource_type) do
          raise ConfigError, "resource_type must be :topic or :broker (got #{resource_type.inspect})"
        end
        {set: set, append: append, subtract: subtract}.each do |name, hash|
          raise ConfigError, "#{name} must be a Hash of config => value" unless hash.is_a?(Hash)
        end
        raise ConfigError, "delete must be an Array of config names" unless delete.is_a?(Array)
        set = set.to_h {|key, value| [config_name!(key), value.to_s]}
        append = append.to_h {|key, value| [config_name!(key), config_list_value(value)]}
        subtract = subtract.to_h {|key, value| [config_name!(key), config_list_value(value)]}
        delete = delete.map {|key| config_name!(key)}.uniq
        raise ConfigError, "nothing to change: give set:, delete:, append: or subtract:" if
          set.empty? && delete.empty? && append.empty? && subtract.empty?
        named = [set.keys, delete, append.keys, subtract.keys]
        twice = named.flatten.tally.select {|_, count| count > 1}.keys
        raise ConfigError, "config named more than once in set:, delete:, append: and subtract: (#{twice.join(", ")})" unless twice.empty?

        alterable = Protocol::Messages::IncrementalAlterConfigsRequest::AlterableConfig
        configs = set.map {|key, value| alterable.new(name: key, config_operation: CONFIG_SET, value: value)} +
          delete.map {|key| alterable.new(name: key, config_operation: CONFIG_DELETE, value: nil)} +
          append.map {|key, value| alterable.new(name: key, config_operation: CONFIG_APPEND, value: value)} +
          subtract.map {|key, value| alterable.new(name: key, config_operation: CONFIG_SUBTRACT, value: value)}
        context = "IncrementalAlterConfigs #{resource_type} #{resource_name.inspect}"
        retrying(context, budget_for(timeout), idempotent: append.empty?) do |_attempt, left|
          node, name = config_target(resource_type, resource_name)
          resource = Protocol::Messages::IncrementalAlterConfigsRequest::AlterConfigsResource.new(resource_type: type,
            resource_name: name, configs: configs)
          response = @cluster.request(node, Protocol::Messages::IncrementalAlterConfigsRequest.new(resources: [resource]), timeout: left)
          result = response.responses.find {|r| r.resource_type == type && r.resource_name == name} or
            raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "#{context}: no answer")
          check_result(result, context)
        end
        nil
      end

      # The committed offsets of a group, as {TopicPartition => CommittedOffset}, sorted by topic and partition.
      # `partitions:` (TopicPartitions or ["topic", n] Arrays) limits the answer to those; without it every partition
      # the group has a committed offset for is returned. A partition without a committed offset is left out.
      # Works for active groups too. Raises Errors::GroupIdNotFound only where the broker does (most answer an empty
      # Hash for an unknown group).
      def list_group_offsets(group_id, partitions: nil, timeout: nil)
        check_open!
        validate_group!(group_id)
        wanted = partitions && group_partitions!(partitions, :partitions)
        context = "OffsetFetch #{group_id.inspect}"
        found = with_group_coordinator(group_id, context, budget_for(timeout)) do |coordinator, left|
          version = coordinator.version_for(Protocol::Messages::OffsetFetchRequest)
          response = coordinator.request(offset_fetch_request(group_id, wanted, version), version: version, timeout: left)
          topics = if version >= 8
            group = response.groups.find {|g| g.group_id == group_id}
            raise Errors.exception_for(Errors::Code::COORDINATOR_NOT_AVAILABLE, "#{context}: no answer for the group") unless group
            Errors.raise_for(group.error_code, context)
            group.topics
          else
            Errors.raise_for(response.error_code, context) if version >= 2
            response.topics
          end
          entries = topics.flat_map do |t|
            t.partitions.map {|p| [TopicPartition.new(t.name, p.partition_index), p]}
          end
          # inside the block: a coordinator error of one partition makes the lookup run again
          entries.each {|tp, p| Errors.raise_for(p.error_code, "#{context} for #{tp}")}
          entries
        end
        found.reject {|_, p| p.committed_offset < 0}.sort_by(&:first).to_h do |tp, p|
          [tp, CommittedOffset.new(offset: p.committed_offset, leader_epoch: p.committed_leader_epoch.to_i < 0 ? nil : p.committed_leader_epoch,
            metadata: p.metadata || "")]
        end
      end

      # Sets the committed offsets of a group ({TopicPartition => offset}; keys may also be ["topic", n] Arrays) and
      # returns nil. The group must be EMPTY (no consumer connected, stop them first): the commit is the one a
      # consumer outside the group protocol makes (generation -1, no member id), which the broker refuses for a
      # group with members, and the call then raises Errors::UnknownMemberId (or Errors::IllegalGeneration) with
      # a message saying so. A group that does not exist yet is created by the commit. The offsets are the next
      # offset the group will read. Other failures of a partition (Errors::UnknownTopicOrPartition,
      # Errors::OffsetMetadataTooLarge, ...) are raised after the whole request was answered, the message names every
      # partition that failed; the other partitions were committed.
      def alter_group_offsets(group_id, offsets, timeout: nil)
        check_open!
        validate_group!(group_id)
        offsets = group_offsets!(offsets)
        context = "OffsetCommit #{group_id.inspect}"
        with_group_coordinator(group_id, context, budget_for(timeout)) do |coordinator, left|
          version = coordinator.version_for(Protocol::Messages::OffsetCommitRequest)
          response = coordinator.request(offset_commit_request(group_id, offsets), version: version, timeout: left)
          failed = response.topics.flat_map do |t|
            t.partitions.reject {|p| p.error_code.zero?}.map {|p| [TopicPartition.new(t.name, p.partition_index), p.error_code]}
          end
          raise_partition_errors(failed, context, hint_codes: NOT_EMPTY_CODES,
            hint: "the group has members: stop its consumers first, offsets of an active group cannot be altered")
          missing = offsets.keys - response.topics.flat_map {|t| t.partitions.map {|p| TopicPartition.new(t.name, p.partition_index)}}
          raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "#{context}: no answer for #{missing.join(", ")}") unless missing.empty?
        end
        nil
      end

      # Deletes the committed offsets of a group for `partitions` (TopicPartitions or ["topic", n] Arrays) and returns
      # nil; the group then starts those partitions from its auto.offset.reset. Offsets of a topic the group is
      # actively subscribed to cannot be deleted: its partitions fail with Errors::GroupSubscribedToTopic (the other
      # partitions are deleted; the message names every partition that failed). Raises Errors::GroupIdNotFound for
      # an unknown group, Errors::NonEmptyGroup when the group has members and no subscription to the topic can be
      # told apart, and the broker's error for a partition (Errors::UnknownTopicOrPartition, ...).
      def delete_group_offsets(group_id, partitions, timeout: nil)
        check_open!
        validate_group!(group_id)
        wanted = group_partitions!(partitions, :partitions)
        raise ConfigError, "partitions must not be empty" if wanted.empty?
        context = "OffsetDelete #{group_id.inspect}"
        with_group_coordinator(group_id, context, budget_for(timeout)) do |coordinator, left|
          version = coordinator.version_for(Protocol::Messages::OffsetDeleteRequest)
          topics = wanted.group_by(&:topic).map do |name, list|
            Protocol::Messages::OffsetDeleteRequest::OffsetDeleteRequestTopic.new(name: name,
              partitions: list.map {|tp| Protocol::Messages::OffsetDeleteRequest::OffsetDeleteRequestPartition.new(partition_index: tp.partition)})
          end
          response = coordinator.request(Protocol::Messages::OffsetDeleteRequest.new(group_id: group_id, topics: topics),
            version: version, timeout: left)
          Errors.raise_for(response.error_code, context)
          failed = response.topics.flat_map do |t|
            t.partitions.reject {|p| p.error_code.zero?}.map {|p| [TopicPartition.new(t.name, p.partition_index), p.error_code]}
          end
          raise_partition_errors(failed, context)
          answered = response.topics.flat_map {|t| t.partitions.map {|p| TopicPartition.new(t.name, p.partition_index)}}
          missing = wanted - answered
          raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "#{context}: no answer for #{missing.join(", ")}") unless missing.empty?
        end
        nil
      end

      # Moves the committed offsets of a group on `topic` (every partition) to the start (`to: :earliest`), the end
      # (`to: :latest`) or the first record at or after a Time (`to: Time`; the end for a partition without such a
      # record). The group must be empty (see #alter_group_offsets). Returns the new offsets as
      # {TopicPartition => offset}.
      def reset_group_offsets(group_id, topic, to:, timeout: nil)
        check_open!
        budget = budget_for(timeout)
        validate_group!(group_id)
        validate_name!(topic)
        timestamp = case to
        when :earliest then Consumer::Offsets::EARLIEST
        when :latest then Consumer::Offsets::LATEST
        when Time then (to.to_r * 1000).floor
        else raise ConfigError, "to must be :earliest, :latest or a Time (got #{to.inspect})"
        end
        info = retrying("topic #{topic.inspect}", budget) do
          found = @cluster.refresh_metadata!(topics: [topic], force: true).topics[topic]
          Errors.raise_for(found.error_code, "topic #{topic.inspect}") if found
          found or raise Errors.exception_for(Errors::Code::UNKNOWN_TOPIC_OR_PARTITION, "topic #{topic.inspect} does not exist")
        end
        tps = info.partitions.map {|p| TopicPartition.new(topic, p.partition)}.sort
        offsets = Consumer::Offsets.new(@cluster, isolation_level: 0, request_timeout: @request_timeout,
          retry_backoff: @coordinator_settings.retry_backoff, retry_backoff_max: @coordinator_settings.retry_backoff_max,
          api_timeout: time_left(budget), clock: @coordinator_settings.clock, random: @coordinator_settings.random)
        begin
          found = offsets.lookup(tps.to_h {|tp| [tp, timestamp]})
          if timestamp >= 0
            ends = (missing = tps.select {|tp| found[tp].offset < 0}).empty? ? {} : offsets.lookup(missing.to_h {|tp| [tp, Consumer::Offsets::LATEST]})
            found = found.merge(ends)
          end
        ensure
          offsets.close
        end
        target = tps.to_h {|tp| [tp, found.fetch(tp).offset]}
        alter_group_offsets(group_id, target, timeout: time_left(budget))
        target
      end

      # The cluster as a broker sees it: id, controller and the live brokers (DescribeCluster, Kafka 2.8 and later; an
      # older broker raises UnsupportedVersionError). `include_authorized_operations: true` also asks which operations
      # the principal may do on the cluster (ClusterDescription#authorized_operations; nil when not asked, and nil
      # from a broker that has no authorizer to ask).
      def describe_cluster(include_authorized_operations: false, timeout: nil)
        check_open!
        raise ConfigError, "include_authorized_operations must be true or false (got #{include_authorized_operations.inspect})" unless
          [true, false].include?(include_authorized_operations)
        context = "DescribeCluster"
        response = with_controller(context, budget_for(timeout)) do |node, left|
          request = Protocol::Messages::DescribeClusterRequest.new(include_cluster_authorized_operations: include_authorized_operations)
          check_result(@cluster.request(node, request, timeout: left), context)
        end
        ClusterDescription.new(cluster_id: response.cluster_id, controller_id: response.controller_id.negative? ? nil : response.controller_id,
          brokers: response.brokers.sort_by(&:broker_id).map {|b| Broker.new(node_id: b.broker_id, host: b.host, port: b.port, rack: b.rack)},
          authorized_operations: authorized_operations(response.cluster_authorized_operations))
      end

      # The ACLs `filter` (an AclFilter, or its fields as keywords: `describe_acls(resource_type: :topic)`; no filter
      # lists every ACL) selects, as AclBinding entries sorted by resource, principal and operation. Raises Errors::SecurityDisabled when the broker has no
      # authorizer and Errors::ClusterAuthorizationFailed when the principal may not describe the cluster.
      def describe_acls(filter = nil, timeout: nil, **fields)
        check_open!
        raise ConfigError, "give an AclFilter or its fields as keywords, not both" if filter && !fields.empty?
        filter = acl_filter!(filter || AclFilter.new(**fields))
        context = "DescribeAcls"
        response = with_controller(context, budget_for(timeout)) do |node, left|
          request = Protocol::Messages::DescribeAclsRequest.new(**acl_filter_fields(filter))
          check_result(@cluster.request(node, request, timeout: left), context)
        end
        response.resources.flat_map do |resource|
          resource.acls.map do |acl|
            AclBinding.new(resource_type: acl_name(ACL_RESOURCE_TYPES, resource.resource_type), resource_name: resource.resource_name,
              pattern_type: acl_name(ACL_PATTERN_TYPES, resource.pattern_type), principal: acl.principal, host: acl.host,
              operation: acl_name(ACL_OPERATIONS, acl.operation), permission: acl_name(ACL_PERMISSIONS, acl.permission_type))
          end
        end.sort_by {|b| acl_sort_key(b)}
      end

      # Creates the ACLs `bindings` (AclBinding entries, or Hashes of their fields) and returns an AclResult per binding,
      # in the order given: the broker answers each binding on its own, so one that fails (`error` set: an invalid
      # binding, Errors::SecurityDisabled, Errors::ClusterAuthorizationFailed, ...) does not stop the others, and the
      # call raises only when it could not get an answer at all. Creating an ACL that exists is not an error, which is
      # why a lost answer is retried.
      def create_acls(bindings, timeout: nil)
        check_open!
        raise ConfigError, "bindings must be a non-empty Array of AclBinding (got #{bindings.inspect})" unless bindings.is_a?(Array) && !bindings.empty?
        bindings = bindings.map {|b| acl_binding!(b)}
        creation = Protocol::Messages::CreateAclsRequest::AclCreation
        creations = bindings.map do |b|
          creation.new(resource_type: ACL_RESOURCE_TYPES.fetch(b.resource_type), resource_name: b.resource_name,
            resource_pattern_type: ACL_PATTERN_TYPES.fetch(b.pattern_type), principal: b.principal, host: b.host,
            operation: ACL_OPERATIONS.fetch(b.operation), permission_type: ACL_PERMISSIONS.fetch(b.permission))
        end
        context = "CreateAcls"
        results = with_controller(context, budget_for(timeout)) do |node, left|
          answers = @cluster.request(node, Protocol::Messages::CreateAclsRequest.new(creations: creations), timeout: left).results
          raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "#{context}: #{answers.size} answers for #{bindings.size} bindings") unless
            answers.size == bindings.size
          raise_retriable_result(answers.zip(bindings), context)
          answers
        end
        bindings.zip(results).map {|b, r| AclResult.new(binding: b, error: acl_error(r, "#{context} #{b}"))}
      end

      # Deletes every ACL the `filters` (AclFilter entries, or Hashes of their fields) match and returns an AclDeletion
      # per filter, in the order given, with the ACLs it removed. Like #create_acls it reports errors per filter. A
      # filter that matches nothing is not an error. A lost answer is retried, in which case a filter may report fewer
      # ACLs than it removed (the first attempt removed them).
      def delete_acls(filters, timeout: nil)
        check_open!
        raise ConfigError, "filters must be a non-empty Array of AclFilter (got #{filters.inspect})" unless filters.is_a?(Array) && !filters.empty?
        filters = filters.map {|f| acl_filter!(f)}
        entries = filters.map do |f|
          Protocol::Messages::DeleteAclsRequest::DeleteAclsFilter.new(**acl_filter_fields(f))
        end
        context = "DeleteAcls"
        results = with_controller(context, budget_for(timeout)) do |node, left|
          answers = @cluster.request(node, Protocol::Messages::DeleteAclsRequest.new(filters: entries), timeout: left).filter_results
          raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "#{context}: #{answers.size} answers for #{filters.size} filters") unless
            answers.size == filters.size
          raise_retriable_result(answers.zip(filters), context)
          answers.each {|a| raise_retriable_result(a.matching_acls.map {|m| [m, a]}, context)}
          answers
        end
        filters.zip(results).map do |filter, answer|
          failed = answer.matching_acls.find {|m| !m.error_code.zero?}
          deleted = answer.matching_acls.select {|m| m.error_code.zero?}.map do |m|
            AclBinding.new(resource_type: acl_name(ACL_RESOURCE_TYPES, m.resource_type), resource_name: m.resource_name,
              pattern_type: acl_name(ACL_PATTERN_TYPES, m.pattern_type), principal: m.principal, host: m.host,
              operation: acl_name(ACL_OPERATIONS, m.operation), permission: acl_name(ACL_PERMISSIONS, m.permission_type))
          end
          error = acl_error(answer, "#{context} #{filter}") || (failed && acl_error(failed, "#{context} #{filter}: a matching ACL was not deleted"))
          AclDeletion.new(filter: filter, deleted: deleted.sort_by {|b| acl_sort_key(b)}, error: error)
        end
      end

      # Deletes the records of partitions before an offset (DeleteRecords): `offsets` is {TopicPartition => offset}
      # (keys may also be ["topic", n] Arrays); the records below `offset` go, and the partition's first offset
      # (low watermark) becomes `offset`. An offset of -1 means "up to the high watermark" (every record there is now).
      # The request goes to each partition's leader. Returns {TopicPartition => DeletedRecords}, sorted by partition,
      # without raising for a partition: `error` of an entry is Errors::OffsetOutOfRange for an offset beyond the end
      # of the partition (or below its start), Errors::UnknownTopicOrPartition, Errors::PolicyViolation (the topic
      # forbids it) and so on. Partitions whose error is retriable (a leader that moved) are sent again until the
      # budget ends, which then raises Deadline::Exceeded when no partition was answered at all, else reports the rest
      # with the last error. Not repeated after a connection failure when an offset is -1 (the high watermark may
      # have moved).
      def delete_records(offsets, timeout: nil)
        check_open!
        budget = budget_for(timeout)
        pending = record_offsets!(offsets)
        asked = pending.dup
        results = {}
        begin
          retrying("DeleteRecords", budget, idempotent: asked.values.none?(&:negative?)) do |attempt, left|
            snapshot = @cluster.refresh_metadata!(topics: pending.keys.map(&:topic).uniq, force: attempt > 1)
            by_leader = Hash.new {|h, k| h[k] = []}
            again = nil
            settle = lambda do |tp, code|
              error = Errors.exception_for(code, "DeleteRecords for #{tp}")
              if retriable_code?(code)
                again ||= error
              else
                results[tp] = DeletedRecords.new(low_watermark: nil, error: error)
                pending.delete(tp)
              end
            end
            pending.each_key do |tp|
              topic = snapshot.topics[tp.topic]
              partition = topic&.partition(tp.partition)
              if topic.nil? || topic.error_code == Errors::Code::UNKNOWN_TOPIC_OR_PARTITION
                settle.call(tp, Errors::Code::UNKNOWN_TOPIC_OR_PARTITION)
              elsif !topic.error_code.zero? then settle.call(tp, topic.error_code)
              elsif partition.nil? then settle.call(tp, Errors::Code::UNKNOWN_TOPIC_OR_PARTITION)
              elsif !partition.leader? then settle.call(tp, partition.error_code.zero? ? Errors::Code::LEADER_NOT_AVAILABLE : partition.error_code)
              else by_leader[partition.leader] << tp
              end
            end
            by_leader.each do |node, tps|
              topics = tps.group_by(&:topic).map do |name, list|
                Protocol::Messages::DeleteRecordsRequest::DeleteRecordsTopic.new(name: name, partitions: list.map do |tp|
                  Protocol::Messages::DeleteRecordsRequest::DeleteRecordsPartition.new(partition_index: tp.partition, offset: pending.fetch(tp))
                end)
              end
              request = Protocol::Messages::DeleteRecordsRequest.new(topics: topics, timeout_ms: milliseconds(left))
              answered = {}
              @cluster.request(node, request, timeout: left).topics.each do |t|
                t.partitions.each {|p| answered[TopicPartition.new(t.name, p.partition_index)] = p}
              end
              tps.each do |tp|
                answer = answered[tp]
                if answer.nil? then settle.call(tp, Errors::Code::UNKNOWN_SERVER_ERROR)
                elsif answer.error_code.zero?
                  results[tp] = DeletedRecords.new(low_watermark: answer.low_watermark, error: nil)
                  pending.delete(tp)
                else settle.call(tp, answer.error_code)
                end
              end
            end
            raise again if again
          end
        rescue Deadline::Exceeded => e
          raise if results.empty?
          pending.each_key {|tp| results[tp] = DeletedRecords.new(low_watermark: nil, error: e.cause || e)}
        end
        asked.keys.sort.to_h {|tp| [tp, results.fetch(tp)]}
      end

      # Removes members from a consumer group (LeaveGroup v3 and later, what Java's removeMembersFromConsumerGroup
      # sends; Kafka 2.4 and later), so a member that is stuck or gone for good stops holding its partitions and the
      # group rebalances. Name them by `group_instance_ids:` (static members, whose group.instance.id is in
      # `describe_group`) and/or by `member_ids:` (the member_id `describe_group` shows). Returns a MemberRemoval per
      # identifier (member ids first, in the order given): a member the group does not have is
      # `error` Errors::UnknownMemberId, a static member whose id is held by another member Errors::FencedInstanceId.
      # An unknown group is answered like that too (UnknownMemberId for every member): the broker does not say
      # GroupIdNotFound here. A group that cannot be reached is retried, a request that may have been applied is not
      # (a second try would answer UnknownMemberId for members that were removed).
      def remove_group_members(group_id, member_ids: [], group_instance_ids: [], timeout: nil)
        check_open!
        budget = budget_for(timeout)
        validate_group!(group_id)
        member_ids = identifiers!(member_ids, :member_ids)
        group_instance_ids = identifiers!(group_instance_ids, :group_instance_ids)
        raise ConfigError, "nothing to remove: give member_ids: or group_instance_ids:" if member_ids.empty? && group_instance_ids.empty?
        identity = Protocol::Messages::LeaveGroupRequest::MemberIdentity
        reason = "member removed by an admin"
        members = member_ids.map {|id| identity.new(member_id: id, group_instance_id: nil, reason: reason)} +
          group_instance_ids.map {|id| identity.new(member_id: "", group_instance_id: id, reason: reason)}
        context = "LeaveGroup #{group_id.inspect}"
        response = with_group_coordinator(group_id, context, budget, idempotent: false) do |coordinator, left|
          version = coordinator.version_for(Protocol::Messages::LeaveGroupRequest)
          raise UnsupportedVersionError, "the broker cannot remove members of a group (needs LeaveGroup v3, has v#{version})" if version < 3
          answer = coordinator.request(Protocol::Messages::LeaveGroupRequest.new(group_id: group_id, members: members), version: version, timeout: left)
          check_group(answer, context)
        end
        answers = response.members.to_h {|m| [m.group_instance_id.to_s.empty? ? [:member, m.member_id] : [:instance, m.group_instance_id], m]}
        members.map do |m|
          key = m.group_instance_id ? [:instance, m.group_instance_id] : [:member, m.member_id]
          answer = answers[key]
          error = if answer.nil? then Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "#{context}: no answer for #{key.last.inspect}")
          elsif answer.error_code.zero? then nil
          else Errors.exception_for(answer.error_code, "#{context}: #{key.first == :instance ? "group instance" : "member"} #{key.last.inspect}")
          end
          MemberRemoval.new(member_id: m.group_instance_id ? nil : m.member_id, group_instance_id: m.group_instance_id, error: error)
        end
      end

      def close
        return self if @closed
        @closed = true
        @coordinators.keys.each(&:drop_connection!)
        @cluster.close if @owns_cluster
        self
      end

      def closed? = @closed

      private

      def check_open!
        raise ReactorRequiredError, "Async::Kafka::Admin must be used inside an Async reactor" unless Async::Task.current?
        raise StateError, "the admin client is closed" if @closed
      end

      def validate_name!(name)
        return if name.is_a?(String) && TopicPartition::TOPIC_NAME.match?(name) && name != "." && name != ".."
        raise ConfigError, "invalid topic name #{name.inspect} (1-249 characters of a-z A-Z 0-9 . _ -)"
      end

      def validate_count!(what, value)
        raise ConfigError, "#{what} must be a positive Integer (got #{value.inspect})" unless value.is_a?(Integer) && value.positive?
      end

      def config_name!(key)
        name = key.to_s
        raise ConfigError, "a config name must be a non-empty String or Symbol (got #{key.inspect})" if name.empty?
        name
      end

      # [node, resource name] a config call is sent to: a topic's configs from the controller (any broker when it is
      # unknown), a broker's from that broker, which is named by its node id.
      def config_target(resource_type, resource_name)
        snapshot = @cluster.refresh_metadata!(force: true)
        if resource_type == :topic
          validate_name!(resource_name)
          [snapshot.brokers.key?(snapshot.controller_id) ? snapshot.controller_id : snapshot.brokers.keys.first, resource_name]
        else
          node = Integer(resource_name.to_s, exception: false) or
            raise ConfigError, "a broker is named by its node id (got #{resource_name.inspect})"
          [node, node.to_s]
        end
      end

      # A list config's value: a String as it is, an Array joined with commas.
      def config_list_value(value)
        value = value.map(&:to_s).join(",") if value.is_a?(Array)
        string = value.to_s
        raise ConfigError, "a value to append or subtract must not be empty (got #{value.inspect})" if string.empty?
        string
      end

      def identifiers!(list, name)
        raise ConfigError, "#{name} must be an Array of non-empty Strings (got #{list.inspect})" unless
          list.is_a?(Array) && list.all? {|id| id.is_a?(String) && !id.empty?}
        list.uniq
      end

      # {TopicPartition => offset} of delete_records, checked: keys are partitions, offsets Integers >= -1 (-1: the high watermark).
      def record_offsets!(offsets)
        raise ConfigError, "offsets must be a non-empty Hash of TopicPartition => offset (got #{offsets.inspect})" unless offsets.is_a?(Hash) && !offsets.empty?
        offsets.to_h do |tp, offset|
          raise ConfigError, "the offset of #{tp.inspect} must be an Integer of at least -1 (got #{offset.inspect})" unless offset.is_a?(Integer) && offset >= -1
          [group_partitions!([tp], :offsets).first, offset]
        end.sort.to_h
      end

      # The AclOperation names of the bits of a DescribeCluster answer (-2^31: not given).
      def authorized_operations(bits)
        return nil if bits == -2**31
        ACL_OPERATIONS.select {|_, code| bits[code] == 1}.keys
      end

      def acl_name(table, code) = table.key(code) || :unknown

      def acl_sort_key(binding)
        [ACL_RESOURCE_TYPES.fetch(binding.resource_type, 0), binding.resource_name, ACL_PATTERN_TYPES.fetch(binding.pattern_type, 0),
          binding.principal, binding.host, ACL_OPERATIONS.fetch(binding.operation, 0), ACL_PERMISSIONS.fetch(binding.permission, 0)]
      end

      def acl_symbol!(table, value, field, allowed = table.keys)
        return value if value.is_a?(Symbol) && allowed.include?(value)
        raise ConfigError, "#{field} must be one of #{allowed.map(&:inspect).join(", ")} (got #{value.inspect})"
      end

      def acl_string!(value, field, nullable:)
        return value if value.is_a?(String) && !value.empty? || nullable && value.nil?
        raise ConfigError, "#{field} must be #{nullable ? "nil or " : ""}a non-empty String (got #{value.inspect})"
      end

      def acl_filter!(filter)
        filter = AclFilter.new(**filter) if filter.is_a?(Hash)
        raise ConfigError, "a filter must be an AclFilter or a Hash of its fields (got #{filter.inspect})" unless filter.is_a?(AclFilter)
        acl_symbol!(ACL_RESOURCE_TYPES, filter.resource_type, :resource_type)
        acl_symbol!(ACL_PATTERN_TYPES, filter.pattern_type, :pattern_type)
        acl_symbol!(ACL_OPERATIONS, filter.operation, :operation)
        acl_symbol!(ACL_PERMISSIONS, filter.permission, :permission)
        [[:resource_name, filter.resource_name], [:principal, filter.principal], [:host, filter.host]].each do |field, value|
          acl_string!(value, field, nullable: true)
        end
        filter
      end

      def acl_binding!(binding)
        binding = AclBinding.new(**binding) if binding.is_a?(Hash)
        raise ConfigError, "a binding must be an AclBinding or a Hash of its fields (got #{binding.inspect})" unless binding.is_a?(AclBinding)
        acl_symbol!(ACL_RESOURCE_TYPES, binding.resource_type, :resource_type, ACL_RESOURCE_TYPES.keys - [:any])
        acl_symbol!(ACL_PATTERN_TYPES, binding.pattern_type, :pattern_type, %i[literal prefixed])
        acl_symbol!(ACL_OPERATIONS, binding.operation, :operation, ACL_OPERATIONS.keys - [:any])
        acl_symbol!(ACL_PERMISSIONS, binding.permission, :permission, %i[allow deny])
        {resource_name: binding.resource_name, principal: binding.principal, host: binding.host}.each do |field, value|
          acl_string!(value, field, nullable: false)
        end
        binding
      end

      # The request fields of a filter (DescribeAcls and the DeleteAcls filter name them alike).
      def acl_filter_fields(filter)
        {resource_type_filter: ACL_RESOURCE_TYPES.fetch(filter.resource_type), resource_name_filter: filter.resource_name,
         pattern_type_filter: ACL_PATTERN_TYPES.fetch(filter.pattern_type), principal_filter: filter.principal,
         host_filter: filter.host, operation: ACL_OPERATIONS.fetch(filter.operation),
         permission_type: ACL_PERMISSIONS.fetch(filter.permission)}
      end

      # The exception of an answer with an error_code and error_message (nil when it succeeded).
      def acl_error(answer, context)
        return nil if answer.error_code.zero?
        Errors.exception_for(answer.error_code, answer.error_message ? "#{context}: #{answer.error_message}" : context)
      end

      # Raises the first retriable error among [answer, item] pairs, so the whole (repeatable) request is sent again.
      def raise_retriable_result(pairs, context)
        pairs.each do |answer, _|
          raise acl_error(answer, context) if !answer.error_code.zero? && retriable_code?(answer.error_code)
        end
      end

      # Group errors a commit with generation -1 gets from a group that has members.
      NOT_EMPTY_CODES = [Errors::Code::UNKNOWN_MEMBER_ID, Errors::Code::ILLEGAL_GENERATION].freeze

      def group_partitions!(partitions, name)
        raise ConfigError, "#{name} must be an Array of TopicPartitions or [topic, partition] pairs (got #{partitions.inspect})" unless partitions.is_a?(Array)
        partitions.map {|tp| TopicPartition.wrap(tp)}.uniq
      rescue ArgumentError => e
        raise ConfigError, e.message
      end

      def group_offsets!(offsets)
        raise ConfigError, "offsets must be a non-empty Hash of TopicPartition => offset (got #{offsets.inspect})" unless offsets.is_a?(Hash) && !offsets.empty?
        offsets.to_h do |tp, offset|
          raise ConfigError, "the offset of #{tp.inspect} must be a non-negative Integer (got #{offset.inspect})" unless offset.is_a?(Integer) && offset >= 0
          [group_partitions!([tp], :offsets).first, offset]
        end
      end

      def offset_fetch_request(group_id, partitions, version)
        topics = partitions&.group_by(&:topic)
        if version >= 8
          list = topics&.map {|name, tps| Protocol::Messages::OffsetFetchRequest::OffsetFetchRequestTopics.new(name: name, partition_indexes: tps.map(&:partition))}
          group = Protocol::Messages::OffsetFetchRequest::OffsetFetchRequestGroup.new(group_id: group_id, topics: list)
          Protocol::Messages::OffsetFetchRequest.new(groups: [group])
        else
          list = topics&.map {|name, tps| Protocol::Messages::OffsetFetchRequest::OffsetFetchRequestTopic.new(name: name, partition_indexes: tps.map(&:partition))}
          raise UnsupportedVersionError, "the broker cannot list every committed offset of a group (needs OffsetFetch v2)" if list.nil? && version < 2
          Protocol::Messages::OffsetFetchRequest.new(group_id: group_id, topics: list)
        end
      end

      def offset_commit_request(group_id, offsets)
        topics = offsets.group_by {|tp, _| tp.topic}.map do |name, entries|
          partitions = entries.map do |tp, offset|
            Protocol::Messages::OffsetCommitRequest::OffsetCommitRequestPartition.new(partition_index: tp.partition,
              committed_offset: offset, committed_leader_epoch: -1, committed_metadata: nil)
          end
          Protocol::Messages::OffsetCommitRequest::OffsetCommitRequestTopic.new(name: name, partitions: partitions)
        end
        Protocol::Messages::OffsetCommitRequest.new(group_id: group_id, generation_id_or_member_epoch: -1, member_id: "",
          group_instance_id: nil, topics: topics)
      end

      # Raises for [[tp, code], ...] (a request that went to many partitions at once), naming every failed partition in
      # the message. The first error that is not retriable wins, so a partition the caller has to act on surfaces at
      # once; when every failure is retriable the first one is raised and the retry budget sends the whole request
      # again (these requests are idempotent: partitions that were applied are applied again with the same result).
      def raise_partition_errors(failed, context, hint_codes: [], hint: nil)
        return if failed.empty?
        first = failed.find {|_, code| !retriable_code?(code)} || failed.first
        names = failed.map {|tp, code| "#{tp} (#{Errors.for_code(code).name})"}.join(", ")
        reason = "#{context}: failed for #{names}"
        reason += ": #{hint}" if hint && hint_codes.include?(first[1])
        raise Errors.exception_for(first[1], reason)
      end

      def validate_group!(group_id)
        raise ConfigError, "group_id must be a non-empty String (got #{group_id.inspect})" unless group_id.is_a?(String) && !group_id.empty?
      end

      # The group as ConsumerGroupDescribe sees it, or nil when the coordinator has no such group of the new protocol
      # (or does not speak the API).
      def consumer_group_described(coordinator, group_id, left)
        version = begin
          coordinator.version_for(Protocol::Messages::ConsumerGroupDescribeRequest)
        rescue UnsupportedVersionError
          return nil
        end
        message = Protocol::Messages::ConsumerGroupDescribeRequest.new(group_ids: [group_id], include_authorized_operations: false)
        group = coordinator.request(message, version: version, timeout: left).groups.find {|g| g.group_id == group_id}
        return nil if group.nil? || [Errors::Code::GROUP_ID_NOT_FOUND, Errors::Code::UNSUPPORTED_VERSION].include?(group.error_code)
        check_group(group, "ConsumerGroupDescribe #{group_id.inspect}")
      end

      def consumer_group_description(group)
        partitions = lambda do |assignment|
          assignment.topic_partitions.flat_map {|t| t.partitions.map {|p| TopicPartition.new(topic: t.topic_name, partition: p)}}
            .sort_by {|tp| [tp.topic, tp.partition]}
        end
        members = group.members.map do |m|
          GroupMember.new(member_id: m.member_id, group_instance_id: m.instance_id, client_id: m.client_id,
            client_host: m.client_host, assignment: partitions.call(m.assignment), member_epoch: m.member_epoch,
            target_assignment: partitions.call(m.target_assignment), rack_id: m.rack_id,
            subscribed_topics: m.subscribed_topic_names.sort,
            subscribed_topic_regex: (m.subscribed_topic_regex.nil? || m.subscribed_topic_regex.empty?) ? nil : m.subscribed_topic_regex,
            classic_member: {0 => true, 1 => false}[m.member_type])
        end
        GroupDescription.new(group_id: group.group_id, state: group.group_state, protocol_type: "consumer",
          protocol: group.assignor_name, members: members, group_protocol: :consumer, group_epoch: group.group_epoch,
          assignment_epoch: group.assignment_epoch)
      end

      def group_member(member, protocol_type)
        assignment = if protocol_type == "consumer"
          begin
            Protocol::ConsumerProtocol.decode_assignment(member.member_assignment).partitions.map {|t, p| TopicPartition.new(topic: t, partition: p)}
          rescue Protocol::DecodeError
            nil
          end
        end
        GroupMember.new(member_id: member.member_id, group_instance_id: member.group_instance_id,
          client_id: member.client_id, client_host: member.client_host, assignment: assignment)
      end

      # Raises the exception for the error of one group's result (the coordinator is forgotten when it moved).
      def check_group(result, context)
        message = result.respond_to?(:error_message) && result.error_message
        context = "#{context}: #{message}" if message && !result.error_code.zero?
        Errors.raise_for(result.error_code, context)
        result
      end

      # Runs the block (given the coordinator and the seconds one request may take) with the looked-up coordinator of
      # the group, retrying within `budget` like `retrying`; when the coordinator is not ready or has moved it is looked
      # up again for the next attempt.
      #
      # The coordinator (and its private connections, which the cluster keys by owner) lives for one call only: a
      # coordinator kept per group would hold a socket for every group ever inspected until #close, which is unbounded
      # when a script walks the result of #list_groups. `@coordinators` tracks the ones in use so #close can drop them.
      def with_group_coordinator(group_id, what, budget, idempotent: true)
        coordinator = Consumer::Group::Coordinator.new(cluster: @cluster, group_id: group_id, settings: @coordinator_settings)
        @coordinators[coordinator] = true
        on_retry = ->(error, _attempt, _delay) {coordinator.error_seen(error.code) if error.is_a?(KafkaError)}
        retrying(what, budget, idempotent: idempotent, on_retry: on_retry) do |_attempt, left|
          coordinator.ensure!(deadline: left)
          yield coordinator, left
        end
      ensure
        @coordinators.delete(coordinator)
        coordinator&.drop_connection!
      end

      # Raises the Errors:: exception of a per-topic result, with the broker's own message when it sent one.
      def check_result(result, context)
        context = "#{context}: #{result.error_message}" if result.error_message && !result.error_code.zero?
        Errors.raise_for(result.error_code, context)
        result
      end

      # DeleteTopics v6+ names topics in `topics` (DeleteTopicState); v1-v5 use `topic_names`, and the generated
      # request refuses the field that does not belong to the version, so build it for the negotiated one.
      def delete_topics_request(name, version, timeout_ms)
        if version >= 6
          state = Protocol::Messages::DeleteTopicsRequest::DeleteTopicState.new(name: name)
          Protocol::Messages::DeleteTopicsRequest.new(topics: [state], timeout_ms: timeout_ms)
        else
          Protocol::Messages::DeleteTopicsRequest.new(topic_names: [name], timeout_ms: timeout_ms)
        end
      end

      # Sends to the controller (any broker when the metadata does not name one we know): the block gets the node and
      # the seconds one request may take, and checks the answer for its resource (`check_result`), so NOT_CONTROLLER
      # and every other retriable answer retries (`retrying`). The metadata is refreshed before every attempt but the
      # first, so a moved controller is found; a controller that cannot be reached is retried the same way.
      def with_controller(what, budget, idempotent: true)
        retrying(what, budget, idempotent: idempotent) do |attempt, left|
          snapshot = @cluster.refresh_metadata!(force: attempt > 1)
          node = snapshot.brokers.key?(snapshot.controller_id) ? snapshot.controller_id : snapshot.brokers.keys.first
          yield node, left
        end
      end

      # The retry budget of a call: `timeout:` seconds (default api_timeout) from now.
      def budget_for(timeout)
        unless timeout.nil? || timeout.is_a?(Numeric) && timeout.positive?
          raise ConfigError, "timeout must be a positive number of seconds (got #{timeout.inspect})"
        end
        seconds = timeout || @api_timeout
        Budget.new(seconds, @coordinator_settings.clock.call + seconds)
      end

      # Seconds left of the budget (never zero: a timeout of 0 would mean "no limit" to some callees).
      def time_left(budget) = [budget.deadline - @coordinator_settings.clock.call, 0.001].max

      def milliseconds(seconds) = [(seconds * 1000).to_i, 1].max

      # Runs the block until it returns, repeating it while it fails with something worth repeating (`retriable_error?`)
      # with the admin's jittered exponential backoff (retry_backoff up to retry_backoff_max), for as long as `budget`
      # lasts. The block gets (attempt, left): the 1-based attempt number and the seconds one request may take (the
      # request_timeout, or what is left of the budget when that is less, so a call never outlives its budget by a
      # whole request). `idempotent: false` repeats a request that may have been applied (a connection failed after the
      # send) never. `on_retry` is called as (error, attempt, delay) before each pause. An error that is not retried is
      # raised as it is; when the budget is spent (an attempt in flight is cut off at that moment) Deadline::Exceeded is raised
      # with the last error as its cause.
      def retrying(what, budget, idempotent: true, on_retry: nil, &block)
        clock = @coordinator_settings.clock
        classify = ->(error, _attempt) {retriable_error?(error, idempotent) ? :retry : :raise}
        exhausted = lambda do |last_error|
          reason = last_error ? " (last error: #{last_error.class}: #{last_error.message})" : ""
          raise Deadline::Exceeded.new("#{what} did not complete within #{budget.seconds}s#{reason}"), cause: last_error
        end
        Retry.until_deadline(budget.deadline, backoff: @backoff, classify: classify, timeout: exhausted, on_retry: on_retry,
          clock: clock) do |attempt, last_error|
          # The whole attempt (metadata, dial, request) is cut off when the budget ends, whatever the transport's own
          # timeouts (request_timeout plus its overhead) would allow; the loop then reports the budget as spent.
          Deadline.within(time_left(budget), "#{what} did not complete within #{budget.seconds}s") do
            block.call(attempt, [@request_timeout, time_left(budget)].min)
          end
        rescue Deadline::Exceeded => cut
          raise Retry::Again.new(last_error || cut)
        end
      end

      # Whether a call tries again after `error`: the broker's retriable answers (the error table's flag, minus
      # NOT_RETRIED), and connection failures, a request that may have been applied only when `idempotent`.
      def retriable_error?(error, idempotent)
        case error
        when KafkaError then retriable_code?(error.code)
        when SecurityProtocolMismatchError then false # a configuration mistake, the same on every attempt
        when ConnectionError then idempotent || error.safe_to_resend?
        when NoBrokerAvailableError then true
        else false
        end
      end

      def retriable_code?(code) = Errors.for_code(code).retriable? && !NOT_RETRIED.include?(code)

      def wait_for_metadata(name)
        clock = @cluster.runtime.clock
        deadline = clock.call + @metadata_wait
        backoff = Retry::Backoff.new(initial: 0.1, maximum: 1.0)
        classify = lambda do |error, _attempt|
          (error.is_a?(ConnectionError) && !error.is_a?(SecurityProtocolMismatchError)) || error.is_a?(NoBrokerAvailableError) ? :retry : :raise
        end
        Retry.until_deadline(deadline, backoff: backoff, classify: classify, clock: clock,
          timeout: ->(last_error) {last_error || Deadline::Exceeded.new("topic #{name.inspect} did not show up in the metadata within #{@metadata_wait}s")}) do
          info = @cluster.refresh_metadata!(topics: [name], force: true).topics[name]
          raise Retry::Again unless yield(info)
        end
      end
    end
  end
end
