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
    # that are safe to repeat: the reads, `alter_configs`, `alter_group_offsets`, `delete_group_offsets` and
    # `reset_group_offsets`; `create_topic`, `delete_topic`, `create_partitions` and `delete_group` raise instead.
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
      CONFIG_SET = 0
      CONFIG_DELETE = 1

      # One committed offset of `list_group_offsets`: `offset` is the next offset the group will read, `leader_epoch`
      # the epoch of the leader when it was committed (nil when none was recorded), `metadata` the string committed
      # with it ("" when none).
      CommittedOffset = Data.define(:offset, :leader_epoch, :metadata)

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
      # configs that are not named keep their value. Raises the resource's error (Errors::InvalidConfig for a
      # config or value the broker refuses, Errors::UnknownTopicOrPartition for a missing topic); the broker applies
      # all of the resource's changes or none. A broker's configs are changed on that broker.
      def alter_configs(resource_type, resource_name, set: {}, delete: [], timeout: nil)
        check_open!
        type = CONFIG_RESOURCE_TYPES.fetch(resource_type) do
          raise ConfigError, "resource_type must be :topic or :broker (got #{resource_type.inspect})"
        end
        raise ConfigError, "set must be a Hash of config => value" unless set.is_a?(Hash)
        raise ConfigError, "delete must be an Array of config names" unless delete.is_a?(Array)
        set = set.to_h {|key, value| [config_name!(key), value.to_s]}
        delete = delete.map {|key| config_name!(key)}.uniq
        raise ConfigError, "nothing to change: give set: or delete:" if set.empty? && delete.empty?
        both = set.keys & delete
        raise ConfigError, "config named in both set: and delete: (#{both.join(", ")})" unless both.empty?

        alterable = Protocol::Messages::IncrementalAlterConfigsRequest::AlterableConfig
        configs = set.map {|key, value| alterable.new(name: key, config_operation: CONFIG_SET, value: value)} +
          delete.map {|key| alterable.new(name: key, config_operation: CONFIG_DELETE, value: nil)}
        context = "IncrementalAlterConfigs #{resource_type} #{resource_name.inspect}"
        retrying(context, budget_for(timeout)) do |_attempt, left|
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
        classify = ->(error, _attempt) {error.is_a?(ConnectionError) || error.is_a?(NoBrokerAvailableError) ? :retry : :raise}
        Retry.until_deadline(deadline, backoff: backoff, classify: classify, clock: clock,
          timeout: ->(last_error) {last_error || Deadline::Exceeded.new("topic #{name.inspect} did not show up in the metadata within #{@metadata_wait}s")}) do
          info = @cluster.refresh_metadata!(topics: [name], force: true).topics[name]
          raise Retry::Again unless yield(info)
        end
      end
    end
  end
end
