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
    # controller; when a broker answers NOT_CONTROLLER (or the controller cannot be reached) the metadata is refreshed and the
    # request sent again, up to five attempts with a growing pause.
    # Group requests go to the group's coordinator (FindCoordinator, looked up again when it moves), `list_groups`
    # asks every broker.
    class Admin
      include ClientLifecycle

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
      # A coordinator can stay unusable for seconds on a fresh cluster (the first FindCoordinator creates
      # __consumer_offsets; its leader then answers NOT_COORDINATOR / COORDINATOR_LOAD_IN_PROGRESS until it is
      # elected and loaded), so the lookups are repeated for several seconds with the default backoff.
      GROUP_ATTEMPTS = 8

      # The options of an Admin (docs/OPTIONS.md lists them). The Cluster's own options (connect_timeout:,
      # security_protocol:, ...) are accepted as well and passed on to the Cluster the admin creates.
      OPTIONS = Options::Schema.new("Admin").tap do |schema|
        schema.option :client_id, default: "async-kafka-admin", unit: "string", java: "client.id",
          doc: "sent to the brokers in every request"
        schema.import Options::COMMON, :request_timeout, :retry_backoff, :retry_backoff_max, :metadata_wait, :clock,
          :random, :logger, :instrumentation
        schema.amend :request_timeout, doc: "how long the broker may take to carry out one request"
        schema.amend :retry_backoff, doc: "first delay before the coordinator of a group is looked up again " \
          "(jittered, exponential up to retry_backoff_max)"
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
      # metadata_wait::    seconds `create_topic`, `delete_topic` and `create_partitions` wait for the change to show in the metadata
      #                    (default 30); the call fails with the topic's own error when it does not
      def initialize(bootstrap_servers: nil, cluster: nil, **options)
        resolved = setup_cluster!("Admin", OPTIONS, bootstrap_servers: bootstrap_servers, cluster: cluster,
          options: options, forward: %i[client_id clock random logger instrumentation])
        @request_timeout = resolved[:request_timeout]
        @request_timeout_ms = (@request_timeout * 1000).to_i
        @metadata_wait = resolved[:metadata_wait]
        @coordinator_settings = CoordinatorSettings.new(resolved[:logger], resolved[:retry_backoff],
          resolved[:retry_backoff_max], resolved[:clock], resolved[:random])
        @closed = false
        @coordinators = {}
      end

      # Creates a topic and returns nil once it shows in the metadata. Raises Errors::TopicAlreadyExists when it
      # exists, unless `if_not_exists: true`. `config` is a Hash of topic configs ({"retention.ms" => 86_400_000}).
      def create_topic(name, partitions: 1, replication_factor: 1, config: {}, if_not_exists: false)
        check_open!
        validate_name!(name)
        validate_count!(:partitions, partitions)
        validate_count!(:replication_factor, replication_factor)
        raise ConfigError, "config must be a Hash of topic configs" unless config.is_a?(Hash)

        configs = config.map do |key, value|
          Protocol::Messages::CreateTopicsRequest::CreatableTopicConfig.new(name: key.to_s, value: value.to_s)
        end
        topic = Protocol::Messages::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions,
          replication_factor: replication_factor, configs: configs)
        request = -> {Protocol::Messages::CreateTopicsRequest.new(topics: [topic], timeout_ms: @request_timeout_ms)}
        begin
          check_result(with_controller {|node| @cluster.request(node, request.call)}.topics.first, "CreateTopics #{name.inspect}")
        rescue Errors::TopicAlreadyExists
          raise unless if_not_exists
        end
        wait_for_metadata(name) {|info| info&.partitions&.any?}
        nil
      end

      # Every topic of the cluster, internal ones included, sorted by name.
      def topics
        check_open!
        @cluster.refresh_metadata!(force: true).topics.values.sort_by(&:name).map do |info|
          TopicInfo.new(name: info.name, partitions: info.partitions.size, internal: info.is_internal ? true : false)
        end
      end

      # Deletes a topic and returns nil once it is gone from the metadata. Raises Errors::UnknownTopicOrPartition
      # when it does not exist.
      def delete_topic(name)
        check_open!
        validate_name!(name)
        response = with_controller do |node|
          @cluster.request(node, delete_topics_request(name, @cluster.connection(node).version_for(Protocol::Messages::DeleteTopicsRequest)))
        end
        check_result(response.responses.first, "DeleteTopics #{name.inspect}")
        wait_for_metadata(name) {|info| info.nil? || info.error_code == Errors::Code::UNKNOWN_TOPIC_OR_PARTITION}
        nil
      end

      # Every consumer group of the cluster (asks every broker and merges, so a group shows once), sorted by id.
      # `states:` (e.g. ["Stable"]) lists only groups in those states; brokers older than ListGroups v4 cannot
      # filter and raise UnsupportedVersionError for it. A broker that cannot answer (down, still loading its groups)
      # fails the call with its error: the list would otherwise be silently incomplete.
      def list_groups(states: nil)
        check_open!
        states = Array(states).map(&:to_s)
        snapshot = @cluster.refresh_metadata!(force: true)
        listed = snapshot.brokers.keys.flat_map do |node|
          version = @cluster.connection(node).version_for(Protocol::Messages::ListGroupsRequest)
          raise UnsupportedVersionError, "the broker does not support filtering ListGroups by state (needs v4, has v#{version})" if
            !states.empty? && version < 4
          message = Protocol::Messages::ListGroupsRequest.new(states_filter: states)
          response = @cluster.request(node, message, version: version, timeout: @request_timeout)
          Errors.raise_for(response.error_code, "ListGroups on node #{node}")
          response.groups
        end
        listed.uniq(&:group_id).sort_by(&:group_id).map do |group|
          GroupInfo.new(group_id: group.group_id, protocol_type: group.protocol_type, state: group.group_state)
        end
      end

      # Describes one consumer group, asking its coordinator. Raises Errors::GroupIdNotFound for a group the
      # coordinator does not know (it reports those as state "Dead"). A group on the new protocol of KIP-848
      # (`group_protocol: :consumer`) is Dead to DescribeGroups on Kafka 4.0, so the call then asks ConsumerGroupDescribe
      # and returns that group with the extra fields of GroupDescription and GroupMember (see docs/admin.md).
      def describe_group(group_id)
        check_open!
        validate_group!(group_id)
        described = with_group_coordinator(group_id) do |coordinator|
          version = coordinator.version_for(Protocol::Messages::DescribeGroupsRequest)
          message = Protocol::Messages::DescribeGroupsRequest.new(groups: [group_id])
          group = coordinator.request(message, version: version, timeout: @request_timeout).groups.find {|g| g.group_id == group_id}
          raise Errors.exception_for(Errors::Code::COORDINATOR_NOT_AVAILABLE, "DescribeGroups #{group_id.inspect}: no answer for the group") unless group
          check_group(group, "DescribeGroups #{group_id.inspect}")
          group.group_state == "Dead" ? (consumer_group_described(coordinator, group_id) || group) : group
        end
        return consumer_group_description(described) if described.is_a?(Protocol::Messages::ConsumerGroupDescribeResponse::DescribedGroup)
        raise Errors.exception_for(Errors::Code::GROUP_ID_NOT_FOUND, "DescribeGroups #{group_id.inspect}: the group is Dead") if
          described.group_state == "Dead"
        GroupDescription.new(group_id: group_id, state: described.group_state, protocol_type: described.protocol_type,
          protocol: described.protocol_data, members: described.members.map {|m| group_member(m, described.protocol_type)})
      end

      # Deletes a group and returns nil. Raises Errors::NonEmptyGroup while it has members and
      # Errors::GroupIdNotFound when it does not exist.
      def delete_group(group_id)
        check_open!
        validate_group!(group_id)
        with_group_coordinator(group_id) do |coordinator|
          version = coordinator.version_for(Protocol::Messages::DeleteGroupsRequest)
          message = Protocol::Messages::DeleteGroupsRequest.new(groups_names: [group_id])
          result = coordinator.request(message, version: version, timeout: @request_timeout).results.find {|r| r.group_id == group_id}
          raise Errors.exception_for(Errors::Code::COORDINATOR_NOT_AVAILABLE, "DeleteGroups #{group_id.inspect}: no answer for the group") unless result
          check_group(result, "DeleteGroups #{group_id.inspect}")
        end
        nil
      end

      # The configs of a topic (`:topic`, name) or a broker (`:broker`, node id), as ConfigEntry objects sorted by
      # name, default and sensitive ones included (their `value` is nil for the latter). `keys:` limits the answer
      # to those configs. A broker's configs are read from that broker.
      def describe_configs(resource_type, resource_name, keys: nil)
        check_open!
        type = CONFIG_RESOURCE_TYPES.fetch(resource_type) do
          raise ConfigError, "resource_type must be :topic or :broker (got #{resource_type.inspect})"
        end
        raise ConfigError, "keys must be an Array of config names" unless keys.nil? || keys.is_a?(Array)
        node, name = config_target(resource_type, resource_name)
        version = @cluster.connection(node).version_for(Protocol::Messages::DescribeConfigsRequest)
        resource = Protocol::Messages::DescribeConfigsRequest::DescribeConfigsResource.new(resource_type: type,
          resource_name: name, configuration_keys: keys&.map(&:to_s))
        response = @cluster.request(node, Protocol::Messages::DescribeConfigsRequest.new(resources: [resource]),
          version: version, timeout: @request_timeout)
        result = response.results.first or
          raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "DescribeConfigs #{resource_type} #{name.inspect}: no answer")
        check_result(result, "DescribeConfigs #{resource_type} #{name.inspect}")
        result.configs.sort_by(&:name).map do |c|
          ConfigEntry.new(name: c.name, value: c.value, source: CONFIG_SOURCES.fetch(c.config_source, :unknown),
            read_only: c.read_only, sensitive: c.is_sensitive)
        end
      end

      # Raises the topic's error (Errors::InvalidPartitions when `count` is not above the current number,
      # Errors::UnknownTopicOrPartition for a missing topic) and returns nil once the metadata shows the new count.
      # `count` is the NEW TOTAL number of partitions (a topic can only grow). With `validate_only: true` the broker
      # checks the request without changing anything and the call returns right after its answer.
      def create_partitions(topic, count, validate_only: false)
        check_open!
        validate_name!(topic)
        validate_count!(:count, count)
        raise ConfigError, "validate_only must be true or false (got #{validate_only.inspect})" unless [true, false].include?(validate_only)

        request = -> {
          entry = Protocol::Messages::CreatePartitionsRequest::CreatePartitionsTopic.new(name: topic, count: count, assignments: nil)
          Protocol::Messages::CreatePartitionsRequest.new(topics: [entry], timeout_ms: @request_timeout_ms, validate_only: validate_only)
        }
        result = with_controller {|node| @cluster.request(node, request.call, timeout: @request_timeout)}.results.find {|r| r.name == topic}
        raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "CreatePartitions #{topic.inspect}: no answer for the topic") unless result
        check_result(result, "CreatePartitions #{topic.inspect}")
        wait_for_metadata(topic) {|info| info&.partitions && info.partitions.size >= count} unless validate_only
        nil
      end

      # Changes configs of a topic (`:topic`, name) or a broker (`:broker`, node id) and returns nil. `set:` is a Hash
      # of config => value (values are sent as strings), `delete:` an Array of configs to revert to their defaults;
      # configs that are not named keep their value. Raises the resource's error (Errors::InvalidConfig for a
      # config or value the broker refuses, Errors::UnknownTopicOrPartition for a missing topic); the broker applies
      # all of the resource's changes or none. A broker's configs are changed on that broker.
      def alter_configs(resource_type, resource_name, set: {}, delete: [])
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

        node, name = config_target(resource_type, resource_name)
        alterable = Protocol::Messages::IncrementalAlterConfigsRequest::AlterableConfig
        configs = set.map {|key, value| alterable.new(name: key, config_operation: CONFIG_SET, value: value)} +
          delete.map {|key| alterable.new(name: key, config_operation: CONFIG_DELETE, value: nil)}
        resource = Protocol::Messages::IncrementalAlterConfigsRequest::AlterConfigsResource.new(resource_type: type,
          resource_name: name, configs: configs)
        response = @cluster.request(node, Protocol::Messages::IncrementalAlterConfigsRequest.new(resources: [resource]),
          timeout: @request_timeout)
        result = response.responses.find {|r| r.resource_type == type && r.resource_name == name} or
          raise Errors.exception_for(Errors::Code::UNKNOWN_SERVER_ERROR, "IncrementalAlterConfigs #{resource_type} #{name.inspect}: no answer")
        check_result(result, "IncrementalAlterConfigs #{resource_type} #{name.inspect}")
        nil
      end

      # The committed offsets of a group, as {TopicPartition => CommittedOffset}, sorted by topic and partition.
      # `partitions:` (TopicPartitions or ["topic", n] Arrays) limits the answer to those; without it every partition
      # the group has a committed offset for is returned. A partition without a committed offset is left out.
      # Works for active groups too. Raises Errors::GroupIdNotFound only where the broker does (most answer an empty
      # Hash for an unknown group).
      def list_group_offsets(group_id, partitions: nil)
        check_open!
        validate_group!(group_id)
        wanted = partitions && group_partitions!(partitions, :partitions)
        context = "OffsetFetch #{group_id.inspect}"
        found = with_group_coordinator(group_id) do |coordinator|
          version = coordinator.version_for(Protocol::Messages::OffsetFetchRequest)
          response = coordinator.request(offset_fetch_request(group_id, wanted, version), version: version, timeout: @request_timeout)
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
      def alter_group_offsets(group_id, offsets)
        check_open!
        validate_group!(group_id)
        offsets = group_offsets!(offsets)
        context = "OffsetCommit #{group_id.inspect}"
        with_group_coordinator(group_id) do |coordinator|
          version = coordinator.version_for(Protocol::Messages::OffsetCommitRequest)
          response = coordinator.request(offset_commit_request(group_id, offsets), version: version, timeout: @request_timeout)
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
      def delete_group_offsets(group_id, partitions)
        check_open!
        validate_group!(group_id)
        wanted = group_partitions!(partitions, :partitions)
        raise ConfigError, "partitions must not be empty" if wanted.empty?
        context = "OffsetDelete #{group_id.inspect}"
        with_group_coordinator(group_id) do |coordinator|
          version = coordinator.version_for(Protocol::Messages::OffsetDeleteRequest)
          topics = wanted.group_by(&:topic).map do |name, list|
            Protocol::Messages::OffsetDeleteRequest::OffsetDeleteRequestTopic.new(name: name,
              partitions: list.map {|tp| Protocol::Messages::OffsetDeleteRequest::OffsetDeleteRequestPartition.new(partition_index: tp.partition)})
          end
          response = coordinator.request(Protocol::Messages::OffsetDeleteRequest.new(group_id: group_id, topics: topics),
            version: version, timeout: @request_timeout)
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
      def reset_group_offsets(group_id, topic, to:)
        check_open!
        validate_group!(group_id)
        validate_name!(topic)
        timestamp = case to
        when :earliest then Consumer::Offsets::EARLIEST
        when :latest then Consumer::Offsets::LATEST
        when Time then (to.to_r * 1000).floor
        else raise ConfigError, "to must be :earliest, :latest or a Time (got #{to.inspect})"
        end
        info = @cluster.refresh_metadata!(topics: [topic], force: true).topics[topic]
        Errors.raise_for(info.error_code, "topic #{topic.inspect}") if info
        raise Errors.exception_for(Errors::Code::UNKNOWN_TOPIC_OR_PARTITION, "topic #{topic.inspect} does not exist") unless info
        tps = info.partitions.map {|p| TopicPartition.new(topic, p.partition)}.sort
        offsets = Consumer::Offsets.new(@cluster, isolation_level: 0, request_timeout: @request_timeout,
          retry_backoff: @coordinator_settings.retry_backoff, retry_backoff_max: @coordinator_settings.retry_backoff_max,
          api_timeout: @request_timeout, clock: @coordinator_settings.clock, random: @coordinator_settings.random)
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
        alter_group_offsets(group_id, target)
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

      # Raises for [[tp, code], ...]: a coordinator error as it is (the caller looks the coordinator up again),
      # else the first error with every failed partition named in the message.
      def raise_partition_errors(failed, context, hint_codes: [], hint: nil)
        return if failed.empty?
        first = failed.find {|_, code| COORDINATOR_TROUBLE.include?(code)} || failed.first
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
      def consumer_group_described(coordinator, group_id)
        version = begin
          coordinator.version_for(Protocol::Messages::ConsumerGroupDescribeRequest)
        rescue UnsupportedVersionError
          return nil
        end
        message = Protocol::Messages::ConsumerGroupDescribeRequest.new(group_ids: [group_id], include_authorized_operations: false)
        group = coordinator.request(message, version: version, timeout: @request_timeout).groups.find {|g| g.group_id == group_id}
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

      # Runs the block with the (looked-up) coordinator of the group. When the coordinator is not ready or has moved
      # the lookup is repeated and the block run again, up to GROUP_ATTEMPTS times, with an exponential backoff
      # (retry_backoff doubling up to retry_backoff_max).
      #
      # The coordinator (and its private connections, which the cluster keys by owner) lives for one call only: a
      # coordinator kept per group would hold a socket for every group ever inspected until #close, which is unbounded
      # when a script walks the result of #list_groups. `@coordinators` tracks the ones in use so #close can drop them.
      def with_group_coordinator(group_id)
        coordinator = Consumer::Group::Coordinator.new(cluster: @cluster, group_id: group_id, settings: @coordinator_settings)
        @coordinators[coordinator] = true
        attempts = 0
        begin
          attempts += 1
          coordinator.ensure!(deadline: @request_timeout)
          yield coordinator
        rescue KafkaError => e
          raise unless COORDINATOR_TROUBLE.include?(e.code) && attempts < GROUP_ATTEMPTS
          coordinator.error_seen(e.code)
          sleep([@coordinator_settings.retry_backoff * (2**(attempts - 1)), @coordinator_settings.retry_backoff_max].min)
          retry
        ensure
          @coordinators.delete(coordinator)
          coordinator.drop_connection!
        end
      end

      # Raises the Errors:: exception of a per-topic result, with the broker's own message when it sent one.
      def check_result(result, context)
        context = "#{context}: #{result.error_message}" if result.error_message && !result.error_code.zero?
        Errors.raise_for(result.error_code, context)
        result
      end

      # Sends to the controller (any broker when the metadata does not name one we know); on NOT_CONTROLLER the
      # metadata is refreshed and the request goes once more to the new controller.
      # DeleteTopics v6+ names topics in `topics` (DeleteTopicState); v1-v5 use `topic_names`, and the generated
      # request refuses the field that does not belong to the version, so build it for the negotiated one.
      def delete_topics_request(name, version)
        if version >= 6
          state = Protocol::Messages::DeleteTopicsRequest::DeleteTopicState.new(name: name)
          Protocol::Messages::DeleteTopicsRequest.new(topics: [state], timeout_ms: @request_timeout_ms)
        else
          Protocol::Messages::DeleteTopicsRequest.new(topic_names: [name], timeout_ms: @request_timeout_ms)
        end
      end

      CONTROLLER_ATTEMPTS = 5

      def with_controller
        attempts = 0
        begin
          attempts += 1
          snapshot = @cluster.refresh_metadata!(force: attempts > 1)
          node = snapshot.brokers.key?(snapshot.controller_id) ? snapshot.controller_id : snapshot.brokers.keys.first
          response = yield node
          results = [:topics, :results, :responses].filter_map {|field| response.public_send(field) if response.respond_to?(field)}.first
          raise Errors.exception_for(Errors::Code::NOT_CONTROLLER, "node #{node}") if
            results.any? {|r| r.error_code == Errors::Code::NOT_CONTROLLER}
          response
        rescue Errors::NotController, ConnectionError => e
          # A controller election takes longer than one metadata round: retry with a growing pause, and also when the
          # controller could not be reached at all (nothing was sent, so resending is safe).
          raise if attempts >= CONTROLLER_ATTEMPTS || e.is_a?(ConnectionError) && !e.safe_to_resend?
          sleep([0.1 * (2**(attempts - 1)), 1.0].min)
          retry
        end
      end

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
