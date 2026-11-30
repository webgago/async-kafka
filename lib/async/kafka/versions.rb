# frozen_string_literal: true

require_relative "errors"
require_relative "protocol"

module Async
  module Kafka
    # What this client speaks: the generated classes' VALID_VERSIONS capped by the preferred maxima below.
    # This table is the one place to change when a newer version of an API becomes worth using.
    module ClientVersions
      #
      # Fetch 13 is the first version that names topics by id (KIP-516). Produce is not changed here: in the 4.0.0
      # schemas it ends at v12 (v12 is for transaction protocol v2) and still names topics (topic ids in Produce arrive
      # with v13, Kafka 4.1).
      PREFERRED_MAX = {
        "Metadata" => 12, "Produce" => 12, "Fetch" => 13, "ListOffsets" => 7, "OffsetForLeaderEpoch" => 4, "OffsetCommit" => 9,
        "OffsetFetch" => 9, "FindCoordinator" => 4, "JoinGroup" => 7, "SyncGroup" => 5, "Heartbeat" => 4,
        "LeaveGroup" => 5, "InitProducerId" => 4, "SaslHandshake" => 1, "SaslAuthenticate" => 2,
        "CreateTopics" => 5, "DeleteTopics" => 6, "DescribeConfigs" => 4, "ApiVersions" => 3,
        # Admin group operations: the newest version that adds something the admin API returns (DescribeGroups v5
        # is the first flexible one, v6 only adds a group-level error message; ListGroups v5 only adds the
        # types_filter of the new consumer-group protocol, which 4.0 brokers do not need here; DeleteGroups has v2).
        "DescribeGroups" => 5, "ListGroups" => 4, "DeleteGroups" => 2,
        # Admin partitions and configs: the newest generated version of each (CreatePartitions v3 only adds the
        # authorization error of a topic the principal may not alter, IncrementalAlterConfigs v1 is the flexible one).
        "CreatePartitions" => 3, "IncrementalAlterConfigs" => 1,
        # Group offsets: OffsetDelete has one version.
        "OffsetDelete" => 0,
        # Admin cluster, ACLs and records: DescribeCluster v2 only adds fenced brokers (KIP-1073); the ACL calls' v3 adds the
        # USER resource type and DeleteRecords v2 is the flexible one: the newest of each.
        "DescribeCluster" => 1, "DescribeAcls" => 3, "CreateAcls" => 3, "DeleteAcls" => 3, "DeleteRecords" => 2,
        # Transactions. AddPartitionsToTxn v4+ is for brokers only. Produce v12, EndTxn v5 and TxnOffsetCommit v5 belong
        # to transaction protocol v2 (KIP-890 part 2: the broker adds partitions and offsets itself and the epoch is
        # bumped by every EndTxn). A broker may only be spoken to that way when its finalized `transaction.version`
        # is 2 or higher, so the producer caps these at Produce 11, EndTxn 4 and TxnOffsetCommit 4 (protocol v1)
        # otherwise (see Producer::Transaction); these maxima are what v2 may use.
        "AddPartitionsToTxn" => 3, "AddOffsetsToTxn" => 4, "EndTxn" => 5, "TxnOffsetCommit" => 5,
        # The next-generation consumer group protocol (KIP-848): ConsumerGroupHeartbeat v1 adds the regex
        # subscription (used when the pattern translates, see Consumer::Group::Re2Pattern); ConsumerGroupDescribe v1
        # (member type) is the newest generated.
        "ConsumerGroupHeartbeat" => 1, "ConsumerGroupDescribe" => 1,
        # Delegation tokens (KIP-48): the newest generated version of each (Create v3 and Describe v3 add the
        # requester principal and the owner a token is created for).
        "CreateDelegationToken" => 3, "RenewDelegationToken" => 2, "ExpireDelegationToken" => 2,
        "DescribeDelegationToken" => 3
      }.freeze

      # Supported version range for an API key.
      def self.range(api_key)
        entry = Protocol::Messages::REGISTRY.fetch(api_key)
        valid = entry[:request]::VALID_VERSIONS
        preferred = PREFERRED_MAX.fetch(entry[:name])
        (valid.begin..[valid.end, preferred].min)
      end

      def self.api_name(api_key)
        Protocol::Messages::REGISTRY.dig(api_key, :name) || "api_key #{api_key}"
      end
    end

    # The {api_key => (min..max)} table a broker reported in ApiVersions.
    class BrokerVersions
      # `label` (usually "host:port") only appears in error messages.
      # `finalized_features` is {feature name => finalized max version level} (ApiVersions v3+), for example
      # {"transaction.version" => 2}.
      def initialize(ranges, label: "broker", finalized_features: {})
        @ranges = ranges.freeze
        @label = label
        @finalized_features = finalized_features.freeze
      end

      def self.from_response(response, label: "broker")
        ranges = response.api_keys.to_h {|v| [v.api_key, (v.min_version..v.max_version)]}
        features = (response.finalized_features || []).to_h {|f| [f.name, f.max_version_level]}
        new(ranges, label: label, finalized_features: features)
      end

      attr_reader :finalized_features

      # The finalized level of a cluster feature (0 when the broker reports none, e.g. before ApiVersions v3).
      def feature_level(name) = @finalized_features.fetch(name, 0)

      def [](api_key) = @ranges[api_key]
      def supports?(api_key) = @ranges.key?(api_key)
      def to_h = @ranges
      def size = @ranges.size

      # min(client max, broker max, cap). Raises UnsupportedVersionError when the broker lacks the API or
      # the ranges do not overlap (or `cap` is below both minimums).
      def choose(api_key, client_range: ClientVersions.range(api_key), cap: nil)
        name = ClientVersions.api_name(api_key)
        broker_range = @ranges[api_key] or
          raise UnsupportedVersionError, "#{@label} does not support the #{name} API (key #{api_key})"
        chosen = [client_range.end, broker_range.end, cap].compact.min
        lowest = [client_range.begin, broker_range.begin].max
        return chosen unless chosen < lowest
        raise UnsupportedVersionError,
          "no common #{name} version with #{@label}: client supports #{describe(client_range)}, " \
          "broker supports #{describe(broker_range)}#{cap && ", cap #{cap}"}"
      end

      private

      def describe(range) = "v#{range.begin}-v#{range.end}"
    end
  end
end
