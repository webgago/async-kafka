# frozen_string_literal: true

require_relative "errors"
require_relative "protocol"

module Async
  module Kafka
    # What this client speaks: the generated classes' VALID_VERSIONS capped by the preferred maxima below.
    # This table is the one place to change when a newer version of an API becomes worth using.
    module ClientVersions
      PREFERRED_MAX = {
        "Metadata" => 12, "Produce" => 11, "Fetch" => 12, "ListOffsets" => 7, "OffsetForLeaderEpoch" => 4, "OffsetCommit" => 9,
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
        # Transactions: the newest versions of the classic protocol (KIP-98 / KIP-890 part 1). AddPartitionsToTxn
        # v4+ is for brokers only; EndTxn v5 and TxnOffsetCommit v5 belong to transaction protocol v2 (KIP-890
        # part 2), which bumps the epoch on every transaction and is not implemented.
        "AddPartitionsToTxn" => 3, "AddOffsetsToTxn" => 4, "EndTxn" => 4, "TxnOffsetCommit" => 4,
        # The next-generation consumer group protocol (KIP-848): ConsumerGroupHeartbeat v1 adds the regex
        # subscription (not used yet); ConsumerGroupDescribe v1 is the newest generated.
        "ConsumerGroupHeartbeat" => 1, "ConsumerGroupDescribe" => 1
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
      def initialize(ranges, label: "broker")
        @ranges = ranges.freeze
        @label = label
      end

      def self.from_response(response, label: "broker")
        ranges = response.api_keys.to_h {|v| [v.api_key, (v.min_version..v.max_version)]}
        new(ranges, label: label)
      end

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
