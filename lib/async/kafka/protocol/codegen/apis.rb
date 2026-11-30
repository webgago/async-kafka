# frozen_string_literal: true

module Async
  module Kafka
    module Protocol
      module Codegen
        # The single place that decides which Kafka APIs get generated.
        # Add a name here (and its API key) and run `rake kafka:schemas:fetch kafka:schemas:generate`.
        APIS = {
          "Produce" => 0,
          "Fetch" => 1,
          "ListOffsets" => 2,
          "Metadata" => 3,
          "OffsetCommit" => 8,
          "OffsetFetch" => 9,
          "FindCoordinator" => 10,
          "JoinGroup" => 11,
          "Heartbeat" => 12,
          "LeaveGroup" => 13,
          "SyncGroup" => 14,
          "DescribeGroups" => 15,
          "ListGroups" => 16,
          "SaslHandshake" => 17,
          "ApiVersions" => 18,
          "CreateTopics" => 19,
          "DeleteTopics" => 20,
          "DeleteRecords" => 21,
          "InitProducerId" => 22,
          "OffsetForLeaderEpoch" => 23,
          "AddPartitionsToTxn" => 24,
          "AddOffsetsToTxn" => 25,
          "EndTxn" => 26,
          "TxnOffsetCommit" => 28,
          "DescribeAcls" => 29,
          "CreateAcls" => 30,
          "DeleteAcls" => 31,
          "DescribeConfigs" => 32,
          "CreatePartitions" => 37,
          "SaslAuthenticate" => 36,
          "CreateDelegationToken" => 38,
          "RenewDelegationToken" => 39,
          "ExpireDelegationToken" => 40,
          "DescribeDelegationToken" => 41,
          "DeleteGroups" => 42,
          "IncrementalAlterConfigs" => 44,
          "OffsetDelete" => 47,
          "DescribeCluster" => 60,
          "ConsumerGroupHeartbeat" => 68,
          "ConsumerGroupDescribe" => 69
        }.freeze

        # Messages that are not requests: serialized inside other messages (the consumer group protocol's
        # subscription and assignment blobs). They have no API key and are not in the registry.
        DATA_MESSAGES = %w[ConsumerProtocolSubscription ConsumerProtocolAssignment].freeze

        DEFAULT_TAG = "4.0.0"
        SOURCE_BASE = "https://raw.githubusercontent.com/apache/kafka"
        SOURCE_PATH = "clients/src/main/resources/common/message"

        def self.schema_files
          APIS.keys.flat_map {|name| ["#{name}Request.json", "#{name}Response.json"]} +
            DATA_MESSAGES.map {|name| "#{name}.json"}
        end
      end
    end
  end
end
