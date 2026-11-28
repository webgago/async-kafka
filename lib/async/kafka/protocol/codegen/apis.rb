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
          "SaslHandshake" => 17,
          "ApiVersions" => 18,
          "CreateTopics" => 19,
          "DeleteTopics" => 20,
          "InitProducerId" => 22,
          "DescribeConfigs" => 32,
          "SaslAuthenticate" => 36
        }.freeze

        DEFAULT_TAG = "4.0.0"
        SOURCE_BASE = "https://raw.githubusercontent.com/apache/kafka"
        SOURCE_PATH = "clients/src/main/resources/common/message"

        def self.schema_files
          APIS.keys.flat_map {|name| ["#{name}Request.json", "#{name}Response.json"]}
        end
      end
    end
  end
end
