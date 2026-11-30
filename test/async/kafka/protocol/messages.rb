# frozen_string_literal: true

require_relative "support"

# Expected bytes are derived by hand from the Kafka message definitions (4.0.0), field by field.
describe "Generated message golden bytes" do
  describe M::ApiVersionsRequest do
    it "v0 has no fields" do
      expect(M::ApiVersionsRequest.new.encode(0)).to be == "".b
      expect(M::ApiVersionsRequest.decode("".b, 0)).to be == M::ApiVersionsRequest.new
    end

    # v3 (flexible):
    #   03 6162          compact string "ab"   (length 2 + 1)
    #   04 312e30        compact string "1.0"
    #   00               empty tagged fields
    it "v3 uses compact strings and a tagged-field section" do
      req = M::ApiVersionsRequest.new(client_software_name: "ab", client_software_version: "1.0")
      expect(req.encode(3)).to be == hex("03 6162  04 312e30  00")
      expect(M::ApiVersionsRequest.decode(hex("03 6162  04 312e30  00"), 3)).to be == req
    end

    it "v3 default instance is two empty compact strings plus tagged fields" do
      expect(M::ApiVersionsRequest.new.encode(3)).to be == hex("01 01 00")
    end

    it "knows its header versions" do
      expect(M::ApiVersionsRequest.header_version(0)).to be == 1
      expect(M::ApiVersionsRequest.header_version(3)).to be == 2
      expect(M::ApiVersionsRequest.response_header_version(3)).to be == 0
      expect(M::ApiVersionsResponse.header_version(3)).to be == 0
      expect(M::ApiVersionsRequest::API_KEY).to be == 18
      expect(M::ApiVersionsRequest::FLEXIBLE_FROM).to be == 3
    end

    it "rejects unsupported versions" do
      expect {M::ApiVersionsRequest.new.encode(5)}.to raise_exception(Async::Kafka::Protocol::UnsupportedVersionError)
      expect {M::ApiVersionsRequest.decode("".b, -1)}.to raise_exception(Async::Kafka::Protocol::UnsupportedVersionError)
    end
  end

  describe M::ApiVersionsResponse do
    api = M::ApiVersionsResponse::ApiVersion

    # v0: error_code int16 | api_keys int32 count=1 | api_key=18 (0012) min=0 (0000) max=3 (0003)
    it "v0" do
      res = M::ApiVersionsResponse.new(error_code: 0, api_keys: [api.new(api_key: 18, min_version: 0, max_version: 3)])
      expect(res.encode(0)).to be == hex("0000  00000001  0012 0000 0003")
      expect(M::ApiVersionsResponse.decode(hex("0000  00000001  0012 0000 0003"), 0)).to be == res
    end

    # v3 (flexible):
    #   0000                error_code
    #   02                  compact array, 1 element
    #   0012 0000 0003 00   ApiVersion + its (empty) tagged fields
    #   0000000a            throttle_time_ms = 10
    #   02                  two tagged fields, ascending by tag:
    #   01 08 <int64 5>       tag 1 FinalizedFeaturesEpoch, size 8
    #   63 01 ab              tag 99 (unknown to the schema), size 1, preserved
    v3 = "0000  02  0012 0000 0003 00  0000000a  02  01 08 0000000000000005  63 01 ab"

    it "v3 with a known tagged field and an unknown tag" do
      res = M::ApiVersionsResponse.new(
        error_code: 0, api_keys: [api.new(api_key: 18, min_version: 0, max_version: 3)], throttle_time_ms: 10,
        finalized_features_epoch: 5, unknown_tags: {99 => "\xab".b}
      )
      expect(res.encode(3)).to be == hex(v3)
    end

    it "v3 decodes the known tag into its field and keeps the unknown one" do
      res = M::ApiVersionsResponse.decode(hex(v3), 3)
      expect(res.api_keys.map(&:to_h)).to be == [{api_key: 18, min_version: 0, max_version: 3}]
      expect(res.throttle_time_ms).to be == 10
      expect(res.finalized_features_epoch).to be == 5
      expect(res.unknown_tags).to be == {99 => "\xab".b}
      expect(res.encode(3)).to be == hex(v3)
    end

    it "v3 omits tagged fields at their defaults" do
      res = M::ApiVersionsResponse.new
      # error_code, empty compact array (01), throttle 0, empty tagged section
      expect(res.encode(3)).to be == hex("0000 01 00000000 00")
    end

    it "v3 encodes a tagged array (SupportedFeatures, tag 0) with compact strings" do
      feature = M::ApiVersionsResponse::SupportedFeatureKey.new(name: "f", min_version: 1, max_version: 2)
      res = M::ApiVersionsResponse.new(supported_features: [feature])
      # tag 0, size 10: compact array count 02 | compact string 02 66 | 0001 | 0002 | element tagged 00
      expect(res.encode(3)).to be == hex("0000 01 00000000  01  00 08  02  0266 0001 0002 00")
      expect(M::ApiVersionsResponse.decode(res.encode(3), 3)).to be == res
    end

    it "raises on trailing bytes" do
      expect {M::ApiVersionsResponse.decode(hex("0000 00000000 ff"), 0)}
        .to raise_exception(Async::Kafka::Protocol::DecodeError, message: be =~ /trailing/)
    end
  end

  describe M::MetadataRequest do
    uuid = ("\x11" * 16).b

    # v1: Topics is a nullable classic array; null is count -1. Nothing else exists before v4.
    it "v1 with null topics (all topics)" do
      expect(M::MetadataRequest.new(topics: nil).encode(1)).to be == hex("ffffffff")
      expect(M::MetadataRequest.decode(hex("ffffffff"), 1).topics).to be == nil
    end

    it "v1 with one topic name" do
      req = M::MetadataRequest.new(topics: [M::MetadataRequest::MetadataRequestTopic.new(name: "a")])
      expect(req.encode(1)).to be == hex("00000001  0001 61")
    end

    it "v0 does not allow null topics" do
      expect {M::MetadataRequest.new(topics: nil).encode(0)}.to raise_exception(Async::Kafka::Protocol::EncodeError)
    end

    # v12 (flexible):
    #   02                         compact array, 1 topic
    #   <16 x 11>                  TopicId
    #   02 74                      Name compact nullable string "t"
    #   00                         topic tagged fields
    #   01                         AllowAutoTopicCreation = true (v4+)
    #   00                         IncludeTopicAuthorizedOperations = false (v8+; the 8-10 field is gone)
    #   00                         tagged fields
    it "v12 with a topic id and name" do
      topic = M::MetadataRequest::MetadataRequestTopic.new(topic_id: uuid, name: "t")
      req = M::MetadataRequest.new(topics: [topic], allow_auto_topic_creation: true,
        include_topic_authorized_operations: false)
      bytes = hex("02  #{"11" * 16}  02 74  00  01  00  00")
      expect(req.encode(12)).to be == bytes
      expect(M::MetadataRequest.decode(bytes, 12)).to be == req
    end

    it "v12 with a null topic name and null topics array" do
      topic = M::MetadataRequest::MetadataRequestTopic.new(topic_id: uuid, name: nil)
      expect(M::MetadataRequest.new(topics: [topic]).encode(12)).to be == hex("02 #{"11" * 16} 00 00  01 00 00")
      # default allow_auto_topic_creation is true; null topics is the single byte 00
      expect(M::MetadataRequest.new(topics: nil).encode(12)).to be == hex("00 01 00 00")
    end

    it "v9 (first flexible) has no TopicId" do
      topic = M::MetadataRequest::MetadataRequestTopic.new(name: "t")
      # 02 | name: compact string (non-nullable below v10) 02 74 | 00 | allow_auto 01 |
      # cluster ops 00 (8-10) | topic ops 00 | tagged 00
      expect(M::MetadataRequest.new(topics: [topic]).encode(9)).to be == hex("02 0274 00 01 00 00 00")
    end

    it "v8 includes the cluster authorized operations flag" do
      req = M::MetadataRequest.new(topics: [], include_cluster_authorized_operations: true)
      # int32 0 | allow_auto (default true) 01 | cluster ops 01 | topic ops 00
      expect(req.encode(8)).to be == hex("00000000 01 01 00")
    end
  end

  describe M::ProduceRequest do
    # v9 (flexible) skeleton:
    #   00                   TransactionalId compact nullable string = null
    #   ffff                 Acks = -1
    #   00007530             TimeoutMs = 30000
    #   02                   TopicData: 1 element
    #     02 74              Name "t"
    #     02                 PartitionData: 1 element
    #       00000000         Index 0
    #       03 0102          Records: compact nullable bytes, 2 bytes
    #       00               partition tagged fields
    #     00                 topic tagged fields
    #   00                   request tagged fields
    v9_hex = "00 ffff 00007530 02 0274 02 00000000 03 0102 00 00 00"

    it "encodes a v9 skeleton" do
      partition = M::ProduceRequest::PartitionProduceData.new(index: 0, records: "\x01\x02".b)
      topic = M::ProduceRequest::TopicProduceData.new(name: "t", partition_data: [partition])
      req = M::ProduceRequest.new(transactional_id: nil, acks: -1, timeout_ms: 30_000, topic_data: [topic])
      expect(req.encode(9)).to be == hex(v9_hex)
    end

    it "decodes the v9 skeleton" do
      req = M::ProduceRequest.decode(hex(v9_hex), 9)
      expect(req.transactional_id).to be == nil
      expect(req.acks).to be == -1
      expect(req.timeout_ms).to be == 30_000
      partition = req.topic_data.first.partition_data.first
      expect(req.topic_data.first.name).to be == "t"
      expect(partition.index).to be == 0
      expect(partition.records).to be == "\x01\x02".b
    end

    it "encodes the same data at v8 in the classic (non-compact) layout" do
      partition = M::ProduceRequest::PartitionProduceData.new(index: 0, records: "\x01\x02".b)
      topic = M::ProduceRequest::TopicProduceData.new(name: "t", partition_data: [partition])
      req = M::ProduceRequest.new(transactional_id: "x", acks: 1, timeout_ms: 5, topic_data: [topic])
      # 0001 78 | 0001 | 00000005 | 00000001 | 0001 74 | 00000001 | 00000000 | 00000002 0102
      expect(req.encode(8)).to be == hex("0001 78 0001 00000005 00000001 0001 74 00000001 00000000 00000002 0102")
    end

    it "treats null records as the null marker" do
      partition = M::ProduceRequest::PartitionProduceData.new(index: 1, records: nil)
      topic = M::ProduceRequest::TopicProduceData.new(name: "t", partition_data: [partition])
      req = M::ProduceRequest.new(acks: 0, timeout_ms: 0, topic_data: [topic])
      expect(req.encode(9)).to be == hex("00 0000 00000000 02 0274 02 00000001 00 00 00 00")
    end
  end

  describe M::REGISTRY do
    it "maps api keys to classes" do
      expect(M::REGISTRY.fetch(18)).to be == {name: "ApiVersions", request: M::ApiVersionsRequest, response: M::ApiVersionsResponse}
      expect(M::REGISTRY.fetch(0)[:request]).to be == M::ProduceRequest
      expect(M::REGISTRY.keys).to be == [0, 1, 2, 3, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 28, 29, 30, 31, 32, 36, 37, 38, 39, 40, 41, 42, 44, 47, 60, 68, 69]
    end
  end
end
