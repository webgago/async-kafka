# frozen_string_literal: true

require "async/kafka"

# Segments written by a real broker, so the decoder is checked against Kafka's own encoder.
#
# Produced with apache/kafka:4.0.0 (single-node KRaft, image defaults), topics created with
# kafka-topics.sh --partitions 1, producing via the broker's own kafka-console-producer.sh:
#
#   topic rbcheck:  printf 'k1:v1\nk2:v2\n' | kafka-console-producer.sh --topic rbcheck \
#                       --property parse.key=true --property key.separator=:
#                   printf 'k3:v3\n:novalue-key\n' | ...same options...
#                   printf 'h1:a,h2:b\tk4\tv4\n' | ... --property parse.key=true --property parse.headers=true
#   topic rbgzip:   printf 'g1:gv1\ng2:gv2\ng3:gv3\n' | kafka-console-producer.sh --topic rbgzip \
#                       --compression-codec gzip --property parse.key=true --property key.separator=:
#
# The partition's 00000000000000000000.log was copied out with `docker cp` (255 and 112 bytes). The expected
# values below are transcribed from `kafka-dump-log.sh --files <segment> --print-data-log` run on the same
# files (crc is printed as a decimal; header VALUES are not printed by the tool, they are the ones produced above).
describe "RecordBatch against real broker segments (Kafka 4.0.0)" do
  RBF = Async::Kafka::RecordBatch

  def fixture(name) = File.binread(File.join(__dir__, "..", "..", "fixtures", name))

  it "decodes the uncompressed segment exactly as kafka-dump-log reports it" do
    result = RBF.decode_all(fixture("kafka-4.0.0-plain.log"))
    expect(result[:partial]).to be == false
    batches = result[:batches]

    expect(batches.map {|b| [b.base_offset, b.last_offset, b.records.size, b.crc, b.bytesize, b.producer_id, b.compression]}).to be == [
      [0, 1, 2, 2068399330, 83, 0, :none],
      [2, 3, 2, 3443575777, 90, 1, :none],
      [4, 4, 1, 3707667323, 82, 2, :none]
    ]
    expect(batches.map(&:max_timestamp)).to be == [1795819300179, 1795819303843, 1795819307359]
    expect(batches.map {|b| [b.transactional?, b.control?, b.partition_leader_epoch, b.base_sequence]}.uniq).to be == [[false, false, 0, 0]]

    records = batches.flat_map(&:records)
    expect(records.map {|r| [r.offset, r.timestamp, r.key, r.value]}).to be == [
      [0, 1795819300158, "k1", "v1"],
      [1, 1795819300179, "k2", "v2"],
      [2, 1795819303834, "k3", "v3"],
      [3, 1795819303843, "", "novalue-key"],
      [4, 1795819307359, "k4", "v4"]
    ]
    expect(records.map(&:headers)).to be == [[], [], [], [], [%w[h1 a], %w[h2 b]]]
  end

  it "decodes the gzip-compressed segment (checks the CRC and inflates the records)" do
    result = RBF.decode_all(fixture("kafka-4.0.0-gzip.log"))
    expect(result[:partial]).to be == false
    batch = result[:batches].fetch(0)
    expect(result[:batches].size).to be == 1
    expect(batch.compression).to be == :gzip
    expect(batch.crc).to be == 4219275916
    expect([batch.base_offset, batch.last_offset, batch.bytesize]).to be == [0, 2, 112]
    expect(batch.records.map {|r| [r.offset, r.timestamp, r.key, r.value]}).to be == [
      [0, 1795819311117, "g1", "gv1"],
      [1, 1795819311133, "g2", "gv2"],
      [2, 1795819311133, "g3", "gv3"]
    ]
  end

  it "reports a segment cut mid-batch as partial and still returns the complete batches" do
    bytes = fixture("kafka-4.0.0-plain.log")
    result = RBF.decode_all(bytes.byteslice(0, 173 + 40))
    expect(result[:batches].size).to be == 2
    expect(result[:partial]).to be == true
  end

  it "re-encodes the decoded records into a batch that decodes identically" do
    batch = RBF.decode(fixture("kafka-4.0.0-gzip.log"))
    again = RBF.decode(RBF.build(batch.records, base_offset: batch.base_offset, compression: :gzip))
    expect(again.records).to be == batch.records
  end

  it "detects a flipped byte in a real segment" do
    bytes = fixture("kafka-4.0.0-plain.log")
    bytes.setbyte(100, bytes.getbyte(100) ^ 1)
    expect {RBF.decode_all(bytes)}.to raise_exception(Async::Kafka::Protocol::CorruptBatchError)
  end
end
