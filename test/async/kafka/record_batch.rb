# frozen_string_literal: true

require "async/kafka"
require "zlib"

describe "Async::Kafka::RecordBatch" do
  RB = Async::Kafka::RecordBatch
  Rec = Async::Kafka::Record
  Proto = Async::Kafka::Protocol

  def hexbin(text) = [text.delete(" \n")].pack("H*")

  def sample(n = 3, **extra)
    Array.new(n) {|i| Rec.new(key: "key#{i}", value: "value#{i}", timestamp: 1_700_000_000_000 + i * 7, **extra)}
  end

  describe "golden bytes (derived by hand from the Kafka spec, not from the encoder)" do
    # One record, key "k", value "v", no headers, CreateTime ts 1000, base offset 0, no compression, no producer.
    #
    #   00 00 00 00 00 00 00 00   BaseOffset int64 = 0
    #   00 00 00 3a               Length int32 = 58 = 4 epoch + 1 magic + 4 crc + 49 (attrs..records)
    #   ff ff ff ff               PartitionLeaderEpoch = -1
    #   02                        Magic = 2
    #   71 6a 61 89              CRC-32C of everything from Attributes to the end (see CRC note below)
    #   00 00                     Attributes: no compression, CreateTime, not transactional, not control
    #   00 00 00 00               LastOffsetDelta = 0
    #   00 00 00 00 00 00 03 e8   BaseTimestamp = 1000
    #   00 00 00 00 00 00 03 e8   MaxTimestamp = 1000
    #   ff ff ff ff ff ff ff ff   ProducerId = -1
    #   ff ff                     ProducerEpoch = -1
    #   ff ff ff ff               BaseSequence = -1
    #   00 00 00 01               RecordsCount = 1
    #   10                        record Length varint: 8 -> zigzag 16
    #   00                        record Attributes
    #   00                        TimestampDelta varlong 0
    #   00                        OffsetDelta varint 0
    #   02 6b                     KeyLength varint 1 -> zigzag 2, "k"
    #   02 76                     ValueLength varint 1 -> zigzag 2, "v"
    #   00                        HeadersCount 0
    #
    # CRC note: 0x716a6189 was computed over the 49 bytes from Attributes onward with a hand-written
    # bit-by-bit CRC-32C in Python 3 (reflected polynomial 0x82F63B78, init/xorout 0xFFFFFFFF), which
    # also reproduces the standard check value 0xE3069283 for "123456789".
    SIMPLE = "00000000 00000000  0000003a  ffffffff  02  716a6189  0000  00000000 " \
             "00000000000003e8  00000000000003e8  ffffffffffffffff  ffff  ffffffff  00000001 " \
             "10 00 00 00 02 6b 02 76 00"

    it "encodes a single record exactly" do
      bytes = RB.build([Rec.new(key: "k", value: "v", timestamp: 1000)])
      expect(bytes.unpack1("H*")).to be == SIMPLE.delete(" ")
    end

    it "decodes it" do
      batch = RB.decode(hexbin(SIMPLE))
      expect(batch.records).to be == [Rec.new(offset: 0, timestamp: 1000, key: "k", value: "v", headers: [])]
      expect(batch.crc).to be == 0x716a6189
      expect(batch.last_offset).to be == 0
    end

    # Two records: base offset 5, null key + value "ab" + header h=x at ts 1000, and key "k" + null value at
    # ts 1300 (delta 300 -> zigzag 600 -> varlong d8 04).
    #
    #   00 00 00 00 00 00 00 05   BaseOffset = 5
    #   00 00 00 47               Length = 71 = 9 + 40 fixed header bytes + 22 record bytes
    #   00 00 00 07               PartitionLeaderEpoch = 7
    #   02                        Magic
    #   7d c1 59 23               CRC-32C (computed as above, Python)
    #   00 00                     Attributes
    #   00 00 00 01               LastOffsetDelta = 1
    #   00 00 00 00 00 00 03 e8   BaseTimestamp = 1000
    #   00 00 00 00 00 00 05 14   MaxTimestamp = 1300
    #   ff*8, ff ff, ff ff ff ff  no producer
    #   00 00 00 02               RecordsCount = 2
    #   -- record 1 (body 12 bytes -> length varint 24 -> 0x18)
    #   18 00 00 00               length, attributes, tsDelta 0, offsetDelta 0
    #   01                        KeyLength -1 -> zigzag 1 (null)
    #   04 61 62                  ValueLength 2 -> zigzag 4, "ab"
    #   02                        HeadersCount 1 -> zigzag 2
    #   02 68  02 78              header key "h" (len 1 -> 2), value "x" (len 1 -> 2)
    #   -- record 2 (body 8 bytes -> 0x10)
    #   10 00 d8 04 02            length, attributes, tsDelta 300, offsetDelta 1 -> zigzag 2
    #   02 6b                     key "k"
    #   01                        ValueLength -1 (null)
    #   00                        HeadersCount 0
    #
    # The tail CRC input here is attrs..records = 62 bytes.
    TWO = "0000000000000005  00000047  00000007  02  7dc15923  0000  00000001 " \
          "00000000000003e8  0000000000000514  ffffffffffffffff  ffff  ffffffff  00000002 " \
          "18 00 00 00 01 04 61 62 02 02 68 02 78  10 00 d8 04 02 02 6b 01 00"

    it "encodes nulls, headers, deltas and a non-zero base offset exactly" do
      bytes = RB.build(
        [Rec.new(key: nil, value: "ab", headers: [%w[h x]], timestamp: 1000),
         Rec.new(key: "k", value: nil, timestamp: 1300)],
        base_offset: 5, partition_leader_epoch: 7
      )
      expect(bytes.unpack1("H*")).to be == TWO.delete(" ")
    end

    it "decodes it with resolved offsets and timestamps" do
      batch = RB.decode(hexbin(TWO))
      expect(batch.records).to be == [
        Rec.new(offset: 5, timestamp: 1000, key: nil, value: "ab", headers: [%w[h x]]),
        Rec.new(offset: 6, timestamp: 1300, key: "k", value: nil, headers: [])
      ]
      expect(batch.partition_leader_epoch).to be == 7
      expect(batch.last_offset).to be == 6
      expect(batch.next_offset).to be == 7
      expect(batch.max_timestamp).to be == 1300
    end

    it "agrees with an independent bit-wise CRC of the golden bytes" do
      data = hexbin(TWO)
      crc = 0xffff_ffff
      data.byteslice(21..).each_byte do |b|
        crc ^= b
        8.times {crc = (crc & 1) == 1 ? (crc >> 1) ^ 0x82F63B78 : crc >> 1}
      end
      expect(crc ^ 0xffff_ffff).to be == 0x7dc15923
    end
  end

  describe "round trips" do
    def roundtrip(records, **opts)
      RB.decode(RB.build(records, **opts))
    end

    it "keeps several records with offsets, timestamps, keys and values" do
      batch = roundtrip(sample(5), base_offset: 100)
      expect(batch.records.map(&:offset)).to be == [100, 101, 102, 103, 104]
      expect(batch.records.map(&:value)).to be == (0..4).map {|i| "value#{i}"}
      expect(batch.records.map(&:timestamp)).to be == (0..4).map {|i| 1_700_000_000_000 + i * 7}
      expect(batch.base_timestamp).to be == 1_700_000_000_000
      expect(batch.max_timestamp).to be == 1_700_000_000_028
      expect(batch.last_offset_delta).to be == 4
      expect(batch.last_offset).to be == 104
      expect(batch.compression).to be == :none
    end

    it "round trips gzip and really compresses" do
      recs = Array.new(50) {|i| Rec.new(key: "k", value: "a" * 200, timestamp: 5 + i)}
      plain = RB.build(recs)
      gz = RB.build(recs, compression: :gzip)
      expect(gz.bytesize).to be < plain.bytesize / 5
      batch = RB.decode(gz)
      expect(batch.compression).to be == :gzip
      expect(batch.records.size).to be == 50
      expect(batch.records.last.value).to be == "a" * 200
      expect(batch.attributes & 7).to be == 1
    end

    it "writes standard gzip framing for the records section" do
      gz = RB.build(sample(2), compression: :gzip)
      payload = gz.byteslice(61..)
      expect(payload.getbyte(0)).to be == 0x1f
      expect(payload.getbyte(1)).to be == 0x8b
      inner = Zlib.gunzip(payload)
      expect(inner.bytesize).to be > 0
    end

    it "handles null key and null value distinctly from empty" do
      batch = roundtrip([Rec.new(key: nil, value: nil), Rec.new(key: "", value: "")])
      a, b = batch.records
      expect(a.key).to be == nil
      expect(a.value).to be == nil
      expect(b.key).to be == ""
      expect(b.value).to be == ""
    end

    it "round trips empty, single and multiple headers including null header values" do
      headers = [["a", "1"], ["empty", ""], ["nul", nil], ["dup", "x"], ["dup", "y"]]
      batch = roundtrip([Rec.new(value: "v", headers: []), Rec.new(value: "v", headers: [["one", "1"]]),
                         Rec.new(value: "v", headers: headers)])
      expect(batch.records.map(&:headers)).to be == [[], [["one", "1"]], headers]
    end

    it "keeps UTF-8 header keys and binary values" do
      key = [0x65e5, 0x672c].pack("U*")
      bin = (0..255).map(&:chr).join.b
      batch = roundtrip([Rec.new(value: bin, headers: [[key, bin]])])
      r = batch.records.first
      expect(r.headers.first.first).to be == key
      expect(r.headers.first.first.encoding).to be == Encoding::UTF_8
      expect(r.value).to be == bin
      expect(r.value.encoding).to be == Encoding::BINARY
      expect(r.headers.first.last).to be == bin
    end

    it "accepts hashes and fills in the timestamp when omitted" do
      before = Time.now.to_i * 1000
      batch = roundtrip([{key: "k", value: "v"}, {value: "w"}])
      expect(batch.records.first.timestamp).to be >= before
      expect(batch.records.map(&:timestamp).uniq.size).to be == 1
    end

    it "supports explicit, non-contiguous offsets (compacted logs)" do
      batch = roundtrip([Rec.new(value: "a", offset: 10, timestamp: 1), Rec.new(value: "b", offset: 14, timestamp: 2)],
                        base_offset: 10)
      expect(batch.records.map(&:offset)).to be == [10, 14]
      expect(batch.last_offset).to be == 14
    end

    it "handles out-of-order and negative timestamp deltas" do
      batch = roundtrip([Rec.new(value: "a", timestamp: 5000), Rec.new(value: "b", timestamp: 4000)])
      expect(batch.records.map(&:timestamp)).to be == [5000, 4000]
      expect(batch.base_timestamp).to be == 5000
      expect(batch.max_timestamp).to be == 5000
    end

    it "carries producer fields, transactional flag and partition leader epoch" do
      batch = roundtrip(sample(2), producer_id: 4321, producer_epoch: 3, base_sequence: 99, transactional: true,
                        partition_leader_epoch: 12)
      expect(batch.producer_id).to be == 4321
      expect(batch.producer_epoch).to be == 3
      expect(batch.base_sequence).to be == 99
      expect(batch.transactional?).to be == true
      expect(batch.control?).to be == false
      expect(batch.partition_leader_epoch).to be == 12
    end

    it "defaults to non-idempotent producer fields" do
      batch = roundtrip(sample(1))
      expect([batch.producer_id, batch.producer_epoch, batch.base_sequence]).to be == [-1, -1, -1]
      expect(batch.transactional?).to be == false
    end

    it "round trips the LogAppendTime flag" do
      batch = roundtrip(sample(1), timestamp_type: :log_append_time)
      expect(batch.timestamp_type).to be == :log_append_time
      expect(batch.attributes & 0x08).to be == 0x08
      expect(roundtrip(sample(1)).timestamp_type).to be == :create_time
    end

    it "decodes every record of a LogAppendTime batch with the batch max_timestamp" do
      records = [Rec.new(key: "a", value: "1", timestamp: 1000), Rec.new(key: "b", value: "2", timestamp: 1300)]
      bytes = RB.build(records, timestamp_type: :log_append_time).dup.force_encoding(Encoding::BINARY)
      # A broker overwrites MaxTimestamp when it appends and leaves the record deltas as the producer sent them.
      # Patch MaxTimestamp to 9000 and recompute the CRC, as a broker does.
      bytes[8 + 4 + 4 + 1 + 4 + 2 + 4 + 8, 8] = [9000].pack("q>")
      bytes[17, 4] = [Async::Kafka::CRC32C.checksum(bytes.byteslice(21..))].pack("N")
      batch = RB.decode(bytes)
      expect(batch.timestamp_type).to be == :log_append_time
      expect(batch.max_timestamp).to be == 9000
      expect(batch.records.map(&:timestamp)).to be == [9000, 9000]
    end

    it "keeps per-record timestamps in CreateTime batches" do
      batch = roundtrip([Rec.new(value: "1", timestamp: 1000), Rec.new(value: "2", timestamp: 1300)])
      expect(batch.records.map(&:timestamp)).to be == [1000, 1300]
    end

    it "does not hand control records to the application as data" do
      commit_key = [0, 1].pack("s>s>")
      abort_key = [0, 0].pack("s>s>")
      value = [0, 55].pack("s>l>")
      batch = roundtrip([Rec.new(key: commit_key, value: value, timestamp: 9)],
                        control: true, transactional: true, producer_id: 7, producer_epoch: 0)
      expect(batch.control?).to be == true
      expect(batch.transactional?).to be == true
      expect(batch.data_records).to be == []
      marker = batch.control_records.first
      expect(marker.commit?).to be == true
      expect(marker.abort?).to be == false
      expect(marker.version).to be == 0
      abort_batch = roundtrip([Rec.new(key: abort_key, value: value)], control: true)
      expect(abort_batch.control_records.first.type).to be == :abort
      expect(roundtrip(sample(1)).control_records).to be == []
    end

    it "exposes data records of a normal batch" do
      batch = roundtrip(sample(2))
      expect(batch.data_records.size).to be == 2
    end

    it "rejects an empty batch, bad timestamp type and nil header keys" do
      expect {RB.build([])}.to raise_exception(ArgumentError)
      expect {RB.build(sample(1), timestamp_type: :nope)}.to raise_exception(ArgumentError)
      expect {RB.build([Rec.new(headers: [[nil, "x"]])])}.to raise_exception(Proto::EncodeError)
    end
  end

  describe "explicit record offsets" do
    it "rejects offsets that do not increase" do
      mixed = [{key: "a", value: "1", offset: 14, timestamp: 1}, {key: "b", value: "2", timestamp: 1}]
      expect {RB.build(mixed, base_offset: 10)}.to raise_exception(Proto::EncodeError, message: be =~ /monotonically/)
      duplicate = [{value: "1", offset: 12, timestamp: 1}, {value: "2", offset: 12, timestamp: 1}]
      expect {RB.build(duplicate, base_offset: 10)}.to raise_exception(Proto::EncodeError)
      below_base = [{value: "1", offset: 9, timestamp: 1}]
      expect {RB.build(below_base, base_offset: 10)}.to raise_exception(Proto::EncodeError)
    end

    it "still allows gaps, as after compaction" do
      gaps = [{value: "1", offset: 10, timestamp: 1}, {value: "2", offset: 15, timestamp: 1}]
      batch = RB.decode(RB.build(gaps, base_offset: 10))
      expect(batch.records.map(&:offset)).to be == [10, 15]
    end
  end

  describe "corruption" do
    it "raises CorruptBatchError when any single CRC-covered byte is flipped" do
      bytes = RB.build(sample(3, headers: [%w[h v]]))
      (21...bytes.bytesize).each do |i|
        bad = bytes.dup
        bad.setbyte(i, bad.getbyte(i) ^ 0x01)
        expect {RB.decode(bad)}.to raise_exception(Proto::CorruptBatchError)
      end
    end

    it "raises CorruptBatchError when the stored CRC is altered" do
      bytes = RB.build(sample(1))
      bytes.setbyte(18, bytes.getbyte(18) ^ 0xff)
      expect {RB.decode(bytes)}.to raise_exception(Proto::CorruptBatchError, message: be =~ /CRC-32C/)
    end

    it "is a DecodeError so callers can rescue broadly" do
      expect(Proto::CorruptBatchError.ancestors).to be(:include?, Proto::DecodeError)
    end

    it "raises on a truncated single batch with decode" do
      bytes = RB.build(sample(2))
      expect {RB.decode(bytes.byteslice(0, bytes.bytesize - 1))}.to raise_exception(Proto::DecodeError)
      expect {RB.decode("".b)}.to raise_exception(Proto::DecodeError)
    end

    it "rejects other magic values" do
      bytes = RB.build(sample(1))
      bytes.setbyte(16, 1)
      expect {RB.decode(bytes)}.to raise_exception(Proto::DecodeError, message: be =~ /magic 1/)
    end

    it "rejects an impossible length" do
      bytes = RB.build(sample(1))
      bytes[8, 4] = [3].pack("l>")
      expect {RB.decode(bytes)}.to raise_exception(Proto::DecodeError, message: be =~ /length/)
    end

    it "rejects a record count larger than the payload even with a valid CRC" do
      bytes = RB.build(sample(1))
      bytes[57, 4] = [1_000_000].pack("N")
      bytes[17, 4] = [Async::Kafka::CRC32C.checksum(bytes.byteslice(21..))].pack("N")
      expect {RB.decode(bytes)}.to raise_exception(Proto::DecodeError)
    end

    it "rejects a record whose declared length disagrees with its content (valid CRC)" do
      bytes = RB.build([Rec.new(key: "k", value: "v", timestamp: 1)])
      bytes.setbyte(61, 0x12) # record length 9 instead of 8
      bytes[17, 4] = [Async::Kafka::CRC32C.checksum(bytes.byteslice(21..))].pack("N")
      expect {RB.decode(bytes)}.to raise_exception(Proto::DecodeError)
    end
  end

  describe "hostile counts" do
    # A gzip batch with a valid CRC around `raw` (the uncompressed records section) and the given RecordsCount.
    def forge(raw, count)
      tail = [1, 0, 0, 0, -1, -1, 0, count].pack("s>l>q>q>q>s>l>l>") + Zlib.gzip(raw)
      crc = Async::Kafka::CRC32C.checksum(tail)
      [0, 4 + 1 + 4 + tail.bytesize, -1, 2, crc].pack("q>l>l>CN") + tail
    end

    # One record without key and value that declares `headers` headers.
    def record_with_headers(headers)
      body = Proto::Encoder.new.int8(0).varlong(0).varint(0).varint(-1).varint(-1).varint(headers).to_s
      Proto::Encoder.new.varint(body.bytesize).raw(body).to_s
    end

    it "rejects a record count the payload cannot hold before reserving storage" do
      size = 70_000
      # More than size / 7 minimal records cannot fit; the old bound (count <= size) let this through to Array.new.
      expect {RB.decode(forge("\x00".b * size, size / 7 + 1))}.to raise_exception(Proto::DecodeError, message: be =~ /record count .* exceeds payload size/)
    end

    it "decodes a payload made only of minimal records" do
      records = Array.new(5) {|i| Rec.new(timestamp: 1_000 + i)}
      bytes = RB.build(records)
      expect(bytes.bytesize - RB::HEADER_SIZE).to be == 5 * RB::MIN_RECORD_SIZE # no key, value or headers
      expect(RB.decode(bytes).records.map(&:timestamp)).to be == records.map(&:timestamp)
    end

    it "rejects a header count the record cannot hold even when later records could" do
      filler = "\x00".b * 70_000
      expect {RB.decode(forge(record_with_headers(60_000) + filler, 1))}.to raise_exception(Proto::DecodeError, message: be =~ /header count 60000 exceeds record size/)
    end

    it "still decodes records with headers" do
      records = [Rec.new(key: "k", value: "v", timestamp: 1, headers: [["h1", "a"], ["h2", nil]])]
      expect(RB.decode(RB.build(records)).records.first.headers).to be == [["h1", "a"], ["h2", nil]]
    end
  end

  describe "records beyond the declared count" do
    # Kafka: "Incorrect declared batch size, records still remaining in file"
    def two_records_declared_as_one
      bytes = RB.build([Rec.new(key: "a", value: "1", timestamp: 1), Rec.new(key: "b", value: "2", timestamp: 2)])
      bytes[57, 4] = [1].pack("N")
      bytes[17, 4] = [Async::Kafka::CRC32C.checksum(bytes.byteslice(21..))].pack("N") # keep the CRC valid
      bytes
    end

    it "rejects a CRC-valid batch whose count is below the records it holds" do
      expect {RB.decode(two_records_declared_as_one)}.to raise_exception(Proto::DecodeError, message: be =~ /still remaining/)
    end

    it "does not let decode_all skip the extra record" do
      expect {RB.decode_all(two_records_declared_as_one)}.to raise_exception(Proto::DecodeError, message: be =~ /still remaining/)
    end
  end

  describe "decode_all" do
    it "returns an empty list for an empty buffer" do
      expect(RB.decode_all("".b)).to be == {batches: [], partial: false}
    end

    it "decodes several back-to-back batches" do
      a = RB.build(sample(2), base_offset: 0)
      b = RB.build(sample(3), base_offset: 2, compression: :gzip)
      c = RB.build(sample(1), base_offset: 5)
      result = RB.decode_all(a + b + c)
      expect(result[:partial]).to be == false
      expect(result[:batches].map(&:base_offset)).to be == [0, 2, 5]
      expect(result[:batches].map {|x| x.records.size}).to be == [2, 3, 1]
      expect(result[:batches].map(&:bytesize)).to be == [a.bytesize, b.bytesize, c.bytesize]
    end

    it "stops silently at a trailing partial batch at every possible cut point" do
      a = RB.build(sample(2), base_offset: 0)
      b = RB.build(sample(3), base_offset: 2)
      (0...b.bytesize).each do |cut|
        result = RB.decode_all(a + b.byteslice(0, cut))
        expect(result[:batches].size).to be == 1
        expect(result[:partial]).to be == (cut > 0)
      end
    end

    it "treats fewer than twelve trailing bytes as partial" do
      a = RB.build(sample(1))
      result = RB.decode_all(a + "\x00\x00\x00".b)
      expect(result[:batches].size).to be == 1
      expect(result[:partial]).to be == true
    end

    it "still raises on a corrupt complete batch before the partial one" do
      a = RB.build(sample(2))
      a.setbyte(a.bytesize - 1, a.getbyte(a.bytesize - 1) ^ 1)
      expect {RB.decode_all(a + RB.build(sample(1)).byteslice(0, 20))}.to raise_exception(Proto::CorruptBatchError)
    end

    it "decodes a control batch in the middle of data batches" do
      data = RB.build(sample(1), base_offset: 0, transactional: true, producer_id: 1, producer_epoch: 0)
      marker = RB.build([Rec.new(key: [0, 1].pack("s>s>"), value: [0, 0].pack("s>l>"), timestamp: 1)],
                        base_offset: 1, control: true, transactional: true, producer_id: 1, producer_epoch: 0)
      batches = RB.decode_all(data + marker)[:batches]
      expect(batches.map(&:control?)).to be == [false, true]
      expect(batches.sum {|b| b.data_records.size}).to be == 1
    end
  end
end
