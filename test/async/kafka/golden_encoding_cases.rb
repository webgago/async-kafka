# frozen_string_literal: true

require "async/kafka"
require "digest"

module GoldenEncodingCases
  K = Async::Kafka
  P = K::Protocol
  TS = 1_700_000_000_000

  def self.rec(**kw) = K::Record.new(**kw)

  # name => lambda returning the encoded bytes. The expected output lives in test/fixtures/encoding_golden.json and
  # was captured from the implementation before the I-M7 rewrite, so these pin the wire bytes exactly.
  CASES = {
    "batch single nil key and value" => -> { K::RecordBatch.build([rec(timestamp: TS)]) },
    "batch three records with headers" => -> {
      K::RecordBatch.build([
        rec(key: "a", value: "b", timestamp: TS, headers: [["h1", "v1"], ["h2", nil], [:sym, "x".b]]),
        rec(key: "é".b, value: "ü", timestamp: TS + 5),
        rec(key: nil, value: "".b, timestamp: TS + 300, headers: [["é", "\xff\x00".b]])
      ])
    },
    "batch hashes and defaults offsets" => -> {
      K::RecordBatch.build([{key: "k", value: "v", timestamp: TS}, {key: "k2", value: "v2", timestamp: TS - 1000}],
        base_offset: 42)
    },
    "batch explicit offsets with gaps" => -> {
      K::RecordBatch.build([rec(offset: 100, timestamp: TS, value: "a"), rec(offset: 105, timestamp: TS + 1, value: "b"),
        rec(offset: 100_000, timestamp: TS + 2, value: "c")], base_offset: 100)
    },
    "batch idempotent producer" => -> {
      K::RecordBatch.build([rec(timestamp: TS, value: "x")], producer_id: 123_456_789_012, producer_epoch: 7,
        base_sequence: 2_147_483_000, partition_leader_epoch: 3)
    },
    "batch log append time transactional control" => -> {
      K::RecordBatch.build([rec(timestamp: TS, key: [0, 1].pack("s>s>"))], timestamp_type: :log_append_time,
        transactional: true, control: true, producer_id: 5, producer_epoch: 1, base_sequence: 0)
    },
    "batch large values multi-byte varints" => -> {
      K::RecordBatch.build([rec(timestamp: TS, key: "k" * 200, value: "v" * 20_000),
        rec(timestamp: TS + 2**31, value: "w" * 70_000, headers: [["k" * 300, "v" * 5000]]),
        rec(timestamp: TS - 2**40, value: nil)])
    },
    "batch 300 small records" => -> {
      K::RecordBatch.build(Array.new(300) {|i| rec(timestamp: TS + i * 3, key: "key-#{i}", value: "value-#{i}" * (i % 7))})
    },
    "batch records not Hash or Record value types" => -> {
      K::RecordBatch.build([rec(timestamp: TS, key: :symkey, value: 12_345)])
    },
    "encoder primitives" => -> {
      e = P::Encoder.new
      e.int8(-128).int8(127).int8(0).int16(-32768).int16(32767).int32(-2**31).int32(2**31 - 1).int32(0)
        .int64(-2**63).int64(2**63 - 1).uint16(65535).uint32(2**32 - 1).float64(1.5).bool(true).bool(false)
        .uuid("0123456789abcdef")
      e.to_s
    },
    "encoder varints" => -> {
      e = P::Encoder.new
      [0, 1, -1, 63, 64, -64, -65, 127, 128, 8191, 8192, 2**31 - 1, -2**31, 300, -300].each {|v| e.varint(v)}
      [0, 1, -1, 63, 64, 2**31, -2**31, 2**40, -2**40, 2**63 - 1, -2**63].each {|v| e.varlong(v)}
      [0, 1, 127, 128, 16383, 16384, 2**32 - 1].each {|v| e.uvarint(v)}
      e.to_s
    },
    "encoder strings bytes and tagged fields" => -> {
      e = P::Encoder.new
      e.string("héllo").nullable_string(nil).nullable_string("x").compact_string("compact é").compact_nullable_string(nil)
        .bytes("by\x00tes".b).nullable_bytes(nil).compact_bytes("cb").compact_nullable_bytes(nil)
        .records("rec").tagged_fields.tagged_fields({0 => "a".b, 2 => "bc".b}, {1 => "zz".b})
      e.string("ascii".encode(Encoding::US_ASCII)).string("ü".encode(Encoding::ISO_8859_1))
      e.raw("plain ascii utf8").raw("non ascii é utf8").raw("\xff\x01".b)
      e.to_s
    },
    "framing ascii binary and utf8" => -> {
      [P::Framing.frame("abc"), P::Framing.frame("\x00\xff\x80".b), P::Framing.frame("héllo é"), P::Framing.frame("")].join
    },
    "request frame header + body" => -> {
      h = P::RequestHeader.new(api_key: 0, api_version: 9, correlation_id: 77, client_id: "client-é")
      P::Framing.frame(h.encode(2) + "body-bytes".b)
    }
  }.freeze

  def self.fingerprint(bytes)
    bytes = bytes.b
    bytes.bytesize <= 400 ? bytes.unpack1("H*") : "sha256:#{Digest::SHA256.hexdigest(bytes)}:#{bytes.bytesize}"
  end
end
