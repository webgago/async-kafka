# frozen_string_literal: true

require_relative "support"

describe "Protocol primitives" do
  def self.golden(label, hex_text, &build)
    it "encodes #{label} as #{hex_text}" do
      expect(wire(&build)).to be == hex(hex_text)
    end
  end

  def self.reads(label, hex_text, expected, &read)
    it "decodes #{hex_text} as #{label}" do
      dec = dec_of(hex_text)
      expect(read.call(dec)).to be == expected
      expect(dec.eof?).to be == true
    end
  end

  describe "fixed-width integers" do
    golden("int8 -1", "ff") {|e| e.int8(-1)}
    golden("int8 127", "7f") {|e| e.int8(127)}
    golden("int8 -128", "80") {|e| e.int8(-128)}
    golden("int16 1", "0001") {|e| e.int16(1)}
    golden("int16 -2", "fffe") {|e| e.int16(-2)}
    golden("int16 32767", "7fff") {|e| e.int16(32_767)}
    golden("int32 1", "00000001") {|e| e.int32(1)}
    golden("int32 -1", "ffffffff") {|e| e.int32(-1)}
    golden("int32 max", "7fffffff") {|e| e.int32(2_147_483_647)}
    golden("int32 min", "80000000") {|e| e.int32(-2_147_483_648)}
    golden("int64 1", "0000000000000001") {|e| e.int64(1)}
    golden("int64 -1", "ffffffffffffffff") {|e| e.int64(-1)}
    golden("int64 min", "8000000000000000") {|e| e.int64(-9_223_372_036_854_775_808)}
    golden("uint16 65535", "ffff") {|e| e.uint16(65_535)}
    golden("uint32 max", "ffffffff") {|e| e.uint32(4_294_967_295)}
    golden("float64 1.0", "3ff0000000000000") {|e| e.float64(1.0)}
    golden("float64 -2.5", "c004000000000000") {|e| e.float64(-2.5)}
    golden("bool true", "01") {|e| e.bool(true)}
    golden("bool false", "00") {|e| e.bool(false)}

    reads("int8 -128", "80", -128, &:int8)
    reads("int16 -2", "fffe", -2, &:int16)
    reads("int32 min", "80000000", -2_147_483_648, &:int32)
    reads("int64 -1", "ffffffffffffffff", -1, &:int64)
    reads("int64 max", "7fffffffffffffff", 9_223_372_036_854_775_807, &:int64)
    reads("uint16", "ffff", 65_535, &:uint16)
    reads("uint32", "ffffffff", 4_294_967_295, &:uint32)
    reads("float64 -2.5", "c004000000000000", -2.5, &:float64)
    reads("bool true", "01", true, &:bool)
    reads("bool false", "00", false, &:bool)

    it "accepts only true and false as bool" do
      [nil, 0, 1, "false", "true", :true].each do |bad|
        expect {wire {|e| e.bool(bad)}}.to raise_exception(Protocol::EncodeError)
      end
    end

    it "rejects out-of-range values" do
      expect {wire {|e| e.int8(128)}}.to raise_exception(Protocol::EncodeError)
      expect {wire {|e| e.int16(40_000)}}.to raise_exception(Protocol::EncodeError)
      expect {wire {|e| e.int32(2**31)}}.to raise_exception(Protocol::EncodeError)
      expect {wire {|e| e.uint16(-1)}}.to raise_exception(Protocol::EncodeError)
      expect {wire {|e| e.int32("1")}}.to raise_exception(Protocol::EncodeError)
    end
  end

  describe "varints" do
    golden("uvarint 0", "00") {|e| e.uvarint(0)}
    golden("uvarint 127", "7f") {|e| e.uvarint(127)}
    golden("uvarint 128", "8001") {|e| e.uvarint(128)}
    golden("uvarint 300", "ac02") {|e| e.uvarint(300)}
    golden("uvarint 2^31-1", "ffffffff07") {|e| e.uvarint(2_147_483_647)}
    golden("uvarint 2^32-1", "ffffffff0f") {|e| e.uvarint(4_294_967_295)}
    golden("varint 0", "00") {|e| e.varint(0)}
    golden("varint -1", "01") {|e| e.varint(-1)}
    golden("varint 1", "02") {|e| e.varint(1)}
    golden("varint -2", "03") {|e| e.varint(-2)}
    golden("varint 2^31-1", "feffffff0f") {|e| e.varint(2_147_483_647)}
    golden("varint -2^31", "ffffffff0f") {|e| e.varint(-2_147_483_648)}
    golden("varlong -1", "01") {|e| e.varlong(-1)}
    golden("varlong 2^63-1", "feffffffffffffffff01") {|e| e.varlong(9_223_372_036_854_775_807)}
    golden("varlong -2^63", "ffffffffffffffffff01") {|e| e.varlong(-9_223_372_036_854_775_808)}

    reads("uvarint 0", "00", 0, &:uvarint)
    reads("uvarint 127", "7f", 127, &:uvarint)
    reads("uvarint 128", "8001", 128, &:uvarint)
    reads("uvarint 300", "ac02", 300, &:uvarint)
    reads("uvarint 2^31-1", "ffffffff07", 2_147_483_647, &:uvarint)
    reads("uvarint 2^32-1", "ffffffff0f", 4_294_967_295, &:uvarint)
    reads("varint -1", "01", -1, &:varint)
    reads("varint 1", "02", 1, &:varint)
    reads("varint -2^31", "ffffffff0f", -2_147_483_648, &:varint)
    reads("varint 2^31-1", "feffffff0f", 2_147_483_647, &:varint)
    reads("varlong -2^63", "ffffffffffffffffff01", -9_223_372_036_854_775_808, &:varlong)
    reads("varlong 2^63-1", "feffffffffffffffff01", 9_223_372_036_854_775_807, &:varlong)

    it "accepts a non-minimal but in-range uvarint" do
      expect(dec_of("8000").uvarint).to be == 0
    end

    it "raises on uvarint overflow" do
      expect {dec_of("ffffffff7f").uvarint}.to raise_exception(Protocol::DecodeError, message: be =~ /overflow/)
      expect {dec_of("80808080808001").uvarint}.to raise_exception(Protocol::DecodeError, message: be =~ /overflow/)
    end

    it "raises on varlong overflow" do
      expect {dec_of("ffffffffffffffffff7f").varlong}.to raise_exception(Protocol::DecodeError, message: be =~ /overflow/)
    end

    it "raises on a truncated varint" do
      expect {dec_of("80").uvarint}.to raise_exception(Protocol::DecodeError, message: be =~ /truncated/)
      expect {dec_of("").uvarint}.to raise_exception(Protocol::DecodeError)
    end
  end

  describe "strings" do
    golden("string abc", "0003616263") {|e| e.string("abc")}
    golden("string empty", "0000") {|e| e.string("")}
    golden("string e-acute", "0002c3a9") {|e| e.string("\u00e9")}
    golden("nullable_string nil", "ffff") {|e| e.nullable_string(nil)}
    golden("nullable_string abc", "0003616263") {|e| e.nullable_string("abc")}
    golden("compact_string abc", "04616263") {|e| e.compact_string("abc")}
    golden("compact_string empty", "01") {|e| e.compact_string("")}
    golden("compact_nullable_string nil", "00") {|e| e.compact_nullable_string(nil)}
    golden("compact_nullable_string empty", "01") {|e| e.compact_nullable_string("")}

    reads("string abc", "0003616263", "abc", &:string)
    reads("string empty", "0000", "", &:nullable_string)
    reads("nullable_string null", "ffff", nil, &:nullable_string)
    reads("compact_string abc", "04616263", "abc", &:compact_string)
    reads("compact_nullable_string null", "00", nil, &:compact_nullable_string)
    reads("compact_nullable_string empty", "01", "", &:compact_nullable_string)

    describe "the 32767 byte limit of compact strings" do
      def compact_payload(size) = Protocol::Encoder.new.uvarint(size + 1).raw("a" * size).to_s

      it "rejects longer compact strings on decode" do
        expect {Protocol::Decoder.new(compact_payload(32_768)).compact_string}.to raise_exception(Protocol::DecodeError, message: be =~ /32767/)
        expect {Protocol::Decoder.new(compact_payload(32_768)).compact_nullable_string}.to raise_exception(Protocol::DecodeError, message: be =~ /32767/)
      end

      it "accepts the maximum on decode and encode" do
        expect(Protocol::Decoder.new(compact_payload(32_767)).compact_string.bytesize).to be == 32_767
        expect(wire {|e| e.compact_string("a" * 32_767)}.bytesize).to be == 32_767 + 3
      end

      it "rejects longer compact strings on encode" do
        expect {Protocol::Encoder.new.compact_string("a" * 32_768)}.to raise_exception(Protocol::EncodeError, message: be =~ /32767/)
        expect {Protocol::Encoder.new.compact_nullable_string("a" * 32_768)}.to raise_exception(Protocol::EncodeError, message: be =~ /32767/)
      end
    end

    it "decodes strings as UTF-8" do
      s = dec_of("0002c3a9").string
      expect(s.encoding).to be == Encoding::UTF_8
      expect(s).to be == "\u00e9"
    end

    it "rejects nil for non-nullable strings, both ways" do
      expect {wire {|e| e.string(nil)}}.to raise_exception(Protocol::EncodeError)
      expect {wire {|e| e.compact_string(nil)}}.to raise_exception(Protocol::EncodeError)
      expect {dec_of("ffff").string}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("00").compact_string}.to raise_exception(Protocol::DecodeError)
    end

    it "raises on truncated strings" do
      expect {dec_of("00056162").string}.to raise_exception(Protocol::DecodeError, message: be =~ /truncated/)
      expect {dec_of("00").string}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("056162").compact_string}.to raise_exception(Protocol::DecodeError)
    end

    it "encodes non-UTF-8 strings by transcoding" do
      latin1 = "\u00e9".encode(Encoding::ISO_8859_1)
      expect(wire {|e| e.string(latin1)}).to be == hex("0002c3a9")
    end
  end

  describe "bytes" do
    golden("bytes 010203", "00000003010203") {|e| e.bytes("\x01\x02\x03".b)}
    golden("bytes empty", "00000000") {|e| e.bytes("".b)}
    golden("nullable_bytes nil", "ffffffff") {|e| e.nullable_bytes(nil)}
    golden("compact_bytes 010203", "04010203") {|e| e.compact_bytes("\x01\x02\x03".b)}
    golden("compact_bytes empty", "01") {|e| e.compact_bytes("".b)}
    golden("compact_nullable_bytes nil", "00") {|e| e.compact_nullable_bytes(nil)}
    golden("records null", "ffffffff") {|e| e.nullable_records(nil)}
    golden("records 01", "0000000101") {|e| e.nullable_records("\x01".b)}
    golden("compact records 01", "0201") {|e| e.compact_nullable_records("\x01".b)}

    reads("bytes", "00000003010203", "\x01\x02\x03".b, &:bytes)
    reads("nullable_bytes null", "ffffffff", nil, &:nullable_bytes)
    reads("nullable_bytes empty", "00000000", "".b, &:nullable_bytes)
    reads("compact_bytes", "04010203", "\x01\x02\x03".b, &:compact_bytes)
    reads("compact_nullable_bytes null", "00", nil, &:compact_nullable_bytes)
    reads("records", "0000000101", "\x01".b, &:nullable_records)

    it "returns binary strings" do
      expect(dec_of("0000000101").bytes.encoding).to be == Encoding::BINARY
    end

    it "raises on truncated bytes" do
      expect {dec_of("0000000501").bytes}.to raise_exception(Protocol::DecodeError, message: be =~ /truncated/)
    end

    it "preserves non-ASCII bytes appended after UTF-8 text" do
      out = wire {|e| e.string("\u00e9").bytes("\xff\xfe".b)}
      expect(out).to be == hex("0002c3a9 00000002 fffe")
    end
  end

  describe "arrays" do
    it "writes array headers" do
      expect(wire {|e| e.array_header([1, 2], false, false)}).to be == hex("00000002")
      expect(wire {|e| e.array_header(nil, false, true)}).to be == hex("ffffffff")
      expect(wire {|e| e.array_header([1, 2], true, false)}).to be == hex("03")
      expect(wire {|e| e.array_header([], true, false)}).to be == hex("01")
      expect(wire {|e| e.array_header(nil, true, true)}).to be == hex("00")
    end

    it "rejects a null non-nullable array" do
      expect {wire {|e| e.array_header(nil, false, false)}}.to raise_exception(Protocol::EncodeError)
    end

    it "reads array sizes" do
      expect(dec_of("00000002 0000").array_size(false, false)).to be == 2
      expect(dec_of("ffffffff").array_size(false, true)).to be == nil
      expect(dec_of("03 0000").array_size(true, false)).to be == 2
      expect(dec_of("01").array_size(true, false)).to be == 0
      expect(dec_of("00").array_size(true, true)).to be == nil
    end

    it "rejects null arrays when not nullable and absurd counts" do
      expect {dec_of("ffffffff").array_size(false, false)}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("00").array_size(true, false)}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("fffffffe").array_size(false, true)}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("7fffffff").array_size(false, false)}.to raise_exception(Protocol::DecodeError, message: be =~ /exceeds/)
    end
  end

  describe "uuid" do
    golden("uuid", "000102030405060708090a0b0c0d0e0f") {|e| e.uuid((0..15).to_a.pack("C*"))}
    reads("uuid", "000102030405060708090a0b0c0d0e0f", (0..15).to_a.pack("C*"), &:uuid)

    it "requires 16 bytes" do
      expect {wire {|e| e.uuid("short")}}.to raise_exception(Protocol::EncodeError)
      expect {dec_of("0001").uuid}.to raise_exception(Protocol::DecodeError)
    end
  end

  describe "tagged fields" do
    golden("no tagged fields", "00") {|e| e.tagged_fields}
    golden("empty hashes", "00") {|e| e.tagged_fields({}, {})}

    # count=2; tag 0, size 1, 01; tag 1, size 2, aabb  (tags sorted ascending)
    golden("two known fields, sorted", "02 00 01 01  01 02 aabb") do |e|
      e.tagged_fields({1 => "\xaa\xbb".b, 0 => "\x01".b})
    end

    # known tag 1, unknown tag 99 (0x63) of one byte
    golden("known plus unknown", "02 01 01 07  63 01 ab") do |e|
      e.tagged_fields({1 => "\x07".b}, {99 => "\xab".b})
    end

    it "rejects a tag present in both the known and the unknown payloads" do
      expect {wire {|e| e.tagged_fields({1 => "a"}, {1 => "b"})}}.to raise_exception(Protocol::EncodeError, message: be =~ /tag 1/)
    end

    it "skips unknown tagged fields and preserves them" do
      dec = dec_of("02 05 03 010203  07 00 ff")
      unknown = {}
      dec.tagged_fields(unknown)
      expect(unknown).to be == {5 => "\x01\x02\x03".b, 7 => "".b}
      expect(dec.remaining).to be == 1
    end

    it "lets a block claim known tags and leaves the rest unknown" do
      dec = dec_of("02 00 02 abcd  09 01 ee")
      unknown = {}
      seen = nil
      dec.tagged_fields(unknown) do |tag, sub|
        next false unless tag == 0
        seen = sub.uint16
        true
      end
      expect(seen).to be == 0xabcd
      expect(unknown).to be == {9 => "\xee".b}
    end

    it "raises when a claimed field has trailing bytes" do
      dec = dec_of("01 00 02 abcd")
      expect do
        dec.tagged_fields({}) {|_tag, sub| sub.int8; true}
      end.to raise_exception(Protocol::DecodeError, message: be =~ /trailing/)
    end

    it "raises on truncated tagged fields" do
      expect {dec_of("01 00 05 0102").tagged_fields({})}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("02 00 00").tagged_fields({})}.to raise_exception(Protocol::DecodeError)
    end

    it "rejects a duplicated tag" do
      expect {dec_of("02 05 01 aa  05 01 bb").tagged_fields({})}.to raise_exception(Protocol::DecodeError, message: be =~ /out-of-order/)
    end

    it "rejects out-of-order tags" do
      expect {dec_of("02 06 01 aa  05 01 bb").tagged_fields({})}.to raise_exception(Protocol::DecodeError, message: be =~ /out-of-order/)
    end
  end

  describe "truncated fixed-width input" do
    it "raises DecodeError for each type" do
      expect {dec_of("000102").int32}.to raise_exception(Protocol::DecodeError, message: be =~ /truncated/)
      expect {dec_of("00").int16}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("").int8}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("0000000000").int64}.to raise_exception(Protocol::DecodeError)
      expect {dec_of("00000000").float64}.to raise_exception(Protocol::DecodeError)
    end
  end
end
