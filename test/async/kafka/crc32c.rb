# frozen_string_literal: true

require "async/kafka"

describe "Async::Kafka::CRC32C" do
  CRC = Async::Kafka::CRC32C

  # Vectors from RFC 3720 appendix B.4 (iSCSI) plus the standard check value.
  VECTORS = {
    "123456789" => 0xE3069283,
    ("\x00".b * 32) => 0x8A9136AA,
    ("\xff".b * 32) => 0x62A8AB43,
    "" => 0
  }.freeze

  # Bit-at-a-time reference with no tables, independent of the implementation under test.
  def reference(data, crc = 0)
    crc ^= 0xffff_ffff
    data.each_byte do |byte|
      crc ^= byte
      8.times {crc = (crc & 1) == 1 ? (crc >> 1) ^ 0x82F63B78 : crc >> 1}
    end
    crc ^ 0xffff_ffff
  end

  it "documents incremental use with an expression that is actually true" do
    source = File.read(File.expand_path("../../../lib/async/kafka/record_batch/crc32c.rb", __dir__))
    line = source[/^\s*#\s+(CRC32C\.checksum\(.*\)) # => true$/, 1]
    expect(line).not.to be_nil
    expect(Async::Kafka.module_eval(line)).to be == true
  end

  VECTORS.each do |input, expected|
    it "checksums #{input.bytesize} bytes to #{format("%08X", expected)}" do
      expect(CRC.checksum(input)).to be == expected
      expect(CRC.bytewise(input)).to be == expected
    end
  end

  it "supports incremental use at every split point" do
    data = "123456789"
    (0..data.bytesize).each do |i|
      first = CRC.checksum(data.byteslice(0, i))
      expect(CRC.checksum(data.byteslice(i..), first)).to be == 0xE3069283
    end
  end

  it "matches the bit-wise reference on random buffers of awkward lengths" do
    rng = Random.new(42)
    [1, 7, 8, 9, 15, 16, 17, 255, 1000, 65_535, 65_536, 65_537, 200_000].each do |n|
      data = rng.bytes(n)
      expect(CRC.checksum(data)).to be == reference(data) if n <= 1000
      expect(CRC.checksum(data)).to be == CRC.bytewise(data)
    end
  end

  it "is independent of the string's encoding" do
    expect(CRC.checksum("\u00e9".dup.force_encoding("UTF-8"))).to be == CRC.checksum("\u00e9".b)
  end

  it "delegates to an installed implementation" do
    previous = CRC.implementation
    CRC.implementation = ->(string, crc) {[string, crc]}
    begin
      expect(CRC.checksum("abc", 7)).to be == ["abc", 7]
    ensure
      CRC.implementation = previous
    end
    expect(CRC.checksum("123456789")).to be == 0xE3069283
  end
end
