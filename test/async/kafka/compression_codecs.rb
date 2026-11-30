# frozen_string_literal: true

require "async/kafka"

# The optional snappy, lz4 and zstd codecs. They are never runtime dependencies, so every test that needs a gem skips
# with a message when the gem is not installed, and the "gem missing" tests simulate the absence by making `require`
# fail inside the codec, so they run whether or not the gem is present.
describe "Async::Kafka::Compression optional codecs" do
  def comp = Async::Kafka::Compression

  def proto = Async::Kafka::Protocol

  # Hides the gem from one codec for the duration of the block: `require` raises LoadError and the loaded flag is reset.
  def without_gem(codec)
    was_loaded = codec.instance_variable_get(:@loaded)
    codec.instance_variable_set(:@loaded, false)
    codec.define_singleton_method(:require) {|feature| raise LoadError, "cannot load such file -- #{feature}"}
    yield
  ensure
    codec.singleton_class.send(:remove_method, :require)
    codec.instance_variable_set(:@loaded, was_loaded)
  end

  def payloads
    [
      "".b,
      "a".b,
      "hello kafka " * 50,
      Random.new(7).bytes(70_000), # incompressible, and more than one 32 KiB snappy block / 64 KiB lz4 block
      ("0123456789" * 20_000) # compressible, several blocks
    ]
  end

  {snappy: [2, Async::Kafka::Compression::SnappyCodec, "snappy"],
   lz4: [3, Async::Kafka::Compression::Lz4Codec, "extlz4"],
   zstd: [4, Async::Kafka::Compression::ZstdCodec, "zstd-ruby"]}.each do |name, (id, codec, gem_name)|
    describe name.to_s do
      it "is registered on the default registry under id #{id}" do
        expect(comp.default.registered?(name)).to be == true
        expect(comp.default.registered?(id)).to be == true
        expect(comp.default.name_for(id)).to be == name
      end

      it "is not registered on a bare Registry.new, but is on Registry.standard" do
        expect(comp::Registry.new.registered?(name)).to be == false
        expect(comp::Registry.standard.registered?(name)).to be == true
      end

      it "round-trips data" do
        skip "the #{gem_name} gem is not installed" unless codec.available?
        payloads.each do |data|
          compressed = comp.default.compress(name, data)
          expect(compressed.encoding).to be == Encoding::BINARY
          expect(comp.default.decompress(name, compressed)).to be == data.b
        end
      end

      it "round-trips a record batch with the attribute id #{id}" do
        skip "the #{gem_name} gem is not installed" unless codec.available?
        records = [Async::Kafka::Record.new(key: "k", value: "hello " * 500, timestamp: 1),
                   Async::Kafka::Record.new(value: "world", timestamp: 2)]
        bytes = Async::Kafka::RecordBatch.build(records, compression: name)
        expect(bytes.unpack1("s>", offset: 21) & 7).to be == id
        batch = Async::Kafka::RecordBatch.decode(bytes)
        expect(batch.compression).to be == name
        expect(batch.records.map(&:value)).to be == ["hello " * 500, "world"]
      end

      it "reports corrupt data as a DecodeError" do
        skip "the #{gem_name} gem is not installed" unless codec.available?
        compressed = comp.default.compress(name, "hello kafka " * 100)
        expect {comp.default.decompress(name, compressed.byteslice(0, compressed.bytesize / 2))}
          .to raise_exception(proto::DecodeError)
        expect {comp.default.decompress(name, "\x00garbage".b * 4)}.to raise_exception(proto::DecodeError)
      end

      it "enforces the decompressed-size limit" do
        skip "the #{gem_name} gem is not installed" unless codec.available?
        compressed = comp.default.compress(name, "\x00".b * (2 * 1024 * 1024))
        expect {comp.default.decompress(name, compressed, max_size: 1024 * 1024)}
          .to raise_exception(proto::DecompressionSizeError)
        expect(comp.default.decompress(name, compressed, max_size: 2 * 1024 * 1024).bytesize).to be == 2 * 1024 * 1024
      end

      it "raises an UnsupportedCompressionError naming the #{gem_name} gem when the gem cannot be loaded" do
        without_gem(codec) do
          expect(codec.available?).to be == false
          expect {comp.default.compress(name, "x")}.to raise_exception(
            proto::UnsupportedCompressionError, message: be =~ /:#{name}.*#{Regexp.escape(gem_name.inspect)}.*Gemfile/m
          )
          expect {comp.default.decompress(id, "x")}.to raise_exception(proto::UnsupportedCompressionError)
          # asking for the codec up front (the producer's compression: option) fails early too
          expect {comp.default.id_for(name)}.to raise_exception(proto::UnsupportedCompressionError)
          expect {Async::Kafka::RecordBatch.build([Async::Kafka::Record.new(value: "v")], compression: name)}
            .to raise_exception(proto::UnsupportedCompressionError)
        end
      end

      it "works again once the gem can be loaded" do
        skip "the #{gem_name} gem is not installed" unless codec.available?
        without_gem(codec) {expect(codec.available?).to be == false}
        expect(codec.available?).to be == true
      end
    end
  end

  it "is reported by the producer as a ConfigError when its gem is missing" do
    without_gem(comp::ZstdCodec) do
      expect {Async::Kafka::Producer::Config.build(compression: :zstd)}
        .to raise_exception(Async::Kafka::ConfigError, message: be =~ /zstd-ruby/)
    end
  end

  it "still rejects names no codec uses" do
    expect {comp.default.codec_for(:brotli)}.to raise_exception(proto::UnsupportedCompressionError)
    expect {comp.default.codec_for(6)}.to raise_exception(proto::UnsupportedCompressionError)
  end

  describe "snappy Xerial framing" do
    # Hand-built from the Xerial snappy-java format, so the bytes do not depend on the snappy gem or on this codec:
    #   header: 0x82 "SNAPPY" 0x00, int32 BE version 1, int32 BE minimum compatible version 1
    #   then blocks: int32 BE compressed length + a raw snappy block
    # (xerial/snappy-java SnappyCodec.java and SnappyOutputStream.java; Kafka's SnappyCompression writes with
    # SnappyOutputStream and reads with SnappyInputStream). The raw snappy blocks are literal-only, written by hand from
    # the snappy format description: varint uncompressed length, then a literal tag (length - 1) << 2 and the bytes.
    # This is NOT a payload captured from a Kafka broker or produced by snappy-java itself.
    def raw_literal_block(text)
      [text.bytesize].pack("C") + [(text.bytesize - 1) << 2].pack("C") + text
    end

    def xerial_stream(*texts)
      header = "\x82SNAPPY\x00".b + [1, 1].pack("NN")
      header + texts.map {|text| block = raw_literal_block(text); [block.bytesize].pack("N") + block}.join
    end

    it "has the header Xerial writes" do
      expect(comp::SnappyCodec::HEADER).to be == ["82534e41505059000000000100000001"].pack("H*")
    end

    it "decodes a hand-built Xerial stream of two blocks" do
      skip "the snappy gem is not installed" unless comp::SnappyCodec.available?
      stream = xerial_stream("hello ", "xerial world")
      expect(comp.default.decompress(:snappy, stream)).to be == "hello xerial world"
    end

    it "decodes a Xerial stream with no blocks as empty and skips a concatenated second header" do
      skip "the snappy gem is not installed" unless comp::SnappyCodec.available?
      expect(comp.default.decompress(:snappy, xerial_stream)).to be == ""
      expect(comp.default.decompress(:snappy, xerial_stream("ab") + xerial_stream("cd"))).to be == "abcd"
    end

    it "decodes a stream without the magic as one raw snappy block, like SnappyInputStream" do
      skip "the snappy gem is not installed" unless comp::SnappyCodec.available?
      expect(comp.default.decompress(:snappy, raw_literal_block("plain"))).to be == "plain"
    end

    it "writes the Xerial header, then 4-byte length prefixed blocks of at most 32 KiB input" do
      skip "the snappy gem is not installed" unless comp::SnappyCodec.available?
      data = "abc" * 30_000 # 90,000 bytes: three blocks
      out = comp.default.compress(:snappy, data)
      expect(out.byteslice(0, 16)).to be == comp::SnappyCodec::HEADER
      pos = 16
      lengths = []
      while pos < out.bytesize
        length = out.unpack1("N", offset: pos)
        lengths << ::Snappy.inflate(out.byteslice(pos + 4, length)).bytesize
        pos += 4 + length
      end
      expect(pos).to be == out.bytesize
      expect(lengths).to be == [32_768, 32_768, 90_000 - 65_536]
    end

    it "rejects a block that runs past the data and a truncated header" do
      skip "the snappy gem is not installed" unless comp::SnappyCodec.available?
      stream = xerial_stream("hello")
      expect {comp.default.decompress(:snappy, stream.byteslice(0, stream.bytesize - 1))}.to raise_exception(proto::DecodeError)
      expect {comp.default.decompress(:snappy, "\x82SNAPPY\x00".b)}.to raise_exception(proto::DecodeError)
    end

    it "refuses a block whose declared size is over the limit without inflating it" do
      skip "the snappy gem is not installed" unless comp::SnappyCodec.available?
      huge = [0xff, 0xff, 0xff, 0x7f].pack("C*") + "\x00".b # varint 268,435,455 then a bogus body
      stream = "\x82SNAPPY\x00".b + [1, 1].pack("NN") + [huge.bytesize].pack("N") + huge
      expect {comp.default.decompress(:snappy, stream, max_size: 1024)}.to raise_exception(proto::DecompressionSizeError)
    end
  end

  describe "lz4 frames as the Java client writes them" do
    # Hand-built from Kafka's Lz4BlockOutputStream (apache/kafka 4.0.0): magic 0x184D2204 little endian, FLG 0x60,
    # BD 0x40, header checksum 0x82 (xxHash32 of the two descriptor bytes, bits 8-15), blocks as a little endian int32
    # (high bit set when stored uncompressed) plus data, then a zero end mark. No content checksum. The compressed
    # block is a literal-only lz4 block (token 0x50 for five literals). Not captured from a broker.
    def java_style_frame
      header = [0x184D2204].pack("V") + [0x60, 0x40, 0x82].pack("C*")
      compressed = [0x50].pack("C") + "hello"
      stored = " lz4 frame"
      header + [compressed.bytesize].pack("V") + compressed +
        [stored.bytesize | 0x80000000].pack("V") + stored + [0].pack("V")
    end

    it "decodes a Java-style frame with a compressed and a stored block" do
      skip "the extlz4 gem is not installed" unless comp::Lz4Codec.available?
      expect(comp.default.decompress(:lz4, java_style_frame)).to be == "hello lz4 frame"
    end

    it "writes the same frame header the Java client writes (independent blocks, 64 KiB, no checksums)" do
      skip "the extlz4 gem is not installed" unless comp::Lz4Codec.available?
      out = comp.default.compress(:lz4, "hello " * 100)
      expect(out.byteslice(0, 7)).to be == [0x184D2204].pack("V") + [0x60, 0x40, 0x82].pack("C*")
      expect(out.byteslice(-4, 4)).to be == [0].pack("V") # end mark directly after the last block
    end
  end
end
