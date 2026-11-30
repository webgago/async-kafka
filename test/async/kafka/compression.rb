# frozen_string_literal: true

require "async/kafka"
require "zlib"

describe "Async::Kafka::Compression" do
  Comp = Async::Kafka::Compression
  CRec = Async::Kafka::Record
  CRB = Async::Kafka::RecordBatch
  CProto = Async::Kafka::Protocol

  def recs = [CRec.new(key: "k", value: "hello " * 100, timestamp: 1), CRec.new(value: "world", timestamp: 2)]

  # Test-only "codec": reverses the bytes and counts calls.
  def fake_codec(log = [])
    Object.new.tap do |c|
      c.define_singleton_method(:compress) {|d| log << :compress; d.reverse}
      c.define_singleton_method(:decompress) {|d| log << :decompress; d.reverse}
    end
  end

  describe "gzip" do
    it "decompresses standard gzip output" do
      data = "abc" * 1000
      expect(Comp.default.decompress(1, Zlib.gzip(data))).to be == data
      expect(Comp.default.compress(:gzip, data).byteslice(0, 2)).to be == "\x1f\x8b".b
    end

    it "reports invalid and truncated gzip as DecodeError" do
      expect {Comp.default.decompress(1, "not gzip at all")}.to raise_exception(CProto::DecodeError)
      expect {Comp.default.decompress(1, Zlib.gzip("x" * 1000).byteslice(0, 10))}.to raise_exception(CProto::DecodeError)
    end

    it "stops a decompression bomb at the configured limit" do
      bomb = Zlib.gzip("\x00".b * (8 * 1024 * 1024))
      expect(bomb.bytesize).to be < 20_000
      expect {Comp.default.decompress(1, bomb, max_size: 1024 * 1024)}.to raise_exception(CProto::DecompressionSizeError)
      expect(Comp.default.decompress(1, bomb, max_size: 8 * 1024 * 1024).bytesize).to be == 8 * 1024 * 1024
    end

    it "applies the limit through RecordBatch.decode and decode_all" do
      batch = CRB.build([CRec.new(value: "\x00".b * (2 * 1024 * 1024), timestamp: 1)], compression: :gzip)
      expect {CRB.decode(batch, max_decompressed_size: 1024 * 1024)}.to raise_exception(CProto::DecompressionSizeError)
      expect {CRB.decode_all(batch, max_decompressed_size: 1024 * 1024)}.to raise_exception(CProto::DecompressionSizeError)
      expect(CRB.decode(batch).records.first.value.bytesize).to be == 2 * 1024 * 1024
    end

    it "has a 256 MiB default limit" do
      expect(Comp::DEFAULT_MAX_DECOMPRESSED_SIZE).to be == 256 * 1024 * 1024
    end
  end

  describe "unregistered codecs" do
    it "names the codec and how to register it when decoding" do
      registry = Comp::Registry.new
      fake = Comp::Registry.new.register(:snappy, id: 2, codec: fake_codec)
      bytes = CRB.build(recs, compression: :snappy, registry: fake)
      expect {CRB.decode(bytes, registry: registry)}.to raise_exception(
        CProto::UnsupportedCompressionError,
        message: be =~ /:snappy \(id 2\) is not registered.*Compression\.register\(:snappy, id: 2\)/m
      )
      expect {CRB.decode_all(bytes, registry: registry)}.to raise_exception(CProto::UnsupportedCompressionError)
    end

    it "still reports the codec name of an unregistered batch via attributes" do
      fake = Comp::Registry.new.register(:zstd, id: 4, codec: fake_codec)
      bytes = CRB.build(recs, compression: :zstd, registry: fake)
      expect(bytes.unpack1("s>", offset: 21) & 7).to be == 4
    end

    it "raises when building with an unknown name" do
      expect {CRB.build(recs, compression: :lz4, registry: Comp::Registry.new)}.to raise_exception(
        CProto::UnsupportedCompressionError, message: be =~ /:lz4.*id: 3/
      )
    end

    it "raises for ids Kafka does not define" do
      expect {Comp::Registry.new.codec_for(6)}.to raise_exception(CProto::UnsupportedCompressionError)
    end
  end

  describe "registering codecs" do
    it "round trips a batch through a registered block codec" do
      log = []
      registry = Comp::Registry.new
      registry.register(:snappy, id: 2) do |codec|
        codec.compress {|d| log << :c; d.reverse}
        codec.decompress {|d| log << :d; d.reverse}
      end
      bytes = CRB.build(recs, compression: :snappy, registry: registry)
      batch = CRB.decode(bytes, registry: registry)
      expect(log).to be == [:c, :d]
      expect(batch.compression).to be == :snappy
      expect(batch.attributes & 7).to be == 2
      expect(batch.records).to be == [CRec.new(offset: 0, timestamp: 1, key: "k", value: "hello " * 100, headers: []),
                                      CRec.new(offset: 1, timestamp: 2, value: "world")]
    end

    it "accepts an object codec and compressing by id" do
      registry = Comp::Registry.new.register(:lz4, id: 3, codec: fake_codec)
      bytes = CRB.build(recs, compression: 3, registry: registry)
      expect(CRB.decode(bytes, registry: registry).compression).to be == :lz4
    end

    it "registers on the default registry too" do
      begin
        Comp.register(:zstd, id: 4, codec: fake_codec)
        bytes = CRB.build(recs, compression: :zstd)
        expect(CRB.decode(bytes).compression).to be == :zstd
      ensure
        Comp.default.unregister(:zstd)
        Comp.default.register(:zstd, id: 4, codec: Comp::ZstdCodec) # leave the shared default registry as we found it
      end
      expect(Comp.default.codec_for(:zstd)).to be == Comp::ZstdCodec
    end

    it "enforces the size limit on custom codecs after decompression" do
      big = Object.new
      big.define_singleton_method(:compress) {|d| d}
      big.define_singleton_method(:decompress) {|d| d}
      registry = Comp::Registry.new.register(:snappy, id: 2, codec: big)
      bytes = CRB.build([CRec.new(value: "x" * 5000, timestamp: 1)], compression: :snappy, registry: registry)
      expect {CRB.decode(bytes, registry: registry, max_decompressed_size: 1000)}.to raise_exception(CProto::DecompressionSizeError)
    end

    describe "re-registering a name or an id" do
      def tagged(tag)
        Object.new.tap do |c|
          c.define_singleton_method(:compress) {|d| tag + d}
          c.define_singleton_method(:decompress) {|d| d.delete_prefix(tag)}
        end
      end

      it "replaces the name that previously owned the id" do
        r = Comp::Registry.new
        r.register(:a, id: 2, codec: tagged("A"))
        r.register(:b, id: 2, codec: tagged("B"))
        expect(r.registered?(:a)).to be == false
        expect(r.name_for(2)).to be == :b
        expect(r.id_for(:b)).to be == 2
        expect(r.compress(2, "x")).to be == "Bx"
      end

      it "keeps the replacement when the displaced name is unregistered" do
        r = Comp::Registry.new
        r.register(:a, id: 2, codec: tagged("A"))
        r.register(:b, id: 2, codec: tagged("B"))
        r.unregister(:a)
        expect(r.registered?(:b)).to be == true
        expect(r.registered?(2)).to be == true
      end

      it "frees the old id when a name moves to another id" do
        r = Comp::Registry.new
        r.register(:a, id: 2, codec: tagged("A"))
        r.register(:a, id: 3, codec: tagged("A"))
        expect(r.registered?(2)).to be == false
        expect(r.id_for(:a)).to be == 3
        expect(r.name_for(2)).to be == :snappy # falls back to the well-known name
      end

      it "unregisters cleanly" do
        r = Comp::Registry.new
        r.register(:a, id: 2, codec: tagged("A"))
        r.unregister(:a)
        expect(r.registered?(2)).to be == false
        expect(r.registered?(:a)).to be == false
      end
    end

    it "validates registrations" do
      r = Comp::Registry.new
      expect {r.register(:x, id: 9) {}}.to raise_exception(ArgumentError)
      expect {r.register(:x, id: 2)}.to raise_exception(ArgumentError)
      expect {r.register(:x, id: 2, codec: Object.new)}.to raise_exception(ArgumentError)
      expect {r.register(:x, id: 2) {|c| c.compress {|d| d}}}.to raise_exception(ArgumentError)
    end

    it "has none and gzip built in" do
      r = Comp::Registry.new
      expect(r.registered?(:none)).to be == true
      expect(r.registered?(1)).to be == true
      expect(r.registered?(:snappy)).to be == false
      expect(r.name_for(3)).to be == :lz4
      expect(r.name_for(7)).to be == 7
    end
  end
end
