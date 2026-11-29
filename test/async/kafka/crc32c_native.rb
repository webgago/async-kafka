# frozen_string_literal: true

require "async/kafka"
require "tmpdir"
require "open3"
require "rbconfig"

describe "Async::Kafka::CRC32C native detection" do
  CRC = Async::Kafka::CRC32C
  CRC_FILE = File.expand_path("../../../lib/async/kafka/record_batch/crc32c.rb", __dir__)

  # Runs a script in a fresh Ruby that loads only crc32c.rb, with `dir` first on the load path (so a fake
  # "digest/crc32c" can be planted) and optionally the force-pure variable set. Returns the stripped stdout.
  def run_ruby(script, dir:, env: {})
    out, err, status = Open3.capture3(env.merge("RUBYOPT" => nil, "RUBYLIB" => nil), RbConfig.ruby, "-I", dir, "-e",
      "require #{CRC_FILE.inspect}; #{script}")
    raise "subprocess failed: #{err}" unless status.success?
    out.strip
  end

  def with_fake(source)
    Dir.mktmpdir do |dir|
      Dir.mkdir(File.join(dir, "digest"))
      File.write(File.join(dir, "digest", "crc32c.rb"), source) if source
      yield dir
    end
  end

  # A stand-in with the digest-crc API whose answers come from the pure implementation (loaded in the script).
  GOOD = <<~RUBY
    module Digest
      class CRC32c
        def self.checksum(string) = Async::Kafka::CRC32C.pure(string)
      end
    end
  RUBY

  WRONG = <<~RUBY
    module Digest
      class CRC32c
        def self.checksum(string) = 0
      end
    end
  RUBY

  RUBY_FALLBACK = <<~RUBY
    module Digest
      class CRC32c
        def self.checksum(string) = Async::Kafka::CRC32C.pure(string)
        def update(data) = self # a Ruby method: the C extension did not load
      end
    end
  RUBY

  it "ignores digest-crc when its C extension is missing and it runs a Ruby loop" do
    with_fake(RUBY_FALLBACK) do |dir|
      expect(run_ruby("p Async::Kafka::CRC32C.implementation_name", dir: dir)).to be == ":pure"
    end
  end

  it "uses nothing when no native library is installed" do
    with_fake("raise LoadError, 'cannot load such file -- digest/crc32c'\n") do |dir|
      expect(run_ruby("p Async::Kafka::CRC32C.implementation_name", dir: dir)).to be == ":pure"
    end
  end

  it "picks up a library that provides Digest::CRC32c and keeps results identical" do
    with_fake(GOOD) do |dir|
      script = <<~RUBY
        c = Async::Kafka::CRC32C
        data = (0..1000).map { |i| (i * 31 % 256).chr }.join.b
        same = [[data, 0], [data, 12345], ["", 0], ["123456789", 0], [data[0, 7], 99]].all? { |s, crc| c.checksum(s, crc) == c.pure(s, crc) }
        puts [c.implementation_name, same].inspect
      RUBY
      expect(run_ruby(script, dir: dir)).to be == "[:native, true]"
    end
  end

  it "ignores a library whose checksum is wrong" do
    with_fake(WRONG) do |dir|
      expect(run_ruby("p Async::Kafka::CRC32C.implementation_name", dir: dir)).to be == ":pure"
    end
  end

  it "stays pure Ruby when ASYNC_KAFKA_PURE_CRC32C is set" do
    with_fake(GOOD) do |dir|
      script = "p Async::Kafka::CRC32C.implementation_name"
      expect(run_ruby(script, dir: dir, env: {"ASYNC_KAFKA_PURE_CRC32C" => "1"})).to be == ":pure"
      expect(run_ruby(script, dir: dir, env: {"ASYNC_KAFKA_PURE_CRC32C" => "0"})).to be == ":native"
    end
  end

  it "does not replace an implementation assigned before" do
    with_fake(GOOD) do |dir|
      script = "Async::Kafka::CRC32C.implementation = nil; Async::Kafka::CRC32C.implementation = ->(s, c) { 7 }; " \
        "Async::Kafka::CRC32C.autodetect!; p [Async::Kafka::CRC32C.implementation_name, Async::Kafka::CRC32C.checksum('x')]"
      expect(run_ruby(script, dir: dir)).to be == "[:custom, 7]"
    end
  end

  it "gives the same results as pure Ruby with whatever native library is installed here" do
    native = CRC.detect_native
    skip "no native CRC-32C installed (gem install digest-crc to run this)" if native.nil?
    random = Random.new(42)
    [0, 1, 7, 8, 9, 63, 64, 65, 1000, 70_000].each do |size|
      data = random.bytes(size)
      [0, 1, 0xdeadbeef].each do |seed|
        expect(native.call(data, seed)).to be == CRC.pure(data, seed)
      end
    end
  end

  it "builds and decodes batches identically through a fake implementation installed with the hook" do
    records = Array.new(20) {|i| Async::Kafka::Record.new(timestamp: 1_700_000_000_000 + i, key: "k#{i}", value: "v" * i)}
    pure_bytes = Async::Kafka::RecordBatch.build(records)
    previous = CRC.implementation
    CRC.implementation = ->(string, crc) {CRC.pure(string, crc)}
    begin
      expect(Async::Kafka::RecordBatch.build(records)).to be == pure_bytes
      expect(Async::Kafka::RecordBatch.decode(pure_bytes).records.size).to be == 20
    ensure
      CRC.implementation = previous
    end
  end
end
