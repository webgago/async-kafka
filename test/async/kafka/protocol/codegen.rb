# frozen_string_literal: true

require "tmpdir"
require "json"
require "async/kafka/protocol/codegen/generator"
require "async/kafka/protocol/codegen/fetcher"
require_relative "support"

Codegen = Async::Kafka::Protocol::Codegen

describe Codegen do
  fixtures = File.expand_path("../../../fixtures/schemas", __dir__)
  generator = Codegen::Generator.new(tag: "test", schema_dir: fixtures, output_dir: "unused", apis: {"Demo" => 99}, out: StringIO.new)

  describe ".strip_comments" do
    it "removes line comments" do
      expect(Codegen.strip_comments("{\"a\": 1} // trailing\n// whole line\n{\"b\": 2}")).to be == "{\"a\": 1} \n\n{\"b\": 2}"
    end

    it "keeps // inside string values" do
      text = '{"about": "see https://example.com//x // y", "n": 1} // comment'
      expect(JSON.parse(Codegen.strip_comments(text))).to be == {"about" => "see https://example.com//x // y", "n" => 1}
    end

    it "handles escaped quotes inside strings" do
      text = '{"a": "say \"hi\" // still string"} // gone'
      expect(JSON.parse(Codegen.strip_comments(text))).to be == {"a" => 'say "hi" // still string'}
    end
  end

  describe ".parse_versions" do
    it "parses the version spec forms" do
      expect(Codegen.parse_versions("0+")).to be == (0..)
      expect(Codegen.parse_versions("3-5")).to be == (3..5)
      expect(Codegen.parse_versions("4")).to be == (4..4)
      expect(Codegen.parse_versions("none")).to be == nil
      expect(Codegen.parse_versions(nil)).to be == nil
    end

    it "rejects garbage" do
      expect {Codegen.parse_versions("3-")}.to raise_exception(Codegen::SchemaError)
    end
  end

  describe ".snake_case" do
    it "converts Kafka field names" do
      expect(Codegen.snake_case("TransactionalId")).to be == "transactional_id"
      expect(Codegen.snake_case("validateOnly")).to be == "validate_only"
      expect(Codegen.snake_case("ThrottleTimeMs")).to be == "throttle_time_ms"
      expect(Codegen.snake_case("ApiVersionsRequest")).to be == "api_versions_request"
      expect(Codegen.snake_case("SASLMechanism")).to be == "sasl_mechanism"
    end
  end

  describe Codegen::Schema do
    it "parses the fixture, including commonStructs and inline structs" do
      msg = Codegen::Schema.parse(File.read(File.join(fixtures, "DemoRequest.json")), source: "DemoRequest.json")
      expect(msg.api_key).to be == 99
      expect(msg.valid_versions).to be == (0..2)
      expect(msg.flexible_from).to be == 1
      expect(msg.structs.map(&:name)).to be == %w[Item Setting]
      expect(msg.fields.map(&:ruby_name)).to be == %w[id label items config extra]
      expect(msg.fields.last.tag).to be == 5
    end

    it "rejects unknown types, unsupported keys and headerVersions" do
      bad_type = '{"apiKey":1,"type":"request","name":"X","validVersions":"0","fields":[{"name":"A","type":"Nope","versions":"0+"}]}'
      expect {Codegen::Schema.parse(bad_type)}.to raise_exception(Codegen::SchemaError, message: be =~ /unknown type Nope/)
      bad_key = '{"apiKey":1,"type":"request","name":"X","validVersions":"0","fields":[{"name":"A","type":"int8","versions":"0+","bogusKey":true}]}'
      expect {Codegen::Schema.parse(bad_key)}.to raise_exception(Codegen::SchemaError, message: be =~ /bogusKey/)
      hv = '{"apiKey":1,"type":"request","name":"X","validVersions":"0","headerVersions":"1","fields":[]}'
      expect {Codegen::Schema.parse(hv)}.to raise_exception(Codegen::SchemaError, message: be =~ /headerVersions/)
    end
  end

  describe Codegen::Generator do
    it "renders deterministically" do
      expect(generator.render_all).to be == generator.render_all
      expect(generator.render_all.keys).to be == %w[demo_request.rb demo_response.rb registry.rb]
    end

    it "marks files as generated, with tag and licence" do
      source = generator.render_all.fetch("demo_request.rb")
      expect(source).to be =~ /GENERATED FILE - DO NOT EDIT/
      expect(source).to be =~ /Apache Kafka test message definition/
      expect(source).to be =~ /Apache License, Version 2\.0/
      expect(source).to be =~ /\A# frozen_string_literal: true/
    end

    it "produces working codecs for the fixture" do
      files = generator.render_all
      # The registry would replace the real REGISTRY, so only the message files are evaluated.
      files.except("registry.rb").each {|name, src| eval(src.sub(/^require_relative.*\n/, ""), TOPLEVEL_BINDING, name)}
      begin
        demo = Async::Kafka::Protocol::Messages::DemoRequest
        item = demo::Item.new(key: 1, blob: "\xff".b)
        req = demo.new(id: 0x01020304, label: "ab", items: [item], config: demo::Setting.new(level: 9), extra: 8)

        # v0 (classic): int32 id | string "ab" | array of 1 Item{int16 key} (Blob is v1+)
        expect(demo.new(id: 0x01020304, label: "ab", items: [demo::Item.new(key: 1)]).encode(0))
          .to be == hex("01020304 0002 6162 00000001 0001")
        # v1 (flexible): id | compact nullable "ab" | compact array{key, blob compact bytes, tagged 00} | tagged: tag 5 = int64 8
        v1 = demo.new(id: 0x01020304, label: "ab", items: [item], extra: 8)
        expect(v1.encode(1)).to be == hex("01020304 03 6162 02 0001 02 ff 00 01 05 08 0000000000000008")
        # Config is v2+ and not ignorable: a non-default value is refused rather than dropped at v1
        expect {req.encode(1)}.to raise_exception(Async::Kafka::Protocol::EncodeError, message: be =~ /config/)
        # v2 adds Config{int8 level + tagged}
        expect(req.encode(2)).to be == hex("01020304 03 6162 02 0001 02 ff 00 09 00 01 05 08 0000000000000008")
        expect(demo.decode(req.encode(2), 2)).to be == req
        # extra at its default (7) is not written
        expect(demo.new(id: 0, label: nil).encode(1)).to be == hex("00000000 00 01 00")
        expect(demo.header_version(0)).to be == 1
        expect(demo.header_version(1)).to be == 2
        expect(demo.response_header_version(1)).to be == 1

        res = Async::Kafka::Protocol::Messages::DemoResponse
        expect(res.new(throttle_time_ms: 1, names: nil).encode(1)).to be == hex("00000001 00 00")
        expect(res.new(throttle_time_ms: 1, names: ["a"]).encode(0)).to be == hex("00000001 00000001 0001 61")
      ensure
        Async::Kafka::Protocol::Messages.send(:remove_const, :DemoRequest)
        Async::Kafka::Protocol::Messages.send(:remove_const, :DemoResponse)
      end
    end

    it "writes files, is idempotent and removes stale generated files" do
      Dir.mktmpdir do |dir|
        gen = Codegen::Generator.new(tag: "test", schema_dir: fixtures, output_dir: dir, apis: {"Demo" => 99}, out: StringIO.new)
        gen.generate
        first = Dir.glob(File.join(dir, "*.rb")).sort.to_h {|f| [f, File.read(f)]}
        mtimes = first.keys.to_h {|f| [f, File.mtime(f)]}
        gen.generate
        expect(Dir.glob(File.join(dir, "*.rb")).sort.to_h {|f| [f, File.read(f)]}).to be == first
        expect(first.keys.map {|f| File.mtime(f)}).to be == mtimes.values

        File.write(File.join(dir, "stale.rb"), "# GENERATED FILE - DO NOT EDIT\n")
        File.write(File.join(dir, "hand_written.rb"), "# mine\n")
        gen.generate
        expect(File.exist?(File.join(dir, "stale.rb"))).to be == false
        expect(File.exist?(File.join(dir, "hand_written.rb"))).to be == true
      end
    end

    it "fails clearly when a schema file is missing" do
      gen = Codegen::Generator.new(tag: "t", schema_dir: fixtures, output_dir: "x", apis: {"Missing" => 1}, out: StringIO.new)
      expect {gen.render_all}.to raise_exception(Codegen::SchemaError, message: be =~ /kafka:schemas:fetch/)
    end
  end

  describe "schema edge cases" do
    # Renders a throwaway request (versions 0-2, flexible from 1) and evaluates it; yields the class.
    def with_request(fields, valid: "0-2", flexible: "1+")
      Dir.mktmpdir do |dir|
        %w[Request Response].each do |kind|
          body = {"apiKey" => 98, "type" => kind.downcase, "name" => "Edge#{kind}", "validVersions" => valid,
                  "flexibleVersions" => flexible, "fields" => (kind == "Request" ? fields : [])}
          File.write(File.join(dir, "Edge#{kind}.json"), JSON.generate(body))
        end
        gen = Codegen::Generator.new(tag: "test", schema_dir: dir, output_dir: "unused", apis: {"Edge" => 98}, out: StringIO.new)
        source = gen.render_all.fetch("edge_request.rb").sub(/^require_relative.*\n/, "")
        begin # SyntaxError is not a StandardError; report invalid generated Ruby as an ordinary failure
          RubyVM::InstructionSequence.compile(source)
        rescue SyntaxError => e
          raise "generated Ruby is invalid: #{e.message.lines.first(3).join}"
        end
        begin
          eval(source, TOPLEVEL_BINDING, "generated_edge_request.rb")
          yield Async::Kafka::Protocol::Messages::EdgeRequest
        ensure
          Async::Kafka::Protocol::Messages.send(:remove_const, :EdgeRequest) if
            Async::Kafka::Protocol::Messages.const_defined?(:EdgeRequest, false)
        end
      end
    end

    it "treats a tagged field as an ordinary field in the versions before taggedVersions" do
      field = {"name" => "Late", "type" => "int32", "versions" => "0+", "tag" => 3, "taggedVersions" => "1+", "default" => "0"}
      with_request([field]) do |klass|
        expect(klass.new(late: 7).encode(0)).to be == [7].pack("N")
        expect(klass.decode([7].pack("N"), 0).late).to be == 7
        # From v1 it is a tagged field (tag 3, size 4) and is omitted at its default.
        expect(klass.new(late: 7).encode(1)).to be == hex("01 03 04 00000007")
        expect(klass.decode(hex("01 03 04 00000007"), 1).late).to be == 7
        expect(klass.new.encode(1)).to be == hex("00")
      end
    end

    it "rejects a taggedVersions range outside versions or splitting them" do
      outside = {"name" => "A", "type" => "int32", "versions" => "1+", "tag" => 0, "taggedVersions" => "0+"}
      expect {with_request([outside]) {}}.to raise_exception(Codegen::SchemaError, message: be =~ /subset/)
      split = {"name" => "A", "type" => "int32", "versions" => "0+", "tag" => 0, "taggedVersions" => "1"}
      expect {with_request([split]) {}}.to raise_exception(Codegen::SchemaError, message: be =~ /single range/)
    end

    it "generates valid Ruby for a nullable struct field" do
      field = {"name" => "Config", "type" => "Setting", "versions" => "0+", "nullableVersions" => "0+",
               "fields" => [{"name" => "Level", "type" => "int8", "versions" => "0+"}]}
      with_request([field]) do |klass|
        expect(klass.new(config: nil).encode(0)).to be == [-1].pack("c")
        present = klass.new(config: klass::Setting.new(level: 5))
        expect(present.encode(0)).to be == hex("01 05")
        expect(klass.decode(hex("01 05"), 0)).to be == present
        expect(klass.decode(hex("ff"), 0).config).to be == nil
      end
    end

    it "generates valid Ruby for a struct that is nullable only in some versions" do
      field = {"name" => "Config", "type" => "Setting", "versions" => "0+", "nullableVersions" => "1+",
               "fields" => [{"name" => "Level", "type" => "int8", "versions" => "0+"}]}
      with_request([field]) do |klass|
        value = klass.new(config: klass::Setting.new(level: 5))
        expect(value.encode(0)).to be == hex("05")
        expect(klass.new(config: nil).encode(1)).to be == hex("ff 00")
        expect(klass.decode(value.encode(1), 1)).to be == value
      end
    end

    it "reads the Kafka null marker (00) of a tagged nullable struct as nil" do
      field = {"name" => "Config", "type" => "Setting", "versions" => "0+", "nullableVersions" => "0+", "default" => "null",
               "tag" => 0, "taggedVersions" => "0+", "fields" => [{"name" => "Level", "type" => "int8", "versions" => "0+"}]}
      with_request([field]) do |klass|
        # tag 0, size 1, marker 00 (null), no body
        expect(klass.decode(hex("01 00 01 00"), 1).config).to be == nil
        expect(klass.new(config: nil).encode(1)).to be == hex("00")
        present = klass.new(config: klass::Setting.new(level: 5))
        expect(present.encode(1)).to be == hex("01 00 03 01 05 00")
        expect(klass.decode(present.encode(1), 1)).to be == present
      end
    end

    it "writes a null of a tagged nullable struct with a non-null default as an unsigned varint 0" do
      field = {"name" => "Config", "type" => "Setting", "versions" => "0+", "nullableVersions" => "0+",
               "tag" => 0, "taggedVersions" => "0+", "fields" => [{"name" => "Level", "type" => "int8", "versions" => "0+"}]}
      with_request([field]) do |klass|
        # Kafka writes tag 0, size 1, unsigned varint 0 when a non-null default is overridden by null
        wire = klass.new(config: nil).encode(1)
        expect(wire).to be == hex("01 00 01 00")
        expect(klass.decode(wire, 1).config).to be == nil
        # the default (a fresh Setting) is not written; a different value carries marker 01
        expect(klass.new.encode(1)).to be == hex("00")
        present = klass.new(config: klass::Setting.new(level: 5))
        expect(klass.decode(present.encode(1), 1)).to be == present
      end
    end

    it "treats a null array as a non-default value the version cannot carry" do
      field = {"name" => "Topics", "type" => "[]int32", "versions" => "1+", "nullableVersions" => "1+"}
      with_request([field]) do |klass|
        expect {klass.new(topics: nil).encode(0)}.to raise_exception(Async::Kafka::Protocol::EncodeError, message: be =~ /topics/)
        expect {klass.new(topics: [1]).encode(0)}.to raise_exception(Async::Kafka::Protocol::EncodeError, message: be =~ /topics/)
        expect(klass.new.encode(0)).to be == "".b
      end
    end

    it "is enforced in the generated messages (a null OffsetFetchRequest topics at v8)" do
      request = Async::Kafka::Protocol::Messages::OffsetFetchRequest
      expect {request.new(topics: nil).encode(8)}.to raise_exception(Async::Kafka::Protocol::EncodeError, message: be =~ /topics/)
      expect(request.new(topics: nil).encode(2)).to be =~ /\xFF\xFF\xFF\xFF/n
    end

    it "refuses to drop a non-default value of a non-ignorable field the version cannot carry" do
      field = {"name" => "Late", "type" => "string", "versions" => "1+", "default" => "x"}
      ignorable = {"name" => "Quiet", "type" => "int32", "versions" => "1+", "ignorable" => true}
      with_request([field, ignorable]) do |klass|
        expect {klass.new(late: "y").encode(0)}.to raise_exception(Async::Kafka::Protocol::EncodeError, message: be =~ /EdgeRequest\.late.*version 0/)
        expect(klass.new(late: "x").encode(0)).to be == "".b # the default is not data loss
        expect(klass.new(late: "y", quiet: 5).encode(1)).to be =~ /y/
        expect(klass.new(quiet: 5).encode(0)).to be == "".b # ignorable fields are dropped silently
      end
    end

    it "checks non-ignorable arrays and fields above the last version too" do
      early = {"name" => "Early", "type" => "[]int32", "versions" => "0"}
      with_request([early], valid: "0-1", flexible: "none") do |klass|
        expect(klass.new(early: [1]).encode(0)).to be == hex("00000001 00000001")
        expect {klass.new(early: [1]).encode(1)}.to raise_exception(Async::Kafka::Protocol::EncodeError, message: be =~ /early/)
        expect(klass.new.encode(1)).to be == "".b
      end
    end

    it "is enforced in the generated messages (static membership needs JoinGroup v5+)" do
      messages = Async::Kafka::Protocol::Messages
      request = messages::JoinGroupRequest.new(group_id: "g", member_id: "m", protocol_type: "consumer", group_instance_id: "w")
      expect {request.encode(4)}.to raise_exception(Async::Kafka::Protocol::EncodeError, message: be =~ /group_instance_id/)
      expect(request.encode(5)).to be =~ /w/
      expect {messages::JoinGroupRequest.new(group_id: "g", member_id: "m", protocol_type: "consumer").encode(4)}.not.to raise_exception
    end
  end

  describe "committed generated code" do
    cache = File.expand_path("../../../../tmp/kafka-schemas/#{ENV.fetch("KAFKA_TAG", Codegen::DEFAULT_TAG)}", __dir__)
    committed = File.expand_path("../../../../lib/async/kafka/protocol/messages", __dir__)

    it "generates the API-less consumer protocol messages outside the registry" do
      [M::ConsumerProtocolSubscription, M::ConsumerProtocolAssignment].each do |klass|
        expect(klass::KIND).to be == :data
        expect(klass::VALID_VERSIONS).to be == (0..3)
        expect(klass.const_defined?(:API_KEY)).to be == false
        expect(klass).not.to be(:respond_to?, :header_version)
      end
      expect(Codegen::DATA_MESSAGES).to be == %w[ConsumerProtocolSubscription ConsumerProtocolAssignment]
      expect(Codegen.schema_files).to be(:include?, "ConsumerProtocolSubscription.json")
      expect(M::REGISTRY.values.map {|e| e[:request]}).not.to be(:include?, M::ConsumerProtocolSubscription)
    end

    it "lists exactly the APIs the registry exposes" do
      expect(M::REGISTRY.keys).to be == Codegen::APIS.values.sort
      expect(M::REGISTRY.values.map {|e| e[:name]}).to be == Codegen::APIS.sort_by {|_, k| k}.map(&:first)
    end

    it "matches a fresh regeneration from the cached schemas (skipped without the cache)" do
      next unless Dir.exist?(cache)
      gen = Codegen::Generator.new(tag: ENV.fetch("KAFKA_TAG", Codegen::DEFAULT_TAG), schema_dir: cache,
        output_dir: committed, out: StringIO.new)
      fresh = gen.render_all
      expect(fresh.keys.sort).to be == Dir.children(committed).sort
      mismatched = fresh.reject {|name, src| File.read(File.join(committed, name)) == src}.keys
      expect(mismatched).to be == []
      expect(gen.render_all).to be == fresh
    end
  end
end
