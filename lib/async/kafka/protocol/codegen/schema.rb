# frozen_string_literal: true

require "json"

module Async
  module Kafka
    module Protocol
      module Codegen
        class SchemaError < StandardError; end

        PRIMITIVES = %w[int8 int16 int32 int64 uint16 uint32 float64 bool string bytes uuid records].freeze

        # Removes `//` line comments without touching `//` inside JSON string values (e.g. URLs).
        def self.strip_comments(text)
          out = +""
          in_string = false
          escaped = false
          i = 0
          while i < text.length
            c = text[i]
            if in_string
              out << c
              if escaped then escaped = false
              elsif c == "\\" then escaped = true
              elsif c == '"' then in_string = false
              end
            elsif c == '"'
              in_string = true
              out << c
            elsif c == "/" && text[i + 1] == "/"
              i += 1 until i >= text.length || text[i] == "\n"
              next
            else
              out << c
            end
            i += 1
          end
          out
        end

        # "0+" => 0.., "3-5" => 3..5, "4" => 4..4, "none"/nil => nil.
        def self.parse_versions(spec)
          return nil if spec.nil? || spec == "none"
          case spec
          when /\A(\d+)\+\z/ then Integer($1)..
          when /\A(\d+)-(\d+)\z/ then Integer($1)..Integer($2)
          when /\A(\d+)\z/ then Integer($1)..Integer($1)
          else raise SchemaError, "unsupported version spec #{spec.inspect}"
          end
        end

        # Intersection of a (possibly endless) range with a finite one; nil when empty.
        def self.clip(range, valid)
          return nil if range.nil?
          first = [range.begin, valid.begin].max
          last = range.end ? [range.end, valid.end].min : valid.end
          first <= last ? first..last : nil
        end

        # `range` without the versions in `cut`; nil when nothing is left. A cut from the middle would leave
        # two ranges, which no schema needs, so it is rejected.
        def self.subtract(range, cut)
          return range if range.nil? || cut.nil?
          before = cut.begin > range.begin ? range.begin..(cut.begin - 1) : nil
          after = cut.end && (range.end.nil? || cut.end < range.end) ? (cut.end + 1)..range.end : nil
          raise SchemaError, "versions #{range} minus #{cut} is not a single range" if before && after
          before || after
        end

        def self.snake_case(name)
          name.gsub(/([A-Z]+)([A-Z][a-z])/, '\1_\2').gsub(/([a-z\d])([A-Z])/, '\1_\2').downcase
        end

        Field = Struct.new(:name, :ruby_name, :type, :array, :versions, :nullable_versions, :flexible_versions,
          :tag, :tagged_versions, :default, :struct, :ignorable, :ordinary_versions, keyword_init: true) do
          def tagged? = !tag.nil?
          def primitive? = struct.nil?
        end

        StructDef = Struct.new(:name, :fields, keyword_init: true)

        MessageDef = Struct.new(:api_key, :kind, :name, :valid_versions, :flexible_versions, :fields, :structs,
          keyword_init: true) do
          # First flexible version, or nil when no valid version is flexible.
          def flexible_from
            r = Codegen.clip(flexible_versions, valid_versions)
            r&.begin
          end
        end

        # Parses one message definition file into MessageDef.
        class Schema
          SUPPORTED_TOP = %w[apiKey type name validVersions flexibleVersions fields commonStructs listeners
            latestVersionUnstable deprecatedVersions].freeze
          SUPPORTED_FIELD = %w[name type versions nullableVersions default flexibleVersions tag taggedVersions
            ignorable mapKey entityType about fields zeroCopy].freeze

          def self.parse(text, source: "<schema>")
            new(JSON.parse(Codegen.strip_comments(text)), source).message
          rescue JSON::ParserError => e
            raise SchemaError, "#{source}: invalid JSON: #{e.message}"
          end

          attr_reader :message

          def initialize(json, source)
            @source = source
            unsupported = json.keys - SUPPORTED_TOP
            fail!("unsupported top-level keys #{unsupported.inspect}") unless unsupported.empty?
            kind = json.fetch("type")
            fail!("unsupported type #{kind.inspect}") unless %w[request response data].include?(kind)
            fail!("#{kind} messages need an apiKey") if kind != "data" && !json.key?("apiKey")
            if json.key?("headerVersions")
              fail!("headerVersions is not supported (absent from Kafka 4.0.0 definitions)")
            end

            valid = Codegen.parse_versions(json.fetch("validVersions")) or fail!("validVersions is none")
            @common = (json["commonStructs"] || []).to_h {|s| [s.fetch("name"), s]}
            @structs = {}
            fields = json.fetch("fields").map {|f| build_field(f)}
            check_unique!(fields.map(&:ruby_name), json.fetch("name"))
            @message = MessageDef.new(
              api_key: json["apiKey"], kind: kind.to_sym, name: json.fetch("name"), valid_versions: valid,
              flexible_versions: Codegen.parse_versions(json["flexibleVersions"]), fields: fields,
              structs: @structs.values
            )
          end

          private

          def fail!(msg) = raise(SchemaError, "#{@source}: #{msg}")

          def check_unique!(names, owner)
            dup = names.tally.select {|_, n| n > 1}.keys
            fail!("#{owner}: duplicate attribute names #{dup.inspect}") unless dup.empty?
          end

          def build_field(json)
            unsupported = json.keys - SUPPORTED_FIELD
            fail!("field #{json["name"]}: unsupported keys #{unsupported.inspect}") unless unsupported.empty?
            name = json.fetch("name")
            raw = json.fetch("type")
            array = raw.start_with?("[]")
            base = array ? raw[2..] : raw
            struct = nil
            if PRIMITIVES.include?(base)
              fail!("field #{name}: primitive #{base} cannot have fields") if json.key?("fields")
            else
              struct = define_struct(base, json["fields"], name)
            end
            tag = json["tag"]
            fail!("field #{name}: tag without taggedVersions") if tag && !json.key?("taggedVersions")
            fail!("field #{name}: no versions") unless json.key?("versions")
            versions = Codegen.parse_versions(json["versions"])
            tagged_versions = Codegen.parse_versions(json["taggedVersions"])
            ordinary = versions
            if tag
              unless tagged_versions && versions && tagged_versions.begin >= versions.begin &&
                  (versions.end.nil? || (tagged_versions.end && tagged_versions.end <= versions.end))
                fail!("field #{name}: taggedVersions must be a subset of versions")
              end
              # Before taggedVersions begin the field is an ordinary field (FieldSpec: versions minus taggedVersions).
              ordinary = begin
                Codegen.subtract(versions, tagged_versions)
              rescue SchemaError => e
                fail!("field #{name}: #{e.message}")
              end
            end
            Field.new(
              name: name, ruby_name: Codegen.snake_case(name), type: base, array: array, versions: versions,
              ignorable: json["ignorable"] == true, ordinary_versions: ordinary,
              nullable_versions: Codegen.parse_versions(json["nullableVersions"]),
              flexible_versions: json.key?("flexibleVersions") ? [Codegen.parse_versions(json["flexibleVersions"])] : nil,
              tag: tag, tagged_versions: tagged_versions,
              default: json["default"], struct: struct
            )
          end

          def define_struct(name, inline_fields, via)
            source = inline_fields ? {"fields" => inline_fields} : @common[name]
            fail!("field #{via}: unknown type #{name}") unless source
            if @structs.key?(name)
              fail!("struct #{name} defined twice") if inline_fields
              return @structs[name]
            end
            names = []
            struct = StructDef.new(name: name, fields: nil)
            fields = source.fetch("fields").map {|f| build_field(f).tap {|fld| names << fld.ruby_name}}
            check_unique!(names, name)
            struct.fields = fields
            @structs[name] = struct # registered after children: dependency order, deterministic
          end
        end
      end
    end
  end
end
