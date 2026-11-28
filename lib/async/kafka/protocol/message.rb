# frozen_string_literal: true

require_relative "errors"
require_relative "encoder"
require_relative "decoder"

module Async
  module Kafka
    module Protocol
      # Schema metadata for one field, exposed by generated classes as FIELDS (used by tests and tooling;
      # the generated encode/decode code does not interpret it).
      #   type: a primitive Symbol (:int16, :string, :uuid, ...) or the generated struct Class.
      FieldSpec = Data.define(:name, :type, :array, :versions, :nullable_versions, :tag, :tagged_versions)

      # Behaviour shared by every generated message and struct class. The generated class supplies
      # ATTRIBUTES, FIELDS, #write(encoder, version) and .read(decoder, version).
      module Message
        EMPTY_BYTES = "".b.freeze
        ZERO_UUID = ("\x00" * 16).b.freeze

        def self.included(base)
          base.extend(ClassMethods)
        end

        module ClassMethods
          # Decodes from a binary String (which must be consumed entirely) or from a Decoder positioned
          # at the start of the value.
          def decode(input, version)
            check_version!(version)
            return read(input, version) if input.is_a?(Decoder)

            decoder = Decoder.new(input)
            message = read(decoder, version)
            unless decoder.eof?
              raise DecodeError, "#{name}: #{decoder.remaining} trailing bytes after decoding v#{version}"
            end
            message
          end

          def supports?(version)
            !const_defined?(:VALID_VERSIONS, false) || self::VALID_VERSIONS.cover?(version)
          end

          def check_version!(version)
            return if version.is_a?(Integer) && supports?(version)
            raise UnsupportedVersionError, "#{name} does not support version #{version.inspect} " \
              "(valid: #{self::VALID_VERSIONS})"
          end
        end

        # Body only, no frame length and no header.
        def encode(version)
          self.class.check_version!(version)
          encoder = Encoder.new
          write(encoder, version)
          encoder.to_s
        end

        def to_h
          self.class::ATTRIBUTES.to_h {|attr| [attr, public_send(attr)]}
        end

        def ==(other)
          other.instance_of?(self.class) && to_h == other.to_h && unknown_tags == other.unknown_tags
        end
        alias_method :eql?, :==

        def hash
          [self.class, to_h, unknown_tags].hash
        end

        def inspect
          fields = to_h.map {|k, v| "#{k}=#{v.inspect}"}
          fields << "unknown_tags=#{unknown_tags.inspect}" unless unknown_tags.empty?
          "#<#{self.class.name} #{fields.join(" ")}>"
        end
      end
    end
  end
end
