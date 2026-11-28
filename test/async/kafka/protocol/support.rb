# frozen_string_literal: true

require "async/kafka"

module ProtocolSupport
  # Golden bytes are written as hex by hand; this parser is independent of the encoder under test.
  def self.hex(text)
    [text.delete(" \n")].pack("H*")
  end

  # Builds schema-driven random instances of generated classes (via their FIELDS metadata).
  class Filler
    STRINGS = ["", "a", "topic-1", "h\u00e9llo", "\u65e5\u672c\u8a9e", "x" * 40].freeze
    INT_RANGES = {
      int8: (-128..127), int16: (-32_768..32_767), int32: (-2_147_483_648..2_147_483_647),
      int64: (-9_223_372_036_854_775_808..9_223_372_036_854_775_807), uint16: (0..65_535), uint32: (0..4_294_967_295)
    }.freeze

    def initialize(seed)
      @rng = Random.new(seed)
    end

    # `flexible_from` is the top-level FLEXIBLE_FROM (nested structs share it).
    def fill(klass, version, flexible_from)
      flexible = !flexible_from.nil? && version >= flexible_from
      attrs = {}
      klass::FIELDS.each do |f|
        next unless f.versions&.cover?(version)
        next if f.tag && !(flexible && f.tagged_versions&.cover?(version))
        attrs[f.name] = field_value(f, version, flexible_from)
      end
      attrs[:unknown_tags] = {1000 + @rng.rand(50) => @rng.bytes(@rng.rand(0..6))} if flexible && @rng.rand < 0.5
      klass.new(**attrs)
    end

    private

    def field_value(f, version, flexible_from)
      nullable = f.nullable_versions&.cover?(version)
      return nil if nullable && @rng.rand < 0.2
      if f.array
        Array.new(@rng.rand < 0.15 ? 0 : @rng.rand(1..3)) {scalar(f, version, flexible_from)}
      else
        scalar(f, version, flexible_from)
      end
    end

    def scalar(f, version, flexible_from)
      type = f.type
      return fill(type, version, flexible_from) if type.is_a?(Class)
      case type
      when *INT_RANGES.keys then pick_int(INT_RANGES.fetch(type))
      when :bool then @rng.rand < 0.5
      when :float64 then @rng.rand * 1000
      when :string then STRINGS.sample(random: @rng)
      when :bytes, :records then @rng.bytes(@rng.rand(0..20))
      when :uuid then @rng.bytes(16)
      else raise "unhandled type #{type.inspect}"
      end
    end

    def pick_int(range)
      case @rng.rand(4)
      when 0 then range.begin
      when 1 then range.end
      else @rng.rand(range)
      end
    end
  end
end

# Short top-level aliases used by the protocol tests.
Protocol = Async::Kafka::Protocol unless defined?(Protocol)

def hex(text) = ProtocolSupport.hex(text)

# Bytes produced by running the block against a fresh Encoder.
def wire
  enc = Protocol::Encoder.new
  yield enc
  enc.to_s
end

def dec_of(text) = Protocol::Decoder.new(hex(text))

M = Async::Kafka::Protocol::Messages unless defined?(M)
