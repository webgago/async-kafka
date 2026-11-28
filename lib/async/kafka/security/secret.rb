# frozen_string_literal: true

module Async
  module Kafka
    class Security
      # Holds a secret (a String) or a callable that returns one. `inspect` and `to_s` show a mask, so a stray
      # `puts`, log line or exception message cannot leak it; only `reveal` returns the value. A callable is
      # invoked on every `reveal`, which is how rotating credentials work.
      class Secret
        MASK = "[FILTERED]"

        def initialize(value)
          @value = value.respond_to?(:call) ? value : value.to_s.dup.freeze
          freeze
        end

        def self.wrap(value) = value.nil? ? nil : (value.is_a?(Secret) ? value : new(value))

        def dynamic? = @value.respond_to?(:call)

        def reveal
          result = @value.respond_to?(:call) ? @value.call : @value
          raise ArgumentError, "a secret callable returned nil" if result.nil?
          result
        end

        def inspect = "#<#{self.class.name} #{MASK}>"
        def to_s = MASK
        def pretty_print(pp) = pp.text(inspect)
        def marshal_dump = raise(TypeError, "a secret cannot be marshalled")
      end
    end
  end
end
