# frozen_string_literal: true

module Async
  module Kafka
    module Protocol
      class Error < StandardError; end

      # Raised when a buffer is truncated, malformed or inconsistent with the schema.
      class DecodeError < Error; end

      # Raised when a value cannot be represented on the wire (nil for a non-nullable field, out of range, ...).
      class EncodeError < Error; end

      # Raised for an API version outside a message's valid range.
      class UnsupportedVersionError < Error; end
    end
  end
end
