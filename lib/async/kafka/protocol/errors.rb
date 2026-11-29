# frozen_string_literal: true

require_relative "../error"

module Async
  module Kafka
    module Protocol
      # Garbled data, a schema violation or an unsupported version: asking again would not help, so these are never
      # `retriable?` (the Async::Kafka::Error default).
      class Error < Async::Kafka::Error; end

      # Raised when a buffer is truncated, malformed or inconsistent with the schema.
      class DecodeError < Error; end

      # Raised when a value cannot be represented on the wire (nil for a non-nullable field, out of range, ...).
      class EncodeError < Error; end

      # Raised for an API version outside a message's valid range, and by version negotiation when the broker
      # shares no version with this client (also available as Async::Kafka::UnsupportedVersionError).
      class UnsupportedVersionError < Error; end

      # Raised when a RecordBatch fails its CRC-32C check (or is otherwise provably corrupt).
      class CorruptBatchError < DecodeError; end

      # Raised when a batch uses a compression codec that is not registered (see Async::Kafka::Compression).
      class UnsupportedCompressionError < Error; end

      # Raised when decompressed data would exceed the configured maximum size (decompression-bomb guard).
      class DecompressionSizeError < DecodeError; end
    end
  end
end
