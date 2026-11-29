# frozen_string_literal: true

require_relative "errors"
require_relative "encoder"
require_relative "decoder"

module Async
  module Kafka
    module Protocol
      API_VERSIONS_KEY = 18

      # Request header v1 (api_key, api_version, correlation_id, client_id) or v2 (v1 + tagged fields).
      # client_id is a NULLABLE_STRING with an int16 length in every version, even the flexible v2.
      class RequestHeader
        VALID_VERSIONS = (1..2)

        attr_accessor :api_key, :api_version, :correlation_id, :client_id, :unknown_tags

        def initialize(api_key:, api_version:, correlation_id:, client_id: nil, unknown_tags: {})
          @api_key = api_key
          @api_version = api_version
          @correlation_id = correlation_id
          @client_id = client_id
          @unknown_tags = unknown_tags
        end

        # Header version to use for a request of this API version (flexible versions use v2).
        def self.version_for(api_key, api_version)
          Messages::REGISTRY.fetch(api_key)[:request].header_version(api_version)
        end

        def encode(version)
          check!(version)
          enc = Encoder.new
          enc.int16(@api_key).int16(@api_version).int32(@correlation_id).nullable_string(@client_id)
          enc.tagged_fields(nil, @unknown_tags) if version >= 2
          enc.to_s
        end

        def self.decode(input, version)
          raise UnsupportedVersionError, "RequestHeader version #{version.inspect}" unless VALID_VERSIONS.cover?(version)
          dec = input.is_a?(Decoder) ? input : Decoder.new(input)
          header = new(api_key: dec.int16, api_version: dec.int16, correlation_id: dec.int32,
            client_id: dec.nullable_string)
          dec.tagged_fields(header.unknown_tags) if version >= 2
          header
        end

        def ==(other)
          other.instance_of?(self.class) && state == other.state
        end

        protected

        def state = [@api_key, @api_version, @correlation_id, @client_id, @unknown_tags]

        private

        def check!(version)
          return if VALID_VERSIONS.cover?(version)
          raise UnsupportedVersionError, "RequestHeader version #{version.inspect}"
        end
      end

      # Response header v0 (correlation_id) or v1 (v0 + tagged fields).
      class ResponseHeader
        VALID_VERSIONS = (0..1)

        attr_accessor :correlation_id, :unknown_tags

        def initialize(correlation_id:, unknown_tags: {})
          @correlation_id = correlation_id
          @unknown_tags = unknown_tags
        end

        # The ApiVersions response header is always v0, whatever the ApiVersions version: a client
        # cannot know the broker's flexible versions before it has parsed this very response.
        def self.version_for(api_key, api_version)
          return 0 if api_key == API_VERSIONS_KEY
          Messages::REGISTRY.fetch(api_key)[:response].header_version(api_version)
        end

        def encode(version)
          check!(version)
          enc = Encoder.new
          enc.int32(@correlation_id)
          enc.tagged_fields(nil, @unknown_tags) if version >= 1
          enc.to_s
        end

        def self.decode(input, version)
          raise UnsupportedVersionError, "ResponseHeader version #{version.inspect}" unless VALID_VERSIONS.cover?(version)
          dec = input.is_a?(Decoder) ? input : Decoder.new(input)
          header = new(correlation_id: dec.int32)
          dec.tagged_fields(header.unknown_tags) if version >= 1
          header
        end

        def ==(other)
          other.instance_of?(self.class) && correlation_id == other.correlation_id &&
            unknown_tags == other.unknown_tags
        end

        private

        def check!(version)
          return if VALID_VERSIONS.cover?(version)
          raise UnsupportedVersionError, "ResponseHeader version #{version.inspect}"
        end
      end

      # The int32 big-endian length prefix that precedes every request and response.
      module Framing
        MAX_FRAME_SIZE = 0x7fff_ffff

        # The 4-byte length prefix for a payload of `size` bytes, for writing prefix and payload separately.
        def self.prefix(size) = [size].pack("l>")

        def self.frame(payload)
          # Encoder output is already binary; only other encodings need the (copying) conversion.
          payload = payload.b unless payload.encoding == Encoding::BINARY
          prefix(payload.bytesize) << payload
        end

        # Splits one complete frame off the front of `buffer`. Returns [payload, rest], or nil if
        # the buffer does not yet hold a whole frame.
        def self.split(buffer)
          return nil if buffer.bytesize < 4
          length = buffer.unpack1("l>")
          raise DecodeError, "negative frame length #{length}" if length.negative?
          return nil if buffer.bytesize < 4 + length
          [buffer.byteslice(4, length).b, buffer.byteslice(4 + length..).b]
        end

        # Reads one frame from an object responding to #read(n) (nil or short read means EOF).
        def self.read(io)
          prefix = io.read(4)
          raise DecodeError, "connection closed while reading frame length" if prefix.nil? || prefix.bytesize < 4
          length = prefix.unpack1("l>")
          raise DecodeError, "negative frame length #{length}" if length.negative?
          return "".b if length.zero?
          payload = io.read(length)
          if payload.nil? || payload.bytesize < length
            raise DecodeError, "connection closed mid-frame (wanted #{length} bytes)"
          end
          payload
        end
      end
    end
  end
end
