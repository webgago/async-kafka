# frozen_string_literal: true

require_relative "optional"

module Async
  module Kafka
    module Compression
      # ZSTD (attribute id 4), one standard zstd frame per batch. Needs the `zstd-ruby` gem (feature "zstd-ruby", constant
      # `Zstd`).
      module ZstdCodec
        extend Optional

        FRAME_MAGIC = "\x28\xB5\x2F\xFD".b.freeze
        FCS_BYTES = {0 => 0, 1 => 2, 2 => 4, 3 => 8}.freeze

        class << self
          def codec_name = :zstd
          def gem_name = "zstd-ruby"

          def compress(data)
            load_gem!
            ::Zstd.compress(data)
          end

          def decompress(data) = decompress_limited(data, Compression::DEFAULT_MAX_DECOMPRESSED_SIZE)

          # A frame header can declare the content size. Refuse a frame that declares more than `max_size` before the
          # library allocates for it. A frame without a declared size (a streaming writer) is checked after decompression.
          def decompress_limited(data, max_size)
            load_gem!
            declared = declared_size(data)
            if declared && declared > max_size
              raise Protocol::DecompressionSizeError, "zstd output exceeds the #{max_size} byte limit (frame declares #{declared} bytes)"
            end
            ::Zstd.decompress(data)
          rescue StandardError => e
            raise if e.is_a?(Protocol::Error)
            corrupt!(e)
          end

          private

          # Content size from the frame header (RFC 8878 section 3.1.1.1), or nil when absent or unparsable.
          def declared_size(data)
            return nil if data.bytesize < 6 || data.byteslice(0, 4).b != FRAME_MAGIC
            descriptor = data.getbyte(4)
            fcs_flag = descriptor >> 6
            single_segment = (descriptor >> 5) & 1
            dict_bytes = [0, 1, 2, 4][descriptor & 3]
            fcs_bytes = fcs_flag.zero? ? single_segment : FCS_BYTES.fetch(fcs_flag)
            return nil if fcs_bytes.zero?
            offset = 5 + (single_segment.zero? ? 1 : 0) + dict_bytes
            raw = data.byteslice(offset, fcs_bytes)
            return nil if raw.nil? || raw.bytesize < fcs_bytes
            value = raw.bytes.each_with_index.sum {|byte, i| byte << (8 * i)}
            fcs_bytes == 2 ? value + 256 : value
          end
        end
      end
    end
  end
end
