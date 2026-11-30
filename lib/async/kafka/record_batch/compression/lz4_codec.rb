# frozen_string_literal: true

require_relative "optional"

module Async
  module Kafka
    module Compression
      # LZ4 (attribute id 3) in the standard LZ4 frame format. Needs the `extlz4` gem (feature "extlz4", constant `LZ4`).
      #
      # Kafka's `Lz4BlockOutputStream` writes the plain frame (magic 0x184D2204, FLG 0x60 = version 1, independent blocks,
      # no checksums, BD 0x40 = 64 KiB blocks, header checksum byte, size-prefixed blocks, end mark) and
      # `Lz4BlockInputStream` accepts a content size and content checksum too. The "broken" header checksum quirk applies
      # to message format v0 only (see Kafka's `useBrokenFlagDescriptorChecksum`); record batches (v2) carry the correct
      # one, so a standard frame is right. We write without the content checksum, which is what the Java client writes
      # (the Java reader skips it but never verifies it).
      module Lz4Codec
        extend Optional

        # A frame with no blocks (what both Java and extlz4 write for empty input). extlz4 cannot decode it.
        EMPTY_FRAME = ([0x184D2204].pack("V") + [0x60, 0x40, 0x82].pack("C*") + [0].pack("V")).freeze

        class << self
          def codec_name = :lz4
          def gem_name = "extlz4"

          def compress(data)
            load_gem!
            ::LZ4.encode(data, checksum: false)
          end

          def decompress(data)
            load_gem!
            return "".b if data == EMPTY_FRAME
            ::LZ4.decode(data)
          rescue Protocol::Error
            raise
          rescue StandardError => e
            corrupt!(e)
          end
        end
      end
    end
  end
end
