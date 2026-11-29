# frozen_string_literal: true

require_relative "optional"

module Async
  module Kafka
    module Compression
      # Snappy (attribute id 2) in the framing Kafka uses, the Xerial snappy-java `SnappyOutputStream` format. Needs the
      # `snappy` gem.
      #
      # Kafka's Java client does not write a bare snappy block. Its stream is
      #
      #   0x82 "SNAPPY" 0x00          8 bytes of magic
      #   int32 (big endian)          version, 1
      #   int32 (big endian)          minimum compatible version, 1
      #   then any number of blocks:  int32 (big endian) compressed length, followed by one raw snappy block
      #
      # Each block holds at most 32 KiB of input. A stream that does not start with the magic is read as one raw snappy
      # block, as `SnappyInputStream` does. A second header in the middle of the stream (concatenated streams) is skipped.
      # Source: xerial/snappy-java `SnappyCodec`, `SnappyOutputStream` and `SnappyInputStream`; Kafka 4.0.0
      # `SnappyCompression` uses exactly those two stream classes.
      module SnappyCodec
        extend Optional

        MAGIC = "\x82SNAPPY\x00".b.freeze
        VERSION = 1
        MIN_COMPATIBLE_VERSION = 1
        HEADER = (MAGIC + [VERSION, MIN_COMPATIBLE_VERSION].pack("NN")).freeze
        HEADER_SIZE = HEADER.bytesize
        BLOCK_SIZE = 32 * 1024 # SnappyOutputStream.DEFAULT_BLOCK_SIZE

        class << self
          def codec_name = :snappy
          def gem_name = "snappy"

          def compress(data)
            load_gem!
            out = HEADER.dup
            pos = 0
            while pos < data.bytesize
              block = ::Snappy.deflate(data.byteslice(pos, BLOCK_SIZE))
              out << [block.bytesize].pack("N") << block
              pos += BLOCK_SIZE
            end
            out
          end

          def decompress(data) = decompress_limited(data, Compression::DEFAULT_MAX_DECOMPRESSED_SIZE)

          # Refuses to inflate a block whose declared size would take the output past `max_size`.
          def decompress_limited(data, max_size)
            load_gem!
            data = data.b
            return inflate_block(data, max_size) unless data.start_with?(MAGIC)

            out = String.new(encoding: Encoding::BINARY)
            pos = HEADER_SIZE
            raise Protocol::DecodeError, "truncated snappy header" if data.bytesize < HEADER_SIZE
            while pos < data.bytesize
              raise Protocol::DecodeError, "truncated snappy block length" if data.bytesize - pos < 4
              length = data.unpack1("N", offset: pos)
              pos += 4
              if length == MAGIC.unpack1("N") # a concatenated stream starts here
                raise Protocol::DecodeError, "truncated snappy header" if data.bytesize - pos < HEADER_SIZE - 4
                pos += HEADER_SIZE - 4
                next
              end
              if length > data.bytesize - pos
                raise Protocol::DecodeError, "snappy block of #{length} bytes runs past the end of the data"
              end
              out << inflate_block(data.byteslice(pos, length), max_size - out.bytesize)
              pos += length
            end
            out
          end

          private

          def inflate_block(block, budget)
            declared = uncompressed_length(block)
            if declared > budget
              raise Protocol::DecompressionSizeError, "snappy output exceeds the size limit (block declares #{declared} bytes)"
            end
            ::Snappy.inflate(block)
          rescue ::Snappy::Error => e
            corrupt!(e)
          end

          # The raw format starts with the uncompressed length as a little-endian varint.
          def uncompressed_length(block)
            value = 0
            shift = 0
            block.each_byte.first(5).each do |byte|
              value |= (byte & 0x7f) << shift
              return value if byte < 0x80
              shift += 7
            end
            raise Protocol::DecodeError, "invalid snappy block length header"
          end
        end
      end
    end
  end
end
