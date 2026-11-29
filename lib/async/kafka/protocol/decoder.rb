# frozen_string_literal: true

require_relative "errors"

module Async
  module Kafka
    module Protocol
      # Reads Kafka wire primitives from a String. All reads are bounds-checked and raise DecodeError.
      class Decoder
        UTF_8 = Encoding::UTF_8
        BINARY = Encoding::BINARY

        def initialize(buffer, offset = 0)
          @buf = buffer
          @pos = offset
          @size = buffer.bytesize
        end

        attr_reader :pos

        def remaining = @size - @pos
        def eof? = @pos >= @size

        def int8 = read_fixed(1, "c")
        def int16 = read_fixed(2, "s>")
        def int32 = read_fixed(4, "l>")
        def int64 = read_fixed(8, "q>")
        def uint16 = read_fixed(2, "n")
        def uint32 = read_fixed(4, "N")
        def float64 = read_fixed(8, "G")

        def bool = read_fixed(1, "C") != 0

        # Unsigned LEB128 limited to 32 bits.
        def uvarint
          byte = @buf.getbyte(@pos)
          if byte && byte < 0x80 # one byte: the common case
            @pos += 1
            return byte
          end
          result = 0
          shift = 0
          loop do
            byte = next_byte
            if shift == 28 && byte > 0x0f
              raise DecodeError, "varint overflows 32 bits"
            end
            result |= (byte & 0x7f) << shift
            return result if byte < 0x80
            shift += 7
          end
        end

        def varint
          byte = @buf.getbyte(@pos)
          if byte && byte < 0x80
            @pos += 1
            return (byte >> 1) ^ -(byte & 1)
          end
          n = uvarint
          (n >> 1) ^ -(n & 1)
        end

        def varlong
          result = 0
          shift = 0
          loop do
            byte = next_byte
            if shift == 63 && byte > 1
              raise DecodeError, "varlong overflows 64 bits"
            end
            result |= (byte & 0x7f) << shift
            break if byte < 0x80
            shift += 7
          end
          (result >> 1) ^ -(result & 1)
        end

        def uuid = take(16)

        def string
          len = int16
          raise DecodeError, "null given for non-nullable string" if len == -1
          text(len)
        end

        def nullable_string
          len = int16
          len == -1 ? nil : text(len)
        end

        def compact_string
          n = uvarint
          raise DecodeError, "null given for non-nullable compact string" if n.zero?
          compact_text(n - 1)
        end

        def compact_nullable_string
          n = uvarint
          n.zero? ? nil : compact_text(n - 1)
        end

        def bytes
          len = int32
          raise DecodeError, "null given for non-nullable bytes" if len == -1
          take(len)
        end

        def nullable_bytes
          len = int32
          len == -1 ? nil : take(len)
        end

        def compact_bytes
          n = uvarint
          raise DecodeError, "null given for non-nullable compact bytes" if n.zero?
          take(n - 1)
        end

        def compact_nullable_bytes
          n = uvarint
          n.zero? ? nil : take(n - 1)
        end

        alias_method :records, :bytes
        alias_method :nullable_records, :nullable_bytes
        alias_method :compact_records, :compact_bytes
        alias_method :compact_nullable_records, :compact_nullable_bytes

        # Returns the element count, or nil for a null array when `nullable`.
        def array_size(compact, nullable)
          n = compact ? uvarint - 1 : int32
          if n < 0
            raise DecodeError, "invalid array length #{n}" unless n == -1
            raise DecodeError, "null given for non-nullable array" unless nullable
            return nil
          end
          # Every element occupies at least one byte, so a larger count can only be corrupt input.
          raise DecodeError, "array count #{n} exceeds remaining #{remaining} bytes" if n > remaining
          n
        end

        # Reads the tagged-field section. Yields (tag, sub_decoder); the block returns true when it
        # consumed the field, otherwise the raw bytes are stored in `unknown_tags`.
        def tagged_fields(unknown_tags)
          previous = -1
          uvarint.times do
            tag = uvarint
            raise DecodeError, "invalid or out-of-order tagged field #{tag} after #{previous}" unless tag > previous
            previous = tag
            raw = take(uvarint)
            sub = Decoder.new(raw)
            if block_given? && yield(tag, sub)
              raise DecodeError, "tagged field #{tag} has #{sub.remaining} trailing bytes" unless sub.eof?
            else
              unknown_tags[tag] = raw
            end
          end
          unknown_tags
        end

        # Reads exactly `len` raw bytes as a binary String.
        def take(len)
          raise DecodeError, "negative length #{len}" if len < 0
          need(len)
          s = @buf.byteslice(@pos, len)
          @pos += len
          s.force_encoding(BINARY)
        end

        private

        def text(len)
          take(len).force_encoding(UTF_8)
        end

        # Kafka limits every string, flexible or not, to 32767 bytes.
        def compact_text(len)
          raise DecodeError, "string length #{len} exceeds 32767" if len > 0x7fff
          text(len)
        end

        def need(n)
          return if n <= @size - @pos
          raise DecodeError, "truncated input: need #{n} bytes at offset #{@pos}, #{@size - @pos} remaining"
        end

        def next_byte
          byte = @buf.getbyte(@pos)
          raise DecodeError, "truncated input: varint at offset #{@pos}" if byte.nil?
          @pos += 1
          byte
        end

        def read_fixed(n, fmt)
          need(n)
          v = @buf.unpack1(fmt, offset: @pos)
          @pos += n
          v
        end
      end
    end
  end
end
