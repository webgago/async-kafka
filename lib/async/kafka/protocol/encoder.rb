# frozen_string_literal: true

require_relative "errors"

module Async
  module Kafka
    module Protocol
      # Appends Kafka wire primitives to a binary String. Method names mirror the protocol type names;
      # the `compact_` and `nullable_` prefixes select the flexible-version and nullable forms.
      class Encoder
        UTF_8 = Encoding::UTF_8
        BINARY = Encoding::BINARY
        US_ASCII = Encoding::US_ASCII

        def initialize
          @buf = String.new(capacity: 128, encoding: BINARY)
        end

        def to_s = @buf
        def bytesize = @buf.bytesize

        def int8(v)
          range!(v, -0x80, 0x7f, "int8")
          @buf << [v].pack("c")
          self
        end

        def int16(v)
          range!(v, -0x8000, 0x7fff, "int16")
          @buf << [v].pack("s>")
          self
        end

        def int32(v)
          range!(v, -0x8000_0000, 0x7fff_ffff, "int32")
          @buf << [v].pack("l>")
          self
        end

        def int64(v)
          range!(v, -0x8000_0000_0000_0000, 0x7fff_ffff_ffff_ffff, "int64")
          @buf << [v].pack("q>")
          self
        end

        def uint16(v)
          range!(v, 0, 0xffff, "uint16")
          @buf << [v].pack("n")
          self
        end

        def uint32(v)
          range!(v, 0, 0xffff_ffff, "uint32")
          @buf << [v].pack("N")
          self
        end

        def float64(v)
          @buf << [v].pack("G")
          self
        end

        def bool(v)
          raise EncodeError, "bool must be true or false, got #{v.inspect}" unless v == true || v == false
          @buf << (v ? "\x01" : "\x00")
          self
        end

        # Unsigned LEB128, limited to 32 bits like Kafka's UNSIGNED_VARINT.
        def uvarint(v)
          range!(v, 0, 0xffff_ffff, "unsigned varint")
          write_varint(v)
        end

        # Zigzag-encoded signed 32-bit varint.
        def varint(v)
          range!(v, -0x8000_0000, 0x7fff_ffff, "varint")
          write_varint(((v << 1) ^ (v >> 31)) & 0xffff_ffff)
        end

        # Zigzag-encoded signed 64-bit varint.
        def varlong(v)
          range!(v, -0x8000_0000_0000_0000, 0x7fff_ffff_ffff_ffff, "varlong")
          write_varint(((v << 1) ^ (v >> 63)) & 0xffff_ffff_ffff_ffff)
        end

        def uuid(v)
          raise EncodeError, "uuid must be 16 bytes" unless v.is_a?(String) && v.bytesize == 16
          @buf << v.b
          self
        end

        def string(v)
          raise EncodeError, "nil given for non-nullable string" if v.nil?
          s = text(v)
          int16(s.bytesize)
          raw(s)
        end

        def nullable_string(v)
          return int16(-1) if v.nil?
          string(v)
        end

        def compact_string(v)
          raise EncodeError, "nil given for non-nullable compact string" if v.nil?
          s = text(v)
          raise EncodeError, "string of #{s.bytesize} bytes exceeds 32767" if s.bytesize > 0x7fff
          uvarint(s.bytesize + 1)
          raw(s)
        end

        def compact_nullable_string(v)
          return uvarint(0) if v.nil?
          compact_string(v)
        end

        def bytes(v)
          raise EncodeError, "nil given for non-nullable bytes" if v.nil?
          int32(v.bytesize)
          raw(v)
        end

        def nullable_bytes(v)
          return int32(-1) if v.nil?
          bytes(v)
        end

        def compact_bytes(v)
          raise EncodeError, "nil given for non-nullable compact bytes" if v.nil?
          uvarint(v.bytesize + 1)
          raw(v)
        end

        def compact_nullable_bytes(v)
          return uvarint(0) if v.nil?
          compact_bytes(v)
        end

        # RECORDS is length-prefixed like bytes (compact in flexible versions) and nullable.
        alias_method :records, :bytes
        alias_method :nullable_records, :nullable_bytes
        alias_method :compact_records, :compact_bytes
        alias_method :compact_nullable_records, :compact_nullable_bytes

        # Writes the array length (int32, or unsigned varint count+1 when compact); nil list means null.
        # Returns true when elements must follow.
        def array_header(list, compact, nullable)
          if list.nil?
            raise EncodeError, "nil given for non-nullable array" unless nullable
            compact ? uvarint(0) : int32(-1)
            return false
          end
          compact ? uvarint(list.size + 1) : int32(list.size)
          true
        end

        # Writes tagged fields in ascending tag order. `known` maps tag => encoded bytes (or nil);
        # `unknown` holds tags this client did not understand, preserved from decoding.
        def tagged_fields(known = nil, unknown = nil)
          if known.nil? && (unknown.nil? || unknown.empty?)
            @buf << "\x00"
            return self
          end
          all = known ? known.dup : {}
          unknown&.each do |tag, data|
            raise EncodeError, "tag #{tag} is present in both the known and the unknown tagged fields" if all.key?(tag)
            all[tag] = data
          end
          uvarint(all.size)
          all.keys.sort.each do |tag|
            data = all[tag]
            uvarint(tag)
            uvarint(data.bytesize)
            raw(data)
          end
          self
        end

        if String.method_defined?(:append_as_bytes) # Ruby 3.4+: no encoding check, no copy
          def self.append_raw(buffer, data) = buffer.append_as_bytes(data)

          def raw(data)
            @buf.append_as_bytes(data)
            self
          end
        else
          def self.append_raw(buffer, data) = buffer << (data.encoding == BINARY || data.ascii_only? ? data : data.b)

          def raw(data)
            @buf << (data.encoding == BINARY || data.ascii_only? ? data : data.b)
            self
          end
        end

        private

        def text(v)
          enc = v.encoding
          return v if enc == UTF_8 || enc == US_ASCII || enc == BINARY
          v.encode(UTF_8)
        end

        def range!(v, min, max, type)
          unless v.is_a?(Integer) && v >= min && v <= max
            raise EncodeError, "#{v.inspect} is not a valid #{type}"
          end
        end

        # Integer#<< on a binary String appends one byte without allocating a String.
        def write_varint(v)
          while v > 0x7f
            @buf << ((v & 0x7f) | 0x80)
            v >>= 7
          end
          @buf << v
          self
        end
      end
    end
  end
end
