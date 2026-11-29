# frozen_string_literal: true

module Async
  module Kafka
    # CRC-32C (Castagnoli, reflected polynomial 0x82F63B78) as used by RecordBatch v2.
    #
    # `checksum` supports incremental use: feed the previous result back in as `crc`.
    #
    #   CRC32C.checksum("56789", CRC32C.checksum("1234")) == CRC32C.checksum("123456789") # => true
    #
    # The default implementation is table-driven "slice-by-8" in pure Ruby. When the `digest-crc` gem (a C extension,
    # about 15 times faster) is installed, it is picked up automatically at load time: this gem lists no
    # dependency on it, you add `gem "digest-crc"` to your own Gemfile. Set ASYNC_KAFKA_PURE_CRC32C=1 to keep the
    # pure Ruby version even then. Any other implementation can be plugged in by assigning a callable taking
    # (string, crc) to `CRC32C.implementation=` (nil restores pure Ruby).
    module CRC32C
      POLYNOMIAL = 0x82F63B78

      BYTE_TABLE = Array.new(256) do |n|
        c = n
        8.times {c = (c & 1).zero? ? c >> 1 : (c >> 1) ^ POLYNOMIAL}
        c
      end.freeze

      # SLICES[k][b] is the CRC of byte b followed by k zero bytes; slice-by-8 combines eight of them.
      SLICES = begin
        tables = [BYTE_TABLE]
        7.times do
          prev = tables.last
          tables << Array.new(256) {|i| (prev[i] >> 8) ^ BYTE_TABLE[prev[i] & 0xff]}.freeze
        end
        tables.freeze
      end

      T0, T1, T2, T3, T4, T5, T6, T7 = SLICES

      # Input is unpacked in pieces of this many bytes to bound the temporary Array.
      CHUNK = 64 * 1024

      # Environment variable that disables the automatic use of a native implementation.
      FORCE_PURE_ENV = "ASYNC_KAFKA_PURE_CRC32C"

      class << self
        # Optional hook for an accelerated implementation: a callable (string, crc) -> Integer.
        attr_accessor :implementation

        # A callable backed by an installed native CRC-32C (the `digest-crc` gem's `digest/crc32c`), or nil when there is
        # none. A library that answers the check value "123456789" wrongly, or
        # that runs in Ruby because its C extension did not load, is not used. A non-zero starting `crc`
        # (incremental use) goes through the pure version, so the callable accepts the same arguments as `checksum`.
        def detect_native
          require "digest/crc32c"
          native = ::Digest::CRC32c
          return nil unless native.respond_to?(:checksum) && native.checksum("123456789") == 0xE3069283
          # digest-crc falls back to a Ruby table loop when its C extension did not load: slower than ours.
          return nil if native.method_defined?(:update) && native.instance_method(:update).source_location
          ->(string, crc) { crc.zero? ? native.checksum(string) : pure(string, crc) }
        rescue LoadError, NameError, NoMethodError, TypeError
          nil
        end

        # The implementation in use: :native (picked up automatically), :custom (assigned) or :pure.
        def implementation_name
          return :pure if implementation.nil?
          implementation.equal?(@detected) ? :native : :custom
        end

        # Installs what `detect_native` finds unless FORCE_PURE_ENV is set; called once when this file loads.
        def autodetect!
          return if ENV[FORCE_PURE_ENV].to_s.strip.then {|v| !v.empty? && v != "0"}
          @detected = detect_native
          self.implementation ||= @detected
        end

        def checksum(string, crc = 0)
          return implementation.call(string, crc) if implementation
          pure(string, crc)
        end

        # Pure-Ruby slice-by-8; always available, used by tests as the reference for the hook.
        def pure(string, crc = 0)
          crc ^= 0xffff_ffff
          size = string.bytesize
          pos = 0
          while size - pos >= 8
            len = [size - pos, CHUNK].min & ~7
            words = string.byteslice(pos, len).unpack("V*")
            i = 0
            n = words.size
            while i < n
              lo = words[i] ^ crc
              hi = words[i + 1]
              crc = T7[lo & 0xff] ^ T6[(lo >> 8) & 0xff] ^ T5[(lo >> 16) & 0xff] ^ T4[lo >> 24] ^
                    T3[hi & 0xff] ^ T2[(hi >> 8) & 0xff] ^ T1[(hi >> 16) & 0xff] ^ T0[hi >> 24]
              i += 2
            end
            pos += len
          end
          while pos < size
            crc = T0[(crc ^ string.getbyte(pos)) & 0xff] ^ (crc >> 8)
            pos += 1
          end
          crc ^ 0xffff_ffff
        end

        # Simple byte-at-a-time version, kept for benchmarking and as a cross-check in tests.
        def bytewise(string, crc = 0)
          crc ^= 0xffff_ffff
          string.each_byte {|b| crc = BYTE_TABLE[(crc ^ b) & 0xff] ^ (crc >> 8)}
          crc ^ 0xffff_ffff
        end
      end
    end

    CRC32C.autodetect!
  end
end
