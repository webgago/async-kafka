# frozen_string_literal: true

require "zlib"
require_relative "../protocol/errors"
require_relative "compression/optional"
require_relative "compression/snappy_codec"
require_relative "compression/lz4_codec"
require_relative "compression/zstd_codec"

module Async
  module Kafka
    # Compression codecs keyed by the RecordBatch attribute id (bits 0-2).
    #
    # `none` and `gzip` are built in (gzip via stdlib zlib). Snappy (id 2), LZ4 (id 3) and ZSTD (id 4) are registered on
    # `Compression.default` too, but each one only works when its gem can be loaded, and the gem is never a dependency
    # of async-kafka: add the ones you use to your Gemfile.
    #
    #   snappy  -> gem "snappy"      (Xerial framing, as the Java client writes it)
    #   lz4     -> gem "extlz4"      (standard LZ4 frame)
    #   zstd    -> gem "zstd-ruby"
    #
    # Without the gem, using the codec raises Protocol::UnsupportedCompressionError that names the gem. You can still
    # register your own implementation for any id, for example zstd with another binding:
    #
    #   Compression.register(:zstd, id: 4) do |codec|
    #     codec.compress {|data| Zstd.compress(data)}
    #     codec.decompress {|data| Zstd.decompress(data)}
    #   end
    #
    # or with any object that responds to `compress(String)` and `decompress(String)`:
    #
    #   Compression.register(:zstd, id: 4, codec: MyZstd)
    #
    # Registries are plain objects. `Compression.default` is the one RecordBatch uses unless a `registry:` is passed.
    module Compression
      DEFAULT_MAX_DECOMPRESSED_SIZE = 256 * 1024 * 1024

      # Names for the ids Kafka defines, so a batch can report its codec even when it is not registered.
      KNOWN_IDS = {0 => :none, 1 => :gzip, 2 => :snappy, 3 => :lz4, 4 => :zstd}.freeze

      # Collects the blocks given to `register`.
      class CodecBuilder
        def compress(&block)
          @compress = block
        end

        def decompress(&block)
          @decompress = block
        end

        def build(name)
          unless @compress && @decompress
            raise ArgumentError, "codec #{name.inspect} needs both `compress` and `decompress` blocks"
          end
          Callables.new(@compress, @decompress)
        end
      end

      Callables = Struct.new(:compress_proc, :decompress_proc) do
        def compress(data) = compress_proc.call(data)
        def decompress(data) = decompress_proc.call(data)
      end

      # Identity codec for compression type 0.
      module None
        def self.compress(data) = data
        def self.decompress(data) = data
      end

      # Standard gzip framing (RFC 1952), as written by the Java client's GZIPOutputStream.
      module Gzip
        WBITS = Zlib::MAX_WBITS + 16 # gzip header and trailer
        CHUNK = 64 * 1024

        def self.compress(data) = Zlib.gzip(data)

        MAGIC = "\x1f\x8b".b.freeze

        # Streams the output so a decompression bomb is rejected as soon as `max_size` is exceeded (the limit covers all
        # members together). Every gzip member is decoded, in order (RFC 1952 allows concatenation); bytes after the
        # last member that do not start a gzip header are ignored.
        def self.decompress(data, max_size = DEFAULT_MAX_DECOMPRESSED_SIZE)
          out = String.new(encoding: Encoding::BINARY)
          rest = data
          loop do
            rest = inflate_member(rest, out, max_size)
            break unless rest.bytesize >= MAGIC.bytesize && rest.byteslice(0, 2).b == MAGIC
          end
          out
        end

        # Inflates the first member of `data` into `out`; returns the bytes after it.
        def self.inflate_member(data, out, max_size)
          inflater = Zlib::Inflate.new(WBITS)
          begin
            pos = 0
            while pos < data.bytesize
              inflater.inflate(data.byteslice(pos, CHUNK)) do |piece|
                out << piece
                if out.bytesize > max_size
                  raise Protocol::DecompressionSizeError, "gzip output exceeds the #{max_size} byte limit"
                end
              end
              pos += CHUNK
              break if inflater.finished?
            end
            raise Protocol::DecodeError, "truncated gzip stream" unless inflater.finished?
            data.byteslice(inflater.total_in, data.bytesize) || "".b # total_in: what this member consumed
          rescue Zlib::Error => e
            raise Protocol::DecodeError, "invalid gzip data: #{e.message}"
          ensure
            inflater.close
          end
        end
      end

      # A set of codecs addressable by name and by attribute id.
      class Registry
        # A registry with `none` and `gzip` plus the optional snappy, lz4 and zstd codecs (the same set as
        # `Compression.default` starts with).
        def self.standard = new.register_optional_codecs

        def initialize
          @by_name = {}
          @by_id = {}
          register(:none, id: 0, codec: None)
          register(:gzip, id: 1, codec: Gzip)
        end

        def register(name, id:, codec: nil, &block)
          name = name.to_sym
          raise ArgumentError, "compression id must be 0..7, got #{id.inspect}" unless id.is_a?(Integer) && (0..7).cover?(id)
          if codec.nil?
            raise ArgumentError, "give a codec: object or a block" unless block
            builder = CodecBuilder.new
            block.call(builder)
            codec = builder.build(name)
          end
          unless codec.respond_to?(:compress) && codec.respond_to?(:decompress)
            raise ArgumentError, "codec must respond to compress and decompress"
          end
          # Keep both maps one-to-one: drop what this registration displaces (the name's old id and the id's old name).
          old_id, = @by_name[name]
          @by_id.delete(old_id) if old_id
          old_name, = @by_id[id]
          @by_name.delete(old_name) if old_name
          @by_name[name] = [id, codec].freeze
          @by_id[id] = [name, codec].freeze
          self
        end

        # Registers snappy (id 2), lz4 (3) and zstd (4). Each works only if its gem loads; see the module comment.
        def register_optional_codecs
          register(:snappy, id: 2, codec: SnappyCodec)
          register(:lz4, id: 3, codec: Lz4Codec)
          register(:zstd, id: 4, codec: ZstdCodec)
        end

        def unregister(name)
          name = name.to_sym
          id, = @by_name.delete(name)
          @by_id.delete(id) if id && @by_id[id]&.first == name
          self
        end

        def registered?(name_or_id)
          name_or_id.is_a?(Integer) ? @by_id.key?(name_or_id) : @by_name.key?(name_or_id.to_sym)
        end

        # Attribute id for a codec name (or an id, validated). A codec that needs a gem is checked here, so asking for
        # snappy, lz4 or zstd without its gem fails early (the producer reports it as a ConfigError at start-up).
        def id_for(name_or_id)
          if name_or_id.is_a?(Integer)
            codec = codec_for(name_or_id)
            id = name_or_id
          else
            entry = @by_name[name_or_id.to_sym] or raise unsupported(name_or_id.to_sym, nil)
            id, codec = entry
          end
          codec.load_gem! if codec.respond_to?(:load_gem!)
          id
        end

        # Name for an attribute id: registered name, else the well-known name, else the id.
        def name_for(id)
          @by_id[id]&.first || KNOWN_IDS[id] || id
        end

        def codec_for(name_or_id)
          if name_or_id.is_a?(Integer)
            @by_id[name_or_id]&.last or raise unsupported(KNOWN_IDS[name_or_id], name_or_id)
          else
            @by_name[name_or_id.to_sym]&.last or raise unsupported(name_or_id.to_sym, nil)
          end
        end

        def compress(name_or_id, data)
          codec_for(name_or_id).compress(data)
        end

        # Decompresses `data`, refusing output larger than `max_size` bytes.
        def decompress(name_or_id, data, max_size: DEFAULT_MAX_DECOMPRESSED_SIZE)
          codec = codec_for(name_or_id)
          out = if codec.equal?(Gzip)
            Gzip.decompress(data, max_size)
          elsif codec.respond_to?(:decompress_limited) # bounds the output before allocating where the format allows
            codec.decompress_limited(data, max_size)
          else
            codec.decompress(data)
          end
          if out.bytesize > max_size
            raise Protocol::DecompressionSizeError, "#{name_for(name_or_id)} output exceeds the #{max_size} byte limit"
          end
          out
        end

        private

        def unsupported(name, id)
          label = name ? "#{name.inspect}#{id ? " (id #{id})" : ""}" : "id #{id.inspect}"
          hint_name = (name || :codec).inspect
          hint_id = id || KNOWN_IDS.key(name) || "<id>"
          Protocol::UnsupportedCompressionError.new(
            "compression codec #{label} is not registered; register it with " \
            "Async::Kafka::Compression.register(#{hint_name}, id: #{hint_id}) { |codec| " \
            "codec.compress { |data| ... }; codec.decompress { |data| ... } }"
          )
        end
      end

      @default = Registry.standard

      class << self
        attr_reader :default

        def register(name, id:, codec: nil, &block) = default.register(name, id: id, codec: codec, &block)
      end
    end
  end
end
