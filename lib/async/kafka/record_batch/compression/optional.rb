# frozen_string_literal: true

require_relative "../../protocol/errors"

module Async
  module Kafka
    module Compression
      # Shared behaviour of the codecs that need a native gem (snappy, lz4, zstd).
      #
      # The gem is never a dependency of async-kafka. It is required the first time the codec is used; when it cannot be
      # loaded the codec raises Protocol::UnsupportedCompressionError naming the gem to add. That is the error type
      # `Registry` already raises for an unregistered codec, so the producer turns it into a ConfigError at start-up and
      # the consumer reports it as a RecordDecodeError.
      module Optional
        # Name of the codec, e.g. :snappy.
        def codec_name = raise(NotImplementedError)

        # Name of the gem to add to the Gemfile.
        def gem_name = raise(NotImplementedError)

        # The feature passed to `require`.
        def gem_feature = gem_name

        # Loads the gem once; raises UnsupportedCompressionError when it is not installed.
        def load_gem!
          return if @loaded
          begin
            require gem_feature
          rescue LoadError => e
            raise Protocol::UnsupportedCompressionError,
              "compression codec #{codec_name.inspect} needs the #{gem_name.inspect} gem, which could not be loaded " \
              "(#{e.message}); add `gem #{gem_name.inspect}` to your Gemfile"
          end
          @loaded = true
        end

        # True when the gem can be loaded (loads it as a side effect).
        def available?
          load_gem!
          true
        rescue Protocol::UnsupportedCompressionError
          false
        end

        private

        def corrupt!(error)
          raise Protocol::DecodeError, "invalid #{codec_name} data: #{error.message}"
        end
      end
    end
  end
end
