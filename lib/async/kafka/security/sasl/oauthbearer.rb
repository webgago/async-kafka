# frozen_string_literal: true

module Async
  module Kafka
    class Security
      module Sasl
        # OAUTHBEARER (RFC 7628, Kafka KIP-255/KIP-342). The token comes from the application's callable on every
        # authentication; this class only frames it.
        class OAuthBearer
          # What the server said when it rejected the token (the RFC 7628 JSON error challenge), or nil.
          attr_reader :server_error

          def initialize(config)
            @config = config
          end

          # n,,\x01auth=Bearer <token>\x01[key=value\x01...]\x01
          def initial_response
            token = @config.token
            message = +"n,,\x01auth=Bearer #{token.value}\x01"
            token.extensions.each {|key, value| message << "#{key}=#{value}\x01"}
            message << "\x01"
            message.b
          end

          # An empty answer means success. A non-empty one is the error challenge: the client acknowledges it with a
          # single \x01 and the broker then fails the exchange with SASL_AUTHENTICATION_FAILED.
          def receive(challenge)
            return nil if challenge.nil? || challenge.empty?
            @server_error = challenge.dup.force_encoding(Encoding::UTF_8).scrub
            "\x01".b
          end
        end
      end
    end
  end
end
