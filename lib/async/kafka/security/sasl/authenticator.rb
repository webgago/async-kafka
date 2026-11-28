# frozen_string_literal: true

require_relative "../../errors"
require_relative "../../protocol"

module Async
  module Kafka
    class Security
      module Sasl
        # Runs the Kafka SASL exchange on a connection that has finished ApiVersions: SaslHandshake (which names the
        # mechanism), then SaslAuthenticate rounds carrying the mechanism's opaque bytes until it is done. Used for
        # the first authentication of a connection and again, unchanged, for every re-authentication (KIP-368).
        #
        # It never sees the transport: the connection passes a block that sends one request and returns the response.
        class Authenticator
          SASL_HANDSHAKE = 17
          SASL_AUTHENTICATE = 36
          MAX_ROUNDS = 8
          Messages = Protocol::Messages

          def initialize(config, host:, port:)
            @config = config
            @host = host
            @port = port
          end

          def mechanism_name = @config.mechanism_name

          # `versions` is the broker's BrokerVersions; the block is called as `send(message, version)`. Returns the
          # session lifetime in milliseconds the broker announced (0 = no limit or an old broker).
          # Raises AuthenticationError; connection and timeout errors from the block pass through.
          def authenticate(versions)
            handshake(versions) {|message, version| yield(message, version)}
            exchange(versions) {|message, version| yield(message, version)}
          rescue UnsupportedVersionError => e
            raise failure("the broker does not support the SASL APIs needed (#{e.message})")
          end

          private

          def handshake(versions)
            version = versions.choose(SASL_HANDSHAKE)
            if version < 1
              raise failure("the broker only supports SaslHandshake v0 (unframed SASL tokens), which is not supported")
            end
            response = yield(Messages::SaslHandshakeRequest.new(mechanism: mechanism_name), version)
            return if response.error_code.zero?
            if response.error_code == 33
              enabled = Array(response.mechanisms).join(", ")
              raise failure("the broker does not enable SASL mechanism #{mechanism_name}" \
                "#{enabled.empty? ? "" : " (enabled on this listener: #{enabled})"}", code: 33)
            end
            raise failure(code_text(response.error_code, nil) + hint(response.error_code), code: response.error_code)
          end

          def exchange(versions)
            version = versions.choose(SASL_AUTHENTICATE)
            mechanism = build_mechanism
            bytes = with_credentials {mechanism.initial_response}
            lifetime = 0
            MAX_ROUNDS.times do
              response = yield(Messages::SaslAuthenticateRequest.new(auth_bytes: bytes), version)
              unless response.error_code.zero?
                raise failure(code_text(response.error_code, response.error_message) + server_error_text(mechanism) +
                  hint(response.error_code), code: response.error_code, server_message: response.error_message)
              end
              lifetime = response.session_lifetime_ms.to_i if version >= 1
              bytes = mechanism.receive(response.auth_bytes)
              return lifetime if bytes.nil?
            end
            raise failure("the SASL exchange did not finish after #{MAX_ROUNDS} rounds")
          rescue Scram::Failure => e
            raise failure(e.message), cause: nil
          end

          # The password/token callables run here; whatever they raise becomes an AuthenticationError (class name
          # only: the message might hold what the application was fetching). `cause: nil` matters: Ruby would set
          # the callable's exception as the cause, and `full_message`, `cause.message` and loggers that print
          # "Caused by ..." would expose what the sanitized message hides.
          def with_credentials
            yield
          rescue StandardError => e
            raise failure("could not obtain credentials (#{e.class})"), cause: nil
          end

          def build_mechanism
            case @config.mechanism
            when :plain then Plain.new(@config)
            when :oauthbearer then OAuthBearer.new(@config)
            else Scram.new(@config)
            end
          end

          def failure(text, code: nil, server_message: nil)
            AuthenticationError.new("SASL #{mechanism_name} authentication to #{@host}:#{@port} failed: #{text}",
              mechanism: mechanism_name, host: @host, port: @port, code: code, server_message: server_message)
          end

          def code_text(code, message)
            entry = Errors.for_code(code)
            text = "#{entry.name} (#{code})"
            message.nil? || message.empty? ? text : "#{text}: #{message}"
          end

          def server_error_text(mechanism)
            error = mechanism.respond_to?(:server_error) && mechanism.server_error
            error ? " (server status: #{error})" : ""
          end

          def hint(code)
            case code
            when 34 then " (is this a SASL listener? check security_protocol)"
            else ""
            end
          end
        end
      end
    end
  end
end
