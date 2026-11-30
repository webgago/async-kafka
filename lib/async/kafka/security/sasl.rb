# frozen_string_literal: true

require_relative "../errors"
require_relative "secret"
require_relative "sasl/saslprep"
require_relative "sasl/plain"
require_relative "sasl/scram"
require_relative "sasl/oauthbearer"
require_relative "sasl/authenticator"

module Async
  module Kafka
    class Security
      # SASL settings. Mechanisms: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER (GSSAPI/Kerberos is not
      # supported).
      module Sasl
        MECHANISMS = {
          plain: "PLAIN", scram_sha_256: "SCRAM-SHA-256", scram_sha_512: "SCRAM-SHA-512", oauthbearer: "OAUTHBEARER"
        }.freeze
        KEYS = %i[mechanism username password authzid token extensions scram_min_iterations scram_max_iterations
          saslprep tokenauth].freeze
        DEFAULT_SCRAM_MIN_ITERATIONS = 4096
        DEFAULT_SCRAM_MAX_ITERATIONS = 1_000_000
        MAX_SCRAM_ITERATIONS = 2**31 - 1 # what OpenSSL's PBKDF2 accepts

        # The text as a UTF-8 String (what PLAIN and SCRAM put on the wire): other encodings are transcoded, a binary
        # (ASCII-8BIT) String is taken to hold UTF-8 bytes, and text that is not valid in its encoding is refused.
        def self.utf8(value, what)
          text = value.to_s
          text = text.encoding == Encoding::BINARY ? text.dup.force_encoding(Encoding::UTF_8) : text.encode(Encoding::UTF_8)
          return text if text.valid_encoding?
          raise ConfigError, "sasl: the #{what} is not valid UTF-8 text"
        rescue EncodingError
          raise ConfigError, "sasl: the #{what} is not valid #{value.encoding} text"
        end

        # SASLprep for SCRAM; the ConfigError names the field, never its value.
        def self.saslprep(text, what)
          Saslprep.call(text)
        rescue Saslprep::Prohibited => e
          raise ConfigError, "sasl: the #{what} #{e.message} (saslprep: true)"
        end

        # A bearer token and its optional KIP-342 extensions (RFC 7628 key/value pairs).
        Token = Data.define(:value, :extensions) do
          def initialize(value:, extensions: {}) = super

          def inspect = "#<#{self.class.name} value=#{Secret::MASK} extensions=#{extensions.keys.inspect}>"
          def to_s = inspect
          def pretty_print(pp) = pp.text(inspect) # Data#pretty_print would print the value
          def marshal_dump = raise(TypeError, "a token cannot be marshalled")
          # Psych dumps Data members since the version bundled with Ruby 4.0, which would print the token: mask it
          # like Secret does, for YAML and for ActiveSupport's Object#as_json.
          def encode_with(coder) = coder.represent_scalar(nil, inspect)
          def as_json(*) = inspect
        end

        # mechanism::   :plain, :scram_sha_256, :scram_sha_512 or :oauthbearer
        # username::    PLAIN and SCRAM
        # password::    PLAIN and SCRAM: a String or a callable returning it, called on every (re)authentication
        # authzid::     authorization id (default none): PLAIN and SCRAM, and OAUTHBEARER (sent as the GS2 header
        #               n,a=<authzid>, with '=' and ',' escaped, RFC 5801)
        # token::       OAUTHBEARER: a callable returning the token (a String or a Token), called on every
        #               (re)authentication, so it may cache (OAuth::ClientCredentials does, and has #invalidate, which
        #               is called when the broker rejects its token); a plain String is accepted for tests and
        #               short-lived processes
        # extensions::  OAUTHBEARER extensions (Hash), merged with those of a returned Token
        # saslprep::    SCRAM: prepare the user name and password with SASLprep (RFC 4013) before use (default false:
        #               the raw UTF-8 bytes, exactly as Kafka's Java client and kafka-configs do)
        # tokenauth::   SCRAM: authenticate with a delegation token (KIP-48): username is the token id, password the
        #               token's HMAC in Base64 (Admin::DelegationToken#password), and the client-first message carries
        #               the `tokenauth=true` extension (default false)
        # scram_min_iterations::  refuse a SCRAM server that asks for fewer PBKDF2 iterations (default 4096)
        # scram_max_iterations::  refuse one that asks for more (default 1_000_000, at most 2**31-1): the derivation
        #                         blocks the whole process, so a hostile or misconfigured server could stall it
        class Config
          attr_reader :mechanism, :username, :authzid, :extensions, :scram_min_iterations, :scram_max_iterations, :saslprep,
            :tokenauth

          def initialize(mechanism: nil, username: nil, password: nil, authzid: nil, token: nil, extensions: {},
            scram_min_iterations: DEFAULT_SCRAM_MIN_ITERATIONS, scram_max_iterations: DEFAULT_SCRAM_MAX_ITERATIONS, saslprep: false, tokenauth: false)
            @mechanism = normalize(mechanism)
            @username = username && Sasl.utf8(username, "username").freeze
            @authzid = authzid && Sasl.utf8(authzid, "authzid").freeze
            @password = Secret.wrap(password)
            @token = Secret.wrap(token)
            @token_source = token if token.respond_to?(:invalidate) # a provider that can drop a rejected token
            @extensions = validate_extensions(extensions)
            @scram_min_iterations = scram_min_iterations
            @scram_max_iterations = scram_max_iterations
            @saslprep = saslprep
            @tokenauth = tokenauth
            validate
            prepare_scram_credentials
            freeze
          end

          def mechanism_name = MECHANISMS.fetch(@mechanism)
          def scram? = @mechanism == :scram_sha_256 || @mechanism == :scram_sha_512
          def oauthbearer? = @mechanism == :oauthbearer

          # The current password as UTF-8; resolved from the callable if there is one. Used by the mechanisms only.
          # With saslprep: true it has been through SASLprep (RFC 4013); text SASLprep prohibits raises ConfigError (never quoting it).
          def password
            text = Sasl.utf8(@password.reveal, "password")
            @saslprep ? Sasl.saslprep(text, "password") : text
          end

          # The current token as a Token (the callable is invoked every time; nothing is cached).
          def token
            value = @token.reveal
            token = value.is_a?(Token) ? value : Token.new(value: value)
            raise ArgumentError, "the token callable returned an empty token" if token.value.to_s.empty?
            text = token.value.to_s
            raise ConfigError, "sasl: the token contains a control character" if text.match?(/[\x00-\x1F\x7F]/)
            # the extensions of a returned token get the same checks as the configured ones
            Token.new(value: text.dup.freeze, extensions: validate_extensions(@extensions.merge(token.extensions || {})))
          end

          # The broker rejected `value` (a token this configuration handed out): a provider that caches (for example
          # OAuth::ClientCredentials) drops it so the next authentication gets a fresh one.
          def token_rejected(value)
            @token_source&.invalidate(value)
            nil
          end

          def to_s = inspect

          def inspect
            fields = ["mechanism=#{@mechanism.inspect}"]
            fields << "username=#{@username.inspect}" if @username
            fields << "password=#{Secret::MASK}" if @password
            fields << "authzid=#{@authzid.inspect}" if @authzid
            fields << "token=#{Secret::MASK}" if @token
            fields << "extensions=#{@extensions.keys.inspect}" unless @extensions.empty?
            fields << "tokenauth=true" if @tokenauth
            "#<#{self.class.name} #{fields.join(" ")}>"
          end

          private

          def normalize(value)
            raise ConfigError, "sasl: mechanism is required (one of #{MECHANISMS.keys.map(&:inspect).join(", ")})" if value.nil?
            key = value.to_s.downcase.tr("-", "_").to_sym
            return key if MECHANISMS.key?(key)
            raise ConfigError, "unknown SASL mechanism #{value.inspect}; supported: " \
              "#{MECHANISMS.values.join(", ")} (GSSAPI is not supported)"
          end

          # With saslprep: true, SCRAM user names and passwords are SASLprepped; a configured (not callable) password is checked now, a callable's
          # result when it is called on (re)authentication.
          def prepare_scram_credentials
            return unless @saslprep
            @username = Sasl.saslprep(@username, "username").freeze
            raise ConfigError, "sasl: #{mechanism_name} needs username:" if @username.empty?
            password unless @password.dynamic?
          end

          def validate_extensions(extensions)
            raise ConfigError, "sasl: extensions must be a Hash" unless extensions.is_a?(Hash)
            # the configuration keeps its own frozen copies: neither the caller's strings nor the reader can change it
            extensions.to_h do |key, value|
              key = key.to_s
              # (Kafka's value pattern is 1+ characters: an empty or nil value makes the broker reject the whole message)
              unless key.match?(/\A[A-Za-z]+\z/) && !%w[auth].include?(key) && value.to_s.match?(/\A[\x21-\x7E \t\r\n]+\z/)
                raise ConfigError, "sasl: invalid OAUTHBEARER extension #{key.inspect}"
              end
              [key.dup.freeze, value.to_s.dup.freeze]
            end.freeze
          end

          def validate
            if oauthbearer?
              raise ConfigError, "sasl: OAUTHBEARER needs token: (a callable returning the token)" if @token.nil?
              if @username || @password
                raise ConfigError, "sasl: username:/password: do not apply to OAUTHBEARER (use token:)"
              end
            else
              raise ConfigError, "sasl: #{mechanism_name} needs username:" if @username.nil? || @username.empty?
              raise ConfigError, "sasl: #{mechanism_name} needs password:" if @password.nil?
              raise ConfigError, "sasl: token: only applies to OAUTHBEARER" if @token
              raise ConfigError, "sasl: extensions: only apply to OAUTHBEARER" unless @extensions.empty?
            end
            raise ConfigError, "sasl: tokenauth must be true or false" unless [true, false].include?(@tokenauth)
            raise ConfigError, "sasl: tokenauth only applies to the SCRAM mechanisms" if @tokenauth && !scram?
            raise ConfigError, "sasl: saslprep must be true or false" unless [true, false].include?(@saslprep)
            raise ConfigError, "sasl: saslprep only applies to the SCRAM mechanisms" if @saslprep && !scram?
            if !scram? && @scram_min_iterations != DEFAULT_SCRAM_MIN_ITERATIONS
              raise ConfigError, "sasl: scram_min_iterations only applies to the SCRAM mechanisms"
            end
            unless @scram_min_iterations.is_a?(Integer) && @scram_min_iterations.positive?
              raise ConfigError, "sasl: scram_min_iterations must be a positive Integer"
            end
            if !scram? && @scram_max_iterations != DEFAULT_SCRAM_MAX_ITERATIONS
              raise ConfigError, "sasl: scram_max_iterations only applies to the SCRAM mechanisms"
            end
            unless @scram_max_iterations.is_a?(Integer) && @scram_max_iterations.positive? &&
                @scram_max_iterations <= MAX_SCRAM_ITERATIONS
              raise ConfigError, "sasl: scram_max_iterations must be an Integer from 1 to #{MAX_SCRAM_ITERATIONS}"
            end
            if @scram_min_iterations > @scram_max_iterations
              raise ConfigError, "sasl: scram_min_iterations (#{@scram_min_iterations}) must not exceed " \
                "scram_max_iterations (#{@scram_max_iterations})"
            end
          end
        end
      end
    end
  end
end
