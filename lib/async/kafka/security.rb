# frozen_string_literal: true


require_relative "errors"
require_relative "security/secret"
require_relative "security/tls"
require_relative "security/sasl"
require_relative "security/oauth"

module Async
  module Kafka
    # The connection-security configuration shared by the cluster, the producer and the consumers: the security
    # protocol (as in Kafka's `security.protocol`), the TLS settings and the SASL settings. Immutable and validated
    # when built; `inspect` and `to_s` never show a secret.
    #
    #   security = Async::Kafka::Security.new(protocol: :sasl_ssl,
    #     ssl: {ca_file: "/etc/kafka/ca.pem"},
    #     sasl: {mechanism: :scram_sha_512, username: "app", password: -> {File.read("/run/secrets/kafka").strip}})
    #   Async::Kafka::Producer.new(bootstrap_servers: "broker:9095", security: security)
    #
    # The same options can be given inline as `security_protocol:`, `ssl:` and `sasl:` (see Security.resolve).
    class Security
      PROTOCOLS = %i[plaintext ssl sasl_plaintext sasl_ssl].freeze
      DEFAULT = :plaintext

      attr_reader :protocol, :tls, :sasl, :logger

      # protocol:: :plaintext (default), :ssl, :sasl_plaintext or :sasl_ssl
      # ssl::      Hash (see Security::Tls::Config) or a Tls::Config; only with :ssl and :sasl_ssl
      #            (`ssl: {}` means the system trust store and no client certificate)
      # sasl::     Hash (see Security::Sasl::Config) or a Sasl::Config; required with :sasl_plaintext/:sasl_ssl
      # logger::   receives the TLS warnings and the connections' SASL lines; without one a connection logs to the
      #            logger of its client's Runtime (the TLS warnings of a ready Security go to Runtime::LOGGER)
      def initialize(protocol: DEFAULT, ssl: nil, sasl: nil, logger: nil)
        @protocol = normalize_protocol(protocol)
        @logger = logger
        @tls = tls? ? build_tls(ssl) : reject(:ssl, ssl, "an SSL protocol (:ssl or :sasl_ssl)")
        @sasl = sasl? ? build_sasl(sasl) : reject(:sasl, sasl, "a SASL protocol (:sasl_plaintext or :sasl_ssl)")
        freeze
      end

      # Turns the options the public classes accept into one Security: a ready `security:` object is returned
      # as it is (and must not be combined with the inline options); otherwise the inline options are validated
      # and built. With no options at all the result is plaintext.
      def self.resolve(security: nil, security_protocol: nil, ssl: nil, sasl: nil, logger: nil)
        unless security.nil? # only nil means "not given": false, 0, "", :ssl, {} are mistakes
          unless security.is_a?(Security)
            raise ConfigError, "security: must be an Async::Kafka::Security (got #{security.class})"
          end
          if !security_protocol.nil? || ssl || sasl
            raise ConfigError, "pass either security: or security_protocol:/ssl:/sasl:, not both"
          end
          return security
        end
        if security_protocol.nil? && ssl.nil? && sasl.nil?
          return new(logger: logger)
        end
        new(protocol: security_protocol.nil? ? DEFAULT : security_protocol, ssl: ssl, sasl: sasl, logger: logger)
      end

      def tls? = @protocol == :ssl || @protocol == :sasl_ssl
      def sasl? = @protocol == :sasl_plaintext || @protocol == :sasl_ssl
      def plaintext? = @protocol == :plaintext

      # Socket factory for Connection, or nil for a plain TCP socket.
      def socket_factory = tls? ? @tls.socket_factory : nil

      def to_s = inspect

      def inspect
        parts = ["protocol=#{@protocol.inspect}"]
        parts << "tls=#{@tls.inspect}" if @tls
        parts << "sasl=#{@sasl.inspect}" if @sasl
        "#<#{self.class.name} #{parts.join(" ")}>"
      end

      private

      def normalize_protocol(value)
        protocol = value.respond_to?(:to_sym) ? value.to_sym : value
        protocol = :"#{protocol.to_s.downcase}" if protocol.is_a?(Symbol)
        return protocol if PROTOCOLS.include?(protocol)
        raise ConfigError, "security_protocol must be one of #{PROTOCOLS.map(&:inspect).join(", ")} (got #{value.inspect})"
      end

      def build_tls(ssl)
        return ssl if ssl.is_a?(Tls::Config)
        Tls::Config.new(**symbolize(:ssl, ssl || {}), logger: @logger)
      end

      def build_sasl(sasl)
        return sasl if sasl.is_a?(Sasl::Config)
        if sasl.nil?
          raise ConfigError, "security_protocol #{@protocol.inspect} needs sasl: {mechanism:, ...}"
        end
        options = symbolize(:sasl, sasl)
        unknown = options.keys - Sasl::KEYS
        raise ConfigError, "unknown sasl: option(s) #{unknown.map(&:inspect).join(", ")}" unless unknown.empty?
        Sasl::Config.new(**options)
      end

      def reject(name, value, needs)
        return nil if value.nil?
        raise ConfigError, "#{name}: options need #{needs}, but security_protocol is #{@protocol.inspect}"
      end

      def symbolize(name, hash)
        raise ConfigError, "#{name}: must be a Hash (got #{hash.class})" unless hash.is_a?(Hash)
        hash.to_h {|key, value| [key.respond_to?(:to_sym) ? key.to_sym : key, value]}
      end
    end
  end
end
