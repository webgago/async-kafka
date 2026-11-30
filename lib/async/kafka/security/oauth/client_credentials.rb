# frozen_string_literal: true

require "net/http"
require "uri"
require "json"
require "timeout"
require "openssl"
require_relative "../../errors"
require_relative "../secret"
require_relative "../../runtime"
require_relative "jwt"

module Async
  module Kafka
    class Security
      module OAuth
        # The token endpoint refused, could not be reached, or sent something unusable. The message is safe to show:
        # it never holds the client secret or a token.
        class TokenError < StandardError; end

        # An OAuth 2.0 client-credentials token provider (RFC 6749 section 4.4, what Kafka calls OIDC with
        # `sasl.oauthbearer.token.endpoint.url`). It is a callable, so it plugs in as the OAUTHBEARER `token:`:
        #
        #   provider = Async::Kafka::Security::OAuth::ClientCredentials.new(
        #     token_endpoint_url: "https://idp.example.com/oauth2/token", client_id: "billing", client_secret: ENV["SECRET"],
        #     scope: "kafka")
        #   sasl: {mechanism: :oauthbearer, token: provider}
        #
        # The token is cached and fetched again `refresh_ratio` (default 80%) of the way through its lifetime, and
        # after the broker rejects it (the SASL layer calls #invalidate). Concurrent callers share one request
        # (single flight). The request is made with Net::HTTP: under an Async reactor the fiber scheduler runs its
        # socket I/O without blocking other fibers; outside a reactor it simply blocks the caller.
        #
        # Java setting                          ->  keyword
        #   sasl.oauthbearer.token.endpoint.url     token_endpoint_url
        #   sasl.oauthbearer.scope                  scope
        #   sasl.oauthbearer.client.credentials.client.id / .client.secret    client_id / client_secret
        #   sasl.login.connect.timeout.ms           open_timeout (seconds)
        #   sasl.login.read.timeout.ms              read_timeout (seconds)
        #   sasl.login.refresh.window.factor        refresh_ratio (default 0.8, as Java)
        #   ssl.truststore (the CA)                 ca_file / ca_path / verify
        class ClientCredentials
          DEFAULT_REFRESH_RATIO = 0.8
          MAX_BODY = 1_048_576
          LOOPBACK = %w[localhost 127.0.0.1 ::1].freeze

          # token_endpoint_url::  https URL (plain http only for localhost: the client secret is sent in the request)
          # client_id, client_secret::  the client's credentials; client_secret is a String or a callable
          # scope::         optional scope string (space separated)
          # params::        extra form parameters (for example {"audience" => "kafka"})
          # extensions::    OAUTHBEARER extensions to send with the token
          # client_auth::   :basic (default, RFC 6749 2.3.1 Authorization header) or :body (client_id/client_secret form fields)
          # ca_file, ca_path, verify::  TLS trust for an https endpoint (verify: false is refused unless explicit; default true)
          # open_timeout, read_timeout, write_timeout::  seconds for one socket operation (defaults 10)
          # timeout::       seconds for the whole request (default 30)
          # refresh_ratio:: refresh once this fraction of the lifetime has passed (0 < ratio <= 1, default 0.8)
          # clock::         a callable returning monotonic seconds (tests)
          def initialize(token_endpoint_url:, client_id:, client_secret:, scope: nil, params: {}, extensions: {},
            client_auth: :basic, ca_file: nil, ca_path: nil, verify: true, open_timeout: 10, read_timeout: 10,
            write_timeout: 10, timeout: 30, refresh_ratio: DEFAULT_REFRESH_RATIO,
            clock: Runtime::CLOCK)
            @uri = parse_url(token_endpoint_url)
            @client_id = client_id.to_s
            raise ConfigError, "oauth: client_id is required" if @client_id.empty?
            raise ConfigError, "oauth: client_secret is required" if client_secret.nil?
            @client_secret = Secret.wrap(client_secret)
            @scope = scope&.to_s
            @params = params.to_h {|key, value| [key.to_s, value.to_s]}.freeze
            @extensions = extensions
            raise ConfigError, "oauth: client_auth must be :basic or :body" unless %i[basic body].include?(client_auth)
            @client_auth = client_auth
            raise ConfigError, "oauth: verify must be true or false" unless [true, false].include?(verify)
            @ca_file = ca_file
            @ca_path = ca_path
            @verify = verify
            @timeouts = {open_timeout: open_timeout, read_timeout: read_timeout, write_timeout: write_timeout}
            @timeout = timeout
            [*@timeouts.values, timeout].each do |value|
              raise ConfigError, "oauth: timeouts must be positive numbers" unless value.is_a?(Numeric) && value.positive?
            end
            unless refresh_ratio.is_a?(Numeric) && refresh_ratio > 0 && refresh_ratio <= 1
              raise ConfigError, "oauth: refresh_ratio must be greater than 0 and at most 1"
            end
            @refresh_ratio = refresh_ratio
            @clock = clock
            @mutex = Mutex.new
            @cached = nil # [Token, refresh_at]
          end

          # The current token (a Sasl::Token): the cached one while fresh, otherwise a new one. Raises TokenError.
          def call
            cached = @cached
            return cached.first if cached && fresh?(cached)
            @mutex.synchronize do
              cached = @cached # (another caller may have refreshed it while this one waited)
              return cached.first if cached && fresh?(cached)
              fetch
            end
          end

          # Forget the cached token: the broker rejected it. With `value` only that token is dropped, so a caller that
          # holds a stale rejection does not throw away a token another caller has just fetched.
          def invalidate(value = nil)
            cached = @cached
            @cached = nil if cached && (value.nil? || cached.first.value == value)
            nil
          end

          # The `sub` claim of the cached token when it is a JWT (no signature check), else nil.
          def principal
            token = @cached&.first
            token && Jwt.subject(token.value)
          end

          def to_s = inspect

          def inspect
            "#<#{self.class.name} endpoint=#{endpoint_text} client_id=#{@client_id.inspect} client_secret=#{Secret::MASK}>"
          end

          def pretty_print(pp) = pp.text(inspect)
          def marshal_dump = raise(TypeError, "a token provider cannot be marshalled")
          def encode_with(coder) = coder.represent_scalar(nil, Secret::MASK)
          def as_json(*) = Secret::MASK

          private

          def fresh?(cached) = @clock.call < cached.last

          def endpoint_text = "#{@uri.scheme}://#{@uri.host}:#{@uri.port}#{@uri.path}"

          def parse_url(value)
            uri = URI.parse(value.to_s)
            unless uri.is_a?(URI::HTTP) && uri.host && !uri.host.empty?
              raise ConfigError, "oauth: token_endpoint_url must be an http(s) URL"
            end
            raise ConfigError, "oauth: token_endpoint_url must not carry credentials" if uri.userinfo
            if uri.scheme != "https" && !LOOPBACK.include?(uri.hostname.downcase)
              raise ConfigError, "oauth: token_endpoint_url must be https (the client secret is sent in the request)"
            end
            uri.freeze
          rescue URI::InvalidURIError
            raise ConfigError, "oauth: token_endpoint_url is not a valid URL"
          end

          def fetch
            secret = @client_secret.reveal.to_s
            response = post(form(secret), secret)
            token, lifetime = parse(response, secret)
            now = @clock.call
            @cached = [token, now + lifetime * @refresh_ratio]
            token
          end

          def form(secret)
            fields = {"grant_type" => "client_credentials"}
            fields["scope"] = @scope if @scope && !@scope.empty?
            fields.merge!(@params)
            fields.merge!("client_id" => @client_id, "client_secret" => secret) if @client_auth == :body
            URI.encode_www_form(fields)
          end

          def post(body, secret)
            request = Net::HTTP::Post.new(@uri.request_uri)
            request["Content-Type"] = "application/x-www-form-urlencoded"
            request["Accept"] = "application/json"
            request.basic_auth(URI.encode_www_form_component(@client_id), URI.encode_www_form_component(secret)) if @client_auth == :basic
            request.body = body
            ::Timeout.timeout(@timeout, TokenError, "the token request took longer than #{@timeout}s") do
              http = Net::HTTP.new(@uri.hostname, @uri.port)
              http.use_ssl = @uri.scheme == "https"
              http.open_timeout = @timeouts[:open_timeout]
              http.read_timeout = @timeouts[:read_timeout]
              http.write_timeout = @timeouts[:write_timeout]
              configure_tls(http) if http.use_ssl?
              http.start { http.request(request) }
            end
          rescue TokenError
            raise
          rescue Net::OpenTimeout, Net::ReadTimeout, Net::WriteTimeout
            raise TokenError, "the token endpoint #{endpoint_text} timed out"
          rescue OpenSSL::SSL::SSLError => e
            raise TokenError, "TLS to the token endpoint #{endpoint_text} failed: #{scrub(e.message, secret)}"
          rescue SystemCallError, SocketError, IOError, EOFError, Net::ProtocolError => e
            raise TokenError, "could not reach the token endpoint #{endpoint_text} (#{e.class})"
          end

          def configure_tls(http)
            http.verify_mode = @verify ? OpenSSL::SSL::VERIFY_PEER : OpenSSL::SSL::VERIFY_NONE
            http.ca_file = @ca_file if @ca_file
            http.ca_path = @ca_path if @ca_path
          end

          def parse(response, secret)
            body = response.body.to_s
            if body.bytesize > MAX_BODY
              raise TokenError, "the token endpoint response is larger than #{MAX_BODY} bytes"
            end
            json = JSON.parse(body.dup.force_encoding(Encoding::UTF_8).scrub)
            json = nil unless json.is_a?(Hash)
            code = response.code.to_i
            raise TokenError, failure_text(code, json, secret) unless code >= 200 && code < 300
            raise TokenError, "the token endpoint answered #{code} without a JSON object" unless json
            value = json["access_token"]
            unless value.is_a?(String) && !value.empty?
              raise TokenError, "the token endpoint response has no access_token"
            end
            type = json["token_type"]
            if type && !type.to_s.casecmp?("bearer")
              raise TokenError, "the token endpoint issued a #{scrub(type.to_s[0, 40], secret).inspect} token, not a bearer token"
            end
            [Sasl::Token.new(value: value.dup.freeze, extensions: @extensions), lifetime(json["expires_in"], value)]
          rescue JSON::ParserError
            raise TokenError, "the token endpoint answered #{response.code} with a body that is not JSON", cause: nil
          end

          # Seconds the token is good for: expires_in, else the JWT exp, else 0 (never cached).
          def lifetime(expires_in, value)
            seconds =
              case expires_in
              when Numeric then expires_in
              when String then Float(expires_in, exception: false)
              end
            seconds ||= (exp = Jwt.expires_at(value)) && exp - Time.now
            seconds.is_a?(Numeric) && seconds.finite? && seconds > 0 ? seconds.to_f : 0.0
          end

          def failure_text(code, json, secret)
            parts = ["the token endpoint answered #{code}"]
            if json
              error = json["error"].to_s
              # only a bare error code (no spaces: free text could echo the secret), masked anyway
              parts << scrub(error[0, 80], secret) if error.match?(/\A[A-Za-z0-9_.\-]+\z/)
              description = json["error_description"].to_s.gsub(/[^\x20-\x7E]/, "?")[0, 200]
              parts << "(#{scrub(description, secret)})" unless description.empty?
            end
            parts.join(" ")
          end

          # Masks the secret (and its Basic/base64 form) in text that came from the server or the TLS stack.
          def scrub(text, secret)
            return text if secret.empty?
            basic = ["#{URI.encode_www_form_component(@client_id)}:#{URI.encode_www_form_component(secret)}"].pack("m0")
            [secret, URI.encode_www_form_component(secret), basic, [secret].pack("m0")]
              .compact.uniq.sort_by {|s| -s.size}.reduce(text.to_s) {|memo, s| s.empty? ? memo : memo.gsub(s, Secret::MASK)}
          end
        end
      end
    end
  end
end
