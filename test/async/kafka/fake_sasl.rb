# frozen_string_literal: true

require "openssl"
require "securerandom"
require "json"

# The SASL side of FakeBroker: SaslHandshake and SaslAuthenticate for PLAIN, SCRAM-SHA-256/512 and OAUTHBEARER, a
# configurable session lifetime, and scripted failures. The SCRAM server is written straight from RFC 5802 / 7677
# with its own PBKDF2 loop, so it shares no code with the client under test.
class FakeSasl
  Messages = Async::Kafka::Protocol::Messages

  # One completed (or failed) authentication, for assertions.
  Authentication = Struct.new(:mechanism, :user, :at, :reauth, :extensions, keyword_init: true)

  # Per connection.
  State = Struct.new(:mechanism, :exchange, :authenticated, :expires_at, :reauthenticating, :user, :handshaken_at,
    keyword_init: true)

  # RFC 5802 server side of one exchange.
  class ScramExchange
    attr_reader :user, :extensions

    def initialize(digest, credentials, tamper:, iterations_override:)
      @digest = digest
      @credentials = credentials
      @tamper = tamper
      @iterations_override = iterations_override
      @step = 0
      @extensions = {}
    end

    # [:continue | :ok | :error, bytes_or_message]
    def step(bytes)
      @step += 1
      case @step
      when 1 then first(bytes)
      when 2 then final(bytes)
      else [:error, "unexpected SCRAM message"]
      end
    end

    private

    def first(message)
      match = message.match(/\An,(?:a=[^,]*)?,n=([^,]*),r=([^,]*)((?:,.*)?)\z/) or return [:error, "invalid client-first message"]
      @extensions = match[3].split(",").reject(&:empty?).to_h {|pair| pair.split("=", 2)}
      @user = match[1].gsub("=2C", ",").gsub("=3D", "=").force_encoding(Encoding::UTF_8) # (the wire bytes are UTF-8)
      @client_nonce = match[2]
      @client_first_bare = message.sub(/\An,(?:a=[^,]*)?,/, "")
      @gs2 = message[/\An,(?:a=[^,]*)?,/]
      @credential = @credentials[@user] or return [:error, "unknown user"]
      @nonce = @tamper == :nonce ? SecureRandom.alphanumeric(24) : @client_nonce + SecureRandom.alphanumeric(18)
      iterations = @iterations_override || @credential[:iterations]
      @server_first = "r=#{@nonce},s=#{[@credential[:salt]].pack("m0")},i=#{iterations}"
      [:continue, @server_first]
    end

    def final(message)
      without_proof, proof_part = message.split(",p=", 2)
      return [:error, "invalid client-final message"] unless proof_part && without_proof == "c=#{[@gs2].pack("m0")},r=#{@nonce}"
      auth_message = "#{@client_first_bare},#{@server_first},#{without_proof}"
      stored = @credential[:stored_key]
      signature = OpenSSL::HMAC.digest(@digest, stored, auth_message)
      proof = proof_part.unpack1("m0")
      client_key = proof.bytes.zip(signature.bytes).map {|a, b| a ^ b}.pack("C*")
      return [:error, "invalid credentials"] unless OpenSSL::Digest.digest(@digest, client_key) == stored
      server_signature = OpenSSL::HMAC.digest(@digest, @credential[:server_key], auth_message)
      server_signature = server_signature.bytes.map {|b| b ^ 1}.pack("C*") if @tamper == :server_signature
      [:ok, "v=#{[server_signature].pack("m0")}"]
    rescue ArgumentError
      [:error, "invalid client-final message"]
    end
  end

  attr_reader :authentications, :mechanisms, :events

  # users::            {"name" => "password"}
  # mechanisms::       the enabled mechanisms ("PLAIN", "SCRAM-SHA-256", ...)
  # session_lifetime_ms:: Integer, or a callable called per authentication; 0 = none
  # enforce_expiry::   disconnect a connection that sends requests after its lifetime without re-authenticating
  # expiry_grace_ms:: scheduling tolerance for enforce_expiry: the broker shares the client's reactor and judges a request
  #                    when it processes it, so a stalled reactor (loaded runner) must not count as a late client
  # tokens::           OAUTHBEARER: Array of accepted tokens or a callable (token, extensions) -> true/false
  # scram_iterations:: iteration count stored for the users
  # scram_tamper::     :nonce or :server_signature, to test the client's checks
  # advertised_iterations:: what server-first announces instead of the real count
  def initialize(users: {}, mechanisms: %w[PLAIN SCRAM-SHA-256 SCRAM-SHA-512 OAUTHBEARER], session_lifetime_ms: 0,
    enforce_expiry: false, expiry_grace_ms: 0, tokens: [], scram_iterations: 4096, scram_tamper: nil, advertised_iterations: nil)
    @users = users
    @mechanisms = mechanisms
    @session_lifetime_ms = session_lifetime_ms
    @enforce_expiry = enforce_expiry
    @expiry_grace = expiry_grace_ms / 1000.0
    @tokens = tokens
    @scram_iterations = scram_iterations
    @scram_tamper = scram_tamper
    @advertised_iterations = advertised_iterations
    @states = {}
    @authentications = []
    @events = []
    @scripted = []
    @credentials = {}
    @mutex = Mutex.new
  end

  attr_accessor :session_lifetime_ms, :tokens, :users

  # The next SaslAuthenticate fails with this error code and message (once per call).
  def fail_next(code: 58, message: "Authentication failed: scripted", times: 1)
    times.times {@scripted << [code, message]}
  end

  # Called by FakeBroker for every parsed request; returns a reply (response or action) or nil to let the broker
  # handle the request normally.
  def intercept(request, disconnect:)
    state = (@states[request.connection] ||= State.new(authenticated: false))
    case request.api_key
    when 18 then nil
    when 17 then handshake(request, state)
    when 36 then authenticate(request, state, disconnect)
    else
      if !state.authenticated || state.reauthenticating
        @events << [:rejected, request.api_key]
        return disconnect.new
      end
      if @enforce_expiry && state.expires_at && now > state.expires_at + @expiry_grace
        @events << [:expired, request.api_key]
        return disconnect.new
      end
      nil
    end
  end

  def forget(connection) = @states.delete(connection)

  private

  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def handshake(request, state)
    mechanism = request.message.mechanism
    if request.version.zero? || !@mechanisms.include?(mechanism)
      return Messages::SaslHandshakeResponse.new(error_code: 33, mechanisms: @mechanisms)
    end
    state.reauthenticating = state.authenticated
    state.mechanism = mechanism
    state.exchange = new_exchange(mechanism)
    Messages::SaslHandshakeResponse.new(error_code: 0, mechanisms: @mechanisms)
  end

  def authenticate(request, state, disconnect)
    return failure(34, "Unexpected Kafka request of type SASL_AUTHENTICATE during SASL handshake.") unless state.exchange
    if (scripted = @scripted.shift)
      @events << [:scripted_failure, state.mechanism]
      state.exchange = nil
      return failure(*scripted)
    end
    status, payload = state.exchange.step(request.message.auth_bytes)
    case status
    when :continue then Messages::SaslAuthenticateResponse.new(auth_bytes: payload.b)
    when :ok then succeed(request, state, payload)
    else
      state.exchange = nil
      @events << [:failed, state.mechanism]
      failure(58, "Authentication failed during authentication due to invalid credentials with SASL mechanism #{state.mechanism}")
    end
  end

  def succeed(request, state, payload)
    lifetime = @session_lifetime_ms.respond_to?(:call) ? @session_lifetime_ms.call : @session_lifetime_ms
    extensions = state.exchange.respond_to?(:extensions) ? state.exchange.extensions : {}
    @authentications << Authentication.new(mechanism: state.mechanism, user: state.exchange.user, at: now,
      reauth: state.reauthenticating == true, extensions: extensions)
    state.authenticated = true
    state.reauthenticating = false
    state.expires_at = lifetime.positive? ? now + lifetime / 1000.0 : nil
    state.exchange = nil
    version = request.version
    Messages::SaslAuthenticateResponse.new(auth_bytes: payload.to_s.b, session_lifetime_ms: version >= 1 ? lifetime : 0)
  end

  def failure(code, message)
    Messages::SaslAuthenticateResponse.new(error_code: code, error_message: message)
  end

  def new_exchange(mechanism)
    case mechanism
    when "PLAIN" then PlainExchange.new(@users)
    when "SCRAM-SHA-256" then ScramExchange.new("SHA256", credentials("SHA256"), tamper: @scram_tamper,
      iterations_override: @advertised_iterations)
    when "SCRAM-SHA-512" then ScramExchange.new("SHA512", credentials("SHA512"), tamper: @scram_tamper,
      iterations_override: @advertised_iterations)
    when "OAUTHBEARER" then OAuthExchange.new(@tokens)
    end
  end

  # RFC 5802 Hi() written out with HMAC (independent of OpenSSL::PKCS5 on purpose).
  def pbkdf2(digest, password, salt, iterations)
    u = OpenSSL::HMAC.digest(digest, password, salt + [1].pack("N"))
    result = u.bytes
    (iterations - 1).times do
      u = OpenSSL::HMAC.digest(digest, password, u)
      u.each_byte.with_index {|byte, i| result[i] ^= byte}
    end
    result.pack("C*")
  end

  def credentials(digest)
    @mutex.synchronize do
      @credentials[[digest, @users, @scram_iterations]] ||= @users.to_h do |name, password|
        salt = SecureRandom.random_bytes(16)
        salted = pbkdf2(digest, password, salt, @scram_iterations)
        client_key = OpenSSL::HMAC.digest(digest, salted, "Client Key")
        [name, {salt: salt, iterations: @scram_iterations, stored_key: OpenSSL::Digest.digest(digest, client_key),
          server_key: OpenSSL::HMAC.digest(digest, salted, "Server Key")}]
      end
    end
  end

  class PlainExchange
    attr_reader :user

    def initialize(users) = @users = users

    def step(bytes)
      _authzid, @user, password = bytes.split("\0", 3)
      @user = @user&.dup&.force_encoding(Encoding::UTF_8) # (the wire bytes are UTF-8)
      expected = @users[@user]
      return [:error, "bad credentials"] unless expected && password && expected.bytesize == password.bytesize &&
        OpenSSL.fixed_length_secure_compare(expected, password)
      [:ok, ""]
    end
  end

  class OAuthExchange
    attr_reader :extensions, :user

    def initialize(tokens)
      @tokens = tokens
      @stage = 0
      @extensions = {}
    end

    def step(bytes)
      @stage += 1
      return [:error, "token rejected"] if @stage == 2 # the client acknowledged the error challenge with \x01
      match = bytes.match(/\An,(?:a=[^,]*)?,\x01auth=Bearer ([^\x01]+)\x01(.*)\x01\z/m)
      return [:error, "malformed initial response"] unless match
      token = match[1]
      match[2].split("\x01").each do |pair|
        key, value = pair.split("=", 2)
        @extensions[key] = value
      end
      accepted = @tokens.respond_to?(:call) ? @tokens.call(token, @extensions) : @tokens.include?(token)
      @user = "oauth"
      return [:ok, ""] if accepted
      [:continue, JSON.generate({status: "invalid_token", scope: "kafka"})]
    end
  end
end
