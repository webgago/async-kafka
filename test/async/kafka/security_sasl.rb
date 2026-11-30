# frozen_string_literal: true

require_relative "security_support"

# Echoes the password only in its unpadded Base64url form.
class EchoUrlSafeSasl < FakeSasl
  private

  def authenticate(request, state, disconnect)
    password = request.message.auth_bytes.split("\0", -1).last
    state.exchange = nil
    failure(58, "Authentication failed (#{[password].pack("m0").tr("+/", "-_").delete("=")})")
  end
end

# A broker that (maliciously or sloppily) echoes the submitted credential in its error text / OAuth challenge.
class EchoSasl < FakeSasl
  class EchoOAuth
    def initialize = @n = 0

    def step(bytes)
      @n += 1
      return [:error, "x"] if @n == 2
      token = bytes[/auth=Bearer ([^\x01]+)/, 1]
      [:continue, %({"status":"invalid_token","detail":"rejected #{token}"})]
    end
  end

  private

  def authenticate(request, state, disconnect)
    bytes = request.message.auth_bytes
    if state.mechanism == "PLAIN"
      password = bytes.split("\0", -1).last
      state.exchange = nil
      return failure(58, "Authentication failed for #{bytes.tr("\0", "/")} (password #{password}, " \
        "base64 #{[password].pack("m0")})")
    end
    super
  end

  def new_exchange(mechanism) = mechanism == "OAUTHBEARER" ? EchoOAuth.new : super
end

describe "Async::Kafka SASL" do
  def sasl_broker(sasl: FakeSasl.new(users: sec_users, **{}), **options, &block)
    FakeBroker.run(topics: {"a" => 1}, sasl: sasl, **options, &block)
  end

  def plain_security(**sasl) = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain, **sasl))

  def security_for(mechanism, **sasl)
    AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: mechanism, **sasl))
  end

  it "gives every concurrent first caller the AuthenticationError when the SASL setup fails" do
    sasl_broker do |broker|
      conn = sec_connection(broker, security: plain_security(password: "wrong"))
      errors = Array.new(3) {Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("a"))}}}.map(&:wait)
      expect(errors.map(&:class)).to be == [AKS::AuthenticationError] * 3
      expect(errors.map(&:retriable?)).to be == [false] * 3
    end
  end

  %i[plain scram_sha_256 scram_sha_512].each do |mechanism|
    it "authenticates with #{mechanism} after ApiVersions and before any other request" do
      sasl_broker do |broker|
        conn = sec_connection(broker, security: security_for(mechanism))
        response = conn.request(sec_metadata_request("a"))
        expect(response.topics.size).to be == 1
        keys = broker.requests.map(&:api_key)
        rounds = mechanism == :plain ? 1 : 2
        expect(keys).to be == [18, 17] + [36] * rounds + [3]
        auth = broker.sasl.authentications.last
        expect([auth.mechanism, auth.user, auth.reauth]).to be == [AKS::Security::Sasl::MECHANISMS.fetch(mechanism), "alice", false]
        expect(conn.authenticated?).to be == true
        conn.close
      end
    end

    it "fails #{mechanism} with a wrong password: AuthenticationError, one attempt, no secret in the message" do
      sasl_broker do |broker|
        conn = sec_connection(broker, security: security_for(mechanism, password: "wrong-password-xyz"))
        error = sec_outcome {conn.request(sec_metadata_request("a"))}
        expect(error).to be_a(AKS::AuthenticationError)
        expect(error.retriable?).to be == false
        expect(error.mechanism).to be == AKS::Security::Sasl::MECHANISMS.fetch(mechanism)
        expect(error.code).to be == 58
        expect(error.message).to be(:include?, "127.0.0.1:#{broker.port}")
        expect(error.message).to be(:include?, error.mechanism)
        expect(error.message).not.to be(:include?, "wrong-password-xyz")
        expect(error.message).not.to be(:include?, "alice-secret-pw")
        expect(conn.closed?).to be == true
        expect(broker.requests_for(3)).to be == []
        expect(broker.sasl.authentications).to be == []
      end
    end
  end

  it "reports an unknown user the same way" do
    sasl_broker do |broker|
      conn = sec_connection(broker, security: security_for(:scram_sha_512, username: "mallory"))
      expect(sec_outcome {conn.connect}).to be_a(AKS::AuthenticationError)
    end
  end

  it "lists the broker's enabled mechanisms when the mechanism is not supported" do
    sasl_broker(sasl: FakeSasl.new(users: sec_users, mechanisms: %w[PLAIN SCRAM-SHA-512])) do |broker|
      conn = sec_connection(broker, security: security_for(:scram_sha_256))
      error = sec_outcome {conn.connect}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(error.code).to be == 33
      expect(error.message).to be(:include?, "PLAIN, SCRAM-SHA-512")
      expect(error.message).to be(:include?, "SCRAM-SHA-256")
    end
  end

  it "surfaces a scripted broker failure with the broker's message" do
    sasl = FakeSasl.new(users: sec_users)
    sasl.fail_next(code: 58, message: "Authentication failed: token expired")
    sasl_broker(sasl: sasl) do |broker|
      error = sec_outcome {sec_connection(broker, security: plain_security).connect}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(error.server_message).to be == "Authentication failed: token expired"
      expect(error.message).to be(:include?, "SASL_AUTHENTICATION_FAILED")
    end
  end

  it "fails a SCRAM exchange whose server nonce does not extend ours, or whose signature is wrong" do
    {nonce: "nonce", server_signature: "signature"}.each do |tamper, word|
      sasl_broker(sasl: FakeSasl.new(users: sec_users, scram_tamper: tamper)) do |broker|
        error = sec_outcome {sec_connection(broker, security: security_for(:scram_sha_256)).connect}
        expect(error).to be_a(AKS::AuthenticationError)
        expect(error.message).to be(:include?, word)
      end
    end
  end

  it "refuses a SCRAM server that announces a low iteration count" do
    sasl_broker(sasl: FakeSasl.new(users: sec_users, advertised_iterations: 100)) do |broker|
      error = sec_outcome {sec_connection(broker, security: security_for(:scram_sha_256)).connect}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(error.message).to be(:include?, "100 PBKDF2 iterations")
      lowered = sec_connection(broker, security: security_for(:scram_sha_256, scram_min_iterations: 100))
      # the fake still derives with its real count, so the proof is wrong; the point is that the floor check passed
      error = sec_outcome {lowered.connect}
      expect(error.message).not.to be(:include?, "PBKDF2 iterations")
    end
  end

  it "authenticates with OAUTHBEARER, sending extensions, and calls the token callable per authentication" do
    calls = 0
    token = -> {calls += 1; "jwt-token-#{calls}"}
    sasl = FakeSasl.new(tokens: ->(value, _ext) {value.start_with?("jwt-token-")})
    sasl_broker(sasl: sasl) do |broker|
      security = AKS::Security.new(protocol: :sasl_plaintext,
        sasl: {mechanism: :oauthbearer, token: token, extensions: {"traceId" => "abc"}})
      2.times do
        conn = sec_connection(broker, security: security).connect
        conn.close
      end
      expect(calls).to be == 2
      expect(sasl.authentications.map(&:mechanism)).to be == %w[OAUTHBEARER OAUTHBEARER]
      expect(sasl.authentications.last.extensions).to be == {"traceId" => "abc"}
    end
  end

  it "accepts a Token with its own extensions" do
    sasl = FakeSasl.new(tokens: ["tok"])
    sasl_broker(sasl: sasl) do |broker|
      token = AKS::Security::Sasl::Token.new(value: "tok", extensions: {"k" => "v"})
      security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: -> {token}})
      sec_connection(broker, security: security).connect.close
      expect(sasl.authentications.last.extensions).to be == {"k" => "v"}
    end
  end

  it "turns an OAUTHBEARER error challenge into an AuthenticationError with the server status" do
    sasl_broker(sasl: FakeSasl.new(tokens: ["good"])) do |broker|
      security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: -> {"expired-jwt-value"}})
      error = sec_outcome {sec_connection(broker, security: security).connect}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(error.message).to be(:include?, "invalid_token")
      expect(error.message).not.to be(:include?, "expired-jwt-value")
      expect(broker.requests_for(36).size).to be == 2 # the token, then the single \x01 acknowledgement
    end
  end

  it "resolves password callables on every authentication" do
    calls = 0
    sasl_broker do |broker|
      security = AKS::Security.new(protocol: :sasl_plaintext,
        sasl: {mechanism: :scram_sha_256, username: "alice", password: -> {calls += 1; "alice-secret-pw"}})
      3.times {sec_connection(broker, security: security).connect.close}
      expect(calls).to be == 3
    end
  end

  it "wraps a failing credentials callable in an AuthenticationError (class name only)" do
    sasl_broker do |broker|
      security = AKS::Security.new(protocol: :sasl_plaintext,
        sasl: {mechanism: :plain, username: "alice", password: -> {raise "vault said hunter2"}})
      error = sec_outcome {sec_connection(broker, security: security).connect}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(error.message).to be(:include?, "RuntimeError")
      expect(error.message).not.to be(:include?, "hunter2")
    end
  end

  it "shares one authentication between concurrent first requests (single flight)" do
    sasl_broker do |broker|
      conn = sec_connection(broker, security: security_for(:scram_sha_512))
      tasks = Array.new(20) {Async::Task.current.async {conn.request(sec_metadata_request("a")).topics.size}}
      expect(tasks.map(&:wait).uniq).to be == [1]
      expect(broker.requests_for(17).size).to be == 1
      expect(broker.requests_for(36).size).to be == 2
      expect(broker.connections_accepted).to be == 1
      conn.close
    end
  end

  it "does not hand a connection out before it is authenticated, and closes it when authentication fails" do
    sasl_broker do |broker|
      conn = sec_connection(broker, security: security_for(:plain, password: "nope"))
      results = Array.new(5) {Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("a"))}}}.map(&:wait)
      expect(results.all? {|r| r.is_a?(AKS::Error)}).to be == true
      expect(results.first).to be_a(AKS::AuthenticationError)
      expect(results.all? {|r| r.message.include?("SASL_AUTHENTICATION_FAILED")}).to be == true
      expect(broker.requests_for(3)).to be == []
      expect(conn.closed?).to be == true
      expect(sec_until {broker.open_connections.zero?}).to be == true
    end
  end

  it "keeps passwords, tokens and key passwords out of logs, error messages, backtraces and inspect output" do
    log = SecLog.new
    secret = "s3cret-Pw-#{rand(10**6)}"
    token = "tok-#{rand(10**6)}-jwt-body"
    texts = []
    FakeBroker.run(topics: {"a" => 1}, tls: TestPki.server_context, sasl: FakeSasl.new(users: {"alice" => secret}, tokens: [token],
      session_lifetime_ms: 200, enforce_expiry: true)) do |broker|
      %i[plain scram_sha_256 scram_sha_512].each do |mechanism|
        security = AKS::Security.new(protocol: :sasl_ssl, ssl: TestPki.client_options.merge(verify: false), logger: log,
          sasl: {mechanism: mechanism, username: "alice", password: secret})
        conn = sec_connection(broker, security: security)
        conn.request(sec_metadata_request("a"))
        sleep 0.35 # one re-authentication
        texts << security.inspect << conn.instance_variable_get(:@authenticator).inspect
        conn.close
        bad = AKS::Security.new(protocol: :sasl_ssl, ssl: TestPki.client_options.merge(verify: false), logger: log,
          sasl: {mechanism: mechanism, username: "alice", password: secret + "x"})
        error = sec_outcome {sec_connection(broker, security: bad).connect}
        texts << error.message << error.full_message(highlight: false) << error.inspect << error.backtrace.join("\n")
      end
      oauth = AKS::Security.new(protocol: :sasl_ssl, ssl: TestPki.client_options.merge(verify: false), logger: log,
        sasl: {mechanism: :oauthbearer, token: -> {token + "-wrong"}})
      error = sec_outcome {sec_connection(broker, security: oauth).connect}
      texts << error.message << error.full_message(highlight: false) << oauth.inspect
    end
    expect(log.lines).not.to be == []
    ([log.text] + texts).each do |text|
      expect(text).not.to be(:include?, secret)
      expect(text).not.to be(:include?, token)
    end
  end

  it "falls back to SaslAuthenticate v1 and v0 for older brokers (v0 has no session lifetime)" do
    full = AKS::Protocol::Messages::REGISTRY.to_h {|key, entry| [key, entry[:request]::VALID_VERSIONS]}
    {2 => 400, 1 => 400, 0 => 0}.each do |max, lifetime|
      sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: 400)
      FakeBroker.run(topics: {"a" => 1}, sasl: sasl, ranges: full.merge(36 => (0..max))) do |broker|
        conn = sec_connection(broker, security: plain_security).connect
        expect(broker.requests_for(36).first.version).to be == max
        expect(conn.session_lifetime_ms).to be == lifetime
        conn.close
      end
    end
  end

  it "reports a broker that answers ILLEGAL_SASL_STATE with a hint about the listener" do
    sasl = FakeSasl.new(users: sec_users)
    sasl.fail_next(code: 34, message: "Unexpected Kafka request of type SASL_AUTHENTICATE during SASL handshake.")
    sasl_broker(sasl: sasl) do |broker|
      error = sec_outcome {sec_connection(broker, security: plain_security).connect}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(error.code).to be == 34
      expect(error.message).to be(:include?, "ILLEGAL_SASL_STATE")
      expect(error.message).to be(:include?, "SASL listener")
    end
  end

  it "runs SASL over TLS (sasl_ssl)" do
    FakeBroker.run(topics: {"a" => 1}, tls: TestPki.server_context, sasl: FakeSasl.new(users: sec_users)) do |broker|
      security = sec_tls(protocol: :sasl_ssl, sasl: sec_sasl(mechanism: :scram_sha_256))
      conn = sec_connection(broker, security: security)
      expect(conn.request(sec_metadata_request("a")).topics.size).to be == 1
      expect(broker.requests.map(&:api_key).first(4)).to be == [18, 17, 36, 36]
      conn.close
    end
  end

  it "a client without SASL against a SASL listener fails at the first non-SASL request" do
    sasl_broker do |broker|
      conn = AKS::Connection.new("127.0.0.1", broker.port, connect_timeout: 3, request_timeout_overhead: 1)
      error = sec_outcome {conn.request(sec_metadata_request("a"))}
      expect(error).to be_a(AKS::ConnectionError)
      expect(broker.sasl.events.first.first).to be == :rejected
    end
  end

  it "uses SASL on every connection the cluster opens: bootstrap and each purpose" do
    FakeBroker.run(topics: {"a" => 1}, sasl: FakeSasl.new(users: sec_users)) do |broker, task|
      cluster = AKS::Cluster.new(bootstrap_servers: broker.address, security_protocol: :sasl_plaintext,
        sasl: sec_sasl(mechanism: :plain), request_timeout_overhead: 2, parent: task)
      cluster.metadata
      AKS::ConnectionPool::PURPOSES.each {|purpose| cluster.connection(1, purpose: purpose)}
      by_connection = broker.requests.group_by(&:connection)
      expect(by_connection.size).to be >= 5 # bootstrap + normal/fetch/produce/group
      by_connection.each_value do |requests|
        expect(requests.first(3).map(&:api_key)).to be == [18, 17, 36]
      end
      expect(broker.sasl.authentications.size).to be == by_connection.size
      cluster.close
    end
  end

  it "keeps a bad-password failure out of the NoBrokerAvailable retry path" do
    sasl_broker do |broker, task|
      cluster = AKS::Cluster.new(bootstrap_servers: broker.address, security_protocol: :sasl_plaintext,
        sasl: sec_sasl(mechanism: :plain, password: "wrong"), request_timeout_overhead: 2, parent: task)
      error = sec_outcome {cluster.metadata}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(broker.sasl.authentications).to be == []
      cluster.close
    end
  end

  describe "OAUTHBEARER extensions and tokens" do
    def oauth_config(**options) = AKS::Security::Sasl::Config.new(mechanism: :oauthbearer, **options)

    def token_frame(token)
      config = oauth_config(token: -> {token})
      AKS::Security::Sasl::OAuthBearer.new(config).initial_response
    end

    it "validates the extensions of a returned Token like the configured ones" do
      token = AKS::Security::Sasl::Token.new(value: "tok", extensions: {"auth" => "Bearer evil"})
      expect(sec_outcome {token_frame(token)}).to be_a(AKS::ConfigError)
      token = AKS::Security::Sasl::Token.new(value: "tok", extensions: {"k" => "v\x01injected=1"})
      expect(sec_outcome {token_frame(token)}).to be_a(AKS::ConfigError)
      token = AKS::Security::Sasl::Token.new(value: "tok", extensions: {"k" => "v"})
      expect(token_frame(token)).to be == "n,,\x01auth=Bearer tok\x01k=v\x01\x01".b
    end

    it "rejects an empty or nil extension value, which Kafka 4.0.0 refuses (its value pattern needs 1+ characters)" do
      expect(sec_outcome {oauth_config(token: "t", extensions: {"k" => ""})}).to be_a(AKS::ConfigError)
      expect(sec_outcome {oauth_config(token: "t", extensions: {"k" => nil})}).to be_a(AKS::ConfigError)
      token = AKS::Security::Sasl::Token.new(value: "tok", extensions: {"k" => ""})
      expect(sec_outcome {token_frame(token)}).to be_a(AKS::ConfigError)
      expect(oauth_config(token: "t", extensions: {}).extensions).to be == {}
      expect(oauth_config(token: "t", extensions: {"k" => " "}).extensions).to be == {"k" => " "}
    end

    it "rejects a token value with control characters" do
      expect(sec_outcome {token_frame("tok\x01injected=1")}).to be_a(AKS::ConfigError)
      expect(sec_outcome {token_frame("tok\r\nx")}).to be_a(AKS::ConfigError)
    end

    it "keeps its own frozen copy of the extensions" do
      value = +"abc"
      config = oauth_config(token: "t", extensions: {"k" => value})
      value << "\x01auth=x"
      frame = AKS::Security::Sasl::OAuthBearer.new(config).initial_response
      expect(frame).not.to be(:include?, "\x01auth=x".b)
      expect(config.extensions).to be(:frozen?)
      expect(config.extensions["k"]).to be == "abc"
      expect(sec_outcome {config.extensions["k2"] = "v2"}).to be_a(FrozenError)
      expect(sec_outcome {config.extensions["k"] << "x"}).to be_a(FrozenError)
    end
  end

  describe "a broker that echoes the credential in its error" do
    def echo_error(sasl_options)
      FakeBroker.run(topics: {"a" => 1}, sasl: EchoSasl.new(users: sec_users)) do |broker|
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sasl_options)
        sec_outcome {sec_connection(broker, security: security).connect}
      end
    end

    it "does not expose an echoed PLAIN password (or its base64 form) through message or server_message" do
      error = echo_error({mechanism: :plain, username: "alice", password: "s3cret-PLAIN-pw"})
      expect(error).to be_a(AKS::AuthenticationError)
      encoded = ["s3cret-PLAIN-pw"].pack("m0")
      [error.message, error.server_message].each do |text|
        expect(text).not.to be(:include?, "s3cret-PLAIN-pw")
        expect(text).not.to be(:include?, encoded)
      end
      expect(error.message).to be(:include?, AKS::Security::Secret::MASK)
      expect(error.message).to be(:include?, "Authentication failed") # the rest of the server text stays useful
    end

it "does not expose an echoed unpadded Base64url form of the password" do
    error = FakeBroker.run(topics: {"a" => 1}, sasl: EchoUrlSafeSasl.new(users: sec_users)) do |broker|
      security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :plain, username: "alice", password: "~~~~"})
      sec_outcome {sec_connection(broker, security: security).connect}
    end
    expect(error).to be_a(AKS::AuthenticationError)
    [error.message, error.server_message].each {|text| expect(text).not.to be(:include?, "fn5-fg")}
    expect(error.message).to be(:include?, AKS::Security::Secret::MASK)
  end

  it "does not expose an echoed OAUTHBEARER token through the error challenge" do
      error = echo_error({mechanism: :oauthbearer, token: -> {"jwt-SECRET-token-123"}})
      expect(error).to be_a(AKS::AuthenticationError)
      expect(error.message).not.to be(:include?, "jwt-SECRET-token-123")
      expect(error.message).to be(:include?, "invalid_token")
    end
  end

  describe "password and user name encodings" do
    def plain_connect(password:, username: "alice", broker_user: "alice", stored: "p\u00E9")
      FakeBroker.run(topics: {"a" => 1}, sasl: FakeSasl.new(users: {broker_user => stored})) do |broker|
        security = AKS::Security.new(protocol: :sasl_plaintext,
          sasl: {mechanism: :plain, username: username, password: password})
        sec_outcome {sec_connection(broker, security: security).connect}
      end
    end

    it "authenticates a PLAIN password held in ISO-8859-1 as its UTF-8 bytes" do
      expect(plain_connect(password: "p\xE9".dup.force_encoding(Encoding::ISO_8859_1))).not.to be_a(Exception)
    end

    it "treats a binary (ASCII-8BIT) password as UTF-8 bytes" do
      expect(plain_connect(password: "p\u00E9".b)).not.to be_a(Exception)
    end

    it "authenticates an ISO-8859-1 user name as UTF-8" do
      user = "j\xF6rg".dup.force_encoding(Encoding::ISO_8859_1)
      expect(plain_connect(username: user, broker_user: "j\u00F6rg", stored: "pw", password: "pw")).not.to be_a(Exception)
    end

    it "rejects a password that is not valid text in its encoding as an AuthenticationError" do
      error = plain_connect(password: "p\xE9")
      expect(error).to be_a(AKS::AuthenticationError)
    end

    it "derives the same SCRAM proof from an ISO-8859-1 password as from the UTF-8 one" do
      proof = lambda do |password|
        config = AKS::Security::Sasl::Config.new(mechanism: :scram_sha_256, username: "user", password: password)
        client = AKS::Security::Sasl::Scram.new(config, digest: :scram_sha_256, nonce: -> {"abc"})
        client.initial_response
        client.receive("r=abcdef,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
      end
      expect(proof.call("p\xE9".dup.force_encoding(Encoding::ISO_8859_1))).to be == proof.call("p\u00E9")
    end
  end

  describe "non-ASCII user names" do
    NAMES = ["j\u00FCrgen", "\u7528\u6237", "ju\u0308rgen", "caf\u00E9=a,b"].freeze

    def user_connect(mechanism, username)
      FakeBroker.run(topics: {"a" => 1}, sasl: FakeSasl.new(users: {"j\u00FCrgen" => "pw", "\u7528\u6237" => "pw",
        "ju\u0308rgen" => "pw", "caf\u00E9=a,b" => "pw"})) do |broker|
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: mechanism, username: username, password: "pw"})
        outcome = sec_outcome {sec_connection(broker, security: security).connect}
        [outcome, broker.sasl.authentications.map(&:user)]
      end
    end

    %i[plain scram_sha_256 scram_sha_512].each do |mechanism|
      NAMES.each do |name|
        it "authenticates #{name.inspect} with #{mechanism}" do
          outcome, users = user_connect(mechanism, name)
          expect(outcome).not.to be_a(Exception)
          # SCRAM user names go through SASLprep (NFKC), PLAIN sends them as they are
          expect(users).to be == [mechanism == :plain ? name : name.unicode_normalize(:nfkc)]
        end
      end

      it "treats a binary user name holding UTF-8 bytes as that name with #{mechanism}" do
        outcome, users = user_connect(mechanism, "j\u00FCrgen".b)
        expect(outcome).not.to be_a(Exception)
        expect(users).to be == ["j\u00FCrgen"]
      end
    end

    it "keeps NFC and NFD names distinct with PLAIN (no normalisation, as in Kafka)" do
      expect(user_connect(:plain, "ju\u0308rgen").last).to be == ["ju\u0308rgen"]
    end

    it "sends the NFC form of an NFD name with SCRAM (SASLprep)" do
      expect(user_connect(:scram_sha_256, "ju\u0308rgen").last).to be == ["j\u00FCrgen"]
    end

    it "escapes = and , in the SCRAM-sent user name, non-ASCII or not" do
      config = AKS::Security::Sasl::Config.new(mechanism: :scram_sha_256, username: "caf\u00E9=a,b", password: "pw",
        authzid: "\u00FC=x,y")
      first = AKS::Security::Sasl::Scram.new(config, nonce: -> {"abc"}).initial_response
      expect(first.b).to be == "n,a=\u00FC=3Dx=2Cy,n=caf\u00E9=3Da=2Cb,r=abc".b
    end

    it "refuses a user name with invalid UTF-8 bytes with a clear ConfigError" do
      [-> {"j\xFCrgen".b.then {|b| b.force_encoding("UTF-8")}}, -> {"j\xFCrgen"}, -> {"j\xFCrgen".b}].each do |make|
        error = begin
          AKS::Security::Sasl::Config.new(mechanism: :scram_sha_256, username: make.call, password: "pw")
          nil
        rescue => e
          e
        end
        expect(error).to be_a(AKS::ConfigError)
        expect(error.message).to be(:include?, "username")
        expect(error.message).to be(:include?, "UTF-8")
      end
    end
  end
end
