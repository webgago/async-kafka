# frozen_string_literal: true

require "stringio"
require "pp"
require "yaml"
require "json"
require_relative "security_support"
require_relative "consumer_support"
require_relative "fake_token_endpoint"

TP = Async::Kafka::TopicPartition unless defined?(TP)

# A password/token callable (or the TLS key_password callable) that raises an error holding the secret must not leak it
# anywhere: Ruby sets the exception being handled as `cause` of the one raised from a rescue, and Exception#full_message,
# #detailed_message, #inspect and loggers that print "Caused by ..." (Console does) all expose that cause.
describe "Async::Kafka credential callable failures" do
  # Every exception reachable through `cause`, outermost first (guards against cycles).
  def cause_chain(error)
    seen = []
    while error && seen.none? {|e| e.equal?(error)}
      seen << error
      error = error.cause
    end
    seen
  end

  # [[index in the chain, class name, representation], ...] for everything that exposes `secret`.
  def leaks_of(error, secret)
    cause_chain(error).each_with_index.flat_map do |e, index|
      views = {
        message: e.message,
        detailed_message: e.detailed_message(highlight: false),
        full_message: e.full_message(highlight: false),
        inspect: e.inspect,
        backtrace: e.backtrace.to_a.join("\n"),
        backtrace_locations: e.backtrace_locations.to_a.map(&:to_s).join("\n")
      }
      views.select {|_name, text| text.include?(secret)}.map {|name, _text| [index, e.class.name, name]}
    end
  end

  # Runs the block with Console writing at debug level into a StringIO; returns what was logged.
  def captured_console
    io = StringIO.new
    saved = Console.logger
    Console.logger = Console::Logger.new(Console::Output::Text.new(io), level: Console::Logger::DEBUG)
    begin
      yield
    ensure
      Console.logger = saved
    end
    io.string
  end

  def unique_secret = "TOPSECRET-#{rand(10**8)}"

  def failing_sasl(mechanism, secret)
    if mechanism == :oauthbearer
      {mechanism: :oauthbearer, token: -> {raise "token endpoint said access_token=#{secret}"}}
    else
      {mechanism: mechanism, username: "alice", password: -> {raise "vault said password=#{secret}"}}
    end
  end

  def with_sasl_broker(**options, &block)
    FakeBroker.run(topics: {"a" => 1}, sasl: FakeSasl.new(users: sec_users, tokens: ["t"], **options), &block)
  end

  %i[plain scram_sha_256 scram_sha_512 oauthbearer].each do |mechanism|
    it "#{mechanism}: no exception in the chain, log line or backtrace exposes the secret" do
      secret = unique_secret
      with_sasl_broker do |broker|
        error = nil
        logged = captured_console do
          security = AKS::Security.new(protocol: :sasl_plaintext, sasl: failing_sasl(mechanism, secret))
          error = sec_outcome {sec_connection(broker, security: security).connect}
          Console.warn(self, "connect failed", error) # what the library's own warn/debug sites do with an exception
        end
        expect(error).to be_a(AKS::AuthenticationError)
        expect(error.message).to be(:include?, "could not obtain credentials (RuntimeError)")
        expect(leaks_of(error, secret)).to be == []
        expect(error.cause).to be == nil
        expect(logged).to be(:include?, "connect failed")
        expect(logged).not.to be(:include?, secret)
      end
    end
  end

  describe "the OAuth client-credentials token provider" do
    CCL = AKS::Security::OAuth::ClientCredentials unless defined?(CCL)

    def leaky_endpoint_responses(secret)
      # an endpoint that echoes the client secret in its error text, in the body, and in a non-JSON page
      [[401, {error: "invalid_client", error_description: "bad secret #{secret}"}], [500, "oops #{secret}"],
        [401, {error: "invalid_client #{secret}"}], [401, {error: "invalid_client#{secret}"}],
        [400, {error: "invalid_request", error_description: "Basic #{["billing:#{secret}"].pack("m0")}"}]]
    end

    it "never exposes the client secret through errors, the connection error, logs or inspect" do
      secret = unique_secret
      responses = leaky_endpoint_responses(secret)
      FakeTokenEndpoint.run(->(_r, n) { responses[(n - 1) % responses.size] }) do |endpoint|
        provider = CCL.new(token_endpoint_url: endpoint.url, client_id: "billing", client_secret: secret)
        with_sasl_broker do |broker|
          security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: provider})
          errors = []
          logged = captured_console do
            responses.size.times do
              error = sec_outcome {sec_connection(broker, security: security).connect}
              errors << error
              Console.warn(self, "connect failed", error)
            end
          end
          errors.each do |error|
            expect(error).to be_a(AKS::AuthenticationError)
            expect(error.message).to be(:include?, "could not obtain a token")
            expect(leaks_of(error, secret)).to be == []
            expect(error.cause).to be == nil
          end
          texts = [logged, provider.inspect, provider.to_s, provider.to_yaml, security.inspect, PP.pp(provider, +"")]
          texts.each {|text| expect(text).not.to be(:include?, secret)}
        end
      end
    end

    it "never exposes an issued access token through the provider, Token objects or a rejection" do
      token = "eyJ.TOPSECRET-#{rand(10**8)}.sig"
      FakeTokenEndpoint.run(->(_r, _n) { [200, {access_token: token, token_type: "Bearer", expires_in: 3600}] }) do |endpoint|
        provider = CCL.new(token_endpoint_url: endpoint.url, client_id: "billing", client_secret: "irrelevant")
        with_sasl_broker(tokens: ["other"]) do |broker|
          security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: provider})
          error = nil
          logged = captured_console do
            error = sec_outcome {sec_connection(broker, security: security).connect}
            Console.warn(self, "connect failed", error)
          end
          expect(error).to be_a(AKS::AuthenticationError)
          expect(leaks_of(error, token)).to be == []
          expect(logged).not.to be(:include?, token)
          [provider.inspect, provider.to_yaml, security.inspect, security.sasl.inspect, Sync {provider.call}.inspect].each do |text|
            expect(text).not.to be(:include?, token)
          end
        end
      end
    end
  end

  it "cuts a nested cause chain from the callable as well" do
    secret = unique_secret
    with_sasl_broker do |broker|
      callable = lambda do
        begin
          raise KeyError, "inner password=#{secret}"
        rescue KeyError
          raise IOError, "outer: could not read the vault"
        end
      end
      security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :plain, username: "alice", password: callable})
      error = sec_outcome {sec_connection(broker, security: security).connect}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(cause_chain(error).size).to be == 1
      expect(leaks_of(error, secret)).to be == []
    end
  end

  it "does not keep a cause for a SCRAM protocol failure either" do
    with_sasl_broker(scram_tamper: :server_signature) do |broker|
      security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :scram_sha_256))
      error = sec_outcome {sec_connection(broker, security: security).connect}
      expect(error).to be_a(AKS::AuthenticationError)
      expect(error.cause).to be == nil
    end
  end

  it "does not leak when the password callable fails during a re-authentication" do
    secret = unique_secret
    pinned = Class.new {def rand = 0.0}.new
    with_sasl_broker(session_lifetime_ms: 300, enforce_expiry: true) do |broker|
      calls = 0
      password = -> {(calls += 1) > 1 ? raise("vault said password=#{secret}") : "alice-secret-pw"}
      error = nil
      logged = captured_console do
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain, password: password))
        conn = sec_connection(broker, security: security, random: pinned).connect
        expect(sec_until(3) {conn.closed?}).to be == true
        error = sec_outcome {conn.request(sec_metadata_request("a"))}
      end
      expect(error).to be_a(AKS::ConnectionClosedError)
      expect(leaks_of(error, secret)).to be == []
      expect(logged).to be(:include?, "re-authentication failed")
      expect(logged).not.to be(:include?, secret)
    end
  end

  it "does not leak through a consumer that cannot authenticate" do
    secret = unique_secret
    with_sasl_broker do |broker|
      chains = []
      logged = captured_console do
        consumer = AKS::Consumer.new(bootstrap_servers: broker.address, client_id: "leaks", security_protocol: :sasl_plaintext,
          sasl: failing_sasl(:plain, secret), **ct_options(metadata_wait: 0.5))
        begin
          consumer.assign([TP["a", 0]])
          consumer.poll(timeout: 0.5)
        rescue StandardError => e
          chains << e
        ensure
          consumer.close
        end
      end
      chains.each {|error| expect(leaks_of(error, secret)).to be == []}
      expect(logged).not.to be(:include?, secret)
    end
  end

  it "does not leak a failing TLS key_password callable" do
    secret = unique_secret
    security_options = {
      cert_file: TestPki.pem(:client),
      key_file: TestPki.encrypted_key_pem(:client, "key-pass-secret"),
      key_password: -> {raise "vault said key_password=#{secret}"}
    }
    error = sec_outcome {AKS::Security.new(protocol: :ssl, ssl: TestPki.client_options.merge(security_options))}
    expect(error).to be_a(AKS::ConfigError)
    expect(error.message).to be(:include?, "could not obtain key_password (RuntimeError)")
    expect(error.cause).to be == nil
    expect(leaks_of(error, secret)).to be == []
  end

  it "does not leak a wrong static key password either" do
    options = {
      cert_file: TestPki.pem(:client),
      key_file: TestPki.encrypted_key_pem(:client, "key-pass-secret"),
      key_password: "wrong-key-password-123"
    }
    error = sec_outcome {AKS::Security.new(protocol: :ssl, ssl: TestPki.client_options.merge(options))}
    expect(error).to be_a(AKS::ConfigError)
    expect(leaks_of(error, "wrong-key-password-123")).to be == []
  end

  it "does not reveal a bearer token when a Token is pretty-printed" do
    token = AKS::Security::Sasl::Token.new(value: "s3cr3t-bearer-value", extensions: {"traceId" => "abc"})
    text = +""
    PP.pp(token, text)
    expect(text).not.to be(:include?, "s3cr3t-bearer-value")
    expect(text).to be(:include?, AKS::Security::Secret::MASK)
    expect(token.inspect).not.to be(:include?, "s3cr3t-bearer-value")
  end
end

# Broker whose OAUTHBEARER exchange accepts the first token and, from the second authentication on, rejects the token
# and echoes it in the RFC 7628 error challenge (what a sloppy validator does on a re-authentication).
class LeakEchoOnReauthSasl < FakeSasl
  class Exchange
    attr_reader :user, :extensions

    def initialize(echo)
      @echo = echo
      @stage = 0
      @extensions = {}
    end

    def step(bytes)
      @stage += 1
      return [:error, "rejected"] if @stage == 2
      @user = "oauth"
      return [:ok, ""] unless @echo
      token = bytes[/auth=Bearer ([^\x01]+)/n, 1]
      [:continue, %({"status":"invalid_token","detail":"token #{token} expired"})]
    end
  end

  private

  def new_exchange(mechanism)
    return super unless mechanism == "OAUTHBEARER"
    @exchanges = @exchanges.to_i + 1
    Exchange.new(@exchanges > 1)
  end
end

describe "Async::Kafka credential diagnostics with a sentinel secret" do
  SENTINEL = "S3CR3T-sentinel"

  def cause_chain(error)
    seen = []
    while error && seen.none? {|e| e.equal?(error)}
      seen << error
      error = error.cause
    end
    seen
  end

  # Everything a human or a log could get out of the exception and its causes.
  def error_texts(error)
    cause_chain(error).flat_map do |e|
      [e.message, e.detailed_message(highlight: false), e.full_message(highlight: false), e.inspect,
        e.backtrace.to_a.join("\n"), (e.respond_to?(:server_message) ? e.server_message.to_s : "")]
    end
  end

  def captured_console
    io = StringIO.new
    saved = Console.logger
    Console.logger = Console::Logger.new(Console::Output::Text.new(io), level: Console::Logger::DEBUG)
    begin
      yield
    ensure
      Console.logger = saved
    end
    io.string
  end

  def with_broker(**options, &block)
    FakeBroker.run(topics: {"a" => 1}, sasl: FakeSasl.new(users: sec_users, tokens: ["t"], **options), &block)
  end

  def representations(object)
    [object.inspect, object.to_s, PP.pp(object, +""), object.to_yaml, JSON.generate(object)]
  end

  describe "failed authentications" do
    %i[plain scram_sha_256 scram_sha_512].each do |mechanism|
      it "#{mechanism}: a wrong password never shows up in the error, its causes or the log" do
        with_broker do |broker|
          error = nil
          logged = captured_console do
            security = AKS::Security.new(protocol: :sasl_plaintext,
              sasl: {mechanism: mechanism, username: "alice", password: SENTINEL})
            error = sec_outcome {sec_connection(broker, security: security).connect}
            Console.warn(self, "connect failed", error)
          end
          expect(error).to be_a(AKS::AuthenticationError)
          expect(error_texts(error).join("\n")).not.to be(:include?, SENTINEL)
          expect(logged).not.to be(:include?, SENTINEL)
        end
      end

      it "#{mechanism}: a password callable returning invalid text is reported without its bytes" do
        with_broker do |broker|
          security = AKS::Security.new(protocol: :sasl_plaintext,
            sasl: {mechanism: mechanism, username: "alice", password: -> {"#{SENTINEL}\xE9"}})
          error = sec_outcome {sec_connection(broker, security: security).connect}
          expect(error).to be_a(AKS::AuthenticationError)
          expect(error_texts(error).join("\n")).not.to be(:include?, SENTINEL)
        end
      end
    end

    it "oauthbearer: a token with a control character is reported without the token" do
      with_broker do |broker|
        security = AKS::Security.new(protocol: :sasl_plaintext,
          sasl: {mechanism: :oauthbearer, token: -> {"#{SENTINEL}\n"}})
        error = sec_outcome {sec_connection(broker, security: security).connect}
        expect(error).to be_a(AKS::AuthenticationError)
        expect(error_texts(error).join("\n")).not.to be(:include?, SENTINEL)
      end
    end

    it "oauthbearer: a rejected token (static and from a callable) is not in the error or the challenge text" do
      [SENTINEL, -> {SENTINEL}].each do |token|
        with_broker(tokens: ["other"]) do |broker|
          security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: token})
          error = sec_outcome {sec_connection(broker, security: security).connect}
          expect(error).to be_a(AKS::AuthenticationError)
          expect(error_texts(error).join("\n")).not.to be(:include?, SENTINEL)
        end
      end
    end

    it "oauthbearer: a re-authentication whose token is rejected and echoed does not log the token" do
      pinned = Class.new {def rand = 0.0}.new
      FakeBroker.run(topics: {"a" => 1}, sasl: LeakEchoOnReauthSasl.new(session_lifetime_ms: 300, enforce_expiry: true)) do |broker|
        error = nil
        logged = captured_console do
          security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: -> {SENTINEL}})
          conn = sec_connection(broker, security: security, random: pinned).connect
          expect(sec_until(3) {conn.closed?}).to be == true
          error = sec_outcome {conn.request(sec_metadata_request("a"))}
        end
        expect(error).to be_a(AKS::ConnectionClosedError)
        expect(error_texts(error).join("\n")).not.to be(:include?, SENTINEL)
        expect(logged).to be(:include?, "re-authentication failed")
        expect(logged).not.to be(:include?, SENTINEL)
      end
    end
  end

  describe "configuration objects" do
    def sentinel_security
      AKS::Security.new(protocol: :sasl_ssl,
        ssl: TestPki.client_options.merge(cert_file: TestPki.pem(:client),
          key_file: TestPki.encrypted_key_pem(:client, SENTINEL), key_password: SENTINEL),
        sasl: {mechanism: :plain, username: "alice", password: SENTINEL, authzid: "alice"})
    end

    def sentinel_objects
      oauth = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: SENTINEL})
      objects = {security: sentinel_security, tls: sentinel_security.tls, sasl: sentinel_security.sasl, oauth: oauth.sasl,
        secret: AKS::Security::Secret.new(SENTINEL), token: AKS::Security::Sasl::Token.new(value: SENTINEL)}
      objects[:connection] = AKS::Connection.new("127.0.0.1", 1, security: oauth)
      Sync do
        {cluster: AKS::Cluster, producer: AKS::Producer, consumer: AKS::Consumer}.each do |name, klass|
          extra = name == :consumer ? {group_id: "g"} : {}
          objects[name] = klass.new(bootstrap_servers: "127.0.0.1:1", security_protocol: :sasl_plaintext,
            sasl: {mechanism: :plain, username: "alice", password: SENTINEL}, **extra)
        end
      end
      objects
    end

    it "inspect, to_s, pp, YAML and JSON of every configuration and client object hide the secrets" do
      leaks = sentinel_objects.flat_map do |name, object|
        views = %i[inspect to_s pp yaml json]
        representations(object).each_with_index.select {|text, _| text.include?(SENTINEL)}.map {|_, index| [name, views[index]]}
      end
      expect(leaks).to be == []
    end

    it "Marshal refuses to serialise a secret, a token or a SASL config" do
      objects = sentinel_objects.values_at(:secret, :token, :sasl, :oauth)
      objects.each do |object|
        dumped = begin
          Marshal.dump(object)
        rescue TypeError
          nil
        end
        expect(dumped.to_s.include?(SENTINEL)).to be == false
      end
    end

    it "as_json (ActiveSupport walks instance variables) of a secret is the mask" do
      expect(AKS::Security::Secret.new(SENTINEL).as_json).to be == AKS::Security::Secret::MASK
    end
  end
end
