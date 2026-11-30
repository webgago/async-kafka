# frozen_string_literal: true

require "socket"
require "json"
require "yaml"
require "pp"
require_relative "security_support"

require_relative "fake_token_endpoint"

def oauth_jwt(claims) = ["e30", [JSON.generate(claims)].pack("m0").tr("+/", "-_").delete("="), "c2ln"].join(".")

describe "Async::Kafka::Security::OAuth::ClientCredentials" do
  CC = Async::Kafka::Security::OAuth::ClientCredentials unless defined?(CC)

  def provider(endpoint, **options)
    CC.new(token_endpoint_url: endpoint.url, client_id: "billing", client_secret: "s3cr3t/+", **options)
  end

  def token_json(value = "tok", expires_in = 3600, **extra) = {access_token: value, token_type: "Bearer", expires_in: expires_in}.merge(extra)

  it "fetches a token with the client-credentials grant, Basic client auth, scope and extra params" do
    FakeTokenEndpoint.run(->(_r, _n) { [200, token_json("abc")] }) do |endpoint|
      token = Sync { provider(endpoint, scope: "kafka read", params: {"audience" => "k"}, extensions: {"traceId" => "x"}).call }
      expect(token.value).to be == "abc"
      expect(token.extensions).to be == {"traceId" => "x"}
      request = endpoint.requests.first
      expect(request.method).to be == "POST"
      expect(request.path).to be == "/oauth2/token"
      expect(request.form).to be == {"grant_type" => "client_credentials", "scope" => "kafka read", "audience" => "k"}
      expect(request.headers["authorization"]).to be == "Basic " + ["billing:#{URI.encode_www_form_component("s3cr3t/+")}"].pack("m0")
      expect(request.headers["content-type"]).to be == "application/x-www-form-urlencoded"
    end
  end

  it "can send the credentials in the body instead" do
    FakeTokenEndpoint.run(->(_r, _n) { [200, token_json] }) do |endpoint|
      Sync { provider(endpoint, client_auth: :body).call }
      request = endpoint.requests.first
      expect(request.headers["authorization"]).to be == nil
      expect(request.form).to be == {"grant_type" => "client_credentials", "client_id" => "billing", "client_secret" => "s3cr3t/+"}
    end
  end

  it "caches the token while it is fresh" do
    FakeTokenEndpoint.run(->(_r, n) { [200, token_json("t#{n}")] }) do |endpoint|
      p = provider(endpoint)
      values = Sync { 3.times.map { p.call.value } }
      expect(values).to be == %w[t1 t1 t1]
      expect(endpoint.requests.size).to be == 1
    end
  end

  it "refreshes before the token expires (at the refresh ratio of its lifetime)" do
    now = 100.0
    FakeTokenEndpoint.run(->(_r, n) { [200, token_json("t#{n}", 100)] }) do |endpoint|
      p = provider(endpoint, clock: -> { now })
      Sync do
        expect(p.call.value).to be == "t1"
        now = 179.0
        expect(p.call.value).to be == "t1"
        now = 181.0 # past 80% of 100s, long before the 100s are up
        expect(p.call.value).to be == "t2"
      end
      expect(endpoint.requests.size).to be == 2
    end
  end

  it "honours a configured refresh_ratio" do
    now = 0.0
    FakeTokenEndpoint.run(->(_r, n) { [200, token_json("t#{n}", 100)] }) do |endpoint|
      p = provider(endpoint, clock: -> { now }, refresh_ratio: 0.5)
      Sync do
        p.call
        now = 51.0
        expect(p.call.value).to be == "t2"
      end
    end
  end

  it "reads the lifetime from the JWT exp when expires_in is missing" do
    jwt = oauth_jwt({"sub" => "svc", "exp" => Time.now.to_i + 1000})
    FakeTokenEndpoint.run(->(_r, _n) { [200, {access_token: jwt}] }) do |endpoint|
      p = provider(endpoint)
      Sync { 2.times { p.call } }
      expect(endpoint.requests.size).to be == 1
      expect(p.principal).to be == "svc"
    end
  end

  it "does not cache a token of unknown lifetime" do
    FakeTokenEndpoint.run(->(_r, _n) { [200, {access_token: "opaque"}] }) do |endpoint|
      p = provider(endpoint)
      Sync { 2.times { p.call } }
      expect(endpoint.requests.size).to be == 2
    end
  end

  it "fetches a new token after invalidate, but only drops the token that was rejected" do
    FakeTokenEndpoint.run(->(_r, n) { [200, token_json("t#{n}")] }) do |endpoint|
      p = provider(endpoint)
      Sync do
        expect(p.call.value).to be == "t1"
        p.invalidate("some-older-token")
        expect(p.call.value).to be == "t1"
        p.invalidate("t1")
        expect(p.call.value).to be == "t2"
      end
    end
  end

  it "shares one request between concurrent callers" do
    FakeTokenEndpoint.run(->(_r, n) { sleep 0.2; [200, token_json("t#{n}")] }) do |endpoint|
      p = provider(endpoint)
      values = Sync do |task|
        10.times.map { task.async { p.call.value } }.map(&:wait)
      end
      expect(values.uniq).to be == ["t1"]
      expect(endpoint.requests.size).to be == 1
    end
  end

  it "does not block other fibers while the endpoint is slow" do
    FakeTokenEndpoint.run(->(_r, _n) { sleep 0.3; [200, token_json] }) do |endpoint|
      p = provider(endpoint)
      ticks = 0
      Sync do |task|
        ticker = task.async { loop { sleep 0.02; ticks += 1 } }
        p.call
        ticker.stop
      end
      expect(ticks).to be >= 5
    end
  end

  it "raises a clear TokenError for an error response, without the secret" do
    body = {error: "invalid_client", error_description: "bad secret s3cr3t/+ for billing"}
    FakeTokenEndpoint.run(->(_r, _n) { [401, body] }) do |endpoint|
      error = sec_outcome { Sync { provider(endpoint).call } }
      expect(error).to be_a(AKS::Security::OAuth::TokenError)
      expect(error.message).to be(:include?, "401")
      expect(error.message).to be(:include?, "invalid_client")
      expect(error.message).not.to be(:include?, "s3cr3t")
    end
  end

  it "keeps no JSON parser cause (its message holds the body) and masks a secret echoed in the error code" do
    responses = [[400, "{not json s3cr3t/+"], [401, {error: "invalid_client s3cr3t/+"}], [401, {error: "invalid_clients3cr3t/+x", error_description: "d"}]]
    FakeTokenEndpoint.run(->(_r, n) { responses[n - 1] }) do |endpoint|
      p = provider(endpoint)
      errors = responses.map { Sync { sec_outcome { p.call } } }
      errors.each do |error|
        expect(error).to be_a(AKS::Security::OAuth::TokenError)
        expect(error.cause).to be == nil
        expect(error.full_message(highlight: false)).not.to be(:include?, "s3cr3t")
      end
      expect(errors[1].message).to be == "the token endpoint answered 401"
    end
  end

  it "accepts an IPv6 loopback endpoint" do
    server = begin
      TCPServer.new("::1", 0)
    rescue SystemCallError
      nil
    end
    next unless server
    server.close
    FakeTokenEndpoint.run(->(_r, _n) { [200, token_json("v6")] }, host: "::1") do |endpoint|
      p = CC.new(token_endpoint_url: "http://[::1]:#{endpoint.port}/t", client_id: "c", client_secret: "s")
      expect(Sync { p.call.value }).to be == "v6"
    end
  end

  it "rejects a response without access_token, a non-bearer token and a body that is not JSON" do
    responses = [[200, {foo: 1}], [200, {access_token: "x", token_type: "mac"}], [200, "<html>"], [500, "boom s3cr3t/+"]]
    FakeTokenEndpoint.run(->(_r, n) { responses[n - 1] }) do |endpoint|
      p = provider(endpoint)
      messages = responses.map { Sync { sec_outcome { p.call } }.message }
      expect(messages[0]).to be(:include?, "no access_token")
      expect(messages[1]).to be(:include?, "not a bearer token")
      expect(messages[2]).to be(:include?, "not JSON")
      expect(messages[3]).to be(:include?, "500")
      expect(messages.join).not.to be(:include?, "s3cr3t")
    end
  end

  it "times out a hanging endpoint" do
    FakeTokenEndpoint.run(->(_r, _n) { :hang }) do |endpoint|
      started = sec_now
      error = sec_outcome { Sync { provider(endpoint, read_timeout: 0.2).call } }
      expect(error).to be_a(AKS::Security::OAuth::TokenError)
      expect(error.message).to be(:include?, "timed out")
      expect(sec_now - started).to be < 3
    end
  end

  it "reports an unreachable endpoint" do
    server = TCPServer.new("127.0.0.1", 0)
    port = server.addr[1]
    server.close
    p = CC.new(token_endpoint_url: "http://127.0.0.1:#{port}/t", client_id: "c", client_secret: "s")
    error = sec_outcome { Sync { p.call } }
    expect(error).to be_a(AKS::Security::OAuth::TokenError)
    expect(error.message).to be(:include?, "could not reach")
  end

  it "validates its settings" do
    error = ->(**o) { sec_outcome { CC.new(token_endpoint_url: "https://idp/t", client_id: "c", client_secret: "s", **o) } }
    expect(error.call(token_endpoint_url: "http://idp.example.com/t")).to be_a(AKS::ConfigError)
    expect(error.call(token_endpoint_url: "ftp://idp/t")).to be_a(AKS::ConfigError)
    expect(error.call(token_endpoint_url: "https://u:p@idp/t")).to be_a(AKS::ConfigError)
    expect(error.call(refresh_ratio: 0)).to be_a(AKS::ConfigError)
    expect(error.call(refresh_ratio: 1.5)).to be_a(AKS::ConfigError)
    expect(error.call(verify: nil)).to be_a(AKS::ConfigError)
    expect(error.call(read_timeout: 0)).to be_a(AKS::ConfigError)
    expect(error.call(client_auth: :x)).to be_a(AKS::ConfigError)
    expect(error.call(client_id: "")).to be_a(AKS::ConfigError)
  end

  it "does not show the secret in inspect, to_s, YAML or JSON" do
    p = CC.new(token_endpoint_url: "https://idp/t", client_id: "c", client_secret: "TOPSECRET-1")
    [p.inspect, p.to_s, p.to_yaml, JSON.generate(p.as_json), PP.pp(p, +"")].each do |text|
      expect(text).not.to be(:include?, "TOPSECRET-1")
    end
    expect(sec_outcome { Marshal.dump(p) }).to be_a(TypeError)
  end

  it "reads JWT claims without verifying them" do
    jwt = oauth_jwt({"sub" => "alice", "exp" => 2_000_000_000})
    expect(AKS::Security::OAuth::Jwt.subject(jwt)).to be == "alice"
    expect(AKS::Security::OAuth::Jwt.expires_at(jwt)).to be == Time.at(2_000_000_000)
    expect(AKS::Security::OAuth::Jwt.claims("opaque")).to be == nil
    expect(AKS::Security::OAuth::Jwt.claims("a.!!!.c")).to be == nil
    expect(AKS::Security::OAuth::Jwt.expires_at(oauth_jwt({"exp" => "soon"}))).to be == nil
  end

  describe "as the OAUTHBEARER token:" do
    def sasl_broker(**options, &block)
      FakeBroker.run(topics: {"a" => 1}, sasl: FakeSasl.new(users: sec_users, **options), &block)
    end

    it "authenticates several connections with one token request" do
      FakeTokenEndpoint.run(->(_r, _n) { [200, token_json("good")] }) do |endpoint|
        sasl_broker(tokens: ["good"]) do |broker, _task|
          security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: provider(endpoint)})
          3.times { sec_connection(broker, security: security).connect.close }
          expect(endpoint.requests.size).to be == 1
        end
      end
    end

    it "fetches a new token after the broker rejects the cached one" do
      issued = %w[stale good]
      FakeTokenEndpoint.run(->(_r, n) { [200, token_json(issued[n - 1])] }) do |endpoint|
        sasl_broker(tokens: ["good"]) do |broker, _task|
          security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: provider(endpoint)})
          error = sec_outcome { sec_connection(broker, security: security).connect }
          expect(error).to be_a(AKS::AuthenticationError)
          sec_connection(broker, security: security).connect.close
          expect(endpoint.requests.size).to be == 2
        end
      end
    end

    it "turns an endpoint failure into an AuthenticationError without the secret" do
      FakeTokenEndpoint.run(->(_r, _n) { [401, {error: "invalid_client", error_description: "wrong s3cr3t/+"}] }) do |endpoint|
        sasl_broker(tokens: ["good"]) do |broker, _task|
          security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: provider(endpoint)})
          error = sec_outcome { sec_connection(broker, security: security).connect }
          expect(error).to be_a(AKS::AuthenticationError)
          expect(error.message).to be(:include?, "invalid_client")
          expect(error.message).not.to be(:include?, "s3cr3t")
          expect(error.cause).to be == nil
        end
      end
    end
  end

  describe "OAUTHBEARER authzid" do
    def frame(authzid) = AKS::Security::Sasl::OAuthBearer.new(AKS::Security::Sasl::Config.new(mechanism: :oauthbearer, token: "tok", authzid: authzid)).initial_response

    it "sends the GS2 header with the authorization id" do
      expect(frame("alice")).to be == "n,a=alice,\x01auth=Bearer tok\x01\x01".b
    end

    it "escapes = and , (RFC 5801)" do
      expect(frame("a=b,c")).to be == "n,a=a=3Db=2Cc,\x01auth=Bearer tok\x01\x01".b
    end

    it "sends no a= part without an authzid" do
      expect(frame(nil)).to be == "n,,\x01auth=Bearer tok\x01\x01".b
    end

    it "is accepted by the broker" do
      FakeBroker.run(topics: {"a" => 1}, sasl: FakeSasl.new(tokens: ["tok"])) do |broker, _task|
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: "tok", authzid: "svc,1"})
        sec_connection(broker, security: security).connect.close
        expect(broker.requests_for(36).first.message.auth_bytes).to be(:start_with?, "n,a=svc=2C1,")
      end
    end
  end
end
