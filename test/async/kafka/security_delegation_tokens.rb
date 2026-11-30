# frozen_string_literal: true

require_relative "security_support"
require_relative "producer_support"

# Delegation tokens (KIP-48): signing in with one (SCRAM with the tokenauth extension) and the admin calls.
# A fake broker plus an Admin on it.
def dt_run(**broker_options)
  FakeBroker.run(**broker_options) do |broker, task|
    AKS::Admin.open(bootstrap_servers: broker.address, request_timeout_overhead: 1, metadata_min_age: 0) do |admin|
      yield admin, broker, task
    end
  end
end

describe "Async::Kafka delegation tokens" do
  M = AKS::Protocol::Messages unless defined?(M)
  HMAC = "\x00\xFFhmac-bytes".b.freeze

  describe "SCRAM sign-in" do
    def config(**options)
      AKS::Security::Sasl::Config.new(mechanism: :scram_sha_256, username: "token-id-1", password: "aG1hYw==", **options)
    end

    it "adds tokenauth=true to the client-first message (inside the part the proof covers)" do
      scram = AKS::Security::Sasl::Scram.new(config(tokenauth: true), nonce: -> {"abc"})
      expect(scram.initial_response).to be == "n,,n=token-id-1,r=abc,tokenauth=true"
      plain = AKS::Security::Sasl::Scram.new(config, nonce: -> {"abc"})
      expect(plain.initial_response).to be == "n,,n=token-id-1,r=abc"
    end

    it "validates tokenauth" do
      expect {config(tokenauth: "yes")}.to raise_exception(AKS::ConfigError)
      expect {AKS::Security::Sasl::Config.new(mechanism: :plain, username: "u", password: "p", tokenauth: true)}
        .to raise_exception(AKS::ConfigError, message: be(:include?, "SCRAM"))
      expect(config(tokenauth: true).inspect).to be(:include?, "tokenauth=true")
    end

    it "authenticates against a broker that knows the token, and the broker sees the extension" do
      token_password = [HMAC].pack("m0")
      sasl = FakeSasl.new(users: {"token-id-1" => token_password})
      FakeBroker.run(topics: {"a" => 1}, sasl: sasl) do |broker|
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :scram_sha_512, username: "token-id-1",
          password: token_password, tokenauth: true})
        conn = sec_connection(broker, security: security)
        expect(conn.request(sec_metadata_request("a")).topics.size).to be == 1
        auth = broker.sasl.authentications.last
        expect([auth.user, auth.extensions]).to be == ["token-id-1", {"tokenauth" => "true"}]
        conn.close
      end
    end

    it "fails with the wrong hmac" do
      sasl = FakeSasl.new(users: {"token-id-1" => [HMAC].pack("m0")})
      FakeBroker.run(topics: {"a" => 1}, sasl: sasl) do |broker|
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :scram_sha_256, username: "token-id-1",
          password: [("x" * 8).b].pack("m0"), tokenauth: true})
        error = sec_outcome {sec_connection(broker, security: security).request(sec_metadata_request("a"))}
        expect(error).to be_a(AKS::AuthenticationError)
      end
    end
  end

  describe "Admin" do
    def create_response(**fields)
      M::CreateDelegationTokenResponse.new(error_code: 0, principal_type: "User", principal_name: "alice",
        token_requester_principal_type: "User", token_requester_principal_name: "alice", issue_timestamp_ms: 1_700_000_000_000,
        expiry_timestamp_ms: 1_700_000_600_000, max_timestamp_ms: 1_700_086_400_000, token_id: "tok-1", hmac: HMAC, **fields)
    end

    it "creates a token and returns it with the hmac and the password for SCRAM" do
      dt_run(topics: {}) do |admin, broker|
        broker.on(38) {|_request| create_response}
        token = admin.create_delegation_token(renewers: ["User:app", ["Group", "ops"]], max_lifetime: 86_400)
        request = broker.requests_for(38).last.message
        expect(request.renewers.map {|r| [r.principal_type, r.principal_name]}).to be == [%w[User app], %w[Group ops]]
        expect(request.max_lifetime_ms).to be == 86_400_000
        expect(request.owner_principal_type).to be == nil
        expect(token).to be_a(AKS::Admin::DelegationToken)
        expect([token.token_id, token.hmac, token.owner, token.requester]).to be == ["tok-1", HMAC, "User:alice", "User:alice"]
        expect(token.renewers).to be == ["User:app", "Group:ops"]
        expect(token.expiry_time).to be == Time.at(1_700_000_600)
        expect(token.max_time).to be == Time.at(1_700_086_400)
        expect(token.password).to be == [HMAC].pack("m0")
        expect(token.inspect).not.to be(:include?, "hmac-bytes")
        expect(token.to_s).to be(:include?, "[FILTERED]")
      end
    end

    it "omits the owner fields when the broker only has CreateDelegationToken v1 or v2" do
      ranges = AKS::Protocol::Messages::REGISTRY.to_h {|key, e| [key, e[:request]::VALID_VERSIONS]}
      [1, 2].each do |max|
        dt_run(topics: {}, ranges: ranges.merge(38 => (1..max))) do |admin, broker|
          broker.on(38) {|_request| create_response(token_requester_principal_type: "", token_requester_principal_name: "")}
          expect(admin.create_delegation_token(renewers: ["User:app"]).token_id).to be == "tok-1"
          expect(broker.requests_for(38).last.version).to be == max
        end
      end
    end

    it "defaults to no renewers and the broker's maximum lifetime" do
      dt_run(topics: {}) do |admin, broker|
        broker.on(38) {|_request| create_response}
        admin.create_delegation_token
        request = broker.requests_for(38).last.message
        expect([request.renewers, request.max_lifetime_ms]).to be == [[], -1]
      end
    end

    it "renews and expires a token by the token or by its hmac" do
      dt_run(topics: {}) do |admin, broker|
        broker.on(38) {|_request| create_response}
        broker.on(39) {|_request| M::RenewDelegationTokenResponse.new(error_code: 0, expiry_timestamp_ms: 1_700_001_000_000)}
        broker.on(40) {|_request| M::ExpireDelegationTokenResponse.new(error_code: 0, expiry_timestamp_ms: 1_700_000_100_000)}
        token = admin.create_delegation_token
        expect(admin.renew_delegation_token(token, 600)).to be == Time.at(1_700_001_000)
        renew = broker.requests_for(39).last.message
        expect([renew.hmac, renew.renew_period_ms]).to be == [HMAC, 600_000]
        expect(admin.renew_delegation_token(HMAC)).to be == Time.at(1_700_001_000)
        expect(broker.requests_for(39).last.message.renew_period_ms).to be == -1

        expect(admin.expire_delegation_token(token.hmac, 0.5)).to be == Time.at(1_700_000_100)
        expect(broker.requests_for(40).last.message.expiry_time_period_ms).to be == 500
        admin.expire_delegation_token(token)
        expect(broker.requests_for(40).last.message.expiry_time_period_ms).to be == -1
      end
    end

    it "describes tokens, of every owner or of the given owners" do
      dt_run(topics: {}) do |admin, broker|
        described = M::DescribeDelegationTokenResponse::DescribedDelegationToken
        renewer = M::DescribeDelegationTokenResponse::DescribedDelegationTokenRenewer
        broker.on(41) do |_request|
          M::DescribeDelegationTokenResponse.new(error_code: 0, tokens: [described.new(principal_type: "User",
            principal_name: "bob", token_requester_principal_type: "User", token_requester_principal_name: "bob",
            issue_timestamp: 1_700_000_000_000, expiry_timestamp: 1_700_000_600_000, max_timestamp: 1_700_086_400_000,
            token_id: "tok-2", hmac: HMAC, renewers: [renewer.new(principal_type: "User", principal_name: "app")])])
        end
        tokens = admin.describe_delegation_tokens
        expect(broker.requests_for(41).last.message.owners).to be == nil
        expect(tokens.map {|t| [t.token_id, t.owner, t.renewers, t.hmac]}).to be == [["tok-2", "User:bob", ["User:app"], HMAC]]
        admin.describe_delegation_tokens(owners: ["User:bob"])
        owner = broker.requests_for(41).last.message.owners.first
        expect([owner.principal_type, owner.principal_name]).to be == %w[User bob]
      end
    end

    it "raises the broker's error" do
      dt_run(topics: {}) do |admin, broker|
        broker.on(38) {|_request| M::CreateDelegationTokenResponse.new(error_code: 61)}
        broker.on(39) {|_request| M::RenewDelegationTokenResponse.new(error_code: 62)}
        broker.on(41) {|_request| M::DescribeDelegationTokenResponse.new(error_code: 64)}
        expect {admin.create_delegation_token}.to raise_exception(AKS::Errors::DelegationTokenAuthDisabled)
        expect {admin.renew_delegation_token(HMAC)}.to raise_exception(AKS::Errors::DelegationTokenNotFound)
        expect {admin.describe_delegation_tokens}.to raise_exception(AKS::Errors::DelegationTokenRequestNotAllowed)
      end
    end

    it "retries a retriable answer of describe, and honours the call's timeout:" do
      dt_run(topics: {}) do |admin, broker|
        answers = [7, 0]
        broker.on(41) {|_request| M::DescribeDelegationTokenResponse.new(error_code: answers.shift || 0, tokens: [])}
        expect(admin.describe_delegation_tokens(timeout: 10)).to be == []
        expect(broker.requests_for(41).size).to be == 2
        expect {admin.describe_delegation_tokens(timeout: 0)}.to raise_exception(AKS::ConfigError)
      end
    end

    it "refuses bad arguments before sending anything" do
      dt_run(topics: {}) do |admin, broker|
        expect {admin.create_delegation_token(renewers: "User:a")}.to raise_exception(AKS::ConfigError)
        expect {admin.create_delegation_token(renewers: ["alice"])}.to raise_exception(AKS::ConfigError)
        expect {admin.create_delegation_token(max_lifetime: "1d")}.to raise_exception(AKS::ConfigError)
        expect {admin.renew_delegation_token("")}.to raise_exception(AKS::ConfigError)
        expect {admin.renew_delegation_token(nil)}.to raise_exception(AKS::ConfigError)
        expect {admin.describe_delegation_tokens(owners: "User:a")}.to raise_exception(AKS::ConfigError)
        expect([38, 39, 41].flat_map {|key| broker.requests_for(key)}).to be == []
      end
    end
  end
end
