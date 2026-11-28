# frozen_string_literal: true

require_relative "security_support"

# Test vectors: RFC 7677 section 3 (SCRAM-SHA-256) and RFC 5802 section 5 (SCRAM-SHA-1) are copied from the RFC texts.
# The SCRAM-SHA-512 vector has no RFC; it was computed with a Python reference (hashlib.pbkdf2_hmac + hmac) that
# reproduces both RFC vectors bit for bit, using the RFC 7677 salt, iteration count and nonces.
describe "Async::Kafka::Security::Sasl::Scram" do
  Scram = Async::Kafka::Security::Sasl::Scram

  def config(user = "user", password = "pencil", mechanism: :scram_sha_256, **options)
    AKS::Security::Sasl::Config.new(mechanism: mechanism, username: user, password: password, **options)
  end

  def scram(nonce: "rOprNGfwEbeRWgbNEkqO", digest: :scram_sha_256, user: "user", **options)
    Scram.new(config(user, mechanism: digest == :sha1 ? :scram_sha_256 : digest, **options), digest: digest,
      nonce: -> {nonce})
  end

  SERVER_FIRST_7677 = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"

  it "matches the RFC 7677 SCRAM-SHA-256 example" do
    client = scram
    expect(client.initial_response).to be == "n,,n=user,r=rOprNGfwEbeRWgbNEkqO"
    final = client.receive(SERVER_FIRST_7677)
    expect(final).to be == "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0," \
      "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
    expect(client.receive("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")).to be == nil
  end

  it "matches the RFC 5802 SCRAM-SHA-1 example (same structure, other digest)" do
    client = scram(nonce: "fyko+d2lbbFgONRv9qkxdawL", digest: :sha1)
    expect(client.initial_response).to be == "n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL"
    final = client.receive("r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096")
    expect(final).to be == "c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,p=v0X8v3Bz2T0CJGbJQyF0X+HI4Ts="
    expect(client.receive("v=rmF9pqV8S7suAoZWja4dJRkFsKQ=")).to be == nil
  end

  it "matches an independently computed SCRAM-SHA-512 exchange" do
    client = scram(digest: :scram_sha_512)
    client.initial_response
    final = client.receive(SERVER_FIRST_7677)
    expect(final).to be == "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0," \
      "p=gMGXRcevScNtxZ6/8lQYpGtnsNAc3mGcmNomv+xnoOMw+3R2xNJdMNnzMlTN8PPC6wdp6dybEmDYXYTxwnYPJQ=="
    expect(client.receive("v=ZQnYEgWQMFmmsM8aQMF0nDDCy/AgCzkwk8CmMZYcMg0vSVlKDanekLtifDSeVGT4+5ZxXnJq199RVG2rR7N7Zw==")).to be == nil
  end

  it "escapes = and , in the user name and sends an authorization id when given" do
    client = scram(nonce: "abc", user: "a=b,c")
    expect(client.initial_response).to be == "n,,n=a=3Db=2Cc,r=abc"
    with_authzid = Scram.new(config("u", "p", authzid: "admin"), nonce: -> {"abc"})
    expect(with_authzid.initial_response).to be == "n,a=admin,n=u,r=abc"
  end

  it "uses a fresh random nonce each time" do
    nonces = Array.new(3) {Scram.new(config).initial_response[/r=(.*)\z/, 1]}
    expect(nonces.uniq.size).to be == 3
    expect(nonces.first.bytesize).to be >= 24
  end

  def failure_of(server_first, **options)
    client = scram(**options)
    client.initial_response
    client.receive(server_first)
    nil
  rescue Scram::Failure => e
    e.message
  end

  it "rejects a server nonce that does not extend ours" do
    expect(failure_of("r=otherNONCEvalue,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")).to be(:include?, "nonce")
    expect(failure_of("r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")).to be(:include?, "nonce")
  end

  it "rejects missing fields, bad numbers, bad salt and mandatory extensions" do
    expect(failure_of("s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")).to be(:include?, "nonce")
    expect(failure_of("r=rOprNGfwEbeRWgbNEkqO1,i=4096")).to be(:include?, "salt")
    expect(failure_of("r=rOprNGfwEbeRWgbNEkqO1,s=W22ZaJ0SNY7soEsUEjb6gQ==")).to be(:include?, "iteration")
    expect(failure_of("r=rOprNGfwEbeRWgbNEkqO1,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=abc")).to be(:include?, "iteration")
    expect(failure_of("r=rOprNGfwEbeRWgbNEkqO1,s=***,i=4096")).to be(:include?, "malformed")
    expect(failure_of("r=rOprNGfwEbeRWgbNEkqO1,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,m=x")).to be(:include?, "extension")
    expect(failure_of("garbage")).to be(:include?, "malformed")
  end

  it "rejects a low iteration count, with a configurable floor" do
    low = "r=rOprNGfwEbeRWgbNEkqO1,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=1000"
    message = failure_of(low)
    expect(message).to be(:include?, "1000")
    expect(message).to be(:include?, "4096")
    expect(failure_of(low, scram_min_iterations: 1000)).to be == nil
  end

  it "surfaces a server error attribute" do
    expect(failure_of("e=unknown-user")).to be(:include?, "unknown-user")
  end

  it "rejects a wrong server signature (constant-time compare) and malformed finals" do
    client = scram
    client.initial_response
    client.receive(SERVER_FIRST_7677)
    expect {client.receive("v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")}.to raise_exception(Scram::Failure, message: be(:include?, "signature"))
    again = scram
    again.initial_response
    again.receive(SERVER_FIRST_7677)
    expect {again.receive("x=1")}.to raise_exception(Scram::Failure)
    third = scram
    third.initial_response
    third.receive(SERVER_FIRST_7677)
    expect {third.receive("e=invalid-proof")}.to raise_exception(Scram::Failure, message: be(:include?, "invalid-proof"))
  end

  # Replaces the PBKDF2 call by a recorder for the duration of the block, so no expensive derivation runs.
  def recording_pbkdf2
    calls = []
    pkcs5 = OpenSSL::PKCS5.singleton_class
    pkcs5.send(:alias_method, :scram_test_original_pbkdf2, :pbkdf2_hmac)
    pkcs5.send(:define_method, :pbkdf2_hmac) do |_password, _salt, iterations, length, _digest|
      calls << iterations
      "\x00".b * length
    end
    yield calls
  ensure
    pkcs5.send(:alias_method, :pbkdf2_hmac, :scram_test_original_pbkdf2)
    pkcs5.send(:remove_method, :scram_test_original_pbkdf2)
  end

  it "refuses a huge iteration count before running PBKDF2 (scram_max_iterations)" do
    recording_pbkdf2 do |calls|
      client = scram(nonce: "abc")
      client.initial_response
      error = sec_outcome {client.receive("r=abcdef,s=c2FsdA==,i=2000000000")}
      expect(error).to be_a(Scram::Failure)
      expect(error.message).to be(:include?, "scram_max_iterations")
      expect(calls).to be == []
    end
  end

  it "refuses an iteration count beyond a C int as a SCRAM failure, not a RangeError" do
    client = scram(nonce: "abc")
    client.initial_response
    error = sec_outcome {client.receive("r=abcdef,s=c2FsdA==,i=9999999999")}
    expect(error).to be_a(Scram::Failure)
  end

  it "accepts the configured maximum and refuses one more" do
    recording_pbkdf2 do |calls|
      client = scram(nonce: "abc", scram_max_iterations: 6000)
      client.initial_response
      expect(client.receive("r=abcdef,s=c2FsdA==,i=6000")).to be(:start_with?, "c=biws,r=abcdef,p=")
      expect(calls).to be == [6000]
      again = scram(nonce: "abc", scram_max_iterations: 6000)
      again.initial_response
      expect(sec_outcome {again.receive("r=abcdef,s=c2FsdA==,i=6001")}).to be_a(Scram::Failure)
      expect(calls).to be == [6000]
    end
  end

  it "validates scram_max_iterations" do
    sasl = AKS::Security::Sasl
    expect(config.scram_max_iterations).to be == 1_000_000
    expect(config(scram_max_iterations: 2**31 - 1).scram_max_iterations).to be == 2**31 - 1
    [0, -1, 2**31, "100", nil, 1.5].each do |bad|
      expect {config(scram_max_iterations: bad)}.to raise_exception(AKS::ConfigError)
    end
    expect {config(scram_min_iterations: 5000, scram_max_iterations: 4999)}.to raise_exception(AKS::ConfigError)
    expect {sasl::Config.new(mechanism: :plain, username: "u", password: "p", scram_max_iterations: 10_000)}
      .to raise_exception(AKS::ConfigError)
  end
end
