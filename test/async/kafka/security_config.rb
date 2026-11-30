# frozen_string_literal: true

require "pp"
require_relative "security_support"

describe "Async::Kafka::Security configuration" do
  def build(**options) = AKS::Security.new(**options)

  def config_error(**options)
    build(**options)
    nil
  rescue AKS::ConfigError => e
    e.message
  end

  it "defaults to plaintext" do
    security = build
    expect(security.protocol).to be == :plaintext
    expect(security.plaintext?).to be == true
    expect(security.socket_factory).to be == nil
    expect(AKS::Security.resolve.protocol).to be == :plaintext
  end

  it "accepts the four protocols as symbols or strings" do
    expect(build(protocol: "SSL", ssl: {}).protocol).to be == :ssl
    expect(build(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain)).protocol).to be == :sasl_plaintext
    expect(build(protocol: :sasl_ssl, ssl: {}, sasl: sec_sasl(mechanism: "SCRAM-SHA-256")).sasl.mechanism).to be == :scram_sha_256
    expect(config_error(protocol: :ftp)).to be(:include?, "security_protocol must be one of")
  end

  it "rejects SASL options without a SASL protocol and SSL options with plaintext" do
    expect(config_error(protocol: :ssl, ssl: {}, sasl: sec_sasl(mechanism: :plain))).to be(:include?, "sasl: options need a SASL protocol")
    expect(config_error(protocol: :plaintext, ssl: {})).to be(:include?, "ssl: options need an SSL protocol")
    expect(config_error(protocol: :sasl_plaintext, ssl: {}, sasl: sec_sasl(mechanism: :plain))).to be(:include?, "ssl: options need")
    expect(config_error(protocol: :sasl_plaintext)).to be(:include?, "needs sasl:")
  end

  it "validates mechanisms and credentials" do
    expect(config_error(protocol: :sasl_plaintext, sasl: {username: "u", password: "p"})).to be(:include?, "mechanism is required")
    expect(config_error(protocol: :sasl_plaintext, sasl: {mechanism: :gssapi, username: "u", password: "p"})).to be(:include?, "GSSAPI is not supported")
    expect(config_error(protocol: :sasl_plaintext, sasl: {mechanism: :plain, password: "p"})).to be(:include?, "needs username")
    expect(config_error(protocol: :sasl_plaintext, sasl: {mechanism: :plain, username: "u"})).to be(:include?, "needs password")
    expect(config_error(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer})).to be(:include?, "needs token")
    expect(config_error(protocol: :sasl_plaintext, sasl: {mechanism: :plain, username: "u", password: "p", token: -> {"t"}})).to be(:include?, "token:")
    expect(config_error(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: "t", username: "u"})).to be(:include?, "do not apply")
    expect(sec_outcome {AKS::Security.new(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: "t", authzid: "someone"})}).to be_a(AKS::Security)
    expect(config_error(protocol: :sasl_plaintext, sasl: {mechanism: :plain, username: "u", password: "p", bogus: 1})).to be(:include?, "unknown sasl: option")
    expect(config_error(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: "t", extensions: {"a b" => "c"}})).to be(:include?, "extension")
  end

  it "validates ssl options" do
    expect(config_error(protocol: :ssl, ssl: {bogus: 1})).to be(:include?, "unknown ssl: option")
    expect(config_error(protocol: :ssl, ssl: {ca_file: "/nonexistent/ca.pem"})).to be(:include?, "ca_file")
    expect(config_error(protocol: :ssl, ssl: {ca_path: "/nonexistent"})).to be(:include?, "ca_path")
    expect(config_error(protocol: :ssl, ssl: {min_version: :SSL3})).to be(:include?, "min_version")
    expect(config_error(protocol: :ssl, ssl: {cert_file: TestPki.pem(:client)})).to be(:include?, "together")
    expect(config_error(protocol: :ssl, ssl: {hostname_verification: "yes"})).to be(:include?, "hostname_verification")
    expect(config_error(protocol: :ssl, ssl: {cert_file: TestPki.pem(:client), key_file: TestPki.pem(:client)})).to be(:include?, "invalid ssl")
  end

  it "refuses a verify: that is not true or false instead of switching verification off" do
    [nil, "false", 0, :no].each do |value|
      message = config_error(protocol: :ssl, ssl: {verify: value})
      expect(message).to be(:include?, "ssl: verify must be true or false")
    end
    log = SecLog.new
    off = build(protocol: :ssl, ssl: {verify: false}, logger: log)
    expect(off.tls.verify?).to be == false
    expect(log.text).to be(:include?, "certificate verification is disabled")
    expect(build(protocol: :ssl, ssl: {verify: true}).tls.verify?).to be == true
    expect(build(protocol: :ssl, ssl: {}).tls.verify?).to be == true
  end

  it "accepts string keys in the option hashes" do
    security = build(protocol: :sasl_ssl, ssl: {"ca_file" => TestPki.pem(:ca)},
      sasl: {"mechanism" => "plain", "username" => "u", "password" => "p"})
    expect(security.sasl.username).to be == "u"
  end

  it "warns about disabled host name verification" do
    log = SecLog.new
    build(protocol: :ssl, ssl: {hostname_verification: false}, logger: log)
    expect(log.text).to be(:include?, "host name verification is disabled")
  end

  it "applies the default protocol only for nil: false and other invalid values raise ConfigError" do
    expect(AKS::Security.resolve(security_protocol: nil).plaintext?).to be == true
    [false, 0, "", :bogus].each do |bad|
      expect(sec_outcome {AKS::Security.resolve(security_protocol: bad)}).to be_a(AKS::ConfigError)
    end
    expect(sec_outcome {AKS::Cluster.new(bootstrap_servers: "127.0.0.1:1", security_protocol: false)}).to be_a(AKS::ConfigError)
    security = build(protocol: :plaintext)
    expect(sec_outcome {AKS::Security.resolve(security: security, security_protocol: false)}).to be_a(AKS::ConfigError)
  end

  it "treats only nil as an omitted security: false and other non-Security values raise ConfigError" do
    expect(AKS::Security.resolve(security: nil).plaintext?).to be == true
    [false, 0, "", :ssl, {}].each do |bad|
      expect(sec_outcome {AKS::Security.resolve(security: bad)}).to be_a(AKS::ConfigError)
    end
    expect(sec_outcome {AKS::Cluster.new(bootstrap_servers: ["127.0.0.1:1"], security: false)}).to be_a(AKS::ConfigError)
  end

  it "resolves a ready Security object, and refuses to mix it with inline options" do
    security = build(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain))
    expect(AKS::Security.resolve(security: security)).to be(:equal?, security)
    expect {AKS::Security.resolve(security: security, ssl: {})}.to raise_exception(AKS::ConfigError)
    expect {AKS::Security.resolve(security: :tls)}.to raise_exception(AKS::ConfigError)
    inline = AKS::Security.resolve(security_protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain))
    expect(inline.protocol).to be == :sasl_plaintext
    expect(security.frozen?).to be == true
  end

  it "is accepted by Cluster, Producer and Consumer, inline or prebuilt" do
    FakeBroker.run(topics: {"a" => 1}) do |broker, task|
      security = build(protocol: :plaintext)
      cluster = AKS::Cluster.new(bootstrap_servers: broker.address, security: security, parent: task)
      expect(cluster.security).to be(:equal?, security)
      producer = AKS::Producer.new(bootstrap_servers: broker.address, security: security)
      consumer = AKS::Consumer.new(bootstrap_servers: broker.address, security_protocol: :plaintext)
      expect {AKS::Producer.new(bootstrap_servers: broker.address, security_protocol: :ssl, ssl: {}, security: security)}
        .to raise_exception(AKS::ConfigError)
      expect {AKS::Consumer.new(bootstrap_servers: broker.address, sasl: sec_sasl(mechanism: :plain))}
        .to raise_exception(AKS::ConfigError)
      producer.close(flush: false)
      consumer.close
      cluster.close
    end
  end

  it "never shows a secret in inspect, to_s, pp, string interpolation or error messages" do
    secrets = %w[hunter2-pass tok-secret-value key-pass-secret]
    security = build(protocol: :sasl_ssl,
      ssl: TestPki.client_options.merge(cert_file: TestPki.pem(:client), key_file: TestPki.encrypted_key_pem(:client, "key-pass-secret"),
        key_password: "key-pass-secret"),
      sasl: {mechanism: :plain, username: "alice", password: "hunter2-pass"})
    oauth = build(protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: "tok-secret-value"})
    dumps = [security, oauth, security.sasl, security.tls, oauth.sasl].flat_map do |object|
      [object.inspect, object.to_s, "#{object}", PP.pp(object, +"")]
    end
    dumps << AKS::Security::Secret.new("hunter2-pass").inspect
    dumps << AKS::Security::Sasl::Token.new(value: "tok-secret-value").inspect
    dumps << oauth.sasl.instance_variables.map {|name| oauth.sasl.instance_variable_get(name).inspect}.join
    dumps << security.sasl.instance_variables.map {|name| security.sasl.instance_variable_get(name).inspect}.join
    secrets.each do |secret|
      expect(dumps.any? {|text| text.include?(secret)}).to be == false
    end
    expect(security.inspect).to be(:include?, "[FILTERED]")
    expect(security.inspect).to be(:include?, "alice")
    expect {Marshal.dump(AKS::Security::Secret.new("x"))}.to raise_exception(TypeError)
  end

  describe "the integration setup script" do
    let(:script) {File.read(File.expand_path("../../integration/security/up.sh", __dir__))}

    it "publishes the broker ports on loopback unless BIND_ADDRESS says otherwise" do
      expect(script[/^BIND=(.+)$/, 1]).to be == "${BIND_ADDRESS:-127.0.0.1}"
      publish = script[/docker create.*?\s-p\s+"?([^"\s]+)"?/, 1]
      expect(publish).to be(:start_with?, "$BIND:") # never a bare host-less port mapping (all interfaces)
    end
  end
end
