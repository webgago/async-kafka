# frozen_string_literal: true

require_relative "security_support"

# TLS material that changes while the client runs: the next new connection uses it (B-34).
describe "Async::Kafka TLS reload" do
  Tls = AKS::Security::Tls unless defined?(Tls)

  # A broker that demands a client certificate and records which one each handshake presented.
  def mtls_broker(name = :server, &block)
    FakeBroker.run(topics: {"a" => 1}, tls: TestPki.server_context(name, client_auth: :required), &block)
  end

  def with_files
    Dir.mktmpdir("async-kafka-reload", TestPki.tmp_root) do |dir|
      files = {cert_file: File.join(dir, "client.crt"), key_file: File.join(dir, "client.key"), ca_file: File.join(dir, "ca.pem")}
      yield files
    end
  end

  # Replaces the files' content and gives them a modification time in the future, so the change is seen even when
  # the file system's timestamps are coarse.
  def install(path, source)
    File.write(path, File.read(source))
    @tick = (@tick || 0) + 60
    File.utime(Time.now + @tick, Time.now + @tick, path)
  end

  def install_client(files, name)
    install(files[:cert_file], TestPki.pem(name))
    install(files[:key_file], TestPki.key_pem(name))
  end

  def security_for(files, clock: nil, logger: SecLog.new, **options)
    config = Tls::Config.new(**files, logger: logger, clock: clock, **options)
    AKS::Security.new(protocol: :ssl, ssl: config)
  end

  def presented_subject(broker, security)
    conn = sec_connection(broker, security: security).connect
    conn.request(sec_metadata_request("a"))
    conn.close
    broker.tls_handshakes.last[:peer_cert].subject.to_s
  end

  it "uses a rotated client certificate and key on the next connection, and keeps open connections" do
    with_files do |files|
      install(files[:ca_file], TestPki.pem(:ca))
      install_client(files, :client)
      mtls_broker do |broker|
        security = security_for(files, reload_interval: 0)
        open = sec_connection(broker, security: security).connect
        open.request(sec_metadata_request("a"))
        expect(broker.tls_handshakes.last[:peer_cert].subject.to_s).to be(:include?, "CN=kafka-client")

        install_client(files, :rotated_client)
        expect(presented_subject(broker, security)).to be(:include?, "kafka-client-rotated")

        # the connection opened before the rotation is still the old session and still works
        expect(open.request(sec_metadata_request("a")).topics.map(&:name)).to be == ["a"]
        expect(broker.tls_handshakes.size).to be == 2
        open.close
      end
    end
  end

  it "uses a rotated CA file for the broker certificate check" do
    with_files do |files|
      install(files[:ca_file], TestPki.pem(:ca))
      install_client(files, :client)
      mtls_broker(:untrusted_server) do |broker|
        security = security_for(files, reload_interval: 0)
        error = sec_outcome {sec_connection(broker, security: security).connect.request(sec_metadata_request("a"))}
        expect(error).to be_a(AKS::TlsError)

        install(files[:ca_file], TestPki.pem(:other_ca))
        expect(presented_subject(broker, security)).to be(:include?, "kafka-client")
      end
    end
  end

  it "checks the files at most once per reload_interval" do
    with_files do |files|
      install(files[:ca_file], TestPki.pem(:ca))
      install_client(files, :client)
      now = 1000.0
      security = security_for(files, reload_interval: 30, clock: -> {now})
      first = security.tls.connection_context
      install_client(files, :rotated_client)
      now += 29
      expect(security.tls.connection_context).to be_equal(first)
      now += 2
      second = security.tls.connection_context
      expect(second).not.to be_equal(first)
      expect(security.tls.connection_context).to be_equal(second)
    end
  end

  it "does not rebuild when nothing changed" do
    with_files do |files|
      install(files[:ca_file], TestPki.pem(:ca))
      install_client(files, :client)
      security = security_for(files, reload_interval: 0)
      expect(security.tls.connection_context).to be_equal(security.tls.connection_context)
    end
  end

  it "keeps the previous context while the new files do not match, then takes them once they do" do
    with_files do |files|
      install(files[:ca_file], TestPki.pem(:ca))
      install_client(files, :client)
      log = SecLog.new
      security = security_for(files, reload_interval: 0, logger: log)
      first = security.tls.connection_context

      install(files[:cert_file], TestPki.pem(:rotated_client)) # the certificate first, its key not yet
      expect(security.tls.connection_context).to be_equal(first)
      expect(security.tls.connection_context).to be_equal(first)
      expect(log.lines.count {|l| l.include?("reload failed")}).to be == 1 # warned once for this state of the files

      install(files[:key_file], TestPki.key_pem(:rotated_client))
      expect(security.tls.connection_context).not.to be_equal(first)
      expect(log.text).to be(:include?, "TLS context reloaded")
    end
  end

  it "keeps the previous context when a file disappears" do
    with_files do |files|
      install(files[:ca_file], TestPki.pem(:ca))
      install_client(files, :client)
      security = security_for(files, reload_interval: 0)
      first = security.tls.connection_context
      File.delete(files[:key_file])
      expect(security.tls.connection_context).to be_equal(first)
      install_client(files, :rotated_client)
      expect(security.tls.connection_context).not.to be_equal(first)
    end
  end

  it "does not reload with reload_interval nil or false" do
    [nil, false].each do |value|
      with_files do |files|
        install(files[:ca_file], TestPki.pem(:ca))
        install_client(files, :client)
        security = security_for(files, reload_interval: value)
        first = security.tls.connection_context
        install_client(files, :rotated_client)
        expect(security.tls.connection_context).to be_equal(first)
      end
    end
  end

  it "calls a callable ssl_context for new connections, at most every reload_interval" do
    contexts = [TestPki.server_context, TestPki.server_context]
    calls = 0
    now = 0.0
    source = -> {contexts[[calls += 1, 2].min - 1]}
    config = Tls::Config.new(ssl_context: source, reload_interval: 5, clock: -> {now})
    expect(calls).to be == 1
    expect(config.connection_context).to be_equal(contexts[0])
    now = 4
    expect(config.connection_context).to be_equal(contexts[0])
    now = 5
    expect(config.connection_context).to be_equal(contexts[1])
    expect(calls).to be == 2
  end

  it "keeps the previous context when the ssl_context callable fails later, and reports a first failure" do
    fail_next = false
    source = -> {fail_next ? raise("boom secret") : TestPki.server_context}
    log = SecLog.new
    config = Tls::Config.new(ssl_context: source, reload_interval: 0, logger: log)
    first = config.connection_context
    fail_next = true
    expect(config.connection_context).to be_equal(first)
    expect(log.text).to be(:include?, "keeping the previous one")

    expect {Tls::Config.new(ssl_context: -> {raise "boom"})}.to raise_exception(AKS::ConfigError, message: be(:include?, "RuntimeError"))
    expect {Tls::Config.new(ssl_context: -> {:nope})}.to raise_exception(AKS::ConfigError, message: be(:include?, "SSLContext"))
  end

  it "connects with a callable ssl_context" do
    FakeBroker.run(topics: {"a" => 1}, tls: TestPki.server_context) do |broker|
      client = OpenSSL::SSL::SSLContext.new
      client.cert_store = OpenSSL::X509::Store.new.tap {|s| s.add_cert(TestPki[:ca].cert)}
      client.verify_mode = OpenSSL::SSL::VERIFY_PEER
      security = AKS::Security.new(protocol: :ssl, ssl: {ssl_context: -> {client}})
      conn = sec_connection(broker, security: security).connect
      expect(conn.request(sec_metadata_request("a")).topics.size).to be == 1
      conn.close
    end
  end

  it "validates reload_interval" do
    with_files do |files|
      install(files[:ca_file], TestPki.pem(:ca))
      expect {Tls::Config.new(ca_file: files[:ca_file], reload_interval: -1)}.to raise_exception(AKS::ConfigError)
      expect {Tls::Config.new(ca_file: files[:ca_file], reload_interval: "5")}.to raise_exception(AKS::ConfigError)
      expect {Tls::Config.new(reload_interval: 5)}.to raise_exception(AKS::ConfigError, message: be(:include?, "reload_interval"))
      expect {Tls::Config.new(ssl_context: OpenSSL::SSL::SSLContext.new, reload_interval: 5)}.to raise_exception(AKS::ConfigError)
      expect(Tls::Config.new(ca_file: files[:ca_file], reload_interval: 2.5)).to be_a(Tls::Config)
    end
  end
end
