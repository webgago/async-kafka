# frozen_string_literal: true

require_relative "security_support"

describe "Async::Kafka TLS" do
  def tls_broker(context = TestPki.server_context, **options, &block)
    FakeBroker.run(topics: {"a" => 1}, tls: context, **options, &block)
  end

  it "handshakes, verifies the certificate and exchanges requests" do
    tls_broker do |broker|
      conn = sec_connection(broker, security: sec_tls).connect
      response = conn.request(sec_metadata_request("a"))
      expect(response.topics.map(&:name)).to be == ["a"]
      expect(broker.tls_handshakes.size).to be == 1
      expect(broker.tls_handshakes.first[:version]).to be =~ /TLS/
      expect(conn.connected?).to be == true
      conn.close
    end
  end

  it "rejects a certificate from an untrusted CA with a non-retriable TlsError" do
    tls_broker(TestPki.server_context(:untrusted_server)) do |broker|
      conn = sec_connection(broker, security: sec_tls)
      error = sec_outcome {conn.connect}
      expect(error).to be_a(AKS::TlsError)
      expect(error.message).to be(:include?, "certificate verify failed")
      expect(error.message).to be(:include?, "127.0.0.1:#{broker.port}")
      expect(error.retriable?).to be == false
      expect(conn.closed?).to be == true
    end
  end

  it "rejects a certificate issued for another name" do
    tls_broker(TestPki.server_context(:wrong_name)) do |broker|
      error = sec_outcome {sec_connection(broker, security: sec_tls).connect}
      expect(error).to be_a(AKS::TlsError)
      expect(error.message).to be(:include?, "does not match")
    end
  end

  it "rejects an expired certificate" do
    tls_broker(TestPki.server_context(:expired_server)) do |broker|
      error = sec_outcome {sec_connection(broker, security: sec_tls).connect}
      expect(error).to be_a(AKS::TlsError)
      expect(error.message).to be(:include?, "expired")
    end
  end

  it "verifies the host name actually used to connect (DNS name against the SAN)" do
    tls_broker do |broker|
      ok = sec_connection(broker, security: sec_tls, host: "localhost").connect
      expect(ok.connected?).to be == true
      ok.close
    end
  end

  it "accepts a certificate for another name when hostname_verification is off" do
    tls_broker(TestPki.server_context(:wrong_name)) do |broker|
      conn = sec_connection(broker, security: sec_tls(hostname_verification: false)).connect
      expect(conn.connected?).to be == true
      conn.close
    end
  end

  describe "a failure on an established TLS connection" do
    it "turns an SSLError from the socket write into a ConnectionError and closes the connection" do
      tls_broker do |broker|
        conn = sec_connection(broker, security: sec_tls).connect
        conn.instance_variable_get(:@io).define_singleton_method(:write) {|*| raise OpenSSL::SSL::SSLError, "SSL_write"}
        error = sec_outcome {conn.request(sec_metadata_request("a"))}
        expect(error).to be_a(AKS::ConnectionError)
        expect(error.message).to be(:include?, "write to")
        expect(error.request_sent?).to be == true # the frame may have reached the broker
        expect(conn.closed?).to be == true
        expect(sec_outcome {conn.request(sec_metadata_request("a"))}).to be_a(AKS::ConnectionClosedError)
      end
    end
  end

  it "gives every concurrent first caller the non-retriable TlsError when the TLS setup fails" do
    tls_broker(TestPki.server_context(:untrusted_server)) do |broker|
      conn = sec_connection(broker, security: sec_tls)
      errors = Array.new(3) {Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("a"))}}}.map(&:wait)
      expect(errors.map(&:class)).to be == [AKS::TlsError] * 3
      expect(errors.map(&:retriable?)).to be == [false] * 3
      expect(sec_outcome {conn.request(sec_metadata_request("a"))}).to be_a(AKS::TlsError) # and later callers too
    end
  end

  describe "a supplied ssl_context that verifies host names itself" do
    def verifying_context
      OpenSSL::SSL::SSLContext.new.tap do |ctx|
        ctx.set_params(verify_mode: OpenSSL::SSL::VERIFY_PEER, verify_hostname: true,
          cert_store: OpenSSL::X509::Store.new.tap {|store| store.add_cert(TestPki[:ca].cert)})
      end
    end

    it "still rejects a certificate for another name by default" do
      tls_broker(TestPki.server_context(:wrong_name)) do |broker|
        security = AKS::Security.new(protocol: :ssl, ssl: {ssl_context: verifying_context})
        conn = sec_connection(broker, security: security, host: "localhost")
        expect(sec_outcome {conn.connect}).to be_a(AKS::TlsError)
        conn.close
      end
    end

    it "honours hostname_verification: false without changing the caller's context" do
      tls_broker(TestPki.server_context(:wrong_name)) do |broker|
        context = verifying_context
        log = SecLog.new
        security = AKS::Security.new(protocol: :ssl, ssl: {ssl_context: context, hostname_verification: false}, logger: log)
        expect(log.text).to be(:include?, "host name verification is disabled")
        conn = sec_connection(broker, security: security, host: "localhost").connect
        expect(conn.connected?).to be == true
        conn.close
        expect(context.verify_hostname).to be == true
        expect(context.verify_mode).to be == OpenSSL::SSL::VERIFY_PEER
      end
    end
  end

  it "connects to anything with verify: false and warns once when the config is built" do
    log = SecLog.new
    tls_broker(TestPki.server_context(:untrusted_server)) do |broker|
      security = AKS::Security.new(protocol: :ssl, ssl: {verify: false}, logger: log)
      expect(log.lines.size).to be == 1
      expect(log.text).to be(:include?, "certificate verification is disabled")
      2.times do
        conn = sec_connection(broker, security: security).connect
        expect(conn.connected?).to be == true
        conn.close
      end
      expect(log.lines.size).to be == 1
    end
  end

  it "sends the host name as SNI, but not an IP literal" do
    names = []
    callback = proc {|_ssl, name| names << name; nil}
    tls_broker(TestPki.server_context(servername: callback)) do |broker|
      sec_connection(broker, security: sec_tls, host: "localhost").connect.close
      sec_connection(broker, security: sec_tls, host: "127.0.0.1").connect.close
    end
    expect(names).to be == ["localhost"]
  end

  it "does mutual TLS: the broker sees the client certificate; without one the connection fails" do
    context = TestPki.server_context(client_auth: :required)
    tls_broker(context) do |broker|
      conn = sec_connection(broker, security: sec_tls(**sec_client_cert(:client))).connect
      conn.request(sec_metadata_request("a"))
      subject = broker.tls_handshakes.last[:peer_cert].subject.to_s
      expect(subject).to be(:include?, "kafka-client")
      conn.close

      bare = sec_connection(broker, security: sec_tls)
      error = sec_outcome {bare.connect; bare.request(sec_metadata_request("a"))}
      expect(error).to be_a(AKS::Error)
      expect(bare.connected?).to be == false

      untrusted = sec_connection(broker, security: sec_tls(**sec_client_cert(:untrusted_client)))
      error = sec_outcome {untrusted.connect; untrusted.request(sec_metadata_request("a"))}
      expect(error).to be_a(AKS::Error)
    end
  end

  it "fails with a non-retriable TlsError when a TLS 1.3 broker rejects the missing client certificate after the handshake" do
    context = TestPki.server_context(client_auth: :required)
    context.min_version = OpenSSL::SSL::TLS1_3_VERSION
    tls_broker(context) do |broker|
      attempts = 0
      error = sec_outcome do
        backoff = AKS::Retry::Backoff.new(initial: 0.001, maximum: 0.001, jitter: 0)
        classify = ->(error, attempt) {attempt < 3 && error.retriable? ? :retry : :raise}
        AKS::Retry.until_deadline(nil, backoff: backoff, classify: classify) do
          attempts += 1
          conn = sec_connection(broker, security: sec_tls(min_version: :TLS1_3))
          conn.connect
          conn.request(sec_metadata_request("a"))
        end
      end
      expect(error).to be_a(AKS::TlsError)
      expect(error.message).to be(:include?, "client certificate")
      expect(attempts).to be == 1 # not retried
    end
  end

  it "gives every concurrent and later caller the same non-retriable TlsError when the reader ended the TLS 1.3 setup" do
    context = TestPki.server_context(client_auth: :required)
    context.min_version = OpenSSL::SSL::TLS1_3_VERSION
    tls_broker(context) do |broker|
      conn = sec_connection(broker, security: sec_tls(min_version: :TLS1_3))
      tasks = Array.new(4) {Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("a"))}}}
      errors = tasks.map(&:wait)
      later = sec_outcome {conn.request(sec_metadata_request("a"))}
      expect(errors.map(&:class)).to be == [AKS::TlsError] * 4
      expect(later).to be_a(AKS::TlsError)
      expect(later.message).to be(:include?, "client certificate")
      expect(later).not.to be_a(AKS::ConnectionClosedError)
    end
  end

  it "reads an encrypted client key with a String or a callable password" do
    context = TestPki.server_context(client_auth: :required)
    key = TestPki.encrypted_key_pem(:client, "key-pass-123")
    tls_broker(context) do |broker|
      [-> {"key-pass-123"}, "key-pass-123"].each do |password|
        conn = sec_connection(broker, security: sec_tls(cert_file: TestPki.pem(:client), key_file: key,
          key_password: password)).connect
        conn.request(sec_metadata_request("a"))
        conn.close
      end
    end
    expect {sec_tls(cert_file: TestPki.pem(:client), key_file: key, key_password: "nope")}
      .to raise_exception(AKS::ConfigError)
  end

  it "enforces min_version" do
    context = TestPki.server_context(min_version: OpenSSL::SSL::TLS1_2_VERSION)
    context.max_version = OpenSSL::SSL::TLS1_2_VERSION
    tls_broker(context) do |broker|
      error = sec_outcome {sec_connection(broker, security: sec_tls(min_version: :TLS1_3)).connect}
      expect(error).to be_a(AKS::TlsError)
      conn = sec_connection(broker, security: sec_tls(min_version: :TLS1_2)).connect
      expect(conn.connected?).to be == true
      conn.close
    end
  end

  it "uses a ready ssl_context when given one" do
    tls_broker do |broker|
      context = OpenSSL::SSL::SSLContext.new
      store = OpenSSL::X509::Store.new
      store.add_cert(TestPki[:ca].cert)
      context.cert_store = store
      context.verify_mode = OpenSSL::SSL::VERIFY_PEER
      security = AKS::Security.new(protocol: :ssl, ssl: {ssl_context: context})
      conn = sec_connection(broker, security: security).connect
      expect(conn.connected?).to be == true
      conn.close
    end
  end

  it "moves large frames (several MB) and many pipelined requests over TLS" do
    big = "x" * (3 * 1024 * 1024)
    tls_broker do |broker|
      broker.on(0) do |request|
        topic = request.message.topic_data.first
        response = AKS::Protocol::Messages::ProduceResponse.new(responses: [
          AKS::Protocol::Messages::ProduceResponse::TopicProduceResponse.new(name: topic.name, partition_responses: [
            AKS::Protocol::Messages::ProduceResponse::PartitionProduceResponse.new(index: 0, error_code: 0,
              base_offset: topic.partition_data.first.records.bytesize)
          ])
        ])
        FakeBroker::Delay.new(0.01, response) # keeps several requests pending at once
      end
      conn = sec_connection(broker, security: sec_tls, max_in_flight: 5).connect
      klass = AKS::Protocol::Messages::ProduceRequest
      request = klass.new(acks: 1, timeout_ms: 1000, topic_data: [klass::TopicProduceData.new(name: "a",
        partition_data: [klass::PartitionProduceData.new(index: 0, records: big.b)])])
      results = Array.new(20) {Async::Task.current.async {conn.request(request).responses.first.partition_responses.first.base_offset}}
      expect(results.map(&:wait).uniq).to be == [big.bytesize]
      replies = Array.new(100) {|i| Async::Task.current.async {conn.request(sec_metadata_request("a")).topics.size}}
      expect(replies.map(&:wait).uniq).to be == [1]
      expect(broker.max_pending).to be > 1
      conn.close
    end
  end

  it "does not block the reactor while the handshake is pending" do
    Sync do |task|
      server = TCPServer.new("127.0.0.1", 0)
      port = server.addr[1]
      accepted = task.async {server.accept}
      ticks = 0
      ticker = task.async {loop {sleep 0.01; ticks += 1}}
      conn = AKS::Connection.new("127.0.0.1", port, security: sec_tls, connect_timeout: 0.3)
      error = sec_outcome {conn.connect}
      ticker.stop
      expect(error).to be_a(AKS::ConnectTimeoutError)
      expect(ticks).to be >= 10
      accepted.wait&.close
      server.close
    end
  end

  it "reports a security protocol mismatch for a TLS client against a plaintext listener" do
    FakeBroker.run(topics: {"a" => 1}) do |broker|
      # A listener that just drops the ClientHello looks like a restart on the first dial (transient, with the
      # hint); the same address doing it on 3 fresh connections in a row is the mismatch verdict.
      tracker = AKS::Connection::EarlyCloseTracker.new(threshold: 3, min_span: 0.05)
      started = sec_now
      first = sec_outcome {sec_connection(broker, security: sec_tls, early_closes: tracker).connect}
      expect(first).to be_a(AKS::ConnectionClosedError)
      expect(first).not.to be_a(AKS::SecurityProtocolMismatchError)
      sleep 0.06
      error = 2.times.map {sec_outcome {sec_connection(broker, security: sec_tls, early_closes: tracker).connect}}.last
      expect(error).to be_a(AKS::SecurityProtocolMismatchError)
      expect(error.message).to be(:include?, "security_protocol")
      expect(sec_now - started).to be < 2
    end
  end

  it "reports a security protocol mismatch for a plaintext client against a TLS listener" do
    tls_broker do |broker|
      tracker = AKS::Connection::EarlyCloseTracker.new(threshold: 3, min_span: 0.05)
      started = sec_now
      errors = 3.times.map do
        sleep 0.03
        sec_outcome {AKS::Connection.new("127.0.0.1", broker.port, connect_timeout: 3, early_closes: tracker).connect}
      end
      expect(errors.first).to be_a(AKS::ConnectionClosedError) # a lone close is transient, a TLS alert would be conclusive
      error = errors.last
      expect(error).to be_a(AKS::SecurityProtocolMismatchError)
      expect(error.message).to be(:include?, "expects TLS")
      expect(sec_now - started).to be < 2
    end
  end

  it "closes the SSL socket when the connection closes (close_notify is best effort)" do
    tls_broker do |broker|
      conn = sec_connection(broker, security: sec_tls).connect
      expect(broker.open_connections).to be == 1
      conn.close
      expect(sec_until {broker.open_connections.zero?}).to be == true
    end
  end

  it "reports verification as disabled when the supplied ssl_context was switched to VERIFY_NONE afterwards" do
    context = OpenSSL::SSL::SSLContext.new
    context.verify_mode = OpenSSL::SSL::VERIFY_PEER
    warnings = []
    logger = Object.new
    logger.define_singleton_method(:warn) {|*, &block| warnings << block&.call}
    config = AKS::Security::Tls::Config.new(logger: logger, ssl_context: context)
    expect(config.verify?).to be == true
    expect(config.inspect).to be(:include?, "verify=true")
    context.verify_mode = OpenSSL::SSL::VERIFY_NONE
    expect(config.verify?).to be == false
    expect(config.inspect).to be(:include?, "verify=false")
    expect(context).not.to be(:frozen?) # the caller's context stays the caller's
    expect(warnings).to be == []
  end

  it "warns when the supplied ssl_context does not verify the peer from the start" do
    context = OpenSSL::SSL::SSLContext.new
    context.verify_mode = OpenSSL::SSL::VERIFY_NONE
    warnings = []
    logger = Object.new
    logger.define_singleton_method(:warn) {|*, &block| warnings << block&.call}
    config = AKS::Security::Tls::Config.new(logger: logger, ssl_context: context)
    expect(config.verify?).to be == false
    expect(warnings.size).to be == 1
  end

  it "closes the TCP socket and raises a TlsError when the supplied ssl_context cannot build a socket (cert/key mismatch)" do
    context = OpenSSL::SSL::SSLContext.new
    context.cert = TestPki[:server].cert
    context.key = TestPki.ec_key # does not belong to the certificate
    server = TCPServer.new("127.0.0.1", 0)
    tcp = TCPSocket.new("127.0.0.1", server.addr[1])
    config = AKS::Security::Tls::Config.new(logger: SecLog.new, ssl_context: context)
    error = begin
      AKS::Security::Tls.connect(config, "127.0.0.1", server.addr[1], connect_timeout: 1, tcp: tcp)
      nil
    rescue Exception => e # rubocop:disable Lint/RescueException
      e
    end
    expect(error).to be_a(AKS::TlsError)
    expect(tcp.closed?).to be == true
  ensure
    tcp&.close unless tcp&.closed?
    server&.close
  end
end
