# frozen_string_literal: true

# TLS and SASL against a real broker with one listener per security protocol (see test/integration/security/up.sh,
# which starts the container asynckafka-m8). Inert unless KAFKA_SECURITY_DIR (the directory up.sh copied ca.pem,
# client.crt and client.key to), KAFKA_CONTAINER and KAFKA_BOOTSTRAP (the PLAINTEXT listener, localhost:9092) are set;
# `rake test:integration:security` sets the last two. Every credential below is a synthetic test value.
require "open3"
require "json"
require "async/kafka"

require_relative "support"
require_relative "../async/kafka/fake_token_endpoint"

if ENV["KAFKA_BOOTSTRAP"] && ENV["KAFKA_SECURITY_DIR"] && ENV["KAFKA_CONTAINER"]
  IS_DIR = ENV.fetch("KAFKA_SECURITY_DIR")
  IS_CONTAINER = ENV.fetch("KAFKA_CONTAINER")
  IS_HOST = ENV.fetch("KAFKA_SECURITY_HOST", "localhost")
  IS_CA = File.join(IS_DIR, "ca.pem")
  IS_SSL = {ca_file: IS_CA}.freeze
  IS_USER = {username: "alice", password: "alice-pw-m8"}.freeze
  IS_PORTS = {plaintext: 9092, ssl: 9093, sasl_plaintext: 9094, sasl_ssl: 9095, mtls: 9096, badhost: 9097}.freeze

  def is_cli(tool, *args, stdin: nil)
    out, err, status = Open3.capture3("docker", "exec", "-i", IS_CONTAINER, "/opt/kafka/bin/#{tool}", *args,
      stdin_data: stdin.to_s)
    raise "#{tool} failed (#{status.exitstatus}): #{err[-400..]}" unless status.success?
    # Kafka 4.4's CLI tools print "Option --x is deprecated ..." on stdout for options 4.0 still needs.
    out.lines.reject {|line| line.start_with?("Option --") && line.include?("is deprecated")}.join
  end

  def is_unique(prefix) = "#{prefix}-#{Process.pid}-#{rand(1_000_000)}"

  def is_topic(name, partitions = 3)
    Sync do
      cluster = it_cluster
      cluster.refresh_metadata!
      topic = IT_MESSAGES::CreateTopicsRequest::CreatableTopic.new(name: name, num_partitions: partitions, replication_factor: 1)
      request = IT_MESSAGES::CreateTopicsRequest.new(topics: [topic], timeout_ms: 10_000)
      cluster.request(cluster.brokers.first.node_id, request).topics.each {|r| IT::Errors.raise_for(r.error_code, "CreateTopics")}
      cluster.close
    end
    name
  end

  # The unsecured JWT (alg none) the broker's default OAUTHBEARER validator accepts.
  IS_JWT = lambda do |sub, exp: (Time.now.to_i + 3600)|
    encode = ->(hash) {[JSON.generate(hash)].pack("m0").tr("+/", "-_").delete("=")}
    "#{encode.call({alg: "none"})}.#{encode.call({sub: sub, iat: Time.now.to_i, exp: exp})}."
  end

  # name => options for Cluster/Producer/Consumer/Processor and the listener port.
  IS_CASES = {
      "SSL" => [:ssl, {security_protocol: :ssl, ssl: IS_SSL}],
      "SASL_PLAINTEXT/PLAIN" => [:sasl_plaintext, {security_protocol: :sasl_plaintext, sasl: {mechanism: :plain, **IS_USER}}],
      "SASL_PLAINTEXT/SCRAM-SHA-256" => [:sasl_plaintext, {security_protocol: :sasl_plaintext, sasl: {mechanism: :scram_sha_256, **IS_USER}}],
      "SASL_PLAINTEXT/SCRAM-SHA-512" => [:sasl_plaintext, {security_protocol: :sasl_plaintext, sasl: {mechanism: :scram_sha_512, **IS_USER}}],
      "SASL_PLAINTEXT/OAUTHBEARER" => [:sasl_plaintext, {security_protocol: :sasl_plaintext, sasl: {mechanism: :oauthbearer, token: -> {IS_JWT.call("alice")}}}],
      "SASL_SSL/PLAIN" => [:sasl_ssl, {security_protocol: :sasl_ssl, ssl: IS_SSL, sasl: {mechanism: :plain, **IS_USER}}],
      "SASL_SSL/SCRAM-SHA-256" => [:sasl_ssl, {security_protocol: :sasl_ssl, ssl: IS_SSL, sasl: {mechanism: :scram_sha_256, **IS_USER}}],
      "SASL_SSL/SCRAM-SHA-512" => [:sasl_ssl, {security_protocol: :sasl_ssl, ssl: IS_SSL, sasl: {mechanism: :scram_sha_512, **IS_USER}}],
      "SASL_SSL/OAUTHBEARER" => [:sasl_ssl, {security_protocol: :sasl_ssl, ssl: IS_SSL, sasl: {mechanism: :oauthbearer, token: -> {IS_JWT.call("alice")}}}],
      "mutual TLS" => [:mtls, {security_protocol: :ssl,
        ssl: IS_SSL.merge(cert_file: File.join(IS_DIR, "client.crt"), key_file: File.join(IS_DIR, "client.key"))}]
  }.freeze

  def is_bootstrap(listener) = "#{IS_HOST}:#{IS_PORTS.fetch(listener)}"

  def is_outcome
    yield
  rescue Exception => e # rubocop:disable Lint/RescueException
    e
  end

  def is_now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  # The values the broker's own console consumer reads over the PLAINTEXT listener.
  def is_console_values(topic, count, group: nil)
    out = is_cli("kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092", "--topic", topic, "--from-beginning",
      "--max-messages", count.to_s, "--timeout-ms", "20000", "--property", "print.value=true")
    out.lines.map(&:chomp)
  end

  def is_end_offsets(topic)
    is_cli("kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", topic, "--time", "-1").lines
      .to_h {|line| _, partition, offset = line.chomp.split(":"); [partition.to_i, offset.to_i]}
  end

  def is_group_offsets(group)
    out = is_cli("kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--group", group)
    out.lines.filter_map do |line|
      fields = line.split
      next unless fields.size >= 4 && fields[1] =~ /\A\S+\z/ && fields[2] =~ /\A\d+\z/ && fields[3] =~ /\A\d+\z/
      [[fields[1], fields[2].to_i], fields[3].to_i]
    end.to_h
  end

  def is_poll_until(consumer, count, seconds: 30)
    deadline = is_now + seconds
    records = []
    records.concat(consumer.poll(timeout: 0.5)) while records.size < count && is_now < deadline
    records
  end

  describe "security against a real broker (#{IS_HOST}, listeners #{IS_PORTS.values.join("/")})" do
    IS_CASES.each do |label, (listener, options)|
      it "#{label}: ApiVersions + Metadata, idempotent produce, group consume with commit, matches the console consumer" do
        topic = is_topic(is_unique("m8-#{listener}"), 3)
        group = is_unique("m8-group")
        sent = Array.new(60) {|i| "#{label}-#{i}"}
        offsets = nil
        got = []
        Sync do
          cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(listener), **options)
          expect(cluster.metadata.brokers.size).to be == 1
          cluster.close
          conn = IT::Connection.new(IS_HOST, IS_PORTS.fetch(listener), security: IT::Security.resolve(**options.slice(:security_protocol, :ssl, :sasl))).connect
          expect(conn.versions.supports?(18)).to be == true
          expect(conn.versions.supports?(36)).to be == (options[:sasl] ? true : conn.versions.supports?(36))
          conn.close

          producer = IT::Producer.new(bootstrap_servers: is_bootstrap(listener), linger: 0.005, **options)
          expect(producer.idempotent?).to be == true
          handles = sent.each_with_index.map {|value, i| producer.produce(topic, value, key: "k#{i % 7}")}
          handles.each {|h| expect(h.wait(timeout: 30).offset).to be >= 0}
          producer.close

          consumer = IT::Consumer.new(bootstrap_servers: is_bootstrap(listener), group_id: group, enable_auto_commit: false,
            auto_offset_reset: :earliest, **options)
          consumer.subscribe([topic])
          got = is_poll_until(consumer, sent.size)
          consumer.commit
          consumer.close
        end
        expect(got.map(&:value).sort).to be == sent.sort
        expect(got.map {|r| [r.partition, r.offset]}.uniq.size).to be == sent.size
        expect(is_console_values(topic, sent.size).sort).to be == sent.sort
        end_offsets = is_end_offsets(topic)
        expect(end_offsets.values.sum).to be == sent.size
        committed = is_group_offsets(group)
        expect(committed.values.sum).to be == sent.size
        expect(committed).to be == end_offsets.reject {|_, o| o.zero?}.to_h {|p, o| [[topic, p], o]}
      end
    end

    it "the Java console consumer reads what we produced over SASL_SSL, using the same listener and mechanism" do
      topic = is_topic(is_unique("m8-java"), 1)
      Sync do
        producer = IT::Producer.new(bootstrap_servers: is_bootstrap(:sasl_ssl), linger: 0.005, **IS_CASES.fetch("SASL_SSL/SCRAM-SHA-512").last)
        20.times {|i| producer.produce(topic, "java-#{i}")}
        producer.close
      end
      props = <<~PROPS
        security.protocol=SASL_SSL
        sasl.mechanism=SCRAM-SHA-512
        sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="alice" password="alice-pw-m8";
        ssl.truststore.type=PKCS12
        ssl.truststore.location=/tmp/m8/ssl/truststore.p12
        ssl.truststore.password=m8-store-pass
      PROPS
      is_cli("sh", "-c", "cat > /tmp/m8/consumer-saslssl.properties", stdin: props) rescue nil
      Open3.capture3("docker", "exec", "-i", IS_CONTAINER, "sh", "-c", "cat > /tmp/m8/consumer-saslssl.properties", stdin_data: props)
      out = is_cli("kafka-console-consumer.sh", "--bootstrap-server", "localhost:9095", "--consumer.config",
        "/tmp/m8/consumer-saslssl.properties", "--topic", topic, "--from-beginning", "--max-messages", "20",
        "--timeout-ms", "20000")
      expect(out.lines.map(&:chomp).sort).to be == Array.new(20) {|i| "java-#{i}"}.sort
    end

    it "wrong passwords fail with AuthenticationError within a bounded time, without a retry loop or the secret" do
      {"PLAIN" => :plain, "SCRAM-SHA-256" => :scram_sha_256, "SCRAM-SHA-512" => :scram_sha_512}.each do |name, mechanism|
        [[:sasl_plaintext, {}], [:sasl_ssl, {ssl: IS_SSL}]].each do |listener, extra|
          Sync do
            cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(listener), security_protocol: listener,
              sasl: {mechanism: mechanism, username: "alice", password: "wrong-pw-xyz"}, connect_timeout: 5, **extra)
            started = is_now
            error = is_outcome {cluster.metadata}
            expect(error).to be_a(IT::AuthenticationError)
            expect(error.mechanism).to be == name
            expect(error.message).to be(:include?, "#{IS_HOST}:#{IS_PORTS.fetch(listener)}")
            expect(error.message).not.to be(:include?, "wrong-pw-xyz")
            expect(is_now - started).to be < 5
            cluster.close
          end
        end
      end
    end

    it "SCRAM with non-ASCII passwords: saslprep false sends the raw UTF-8 bytes (like Kafka's tools), true prepares them (RFC 4013)" do
      # [user, password, works with saslprep: false, works with saslprep: true]
      cases = [
        ["uni-nfc", "p\u00e4ssw\u00f6rd-m8", true, true],           # NFKC-stable: both
        ["uni-nfc", "pa\u0308ssw\u00f6rd-m8", false, true],         # decomposed a + U+0308: only SASLprep composes it
        ["uni-wide", "\uff50\uff57-m8", true, false],               # the stored raw bytes: SASLprep would send "pw-m8"
        ["uni-ascii", "\uff21\u00ada-m8-pw", false, true],          # fullwidth A + soft hyphen become "Aa-m8-pw"
        ["uni-ascii", "Aa-m8-pw", true, true]
      ]
      [[:sasl_plaintext, {}], [:sasl_ssl, {ssl: IS_SSL}]].each do |listener, extra|
        {"SCRAM-SHA-256" => :scram_sha_256, "SCRAM-SHA-512" => :scram_sha_512}.each do |name, mechanism|
          cases.each do |user, password, raw_ok, prepared_ok|
            {false => raw_ok, true => prepared_ok}.each do |saslprep, expected|
              Sync do
                cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(listener), security_protocol: listener, connect_timeout: 5,
                  sasl: {mechanism: mechanism, username: user, password: password, saslprep: saslprep}, **extra)
                error = is_outcome {cluster.metadata; nil}
                where = "#{name} on #{listener}, user #{user}, password #{password.unpack("U*").map {|c| format("U+%04X", c)}.join(" ")}, saslprep: #{saslprep}"
                if expected
                  expect(error).to be == nil
                else
                  expect(error).to be_a(IT::AuthenticationError)
                  expect(error.message).not.to be(:include?, password)
                end
                warn "#{where}: #{error.inspect}" if expected != error.nil?
                cluster.close
              end
            end
          end
        end
      end
    end

    it "rejects an unknown OAUTHBEARER token and an expired one" do
      [-> {"not.a.jwt"}, -> {IS_JWT.call("alice", exp: Time.now.to_i - 3600)}].each do |token|
        Sync do
          cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(:sasl_plaintext), security_protocol: :sasl_plaintext,
            sasl: {mechanism: :oauthbearer, token: token}, connect_timeout: 5)
          error = is_outcome {cluster.metadata}
          expect(error).to be_a(IT::AuthenticationError)
          expect(error.message).to be(:include?, "OAUTHBEARER")
          cluster.close
        end
      end
    end

    it "OAUTHBEARER with the OAuth client-credentials provider against a local token endpoint (token cached across connections, authzid)" do
      issued = ->(_request, _count) {[200, {access_token: IS_JWT.call("alice"), token_type: "Bearer", expires_in: 3600}]}
      FakeTokenEndpoint.run(issued) do |endpoint|
        provider = IT::Security::OAuth::ClientCredentials.new(token_endpoint_url: endpoint.url, client_id: "alice", client_secret: "m8-client-secret")
        [nil, "alice"].each do |authzid|
          Sync do
            sasl = {mechanism: :oauthbearer, token: provider}
            sasl[:authzid] = authzid if authzid
            cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(:sasl_plaintext), security_protocol: :sasl_plaintext,
              sasl: sasl, connect_timeout: 5)
            expect(cluster.metadata).not.to be == nil
            cluster.close
          end
        end
        expect(endpoint.requests.size).to be == 1
      end
    end

    it "fails TLS verification for a CA the broker's certificate does not chain to, and for a wrong host name" do
      Sync do
        cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(:ssl), security_protocol: :ssl, ssl: {}, connect_timeout: 5)
        error = is_outcome {cluster.metadata}
        expect(error).to be_a(IT::TlsError)
        expect(error.message).to be(:include?, "certificate verify failed")
        cluster.close

        cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(:badhost), security_protocol: :ssl, ssl: IS_SSL, connect_timeout: 5)
        error = is_outcome {cluster.metadata}
        expect(error).to be_a(IT::TlsError)
        expect(error.message).to be(:include?, "does not match")
        cluster.close

        # with verification off the same listener works
        cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(:badhost), security_protocol: :ssl,
          ssl: IS_SSL.merge(hostname_verification: false), connect_timeout: 5)
        expect(cluster.metadata.brokers.size).to be == 1
        cluster.close
      end
    end

    it "connects by IP address (certificate has the IP SAN) and refuses a TLS client without a client certificate on the mutual-TLS listener" do
      Sync do
        cluster = IT::Cluster.new(bootstrap_servers: "127.0.0.1:#{IS_PORTS[:ssl]}", security_protocol: :ssl, ssl: IS_SSL, connect_timeout: 5)
        expect(cluster.metadata.brokers.size).to be == 1
        cluster.close
        cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(:mtls), security_protocol: :ssl, ssl: IS_SSL, connect_timeout: 5)
        error = is_outcome {cluster.metadata}
        expect(error).to be_a(IT::Error)
        expect(error.message).to be(:include?, "mutual TLS").or(be(:include?, "certificate"))
        cluster.close
      end
    end

    it "gives the mismatch hint for plaintext to an SSL port and TLS to a plaintext port, within the timeout" do
      Sync do
        [[is_bootstrap(:ssl), {}, "TLS"], [is_bootstrap(:plaintext), {security_protocol: :ssl, ssl: IS_SSL}, "TLS"]].each do |bootstrap, options, hint|
          cluster = IT::Cluster.new(bootstrap_servers: bootstrap, connect_timeout: 5, **options)
          started = is_now
          # A listener that drops the connection is told from a restart only by a streak of early closes (the
          # production span is 10 s; shortened here); a TLS record answer is conclusive at once.
          cluster.early_closes.min_span = 0.1
          error = 8.times do
            result = is_outcome {cluster.metadata}
            break result if result.is_a?(IT::SecurityProtocolMismatchError)
            sleep 0.05
          end
          expect(error).to be_a(IT::SecurityProtocolMismatchError)
          expect(error.message).to be(:include?, hint)
          expect(is_now - started).to be < 5
          cluster.close
        end
      end
    end

    it "re-authenticates a producer and a group consumer across at least 3 cycles (broker lifetime 5 s) without loss" do
      topic = is_topic(is_unique("m8-reauth"), 2)
      group = is_unique("m8-reauth-group")
      options = IS_CASES.fetch("SASL_SSL/SCRAM-SHA-512").last
      sent = []
      got = []
      reauths = []
      lifetimes = []
      Sync do |task|
        producer = IT::Producer.new(bootstrap_servers: is_bootstrap(:sasl_ssl), linger: 0.005, **options)
        consumer = IT::Consumer.new(bootstrap_servers: is_bootstrap(:sasl_ssl), group_id: group, enable_auto_commit: false,
          auto_offset_reset: :earliest, **options)
        consumer.subscribe([topic])
        started = is_now
        handles = []
        while is_now - started < 24
          5.times do
            value = "r#{sent.size}"
            sent << value
            handles << producer.produce(topic, value, key: "k#{sent.size % 11}")
          end
          got.concat(consumer.poll(timeout: 0.1))
          sleep 0.05
        end
        handles.each {|h| expect(h.wait(timeout: 30).offset).to be >= 0}
        deadline = is_now + 30
        got.concat(consumer.poll(timeout: 0.5)) while got.size < sent.size && is_now < deadline
        consumer.commit
        [producer.instance_variable_get(:@cluster), consumer.instance_variable_get(:@cluster)].each do |cluster|
          cluster.connections.each do |conn|
            reauths << conn.reauthentications
            lifetimes << conn.session_lifetime_ms
          end
        end
        consumer.close
        producer.close
      end
      warn "re-authentications per connection: #{reauths.inspect}, session lifetimes (ms): #{lifetimes.uniq.inspect}, " \
        "sent #{sent.size}, received #{got.size}, duplicates #{got.size - got.map(&:value).uniq.size}"
      expect(lifetimes.uniq).to be == [5000]
      expect(reauths.max).to be >= 3
      expect(reauths.all? {|n| n >= 3}).to be == true
      expect(got.map(&:value).sort).to be == sent.sort
      expect(is_console_values(topic, sent.size).sort).to be == sent.sort
    end

    it "runs the Processor with commit: :message over SASL_SSL and commits what kafka-consumer-groups shows" do
      topic = is_topic(is_unique("m8-proc"), 3)
      group = is_unique("m8-proc-group")
      options = IS_CASES.fetch("SASL_SSL/PLAIN").last
      seen = []
      Sync do |task|
        producer = IT::Producer.new(bootstrap_servers: is_bootstrap(:sasl_ssl), linger: 0.005, **options)
        120.times {|i| producer.produce(topic, "p#{i}", key: "k#{i}")}
        producer.close
        processor = IT::Processor.new([topic], bootstrap_servers: is_bootstrap(:sasl_ssl), group_id: group, commit: :message,
          auto_offset_reset: :earliest, **options)
        processor.run do |message|
          seen << message.value
          processor.stop if seen.size == 120
        end
      end
      expect(seen.sort).to be == Array.new(120) {|i| "p#{i}"}.sort
      expect(is_group_offsets(group).values.sum).to be == 120
    end

    it "surfaces authorization failures (ACL: user denied) as non-retriable errors from produce, poll and the group" do
      options = {security_protocol: :sasl_plaintext, sasl: {mechanism: :scram_sha_256, username: "denied", password: "denied-pw-m8"}}
      Sync do
        producer = IT::Producer.new(bootstrap_servers: is_bootstrap(:sasl_plaintext), linger: 0.005, **options)
        started = is_now
        error = is_outcome {producer.produce("m8-denied", "x").wait(timeout: 20)}
        expect(error).to be_a(IT::Errors::TopicAuthorizationFailed)
        expect(error.retriable?).to be == false
        expect(is_now - started).to be < 10
        producer.close

        consumer = IT::Consumer.new(bootstrap_servers: is_bootstrap(:sasl_plaintext), auto_offset_reset: :earliest, **options)
        consumer.assign([["m8-denied", 0]])
        error = nil
        deadline = is_now + 15
        while error.nil? && is_now < deadline
          error = is_outcome {consumer.poll(timeout: 0.3); nil}
        end
        expect(error).to be_a(IT::Errors::TopicAuthorizationFailed)
        consumer.close

        grouped = IT::Consumer.new(bootstrap_servers: is_bootstrap(:sasl_plaintext), group_id: "m8-denied-group",
          auto_offset_reset: :earliest, **options)
        error = is_outcome do
          grouped.subscribe([topic = is_topic(is_unique("m8-open"), 1)])
          deadline = is_now + 15
          grouped.poll(timeout: 0.3) while is_now < deadline
        end
        expect(error).to be_a(IT::ConsumerFatalError)
        expect(error.cause).to be_a(IT::Errors::GroupAuthorizationFailed)
        grouped.close
      end
    end

    # KIP-48: the broker has delegation.token.secret.key (container_start.sh). Tokens are created over SASL_SSL
    # (not PLAINTEXT, not one-way TLS) as the PLAIN super user admin, then used with SCRAM and tokenauth=true.
    it "creates, describes, uses, renews and expires a delegation token" do
      admin_sasl = {mechanism: :plain, username: "admin", password: "admin-pw-m8"}
      Sync do
        IT::Admin.open(bootstrap_servers: is_bootstrap(:sasl_ssl), security_protocol: :sasl_ssl, ssl: IS_SSL, sasl: admin_sasl) do |admin|
          token = admin.create_delegation_token(max_lifetime: 3600)
          expect(token.owner).to be == "User:admin"
          expect(token.hmac.bytesize).to be > 0
          # the token reaches the broker's cache with the metadata log: give it a moment
          ids = []
          deadline = is_now + 15
          loop do
            ids = admin.describe_delegation_tokens.map(&:token_id)
            break if ids.include?(token.token_id) || is_now > deadline
            sleep 0.2
          end
          expect(ids).to be(:include?, token.token_id)

          [:scram_sha_256, :scram_sha_512].each do |mechanism|
            sasl = {mechanism: mechanism, username: token.token_id, password: token.password, tokenauth: true}
            cluster = IT::Cluster.new(bootstrap_servers: is_bootstrap(:sasl_ssl), security_protocol: :sasl_ssl, ssl: IS_SSL, sasl: sasl)
            expect(cluster.metadata.brokers.size).to be == 1
            cluster.close
          end

          expect(admin.renew_delegation_token(token, 1800)).to be > Time.now
          expect(admin.expire_delegation_token(token)).to be <= Time.now + 1
          bad = IT::Cluster.new(bootstrap_servers: is_bootstrap(:sasl_ssl), security_protocol: :sasl_ssl, ssl: IS_SSL,
            sasl: {mechanism: :scram_sha_256, username: token.token_id, password: token.password, tokenauth: true})
          expect(is_outcome {bad.metadata}).to be_a(IT::AuthenticationError)
          bad.close
        end
      end
    end

    it "throughput smoke: records/s producing 200 byte records over plaintext, TLS and SASL_SSL (report only)" do
      lines = []
      {"PLAINTEXT" => {}, "SSL" => IS_CASES.fetch("SSL").last, "SASL_SSL/SCRAM-SHA-512" => IS_CASES.fetch("SASL_SSL/SCRAM-SHA-512").last}.each do |label, options|
        listener = {"PLAINTEXT" => :plaintext, "SSL" => :ssl, "SASL_SSL/SCRAM-SHA-512" => :sasl_ssl}.fetch(label)
        topic = is_topic(is_unique("m8-perf"), 3)
        count = 30_000
        elapsed = nil
        Sync do
          producer = IT::Producer.new(bootstrap_servers: is_bootstrap(listener), linger: 0.005, **options)
          payload = "x" * 200
          started = is_now
          handles = Array.new(count) {|i| producer.produce(topic, payload, key: "k#{i % 50}")}
          handles.last.wait(timeout: 120)
          producer.flush
          elapsed = is_now - started
          producer.close
        end
        lines << "#{label}: #{(count / elapsed).round} records/s (#{count} x 200 B in #{elapsed.round(2)} s)"
      end
      warn lines.join("\n")
    end

    # The broker of this suite has the StandardAuthorizer (the plain integration broker has none, where every ACL call
    # answers SECURITY_DISABLED, which test/integration/admin.rb checks). The anonymous PLAINTEXT user is a super user.
    it "creates, describes and deletes ACLs with the Admin, and kafka-acls.sh agrees" do
      topic = is_unique("m8-acl")
      principal = "User:#{is_unique("acl-user")}"
      Sync do
        IT::Admin.open(bootstrap_servers: is_bootstrap(:plaintext)) do |admin|
          read = IT::Admin::AclBinding.new(resource_type: :topic, resource_name: topic, principal: principal, operation: :read, permission: :allow)
          deny = IT::Admin::AclBinding.new(resource_type: :topic, resource_name: topic, principal: principal, operation: :write,
            permission: :deny, host: "10.1.2.3")
          prefixed = IT::Admin::AclBinding.new(resource_type: :group, resource_name: "#{topic}-", pattern_type: :prefixed,
            principal: principal, operation: :describe, permission: :allow)
          bad = IT::Admin::AclBinding.new(resource_type: :topic, resource_name: topic, principal: "bob", operation: :read, permission: :allow)
          begin
            results = admin.create_acls([read, deny, prefixed, bad])
            # the principal must be of the form Type:name: the broker refuses the fourth, and the others stand
            expect(results.map(&:ok?)).to be == [true, true, true, false]
            expect(results.last.error).to be_a(IT::Errors::InvalidRequest)
            expect(admin.create_acls([read]).map(&:ok?)).to be == [true] # creating it again is no error

            mine = admin.describe_acls(principal: principal)
            expect(mine.sort_by(&:to_s)).to be == [read, deny, prefixed].sort_by(&:to_s)
            expect(admin.describe_acls(resource_type: :topic, resource_name: topic, principal: principal)).to be == [read, deny]
            expect(admin.describe_acls(resource_type: :group, resource_name: "#{topic}-abc", pattern_type: :match, principal: principal)).to be == [prefixed]
            expect(admin.describe_acls(principal: principal, permission: :deny)).to be == [deny]
            shown = is_cli("kafka-acls.sh", "--bootstrap-server", "localhost:9092", "--list", "--topic", topic)
            expect(shown).to be(:include?, "(principal=#{principal}, host=*, operation=READ, permissionType=ALLOW)")
            expect(shown).to be(:include?, "(principal=#{principal}, host=10.1.2.3, operation=WRITE, permissionType=DENY)")

            # a tool-made ACL shows up too
            is_cli("kafka-acls.sh", "--bootstrap-server", "localhost:9092", "--add", "--allow-principal", principal, "--operation", "Describe", "--topic", topic)
            expect(admin.describe_acls(principal: principal, resource_type: :topic, operation: :describe).map(&:resource_name)).to be == [topic]

            gone = admin.delete_acls([read.to_filter, {principal: principal, resource_type: :group}, {principal: "User:nobody-#{topic}"}])
            expect(gone.map(&:ok?)).to be == [true, true, true]
            expect(gone.map(&:deleted)).to be == [[read], [prefixed], []]
            expect(admin.describe_acls(principal: principal).map(&:operation).sort).to be == %i[describe write]
          ensure
            admin.delete_acls([{principal: principal}])
          end
          expect(admin.describe_acls(principal: principal)).to be == []
          expect(admin.describe_cluster(include_authorized_operations: true).authorized_operations).to be(:include?, :alter)
        end
      end
    end
  end
end
