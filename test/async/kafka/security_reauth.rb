# frozen_string_literal: true

require_relative "security_support"

describe "Async::Kafka re-authentication (KIP-368)" do
  # `random` pins the jitter: re-authentication starts at 85% of the lifetime.
  PinnedRandom = Class.new {def rand = 0.0}

  def reauth_broker(lifetime_ms: 400, enforce: true, **options, &block)
    sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: lifetime_ms, enforce_expiry: enforce)
    FakeBroker.run(topics: {"a" => 1}, sasl: sasl, **options, &block)
  end

  def reauth_connection(broker, mechanism: :scram_sha_256, **sasl_options)
    security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: mechanism, **sasl_options))
    sec_connection(broker, security: security, random: PinnedRandom.new)
  end

  def reauth_tasks
    children = Async::Task.current.children
    (children ? children.each.to_a : []).select {|c| c.annotation.to_s.start_with?("kafka reauth") && !c.finished?}
  end

  it "stores the session lifetime and starts one timer fiber" do
    reauth_broker do |broker|
      conn = reauth_connection(broker).connect
      expect(conn.session_lifetime_ms).to be == 400
      expect(reauth_tasks.size).to be == 1
      conn.close
      expect(sec_until {reauth_tasks.empty?}).to be == true
    end
  end

  it "has no timer when the broker announces no lifetime" do
    reauth_broker(lifetime_ms: 0) do |broker|
      conn = reauth_connection(broker).connect
      expect(reauth_tasks).to be == []
      conn.close
    end
  end

  it "re-authenticates on the same connection before the lifetime ends, across several lifetimes" do
    reauth_broker(lifetime_ms: 250) do |broker|
      conn = reauth_connection(broker, mechanism: :plain)
      started = sec_now
      count = 0
      while sec_now - started < 1.1
        conn.request(sec_metadata_request("a"))
        count += 1
        sleep 0.01
      end
      expect(conn.reauthentications).to be >= 4
      expect(broker.connections_accepted).to be == 1
      expect(broker.sasl.authentications.count(&:reauth)).to be == conn.reauthentications
      expect(broker.sasl.events.select {|e| e.first == :expired}).to be == []
      # every re-handshake arrived with nothing else pending: requests in flight were drained first
      handshakes = broker.requests_for(17)
      expect(handshakes.size).to be == conn.reauthentications + 1
      expect(handshakes.map(&:arrived_pending).uniq).to be == [1]
      expect(count).to be > 20
      conn.close
    end
  end

  it "drains in-flight requests, parks new ones and replays them in arrival order" do
    reauth_broker(lifetime_ms: 500) do |broker|
      slow_seen = false
      # the first request for "slow" is held back; every other one gets the broker's own metadata answer
      broker.on(3) do |request|
        if request.message.topics.to_a.map(&:name) == ["slow"] && !slow_seen
          slow_seen = true
          next FakeBroker::Delay.new(0.35, nil)
        end
        broker.send(:metadata, request)
      end
      conn = reauth_connection(broker, mechanism: :plain).connect
      sleep 0.2
      slow = Async::Task.current.async {conn.request(sec_metadata_request("slow")).topics.size}
      expect(sec_until(2) {conn.reauthenticating?}).to be == true
      parked = Array.new(12) do |i|
        task = Async::Task.current.async {conn.request(sec_metadata_request("p#{i}"))}
        sleep 0.002 # arrival order = spawn order
        task
      end
      expect(slow.wait).to be == 1
      expect(parked.map {|t| t.wait.topics.first.name}).to be == (0...12).map {|i| "p#{i}"}
      requests = broker.requests
      handshake = requests.select {|r| r.api_key == 17}.last
      expect(handshake.arrived_pending).to be == 1
      after = requests.drop(requests.index(handshake))
      expect(after.first(2).map(&:api_key)).to be == [17, 36]
      replayed = after.drop(2).select {|r| r.api_key == 3}.map {|r| r.message.topics.first.name}
      expect(replayed).to be == (0...12).map {|i| "p#{i}"}
      expect(conn.reauthenticating?).to be == false
      expect(conn.reauthentications).to be >= 1
      conn.close
    end
  end

  it "keeps arrival order for requests that arrive while the replay is running" do
    reauth_broker(lifetime_ms: 300) do |broker|
      conn = reauth_connection(broker, mechanism: :plain).connect
      order = []
      tasks = []
      started = sec_now
      i = 0
      while sec_now - started < 0.8
        n = i
        tasks << Async::Task.current.async do
          response = conn.request(sec_metadata_request("n#{n}"))
          order << response.topics.first.name
        end
        i += 1
        sleep 0.001
      end
      tasks.each(&:wait)
      names = broker.requests.select {|r| r.api_key == 3}.map {|r| r.message.topics.first.name}
      expect(names).to be == (0...i).map {|n| "n#{n}"}
      expect(conn.reauthentications).to be >= 2
      conn.close
    end
  end

  it "closes the connection when the re-authentication fails and fails parked requests with a reconnectable error" do
    reauth_broker(lifetime_ms: 300) do |broker|
      conn = reauth_connection(broker, mechanism: :plain).connect
      broker.sasl.fail_next(code: 58, message: "Authentication failed: credentials revoked")
      sleep 0.15
      expect(sec_until(2) {conn.reauthenticating?}).to be == true
      parked = Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("a"))}}
      outcome = parked.wait
      expect(outcome).to be_a(AKS::ConnectionClosedError)
      expect(outcome.retriable?).to be == true
      expect(conn.closed?).to be == true
      expect(sec_until {reauth_tasks.empty?}).to be == true
      expect(sec_until {broker.open_connections.zero?}).to be == true
      # a new connection authenticates from scratch
      fresh = reauth_connection(broker, mechanism: :plain)
      expect(fresh.request(sec_metadata_request("a")).topics.size).to be == 1
      fresh.close
    end
  end

  it "closes with an AuthenticationError when the password callable fails during a re-authentication" do
    reauth_broker(lifetime_ms: 300) do |broker|
      calls = 0
      conn = reauth_connection(broker, mechanism: :plain, password: -> {(calls += 1) > 1 ? raise("vault down") : "alice-secret-pw"})
      conn.connect
      expect(sec_until(2) {conn.closed?}).to be == true
      error = sec_outcome {conn.request(sec_metadata_request("a"))}
      expect(error).to be_a(AKS::ConnectionClosedError)
      expect(error.message).to be(:include?, "could not obtain credentials")
    end
  end

  it "calls the credential callables again on every re-authentication" do
    reauth_broker(lifetime_ms: 250) do |broker|
      calls = 0
      conn = reauth_connection(broker, mechanism: :scram_sha_512, password: -> {calls += 1; "alice-secret-pw"})
      conn.connect
      expect(sec_until(3) {conn.reauthentications >= 3}).to be == true
      expect(calls).to be == conn.reauthentications + 1
      conn.close

      tokens = 0
      sasl = FakeSasl.new(tokens: ->(value, _) {value.start_with?("t-")}, session_lifetime_ms: 250, enforce_expiry: true)
      FakeBroker.run(topics: {"a" => 1}, sasl: sasl) do |oauth_broker|
        security = AKS::Security.new(protocol: :sasl_plaintext,
          sasl: {mechanism: :oauthbearer, token: -> {tokens += 1; "t-#{tokens}"}})
        c = sec_connection(oauth_broker, security: security, random: PinnedRandom.new).connect
        expect(sec_until(3) {c.reauthentications >= 2}).to be == true
        expect(tokens).to be == c.reauthentications + 1
        c.close
      end
    end
  end

  it "stops the timer when the connection is closed and leaves no fibers behind" do
    reauth_broker(lifetime_ms: 200) do |broker|
      conns = Array.new(3) {reauth_connection(broker).connect}
      expect(reauth_tasks.size).to be == 3
      conns.each(&:close)
      expect(sec_until {reauth_tasks.empty?}).to be == true
      sleep 0.3
      expect(broker.sasl.authentications.count(&:reauth)).to be == 0
      expect(reader_tasks_alive).to be == 0
    end
  end

  def reader_tasks_alive
    children = Async::Task.current.children
    (children ? children.each.to_a : []).count {|c| c.annotation.to_s.start_with?("kafka reader") && !c.finished?}
  end

  it "survives a broker that closes the connection when the lifetime ran out (reconnect path)" do
    sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: 150, enforce_expiry: true)
    FakeBroker.run(topics: {"a" => 1}, sasl: sasl) do |broker, task|
      # a connection that never re-authenticates (timer pinned far away) is cut by the broker after the lifetime
      security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain))
      conn = sec_connection(broker, security: security, random: Class.new {def rand = 1000.0}.new).connect
      sleep 0.3
      error = sec_outcome {conn.request(sec_metadata_request("a"))}
      expect(error).to be_a(AKS::ConnectionError)
      expect(sasl.events.map(&:first)).to be(:include?, :expired)
      conn.close
      # the pool-level caller simply dials again and authenticates from scratch
      pool_cluster = AKS::Cluster.new(bootstrap_servers: broker.address, security_protocol: :sasl_plaintext,
        sasl: sec_sasl(mechanism: :plain), parent: task, request_timeout_overhead: 2)
      expect(pool_cluster.metadata.brokers.size).to be == 1
      pool_cluster.close
    end
  end

  describe "schedule after a slow replay of parked requests" do
    LIFETIME_MS = 1000 unless defined?(LIFETIME_MS)

    it "re-authenticates before the session the last authentication started expires" do
      sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: LIFETIME_MS, enforce_expiry: true)
      FakeBroker.run(topics: {"a" => 1}, sasl: sasl) do |broker|
        broker.on(3) do |request|
          name = request.message.topics.to_a.map(&:name).first.to_s
          if name == "slow"
            next FakeBroker::Delay.new(0.1, nil) # keeps the drain open while the parked requests arrive
          elsif name.start_with?("p")
            next FakeBroker::Delay.new(0.3, nil) # each parked request takes 0.3s; max_in_flight 1 serialises them
          end
          broker.send(:metadata, request)
        end
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain))
        conn = sec_connection(broker, security: security, random: PinnedRandom.new, max_in_flight: 1).connect
        started = sec_now
        sleep 0.8 # re-authentication is due at 0.85 s
        slow = Async::Task.current.async {conn.request(sec_metadata_request("slow"))}
        expect(sec_until(2) {conn.reauthenticating?}).to be == true
        parked = Array.new(4) do |i|
          task = Async::Task.current.async {conn.request(sec_metadata_request("p#{i}"))}
          sleep 0.002
          task
        end
        slow.wait
        parked.each(&:wait) # the replay takes about 4 x 0.3 s: far more than the 15% margin of the lifetime
        errors = []
        # steady traffic from here on: a request that reaches the broker after the session expired is refused
        while sec_now - started < 3.2
          outcome = sec_outcome {conn.request(sec_metadata_request("ok"))}
          errors << outcome.class if outcome.is_a?(Exception)
          sleep 0.02
        end
        expect(sasl.events.select {|e| e.first == :expired}).to be == []
        expect(errors.tally).to be == {}
        # the next authentication is due from the moment the last one succeeded, so it follows the replay at once
        # instead of one more jittered lifetime later
        expect(sasl.authentications.size).to be >= 3
        expect(conn.reauthentications).to be >= 2
        conn.close
      end
    end
  end
end
