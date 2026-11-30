# frozen_string_literal: true

require_relative "security_support"

describe "Async::Kafka re-authentication (KIP-368)" do
  # `random` pins the jitter: re-authentication starts at 85% of the lifetime.
  PinnedRandom = Class.new {def rand = 0.0}

  # `expiry_grace_ms` is the scheduling tolerance of the enforced expiry (see FakeSasl): the fake judges a request when it
  # processes it, on the reactor the client shares, so a stalled reactor must not turn a punctual client into a late one.
  def reauth_broker(lifetime_ms: 400, enforce: true, expiry_grace_ms: 0, **options, &block)
    sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: lifetime_ms, enforce_expiry: enforce, expiry_grace_ms: expiry_grace_ms)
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

  # B-52: a deterministic stand-in for a stalled reactor. The clock is injected, so the request is "processed" a chosen
  # time after the session started, as when the broker's fiber runs late on a loaded runner.
  class SteppedSasl < FakeSasl
    attr_writer :clock

    private def now = @clock
  end

  def expiry_verdict(grace_ms:, late_ms:)
    sasl = SteppedSasl.new(users: sec_users, session_lifetime_ms: 300, enforce_expiry: true, expiry_grace_ms: grace_ms)
    sasl.clock = 100.0
    connection = Object.new
    disconnect = Class.new
    state = FakeSasl::State.new(authenticated: true, expires_at: 100.3)
    sasl.instance_variable_get(:@states)[connection] = state
    sasl.clock = 100.0 + (300 + late_ms) / 1000.0
    request = Struct.new(:connection, :api_key).new(connection, 3)
    sasl.intercept(request, disconnect: disconnect)
    sasl.events
  end

  it "tolerates a stalled reactor within the expiry grace and still cuts off a client that is really late" do
    expect(expiry_verdict(grace_ms: 0, late_ms: 40)).to be == [[:expired, 3]]
    expect(expiry_verdict(grace_ms: 200, late_ms: 40)).to be == []
    expect(expiry_verdict(grace_ms: 200, late_ms: 400)).to be == [[:expired, 3]]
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
    # The 200 ms grace is far below the 1.1 s the loop runs: a client that did not re-authenticate is still cut off.
    reauth_broker(lifetime_ms: 250, expiry_grace_ms: 200) do |broker|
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

  it "counts the time parked behind a re-authentication drain against the request's budget" do
    reauth_broker(lifetime_ms: 500, enforce: false) do |broker|
      slow_seen = false
      broker.on(3) do |request|
        if request.message.topics.to_a.map(&:name) == ["slow"] && !slow_seen
          slow_seen = true
          next FakeBroker::Delay.new(1.5, nil) # the drain waits for this request
        end
        broker.send(:metadata, request)
      end
      conn = reauth_connection(broker, mechanism: :plain).connect
      slow = Async::Task.current.async {conn.request(sec_metadata_request("slow"))}
      expect(sec_until(3) {conn.reauthenticating?}).to be == true
      started = sec_now
      outcome = sec_outcome {conn.request(sec_metadata_request("p"), budget: 0.1)}
      expect(outcome).to be_a(AKS::RequestTimeoutError)
      expect(outcome.request_sent?).to be == false
      expect(sec_now - started).to be < 0.6
      expect(conn.closed?).to be == false # nothing was sent: the connection is left alone
      expect(slow.wait.topics.size).to be == 1 # the drained request still completes
      expect(sec_outcome {conn.request(sec_metadata_request("q"), budget: 2)}).to be_a(AKS::Protocol::Messages::MetadataResponse)
      expect(broker.requests_for(3).map {|r| r.message.topics.first.name}).not.to be(:include?, "p")
      conn.close
    end
  end

  def held_drain_broker(delay, lifetime_ms: 500, enforce: true, &block)
    reauth_broker(lifetime_ms: lifetime_ms, enforce: enforce) do |broker|
      slow_seen = false
      broker.on(3) do |request|
        if request.message.topics.to_a.map(&:name) == ["slow"] && !slow_seen
          slow_seen = true
          next FakeBroker::Delay.new(delay, nil) # the drain waits for this request
        end
        broker.send(:metadata, request)
      end
      block.call(broker)
    end
  end

  def one_way(marker) = AKS::Protocol::Messages::ProduceRequest.new(acks: 0, timeout_ms: marker)

  it "replays one-way (acks=0) requests parked behind a re-authentication drain in arrival order" do
    held_drain_broker(0.35) do |broker|
      conn = reauth_connection(broker, mechanism: :plain).connect
      sleep 0.2
      slow = Async::Task.current.async {conn.request(sec_metadata_request("slow")).topics.size}
      expect(sec_until(2) {conn.reauthenticating?}).to be == true
      parked = Array.new(10) do |i|
        task = Async::Task.current.async {conn.request(one_way(100 + i), response: false)}
        sleep 0.002 # arrival order = spawn order
        task
      end
      expect(sec_until(1) {conn.reauthenticating?}).to be == true
      expect(broker.requests_for(0)).to be == [] # nothing went out during the drain
      expect(slow.wait).to be == 1
      expect(parked.map(&:wait)).to be == [nil] * 10
      expect(sec_until(2) {broker.requests_for(0).size == 10}).to be == true # (the broker reads them asynchronously)
      requests = broker.requests
      handshake = requests.select {|r| r.api_key == 17}.last
      after = requests.drop(requests.index(handshake))
      expect(after.first(2).map(&:api_key)).to be == [17, 36]
      expect(after.drop(2).select {|r| r.api_key == 0}.map {|r| r.message.timeout_ms}).to be == (100...110).to_a
      expect(conn.reauthenticating?).to be == false
      expect(conn.closed?).to be == false
      conn.close
    end
  end

  it "leaves a one-way request unsent, without closing the connection, when its budget runs out parked behind a drain" do
    held_drain_broker(1.5, enforce: false) do |broker|
      conn = reauth_connection(broker, mechanism: :plain).connect
      slow = Async::Task.current.async {conn.request(sec_metadata_request("slow"))}
      expect(sec_until(3) {conn.reauthenticating?}).to be == true
      started = sec_now
      outcome = sec_outcome {conn.request(one_way(777), response: false, budget: 0.1)}
      expect(outcome).to be_a(AKS::RequestTimeoutError)
      expect(outcome.request_sent?).to be == false
      expect(sec_now - started).to be < 0.6
      expect(conn.closed?).to be == false # nothing was sent: the connection is left alone
      expect(slow.wait.topics.size).to be == 1 # the drained request still completes
      expect(sec_outcome {conn.request(sec_metadata_request("q"), budget: 2)}).to be_a(AKS::Protocol::Messages::MetadataResponse)
      expect(sec_outcome {conn.request(one_way(778), response: false, budget: 2)}).to be == nil
      conn.request(sec_metadata_request("sync")) # a response-bearing round trip: earlier writes have been read
      expect(broker.requests_for(0).map {|r| r.message.timeout_ms}).to be == [778] # the expired one never goes out
      conn.close
    end
  end

  it "keeps arrival order for requests that arrive while the replay is running" do
    # Expiry is not enforced here: this test is about ordering, and the broker is in the same reactor as the client,
    # so a stalled reactor (a loaded runner) makes the fake judge a request that was written before the session ran
    # out only after it did (the margin is 15% of 300 ms = 45 ms). Enforcement is covered by the tests above and below.
    reauth_broker(lifetime_ms: 300, enforce: false) do |broker|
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
      sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: LIFETIME_MS, enforce_expiry: true,
        expiry_grace_ms: 200) # tolerance for reactor stalls; the replay below overruns the margin by 1 s, so a late client still fails
      slow_released = false
      FakeBroker.run(topics: {"a" => 1}, sasl: sasl) do |broker|
        broker.on(3) do |request|
          name = request.message.topics.to_a.map(&:name).first.to_s
          if name == "slow"
            sleep 0.005 until slow_released # held until the parked requests are in line: the drain stays open
            next FakeBroker::Delay.new(0, nil)
          elsif name.start_with?("p")
            next FakeBroker::Delay.new(0.05, nil) # each parked request takes 50 ms; max_in_flight 1 serialises them
          end
          broker.send(:metadata, request)
        end
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain))
        conn = sec_connection(broker, security: security, random: PinnedRandom.new, max_in_flight: 1).connect
        started = sec_now
        # in flight when re-authentication becomes due at 0.85 s; the broker holds it until we release it, so the drain
        # stays open for as long as it takes (a condition, not a sleep)
        slow = Async::Task.current.async {conn.request(sec_metadata_request("slow"))}
        expect(sec_until(3) {conn.reauthenticating?}).to be == true
        parked = Array.new(40) do |i|
          task = Async::Task.current.async {conn.request(sec_metadata_request("p#{i}"))}
          sleep 0.002
          task
        end
        slow_released = true
        slow.wait
        # the replay takes about 40 x 50 ms = 2 s: longer than the whole lifetime plus the grace, but each request is short, so
        # the drain at the next due point stays well inside the margin (no dependence on the phase of the replay)
        parked.each(&:wait)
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

  describe "parked requests" do
    def slow_broker(lifetime_ms:, enforce: false, &block)
      sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: lifetime_ms, enforce_expiry: enforce)
      FakeBroker.run(topics: {"a" => 1, "slow" => 1}, sasl: sasl, &block)
    end

    def plain_connection(broker, **options)
      security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain))
      sec_connection(broker, security: security, random: PinnedRandom.new, **options)
    end

    # Metadata requests for "slow" wait until a token is pushed into the returned queue; all others are answered.
    def hold_slow_requests(broker)
      gate = Thread::Queue.new
      broker.on(3) do |request|
        gate.pop if request.message.topics.to_a.map(&:name) == ["slow"]
        broker.send(:metadata, request)
      end
      gate
    end

    def parked_tickets(conn) = conn.instance_variable_get(:@gate).instance_variable_get(:@parked)

    it "does not hang the replay when a parked caller is cancelled right after it was released" do
      slow_broker(lifetime_ms: 100_000) do |broker|
        gate = hold_slow_requests(broker)
        conn = plain_connection(broker).connect
        Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("slow"))}}
        expect(sec_until {broker.requests_for(3).size == 1}).to be == true
        reauth = Async::Task.current.async {conn.send(:reauthenticate)}
        expect(sec_until {conn.reauthenticating?}).to be == true
        victim = Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("a"))}}
        expect(sec_until {parked_tickets(conn).size == 1}).to be == true
        # the cancellation arrives between `go << :go` and the caller's resumption
        parked_tickets(conn).first.go.define_singleton_method(:<<) do |value|
          Thread::Queue.instance_method(:<<).bind_call(self, value)
          victim.stop
          self
        end
        gate << :open
        finished = sec_until(2) {!conn.reauthenticating?}
        later = Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("a")).topics.size}}
        outcome = finished ? later.wait : :never_answered
        reauth.stop
        conn.close
        expect(finished).to be == true
        expect(outcome).to be == 1
      end
    end

    it "re-authenticates again instead of sending parked requests after the session expired" do
      slow_broker(lifetime_ms: 600, enforce: true) do |broker|
        gate = hold_slow_requests(broker)
        slow_seen = false
        broker.on(3) do |request|
          if request.message.topics.to_a.map(&:name) == ["slow"] && !slow_seen
            slow_seen = true
            gate.pop
            next broker.send(:metadata, request)
          end
          FakeBroker::Delay.new(0.2, nil)
        end
        conn = plain_connection(broker, max_in_flight: 1).connect
        slow = Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("slow"))}}
        expect(sec_until {broker.requests_for(3).size == 1}).to be == true
        expect(sec_until(2) {conn.reauthenticating?}).to be == true # the timer fired at 85% of the lifetime
        parked = Array.new(5) do |i|
          task = Async::Task.current.async {sec_outcome {conn.request(sec_metadata_request("p#{i}"))}}
          sleep 0.002
          task
        end
        expect(sec_until {parked_tickets(conn).size == 5}).to be == true
        gate << :open
        outcomes = parked.map(&:wait)
        slow.wait
        reauthentications = conn.reauthentications
        conn.close
        expect(broker.sasl.events.select {|event| event.first == :expired}).to be == []
        expect(outcomes.map {|o| o.is_a?(Exception) ? o.class : :ok}).to be == [:ok] * 5
        expect(reauthentications).to be >= 2 # the replay paused for another authentication
      end
    end
  end

  describe "a re-authentication that ends the session lifetime (0 = no expiry)" do
    def reauths_with_parked(lifetime_after)
      lifetimes = [500]
      sasl = FakeSasl.new(users: sec_users, session_lifetime_ms: -> {lifetimes.size > 1 ? lifetimes.last : lifetimes.first})
      result = nil
      FakeBroker.run(topics: {"a" => 1}, sasl: sasl) do |broker|
        slow_seen = false
        broker.on(3) do |request|
          if request.message.topics.to_a.map(&:name) == ["slow"] && !slow_seen
            slow_seen = true
            next FakeBroker::Delay.new(0.35, nil)
          end
          broker.send(:metadata, request)
        end
        security = AKS::Security.new(protocol: :sasl_plaintext, sasl: sec_sasl(mechanism: :plain))
        conn = sec_connection(broker, security: security, random: PinnedRandom.new).connect
        sleep 0.2
        slow = Async::Task.current.async {conn.request(sec_metadata_request("slow"))}
        expect(sec_until(2) {conn.reauthenticating?}).to be == true
        lifetimes << lifetime_after # what the next (re-)authentication answers
        parked = Array.new(6) do |i|
          task = Async::Task.current.async {conn.request(sec_metadata_request("p#{i}"))}
          sleep 0.002
          task
        end
        slow.wait
        parked.each(&:wait)
        result = conn.reauthentications
        conn.close
      end
      result
    end

    it "re-authenticates once, not once per parked request, when the new lifetime is 0" do
      expect(reauths_with_parked(0)).to be == 1
    end

    it "re-authenticates once for the same parked requests when the new lifetime is positive" do
      expect(reauths_with_parked(60_000)).to be == 1
    end
  end

  describe "a request sent after the re-authentication deadline, before the timer fiber ran" do
    # Blocks the reactor (the timer fiber cannot run) until the old session has expired at the broker.
    def spin_past_expiry(conn, lifetime_ms)
      limit = conn.instance_variable_get(:@authenticated_at) + lifetime_ms / 1000.0 + 0.05
      nil while sec_now < limit
    end

    it "parks the request behind the re-authentication instead of sending it on the old session" do
      reauth_broker(lifetime_ms: 300) do |broker|
        conn = reauth_connection(broker, mechanism: :plain).connect
        spin_past_expiry(conn, 300)
        expect(conn.request(sec_metadata_request("a")).topics.size).to be == 1
        expect(conn.reauthentications).to be >= 1
        expect(broker.sasl.events.select {|e| %i[expired rejected].include?(e.first)}).to be == []
        conn.close
      end
    end

    # B-35: the timer fiber is late because of real garbage collections, not a CPU spin. A live heap of a few hundred
    # thousand objects makes every full GC a measurable stop-the-world pause; collecting until the old session has
    # expired at the broker keeps the reactor from running the timer fiber for the same span, whatever the machine's speed
    # (the loop ends on the clock, not on a number of collections).
    it "parks the request behind the re-authentication when the timer fiber is held up by real garbage collections" do
      reauth_broker(lifetime_ms: 300) do |broker|
        ballast = Array.new(300_000) {|i| "ballast #{i}"} # before connecting: a slow machine must not eat the window
        conn = reauth_connection(broker, mechanism: :plain).connect
        limit = conn.instance_variable_get(:@authenticated_at) + 0.3 + 0.05
        collections = GC.count
        longest = 0.0
        loop do # at least one collection, however late we got here
          started = sec_now
          GC.start(full_mark: true, immediate_sweep: true)
          longest = [longest, sec_now - started].max
          break if sec_now >= limit
        end
        expect(GC.count - collections).to be >= 1
        expect(longest).to be > 0.001 # a real pause, not a no-op
        expect(conn.reauthentications).to be == 0 # the timer fiber has not run yet
        expect(conn.instance_variable_get(:@reauth_deadline)).to be < sec_now # ...although its deadline has passed
        expect(conn.request(sec_metadata_request("a")).topics.size).to be == 1
        expect(conn.reauthentications).to be >= 1
        expect(broker.sasl.events.select {|e| %i[expired rejected].include?(e.first)}).to be == []
        expect(ballast.size).to be == 300_000
        conn.close
      end
    end

    it "leaves a request before the deadline alone" do
      reauth_broker(lifetime_ms: 5000) do |broker|
        conn = reauth_connection(broker, mechanism: :plain).connect
        seen = nil
        broker.on(3) do |request|
          seen = conn.reauthenticating?
          broker.send(:metadata, request)
        end
        conn.request(sec_metadata_request("a"))
        expect(seen).to be == false
        expect(conn.reauthentications).to be == 0
        expect(broker.sasl.authentications.count(&:reauth)).to be == 0
        conn.close
      end
    end

    it "fails a parked request with the closed error when the connection closes, without hanging" do
      reauth_broker(lifetime_ms: 300) do |broker|
        conn = reauth_connection(broker, mechanism: :plain).connect
        conn.instance_variable_get(:@reauth_task).stop # only the deadline can close the gate
        spin_past_expiry(conn, 300)
        request = Async::Task.current.async do
          conn.request(sec_metadata_request("a"))
        rescue AKS::ConnectionClosedError => e
          e
        end
        expect(sec_until(2) {conn.reauthenticating?}).to be == true
        conn.close
        outcome = nil
        Async::Task.current.with_timeout(2) {outcome = request.wait}
        expect(outcome).to be_a(AKS::ConnectionClosedError)
        expect(broker.sasl.events.select {|e| %i[expired rejected].include?(e.first)}).to be == []
      end
    end
  end
end
