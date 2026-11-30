# frozen_string_literal: true

require "socket"
require "openssl"
require "async"
require "async/semaphore"

require_relative "version"
require_relative "errors"
require_relative "validate"
require_relative "protocol"
require_relative "versions"
require_relative "security"
require_relative "runtime"
require_relative "instrumentation"
require_relative "deadline"
require_relative "connection/reauth_gate"

module Async
  module Kafka
    # One TCP connection to one broker.
    #
    # Requests are serialised onto the socket by a mutex-protected write (which also keeps correlation ids
    # in wire order); one reader fiber reads frames and completes the matching in-flight request, so many
    # fibers can pipeline requests (up to `max_in_flight`) over the same connection. Everything must run
    # inside an Async task. A Connection is single-use: once closed, create a new one.
    #
    # `socket_factory` is called as `factory.call(host, port, connect_timeout:)` and must return an IO-like
    # object (read(n), write, close); the default is a TCP socket, and a `security:` with a TLS protocol supplies a
    # factory that returns a handshaken OpenSSL::SSL::SSLSocket. With a SASL `security:` every new connection
    # authenticates right after ApiVersions and before it is handed to anyone, and re-authenticates in place before
    # the broker's session lifetime ends (KIP-368): requests in flight finish first, new requests wait in arrival
    # order and are sent in that order afterwards.
    class Connection
      API_VERSIONS = 18
      UNSUPPORTED_VERSION = 35
      MAX_FRAME_SIZE = 100 * 1024 * 1024
      # Request fields (in ms) that give the broker-side wait of a request; used as the base deadline.
      WAIT_FIELDS = %i[timeout_ms max_wait_ms rebalance_timeout_ms].freeze

      DEFAULT_SOCKET_FACTORY = lambda do |host, port, connect_timeout:|
        socket = TCPSocket.new(host, port, connect_timeout: connect_timeout)
        socket.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
        socket.setsockopt(Socket::SOL_SOCKET, Socket::SO_KEEPALIVE, 1)
        socket
      end

      # Counts, per address, the connections that were closed by the peer before the first response frame, in a
      # row (a successful first response resets the count; a close more than `window` seconds after the previous
      # one starts a new streak). It only decides WHEN to look for evidence (see Connection#early_close): a streak
      # alone proves nothing, as a restarting broker behind a port forward drops dials for as long as it is down.
      # One per Cluster.
      class EarlyCloseTracker
        attr_accessor :window

        def initialize(window: 30)
          @window = window
          @streaks = {}
        end

        # Records a close at `now`; returns the number of closes in the current streak (1 for the first).
        def record(address, now)
          count, last = @streaks[address]
          count = 0 if count.nil? || now - last > @window
          @streaks[address] = [count + 1, now]
          count + 1
        end

        def reset(address) = @streaks.delete(address)
      end

      # Private marker so our own deadlines are not confused with a caller's Async::TimeoutError.
      class DeadlineExceeded < StandardError; end
      private_constant :DeadlineExceeded

      Pending = Struct.new(:correlation_id, :api_key, :version, :response_class, :header_version, :slot, :write_started, :on_write,
        :bytes_in)
      private_constant :Pending

      # Swallows the probe's "verification is disabled" warning.
      SILENT_LOGGER = Object.new.tap do |logger|
        %i[debug info warn error].each {|level| logger.define_singleton_method(level) {|*, &| nil}}
      end.freeze
      private_constant :SILENT_LOGGER

      # Early closes in a row after which the other protocol is probed, and then how often (see #early_close).
      PROBE_AFTER = 2
      PROBE_EVERY = 10

      # Re-authenticate after this fraction of the session lifetime (a random point in the range, as franz-go does).
      REAUTH_FRACTION = (0.85..0.95)

      # The first bytes of a TLS record (alert, handshake, application data; version 3.x): what a TLS listener says
      # to a client that does not speak TLS, mistaken for a Kafka frame length.
      TLS_RECORD = /\A[\x14-\x17]\x03[\x00-\x04]/n

      attr_reader :host, :port, :node_id, :client_id, :versions, :session_lifetime_ms, :reauthentications

      # A non-positive window would make every request wait forever for a semaphore slot.
      def self.validate_max_in_flight!(value) = Validate.positive_integer!(:max_in_flight, value)

      def initialize(host, port, node_id: nil, client_id: "async-kafka", socket_factory: nil, connect_timeout: 10,
        request_timeout_overhead: 10, max_in_flight: 5, max_frame_size: MAX_FRAME_SIZE, parent: nil, security: nil,
        runtime: Runtime.default, early_closes: nil)
        @host = host
        @early_closes = early_closes || EarlyCloseTracker.new
        @port = port
        @node_id = node_id
        @client_id = client_id
        @security = security
        @socket_factory = socket_factory || security&.socket_factory || DEFAULT_SOCKET_FACTORY
        @authenticator = security&.sasl? ? Security::Sasl::Authenticator.new(security.sasl, host: host, port: port) : nil
        @logger = security&.logger || runtime.logger
        @random = runtime.random
        @runtime = runtime
        @connect_timeout = connect_timeout
        @request_timeout_overhead = request_timeout_overhead
        @max_frame_size = max_frame_size
        @parent = parent
        self.class.validate_max_in_flight!(max_in_flight)
        @semaphore = Async::Semaphore.new(max_in_flight)
        @connect_mutex = Mutex.new
        @write_mutex = Mutex.new
        @in_flight = {}
        @correlation_id = 0
        @ready = false
        @closed = false
        @setup_error = nil
        @client_closed = false
        @frames_read = 0
        @session_lifetime_ms = 0
        @reauthentications = 0
        @authenticated_at = nil
        @reauth_deadline = nil
        @gate = ReauthGate.new(semaphore: @semaphore, closed: -> {@closed}, raise_closed: -> {raise_closed!})
      end

      def address = "#{@host}:#{@port}"
      def closed? = @closed
      def connected? = @ready && !@closed
      def in_flight = @in_flight.size
      def authenticated? = !@authenticator.nil? && connected?
      def reauthenticating? = @gate.active?

      # Dials the broker and negotiates API versions. Idempotent; concurrent callers share one attempt.
      # If it fails the connection is closed for good.
      def connect
        return self if @ready && !@closed
        @connect_mutex.synchronize do
          return self if @ready && !@closed
          raise_closed! if @closed
          connect_started = @runtime.instrumenter && @runtime.now
          begin
            socket = open_socket
            if @closed # close ran while the dial was suspended: nothing may stay open
              close_quietly(socket)
              raise_closed!
            end
            @io = socket
            start_reader
            @versions = negotiate_versions_checked
            authenticate if @authenticator
            @ready = true
            @connected_at = connect_started && @runtime.now
            start_reauth_timer
            instrument_connect(connect_started, nil)
          rescue Exception => error # rubocop:disable Lint/RescueException
            failure = setup_error(error)
            instrument_connect(connect_started, failure)
            # What every other caller of this attempt (queued on the mutex, or arriving later) must see: the
            # setup failure itself, not a bare "closed" (an AuthenticationError or TlsError is not retriable).
            # The reader or the writer may have closed the connection first (a TLS 1.3 client-certificate alert
            # arrives after the handshake): then `terminate` is a no-op, but the failure is still the setup's
            # and must be cached too. Only a close by the client itself keeps its plain "closed" answer.
            @setup_error = failure if terminate(failure) || !@client_closed
            raise
          end
        end
        self
      end

      # Sends `message` (a generated request instance) and returns the decoded response. Blocks only the
      # calling fiber. `version` defaults to the highest version both sides support. `timeout` is the
      # broker-side wait (seconds) when the message does not carry one; the deadline is that plus the
      # configured overhead. A timeout closes the connection. `budget` is one absolute deadline (overhead included),
      # in seconds from this call, for callers that have their own overall deadline: it bounds the whole call,
      # that is connection setup (dial, ApiVersions, SASL), the wait for an in-flight slot and the wire time.
      # Running out before the request is written raises RequestTimeoutError (`request_sent?` false) and leaves
      # the connection alone; running out while waiting for the response closes it, as any timeout does.
      #
      # With `response: false` the request is written and nothing is read back (for the few requests the broker
      # never answers, such as Produce with acks=0); returns nil once the frame is on the socket.
      #
      # `on_write`, when given, is called (without arguments) right before the first byte of the frame is handed
      # to the socket: callers that abandon the request from the outside (a delivery budget) use it to tell
      # whether the broker may have seen it.
      def request(message, version: nil, timeout: nil, response: true, budget: nil, on_write: nil)
        limit = budget && Deadline.now + budget
        connecting = ->(_) {"#{ClientVersions.api_name(message.class::API_KEY)} request to #{address} exceeded its #{budget}s budget while connecting"}
        Deadline.within(left(limit), connecting) {connect}
        version ||= version_for(message.class)
        return perform(message, version, timeout, limit, budget, on_write) if response
        send_without_response(message, version, timeout, limit, budget, on_write)
      end

      # The BrokerVersions of this broker (dials first).
      def broker_versions
        connect
        @versions
      end

      # Highest version of `request_class` both sides support, optionally capped.
      def version_for(request_class, cap: nil)
        connect
        @versions.choose(request_class::API_KEY, cap: cap)
      end

      # Idempotent. Fails every request in flight with ConnectionClosedError and stops the reader fiber.
      def close
        @client_closed = true
        terminate(ConnectionClosedError.new("connection to #{address} was closed by the client", host: @host, port: @port))
        self
      end

      private

      def open_socket
        Async::Task.current.with_timeout(@connect_timeout, DeadlineExceeded) do
          @socket_factory.call(@host, @port, connect_timeout: @connect_timeout)
        end
      rescue DeadlineExceeded, IO::TimeoutError, Errno::ETIMEDOUT
        raise ConnectTimeoutError.new("timed out connecting to #{address} after #{@connect_timeout}s",
          host: @host, port: @port)
      rescue ConnectionClosedError => e # the TLS handshake ended in EOF/reset: a close before the first frame
        raise early_close(e)
      rescue SystemCallError, SocketError, IOError => e
        raise ConnectFailedError.new("could not connect to #{address}: #{e.message}", host: @host, port: @port)
      end

      # The task whose children the connection's fibers are: the one that created the cluster, while it still runs
      # (a connection opened later, say by the flush of a client that was left open when its task ended, hangs its
      # fibers off the task that opens it: async refuses a child of a finished task).
      def owner_task
        @parent&.alive? ? @parent : Async::Task.current
      end

      def start_reader
        parent = owner_task
        @reader = parent.async(transient: true, annotation: "kafka reader #{address}") {read_loop}
      end

      # A close before the first response frame is a transient connection failure by default (a restarting broker,
      # a proxy flap): ConnectionClosedError, retriable, with the TLS/plaintext hint as a possibility. The same
      # address doing it on several fresh connections in a row (EarlyCloseTracker) is positive evidence of a
      # listener of the other kind: then SecurityProtocolMismatchError. Any answered request resets the streak.
      def negotiate_versions_checked
        versions = negotiate_versions
        @early_closes.reset(address)
        versions
      rescue ConnectionError => e
        closed_early = e.is_a?(ConnectionClosedError) || e.instance_of?(ConnectionError)
        raise unless @frames_read.zero? && closed_early && !e.is_a?(RequestTimeoutError) &&
          !e.is_a?(SecurityProtocolMismatchError)
        raise early_close(e)
      end

      # The error for a peer that closed before answering (during version negotiation or the TLS handshake).
      # Retriable ConnectionClosedError, unless there is positive evidence of a protocol mismatch. A close alone is
      # none (a restart looks the same, for however long it lasts), so from the second early close in a row the
      # connection checks it: the other protocol is tried once on a throwaway connection, and a listener that
      # answers it (a plaintext Kafka listener for a TLS client, a TLS handshake for a plaintext client) is the
      # proof. A broker that is restarting or unreachable answers neither, so it stays retriable.
      def early_close(error)
        count = @early_closes.record(address, @runtime.now)
        text = mismatch_text(error)
        if count >= PROBE_AFTER && (count == PROBE_AFTER || (count % PROBE_EVERY).zero?) && other_protocol_answers?
          SecurityProtocolMismatchError.new("#{text} (a #{@security&.tls? ? "plaintext" : "TLS"} connection to " \
            "#{address} succeeds, so the listener is of the other kind)", host: @host, port: @port)
        else
          ConnectionClosedError.new(text, host: @host, port: @port, request_sent: false)
        end
      end

      # Whether #address speaks the protocol we are NOT configured for: a plaintext ApiVersions exchange for a
      # TLS client, a completed TLS handshake (certificate not checked) for a plaintext one. Never raises.
      def other_protocol_answers?
        if @security&.tls?
          Connection.new(@host, @port, connect_timeout: @connect_timeout, request_timeout_overhead: 2,
            runtime: @runtime, early_closes: EarlyCloseTracker.new).tap(&:connect).close
        else
          tls = Security.new(protocol: :ssl, ssl: {verify: false, hostname_verification: false}, logger: SILENT_LOGGER)
          io = Async::Task.current.with_timeout(@connect_timeout, DeadlineExceeded) do
            tls.socket_factory.call(@host, @port, connect_timeout: @connect_timeout)
          end
          close_quietly(io)
        end
        true
      rescue StandardError, DeadlineExceeded
        false
      end

      def mismatch_text(error)
        if @security&.tls?
          "#{address} closed the connection before answering the first request (#{error.message}). Possible causes: " \
            "a broker restart or a network fault; the listener is not a TLS listener, or it rejected the client " \
            "certificate (mutual TLS): check security_protocol and the ssl: client certificate"
        else
          "#{address} closed the connection before answering the first request (#{error.message}). Possible causes: " \
            "a broker restart or a network fault; the listener expects TLS: check that security_protocol (:ssl or " \
            ":sasl_ssl for a TLS listener) matches the broker listener"
        end
      end

      def authenticate
        started = @runtime.instrumenter && @runtime.now
        @session_lifetime_ms = @authenticator.authenticate(@versions) do |message, version|
          perform(message, version, nil, nil, gated: false)
        end
        schedule_reauthentication
        instrument_auth(started, false)
        @logger.debug("kafka #{address}") {"authenticated with SASL #{@authenticator.mechanism_name}"}
      end

      def instrument_disconnect(error)
        return unless @runtime.instrumenter && @ready
        @runtime.instrumenter.call(Instrumentation::Events::CONNECTION_DISCONNECT, {
          node_id: @node_id, host: @host, port: @port, duration: @connected_at && @runtime.now - @connected_at,
          client_closed: @client_closed, error: error.class.name, message: error.message
        })
      end

      def instrument_auth(started, reauthentication)
        return unless started
        @runtime.instrumenter.call(Instrumentation::Events::CONNECTION_AUTH, {
          node_id: @node_id, host: @host, port: @port, mechanism: @authenticator.mechanism_name,
          duration: @runtime.now - started, reauthentication: reauthentication
        })
      end

      def negotiate_versions
        version = ClientVersions.range(API_VERSIONS).end
        loop do
          request = Protocol::Messages::ApiVersionsRequest.new(
            client_software_name: "async-kafka", client_software_version: VERSION
          )
          response = perform(request, version, nil, nil)
          if response.error_code == UNSUPPORTED_VERSION && version.positive?
            # The body is a v0 response that still lists the broker's ApiVersions range.
            broker_max = response.api_keys.find {|k| k.api_key == API_VERSIONS}&.max_version || 0
            version = [broker_max, version - 1].min
            next
          end
          Errors.raise_for(response.error_code, "ApiVersions request to #{address}")
          return BrokerVersions.from_response(response, label: address)
        end
      end

      # `gated: false` is for the SASL exchange itself, which must run while ordinary requests are held back.
      # `limit` is the absolute end of the caller's budget (nil: none): it bounds the wait parked behind a
      # re-authentication, the wait for an in-flight slot and the wire time together.
      def perform(message, version, timeout, limit, budget = nil, on_write = nil, gated: true)
        raise_closed! if @closed
        api_key = message.class::API_KEY
        body = message.encode(version)
        # The diagnostics are built only when a budget is missed, not for every request that succeeds.
        exceeded = ->(where) {"#{ClientVersions.api_name(api_key)} v#{version} request to #{address} exceeded its #{budget}s budget #{where}"}
        run = lambda do |ticket|
          Deadline.within(left(limit), exceeded, "waiting for an in-flight slot") {@semaphore.acquire}
          begin
            raise_closed! if @closed
            pending = Pending.new(nil, api_key, version, Protocol::Messages::REGISTRY.fetch(api_key)[:response],
              Protocol::ResponseHeader.version_for(api_key, version), Thread::Queue.new, false, on_write)
            deadline = deadline_for(message, timeout, limit, exceeded, "before it was sent")
            timed_exchange(pending, api_key, version, body, deadline, ticket)
          ensure
            @semaphore.release
          end
        end
        return run.call(nil) unless gated
        begin_reauth_if_due
        @gate.admit(limit, exceeded, "parked behind a re-authentication", &run)
      end

      def send_without_response(message, version, timeout, limit, budget = nil, on_write = nil)
        raise_closed! if @closed
        api_key = message.class::API_KEY
        body = message.encode(version)
        exceeded = ->(where) {"write of #{ClientVersions.api_name(api_key)} to #{address} exceeded its #{budget}s budget #{where}"}
        pending = Pending.new(nil, api_key, version, nil, nil, nil, false, on_write)
        deadline = nil
        begin_reauth_if_due
        started = @runtime.instrumenter && @runtime.now
        failure = nil
        begin
          @gate.admit(limit, exceeded, "parked behind a re-authentication") do |ticket|
            deadline = deadline_for(message, timeout, limit, exceeded, "before it was sent")
            Async::Task.current.with_timeout(deadline, DeadlineExceeded) do
              write_request(pending, body, track: false, ticket: ticket)
            end
          end
        rescue Exception => e # rubocop:disable Lint/RescueException
          failure = e
          raise
        ensure
          instrument_request(pending, started, body, nil, failure) if started
        end
        nil
      rescue DeadlineExceeded
        error = RequestTimeoutError.new(
          "#{ClientVersions.api_name(api_key)} v#{version} write to #{address} timed out after #{deadline}s; " \
          "closing the connection", host: @host, port: @port,
          # Nothing handed to the socket yet (still queued behind the write mutex): the broker cannot have seen it.
          request_sent: pending.write_started ? true : false
        )
        terminate(error)
        raise error
      end

      # `exchange`, reported as a request event when the client is instrumented (the time spent waiting for an
      # in-flight slot is not part of it).
      def timed_exchange(pending, api_key, version, body, deadline, ticket)
        return exchange(pending, api_key, version, body, deadline, ticket) unless @runtime.instrumenter
        started = @runtime.now
        response = nil
        failure = nil
        begin
          response = exchange(pending, api_key, version, body, deadline, ticket)
        rescue Exception => e # rubocop:disable Lint/RescueException
          failure = e
          raise
        ensure
          instrument_request(pending, started, body, response, failure)
        end
      end

      def instrument_request(pending, started, body, response, failure)
        code = response.error_code if response.respond_to?(:error_code)
        code ||= failure.code if failure.respond_to?(:code)
        @runtime.instrumenter.call(Instrumentation::Events::REQUEST, {
          api: ClientVersions.api_name(pending.api_key), api_key: pending.api_key, version: pending.version,
          node_id: @node_id, host: @host, port: @port, duration: @runtime.now - started,
          bytes_out: body.bytesize, bytes_in: pending.bytes_in || 0, error_code: code,
          error: failure&.class&.name
        })
      end

      def instrument_connect(started, failure)
        return unless started
        @runtime.instrumenter.call(Instrumentation::Events::CONNECTION_CONNECT, {
          node_id: @node_id, host: @host, port: @port, duration: @runtime.now - started,
          security_protocol: @security&.protocol, error: failure&.class&.name
        })
      end

      def exchange(pending, api_key, version, body, deadline, ticket)
        Async::Task.current.with_timeout(deadline, DeadlineExceeded) do
          write_request(pending, body, ticket: ticket)
          kind, value = pending.slot.pop
          raise value if kind == :error
          value
        end
      rescue DeadlineExceeded
        error = RequestTimeoutError.new(
          "#{ClientVersions.api_name(api_key)} v#{version} request to #{address} timed out after #{deadline}s; " \
          "closing the connection", host: @host, port: @port,
          # A deadline that expired before the first byte was handed to the socket (e.g. while queued behind a
          # stalled writer on the write mutex) means the broker cannot have seen the request: safe to retry.
          request_sent: pending.write_started ? true : false
        )
        terminate(error)
        raise error
      rescue Exception # rubocop:disable Lint/RescueException
        # Cancelled (or otherwise interrupted) while waiting: the response would arrive for a request nobody
        # waits for and the in-flight slot is about to be released, so fail the connection like a timeout does.
        id = pending.correlation_id
        if id && @in_flight.key?(id)
          terminate(ConnectionClosedError.new("request #{id} to #{address} was abandoned before its response",
            host: @host, port: @port))
        end
        raise
      end

      # Seconds the request may spend on the wire from now: its own deadline, capped by what is left of the budget.
      def deadline_for(message, timeout, limit, exceeded, detail)
        deadline = base_timeout(message, timeout) + @request_timeout_overhead
        return deadline unless limit
        remaining = left(limit)
        raise Deadline::Exceeded.new(exceeded.call(detail), host: @host, port: @port) if remaining <= 0
        [deadline, remaining].min
      end

      def left(limit) = limit && limit - Deadline.now

      def base_timeout(message, timeout)
        return timeout if timeout
        WAIT_FIELDS.each do |field|
          next unless message.respond_to?(field)
          ms = message.public_send(field)
          return ms / 1000.0 if ms.is_a?(Integer) && ms.positive?
        end
        0
      end

      def write_request(pending, body, track: true, ticket: nil)
        @write_mutex.synchronize do
          raise_closed! if @closed
          id = pending.correlation_id = next_correlation_id
          header = Protocol::RequestHeader.new(api_key: pending.api_key, api_version: pending.version,
            correlation_id: id, client_id: @client_id)
          header_version = Protocol::RequestHeader.version_for(pending.api_key, pending.version)
          head = header.encode(header_version)
          prefix = Protocol::Framing.prefix(head.bytesize + body.bytesize)
          @in_flight[id] = pending if track
          begin
            pending.write_started = true
            pending.on_write&.call
            # Three buffers in one call: no concatenated copy of the (possibly megabytes) request body.
            @io.write(prefix, head, body)
          rescue IOError, SystemCallError, OpenSSL::SSL::SSLError => e
            # An SSLError on an established TLS connection (a record-layer failure, a fatal alert) is a transport
            # failure like a reset: it fails the connection, not the caller's request for good.
            error = transport_failure("write to", e)
            terminate(error)
            raise error
          rescue Exception # rubocop:disable Lint/RescueException
            # Interrupted mid-write (deadline, cancellation): the stream may hold a partial frame.
            terminate(ConnectionClosedError.new("write to #{address} interrupted", host: @host, port: @port))
            raise
          end
        end
      ensure
        ticket&.written&.push(true)
      end

      def next_correlation_id
        @correlation_id = (@correlation_id + 1) & 0x7fff_ffff
      end

      def read_loop
        loop {dispatch(read_frame)}
      rescue ConnectionError => e
        terminate(e)
      rescue IOError, SystemCallError, OpenSSL::SSL::SSLError => e
        terminate(transport_failure("read from", e))
      rescue StandardError => e
        terminate(ConnectionError.new("unexpected #{e.class} reading from #{address}: #{e.message}",
          host: @host, port: @port))
      ensure
        terminate(ConnectionClosedError.new("connection to #{address} closed", host: @host, port: @port))
      end

      def read_frame
        prefix = @io.read(4)
        raise closed_by_peer("before a response frame") if prefix.nil?
        raise closed_by_peer("inside a frame length") if prefix.bytesize < 4
        length = prefix.unpack1("l>")
        if @frames_read.zero? && prefix.match?(TLS_RECORD)
          raise SecurityProtocolMismatchError.new(
            "#{address} answered with what looks like a TLS record instead of a Kafka response. The listener " \
            "expects TLS: set security_protocol to :ssl or :sasl_ssl", host: @host, port: @port
          )
        end
        if length > @max_frame_size
          raise FrameTooLargeError.new("#{address} sent a frame of #{length} bytes (limit #{@max_frame_size})",
            host: @host, port: @port)
        end
        if length < 4
          raise ConnectionError.new("#{address} sent an invalid frame length #{length}", host: @host, port: @port)
        end
        payload = @io.read(length)
        raise closed_by_peer("inside a #{length}-byte frame") if payload.nil? || payload.bytesize < length
        @frames_read += 1
        payload
      end

      # A fatal TLS alert about the certificates that arrives while the connection is being set up (TLS 1.3 reports a
      # missing or rejected client certificate only after the handshake returned on the client) is a configuration
      # error that no retry fixes, like the same failure inside the handshake; every other failure to read or write is
      # a transport failure.
      CERTIFICATE_ALERT = Regexp.union(
        /alert (?:certificate required|bad certificate|unsupported certificate|certificate revoked)/i,
        /alert (?:certificate expired|certificate unknown|unknown ca)/i,
        /SSL alert number (?:42|43|44|45|46|48|116)\b/i
      )
      private_constant :CERTIFICATE_ALERT

      def transport_failure(what, error)
        if !@ready && error.is_a?(OpenSSL::SSL::SSLError) && error.message.match?(CERTIFICATE_ALERT)
          return TlsError.new("#{address} rejected the TLS connection after the handshake (#{error.message}): it " \
            "probably requires a client certificate or does not accept the one sent; check the ssl: certificate and " \
            "key", host: @host, port: @port)
        end
        ConnectionError.new("#{what} #{address} failed: #{error.message}", host: @host, port: @port)
      end

      def closed_by_peer(where)
        ConnectionClosedError.new("#{address} closed the connection #{where}", host: @host, port: @port)
      end

      def dispatch(payload)
        id = payload.unpack1("l>")
        pending = @in_flight.delete(id)
        pending.bytes_in = payload.bytesize if pending
        if pending.nil?
          raise UnexpectedCorrelationIdError.new(
            "#{address} answered with correlation id #{id}, which matches no request in flight " \
            "(in flight: #{@in_flight.keys.inspect})", host: @host, port: @port
          )
        end
        pending.slot << decode_response(pending, payload)
      end

      def decode_response(pending, payload)
        decoder = Protocol::Decoder.new(payload)
        Protocol::ResponseHeader.decode(decoder, pending.header_version)
        body = payload.byteslice(decoder.pos..)
        version = pending.version
        # A broker that does not know our ApiVersions version answers with a v0 body and error 35.
        if pending.api_key == API_VERSIONS && version.positive? && body.bytesize >= 2 &&
            body.unpack1("s>") == UNSUPPORTED_VERSION
          version = 0
        end
        [:ok, pending.response_class.decode(body, version)]
      rescue Protocol::Error => e
        name = ClientVersions.api_name(pending.api_key)
        [:error, e.class.new("#{name} v#{pending.version} response from #{address}: #{e.message}")]
      end

      # First caller wins; later calls (including the reader's own cleanup) are no-ops.
      def terminate(error)
        return false if @closed
        @closed = true
        @close_error = error
        instrument_disconnect(error)
        pendings = @in_flight.values
        @in_flight.clear
        # Each request's copy states whether *that* request may have reached the broker, not the originator's flag
        # (e.g. an unsent request timing out must not make an already-written one look safe to retry).
        pendings.each do |pending|
          copy = error.is_a?(ConnectionError) ? error.with_request_sent(pending.write_started) : error.dup
          pending.slot << [:error, copy]
        end
        @gate.release_all
        current = Async::Task.current?
        begin
          [@reader, @reauth_task].each {|task| task.stop if task && !task.equal?(current)}
        ensure
          # Also when this fiber is itself being stopped (a cancelled request terminates its connection): the
          # socket must never stay open on a connection that is already marked closed.
          close_quietly(@io)
        end
        true
      end

      # The re-authentication timer: one fiber owned by the connection (stopped by `terminate`).
      def start_reauth_timer
        return unless @authenticator && @session_lifetime_ms.positive?
        parent = owner_task
        @reauth_task = parent.async(transient: true, annotation: "kafka reauth #{address}") {reauth_loop}
      end

      def reauth_loop
        while @session_lifetime_ms.positive? && !@closed
          wait = @reauth_deadline - monotonic_now
          Async::Task.current.sleep(wait) if wait.positive? # no yield when already due: nothing slips in unauthenticated
          reauthenticate
        end
      rescue StandardError => e
        terminate(ConnectionClosedError.new("re-authentication of #{address} failed unexpectedly: #{e.class}: #{e.message}",
          host: @host, port: @port))
      end

      # The broker's session starts when the authentication succeeds, so the next one is due a jittered fraction of
      # the lifetime after that moment, not after whatever (replaying parked requests) happens to follow it.
      def schedule_reauthentication
        @authenticated_at = monotonic_now
        @reauth_deadline = @authenticated_at + reauth_delay
      end

      def monotonic_now = Deadline.now

      def reauth_delay
        low = REAUTH_FRACTION.begin
        @session_lifetime_ms / 1000.0 * (low + @random.rand * (REAUTH_FRACTION.end - low))
      end

      # KIP-368: wait until requests in flight are answered, authenticate again on this connection, then let the
      # requests that arrived meanwhile through, in arrival order. Any failure closes the connection (the parked
      # requests fail with ConnectionClosedError and their callers reconnect, which authenticates from scratch).
      def reauthenticate
        @gate.begin_reauth
        loop do
          return unless @gate.drain
          reauth_started = @runtime.instrumenter && @runtime.now
          @session_lifetime_ms = @authenticator.authenticate(@versions) do |message, version|
            perform(message, version, nil, nil, gated: false)
          end
          schedule_reauthentication # before the replay: a slow replay must not push the next one past the session
          instrument_auth(reauth_started, true)
          @reauthentications += 1
          @logger.debug("kafka #{address}") {"re-authenticated with SASL #{@authenticator.mechanism_name}"}
          break if @gate.replay {reauth_due?}
        end
        @gate.end_reauth
      rescue AuthenticationError => e
        @logger.warn("kafka #{address}") {"re-authentication failed, closing the connection: #{e.message}"}
        terminate(e)
      rescue ConnectionError
        nil # perform already closed the connection
      end

      # The timer fiber may wake late (a GC pause, a busy reactor). Once the deadline has passed a request must not go
      # out on the old session, so it closes the gate itself, with no yield before `admit` checks it; the timer
      # fiber then finds the gate already active (`begin_reauth` is idempotent) and does the re-authentication.
      def begin_reauth_if_due
        @gate.begin_reauth if !@closed && !@gate.active? && reauth_due?
      end

      # (a session without expiry has no deadline to respect: one re-authentication, then the whole backlog)
      def reauth_due? = @session_lifetime_ms.positive? && monotonic_now >= @reauth_deadline

      def close_quietly(io)
        io&.close
      rescue IOError, SystemCallError, OpenSSL::SSL::SSLError
        nil
      end

      def setup_error(error)
        return error if error.is_a?(ConnectionError) || error.is_a?(AuthenticationError) || error.is_a?(TlsError)
        ConnectionClosedError.new("connection to #{address} failed during setup: #{error.class}: #{error.message}",
          host: @host, port: @port)
      end

      def raise_closed!
        raise @setup_error.dup if @setup_error # the connection never became ready: say why, for every caller
        reason = @close_error ? " (#{@close_error.message})" : ""
        raise ConnectionClosedError.new("connection to #{address} is closed#{reason}", host: @host, port: @port,
          request_sent: false)
      end
    end
  end
end
