# frozen_string_literal: true

require "socket"
require "async"
require "async/semaphore"

require_relative "version"
require_relative "errors"
require_relative "protocol"
require_relative "versions"
require_relative "deadline"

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
    # object (read(n), write, close); it is the hook for TLS later.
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

      # Private marker so our own deadlines are not confused with a caller's Async::TimeoutError.
      class DeadlineExceeded < StandardError; end
      private_constant :DeadlineExceeded

      Pending = Struct.new(:correlation_id, :api_key, :version, :response_class, :header_version, :slot, :write_started, :on_write)
      private_constant :Pending

      attr_reader :host, :port, :node_id, :client_id, :versions

      # A non-positive window would make every request wait forever for a semaphore slot.
      def self.validate_max_in_flight!(value)
        return value if value.is_a?(Integer) && value >= 1
        raise ArgumentError, "max_in_flight must be an Integer >= 1, got #{value.inspect}"
      end

      def initialize(host, port, node_id: nil, client_id: "async-kafka", socket_factory: nil, connect_timeout: 10,
        request_timeout_overhead: 10, max_in_flight: 5, max_frame_size: MAX_FRAME_SIZE, parent: nil)
        @host = host
        @port = port
        @node_id = node_id
        @client_id = client_id
        @socket_factory = socket_factory || DEFAULT_SOCKET_FACTORY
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
      end

      def address = "#{@host}:#{@port}"
      def closed? = @closed
      def connected? = @ready && !@closed
      def in_flight = @in_flight.size

      # Dials the broker and negotiates API versions. Idempotent; concurrent callers share one attempt.
      # If it fails the connection is closed for good.
      def connect
        return self if @ready && !@closed
        @connect_mutex.synchronize do
          return self if @ready && !@closed
          raise_closed! if @closed
          begin
            socket = open_socket
            if @closed # close ran while the dial was suspended: nothing may stay open
              close_quietly(socket)
              raise_closed!
            end
            @io = socket
            start_reader
            @versions = negotiate_versions
            @ready = true
          rescue Exception => error # rubocop:disable Lint/RescueException
            terminate(setup_error(error))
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
        limit = budget && Deadline::CLOCK.call + budget
        what = "#{ClientVersions.api_name(message.class::API_KEY)} request to #{address}"
        Deadline.within(left(limit), "#{what} exceeded its #{budget}s budget while connecting") {connect}
        version ||= version_for(message.class)
        return perform(message, version, timeout, limit, budget, on_write) if response
        send_without_response(message, version, timeout, limit, on_write)
      end

      # Highest version of `request_class` both sides support, optionally capped.
      def version_for(request_class, cap: nil)
        connect
        @versions.choose(request_class::API_KEY, cap: cap)
      end

      # Idempotent. Fails every request in flight with ConnectionClosedError and stops the reader fiber.
      def close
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
      rescue SystemCallError, SocketError, IOError => e
        raise ConnectFailedError.new("could not connect to #{address}: #{e.message}", host: @host, port: @port)
      end

      def start_reader
        parent = @parent || Async::Task.current
        @reader = parent.async(transient: true, annotation: "kafka reader #{address}") {read_loop}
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

      def perform(message, version, timeout, limit, budget = nil, on_write = nil)
        raise_closed! if @closed
        api_key = message.class::API_KEY
        body = message.encode(version)
        what = "#{ClientVersions.api_name(api_key)} v#{version} request to #{address}"
        Deadline.within(left(limit), "#{what} exceeded its #{budget}s budget waiting for an in-flight slot") do
          @semaphore.acquire
        end
        begin
          raise_closed! if @closed
          pending = Pending.new(nil, api_key, version, Protocol::Messages::REGISTRY.fetch(api_key)[:response],
            Protocol::ResponseHeader.version_for(api_key, version), Thread::Queue.new, false, on_write)
          deadline = deadline_for(message, timeout, limit, "#{what} exceeded its #{budget}s budget before it was sent")
          exchange(pending, api_key, version, body, deadline)
        ensure
          @semaphore.release
        end
      end

      def send_without_response(message, version, timeout, limit, on_write = nil)
        raise_closed! if @closed
        api_key = message.class::API_KEY
        body = message.encode(version)
        deadline = deadline_for(message, timeout, limit, "write of #{ClientVersions.api_name(api_key)} to #{address} exceeded its budget")
        pending = Pending.new(nil, api_key, version, nil, nil, nil, false, on_write)
        Async::Task.current.with_timeout(deadline, DeadlineExceeded) {write_request(pending, body, track: false)}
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

      def exchange(pending, api_key, version, body, deadline)
        Async::Task.current.with_timeout(deadline, DeadlineExceeded) do
          write_request(pending, body)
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
      def deadline_for(message, timeout, limit, message_if_spent)
        deadline = base_timeout(message, timeout) + @request_timeout_overhead
        return deadline unless limit
        remaining = left(limit)
        raise Deadline::Exceeded.new(message_if_spent, host: @host, port: @port) if remaining <= 0
        [deadline, remaining].min
      end

      def left(limit) = limit && limit - Deadline::CLOCK.call

      def base_timeout(message, timeout)
        return timeout if timeout
        WAIT_FIELDS.each do |field|
          next unless message.respond_to?(field)
          ms = message.public_send(field)
          return ms / 1000.0 if ms.is_a?(Integer) && ms.positive?
        end
        0
      end

      def write_request(pending, body, track: true)
        @write_mutex.synchronize do
          raise_closed! if @closed
          id = pending.correlation_id = next_correlation_id
          header = Protocol::RequestHeader.new(api_key: pending.api_key, api_version: pending.version,
            correlation_id: id, client_id: @client_id)
          header_version = Protocol::RequestHeader.version_for(pending.api_key, pending.version)
          frame = Protocol::Framing.frame(header.encode(header_version) + body)
          @in_flight[id] = pending if track
          begin
            pending.write_started = true
            pending.on_write&.call
            @io.write(frame)
          rescue IOError, SystemCallError => e
            error = ConnectionError.new("write to #{address} failed: #{e.message}", host: @host, port: @port)
            terminate(error)
            raise error
          rescue Exception # rubocop:disable Lint/RescueException
            # Interrupted mid-write (deadline, cancellation): the stream may hold a partial frame.
            terminate(ConnectionClosedError.new("write to #{address} interrupted", host: @host, port: @port))
            raise
          end
        end
      end

      def next_correlation_id
        @correlation_id = (@correlation_id + 1) & 0x7fff_ffff
      end

      def read_loop
        loop {dispatch(read_frame)}
      rescue ConnectionError => e
        terminate(e)
      rescue IOError, SystemCallError => e
        terminate(ConnectionError.new("read from #{address} failed: #{e.message}", host: @host, port: @port))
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
        if length > @max_frame_size
          raise FrameTooLargeError.new("#{address} sent a frame of #{length} bytes (limit #{@max_frame_size})",
            host: @host, port: @port)
        end
        if length < 4
          raise ConnectionError.new("#{address} sent an invalid frame length #{length}", host: @host, port: @port)
        end
        payload = @io.read(length)
        raise closed_by_peer("inside a #{length}-byte frame") if payload.nil? || payload.bytesize < length
        payload
      end

      def closed_by_peer(where)
        ConnectionClosedError.new("#{address} closed the connection #{where}", host: @host, port: @port)
      end

      def dispatch(payload)
        id = payload.unpack1("l>")
        pending = @in_flight.delete(id)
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
        pendings = @in_flight.values
        @in_flight.clear
        # Each request's copy states whether *that* request may have reached the broker, not the originator's flag
        # (e.g. an unsent request timing out must not make an already-written one look safe to retry).
        pendings.each do |pending|
          copy = error.is_a?(ConnectionError) ? error.with_request_sent(pending.write_started) : error.dup
          pending.slot << [:error, copy]
        end
        reader = @reader
        begin
          reader.stop if reader && !reader.equal?(Async::Task.current?)
        ensure
          # Also when this fiber is itself being stopped (a cancelled request terminates its connection): the
          # socket must never stay open on a connection that is already marked closed.
          close_quietly(@io)
        end
        true
      end

      def close_quietly(io)
        io&.close
      rescue IOError, SystemCallError
        nil
      end

      def setup_error(error)
        return error if error.is_a?(ConnectionError)
        ConnectionClosedError.new("connection to #{address} failed during setup: #{error.class}: #{error.message}",
          host: @host, port: @port)
      end

      def raise_closed!
        reason = @close_error ? " (#{@close_error.message})" : ""
        raise ConnectionClosedError.new("connection to #{address} is closed#{reason}", host: @host, port: @port,
          request_sent: false)
      end
    end
  end
end
