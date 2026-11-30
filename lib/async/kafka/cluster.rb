# frozen_string_literal: true

require "async"
require "async/condition"

require_relative "errors"
require_relative "options"
require_relative "runtime"
require_relative "validate"
require_relative "metadata"
require_relative "connection"
require_relative "connection_pool"
require_relative "security"
require_relative "single_flight"
require_relative "cluster/metadata_tracker"

module Async
  module Kafka
    # Bootstrap, connection pool and cached metadata for one Kafka cluster. Must be used inside an Async task.
    #
    # Metadata refreshes are single-flight: while one is running, concurrent callers whose topics it covers
    # wait for it and share its result; a caller asking for topics it does not cover waits and then runs its
    # own refresh. `metadata_min_age` is a floor between refreshes (bypass it with `force: true`, e.g. after a
    # retriable error); `metadata_max_age` makes `metadata` refresh on its own.
    class Cluster
      DEFAULT_PORT = 9092
      # First Metadata version with allow_auto_topic_creation; older ones cannot ask the broker not to create topics.
      MIN_METADATA_VERSION = 4

      attr_reader :bootstrap_servers, :client_id, :metadata_min_age, :metadata_max_age, :security, :runtime, :early_closes

      # The options of a Cluster, which the clients pass on (`Producer.new(connect_timeout: 5, ...)`). A Cluster
      # created by hand takes the same keywords; an unknown one raises ConfigError.
      OPTIONS = Options::Schema.new("Cluster").tap do |schema|
        schema.option :client_id, default: "async-kafka", unit: "string", java: "client.id",
          doc: "sent to the brokers in every request (the Producer and Consumer default it to their own name)"
        schema.option :connect_timeout, default: 10, check: Validate::POSITIVE, unit: "seconds",
          java: "socket.connection.setup.timeout.ms", doc: "dialing a broker, including TLS and SASL"
        schema.option :request_timeout_overhead, default: 10, check: Validate::NON_NEGATIVE, unit: "seconds",
          doc: "added to a request's own timeout before the connection gives up waiting for the answer"
        schema.option :max_in_flight, default: 5, check: Validate::POSITIVE_INTEGER, unit: "requests per connection",
          java: "max.in.flight.requests.per.connection (producer only; the Java consumer has no such key)", doc: "requests outstanding on one connection"
        schema.option :max_frame_size, default: Connection::MAX_FRAME_SIZE, check: Validate::POSITIVE_INTEGER,
          unit: "bytes", doc: "largest response frame accepted from a broker"
        schema.option :metadata_min_age, default: 5, check: Validate::NON_NEGATIVE, unit: "seconds",
          doc: "floor between two metadata refreshes (bypassed after a retriable error)"
        schema.option :metadata_max_age, default: 300, check: Validate::POSITIVE, unit: "seconds",
          java: "metadata.max.age.ms", doc: "metadata is refreshed on its own once older than this"
        schema.option :socket_factory, default: nil, nullable: true, check: Validate::CALLABLE,
          doc: "callable (host, port, connect_timeout:) returning a connected socket; replaces the one the security protocol builds"
        schema.option :security, default: nil, doc: "a ready Async::Kafka::Security"
        schema.option :security_protocol, default: nil, java: "security.protocol",
          doc: ":plaintext, :ssl, :sasl_plaintext or :sasl_ssl (see Security)"
        schema.option :ssl, default: nil, doc: "Hash of TLS options (see Security)"
        schema.option :sasl, default: nil, doc: "Hash of SASL options (see Security)"
        schema.option :parent, default: nil, api_private: true, default_label: "the creating task",
          doc: "the task that owns the connection reader fibers"
        schema.import Options::COMMON, :clock, :random, :logger, :instrumentation
      end

      # `parent` is the task that owns connection reader fibers (default: the task constructing the cluster).
      #
      # Connection security (the same for every connection, including those to brokers found through metadata):
      # `security:` a ready Async::Kafka::Security, or `security_protocol:` (:plaintext, :ssl, :sasl_plaintext,
      # :sasl_ssl) with `ssl:` and `sasl:` option Hashes; see Security. An explicit `socket_factory:` replaces
      # the socket the security protocol would build. All options are checked (ConfigError), see OPTIONS.
      def initialize(bootstrap_servers:, **options)
        unknown = options.keys - OPTIONS.names
        Options.reject_unknown!(unknown, OPTIONS.names, "Cluster") unless unknown.empty?
        settings = OPTIONS.resolve(options)
        parent = options.key?(:parent) ? options[:parent] : Async::Task.current?
        client_id = settings[:client_id]
        socket_factory = settings[:socket_factory]
        connect_timeout = settings[:connect_timeout]
        request_timeout_overhead = settings[:request_timeout_overhead]
        max_in_flight = settings[:max_in_flight]
        max_frame_size = settings[:max_frame_size]
        @bootstrap_servers = self.class.parse_servers(bootstrap_servers).freeze
        @runtime = Runtime.from(settings)
        @security = Security.resolve(security: settings[:security], security_protocol: settings[:security_protocol],
          ssl: settings[:ssl], sasl: settings[:sasl], logger: @runtime.logger)
        @client_id = client_id
        @metadata_min_age = settings[:metadata_min_age]
        @metadata_max_age = settings[:metadata_max_age]
        @clock = @runtime.clock
        @metadata = nil
        @full = false
        @full_fetched_at = nil
        @refreshed_at = nil
        @flight = nil
        @metadata_tracker = nil
        @parent = parent
        @early_closes = early_closes = Connection::EarlyCloseTracker.new
        @pool = ConnectionPool.new do |host, port, node_id|
          Connection.new(host, port, node_id: node_id, client_id: client_id, socket_factory: socket_factory,
            connect_timeout: connect_timeout, request_timeout_overhead: request_timeout_overhead,
            max_in_flight: max_in_flight, max_frame_size: max_frame_size, parent: parent, security: @security,
            runtime: @runtime, early_closes: early_closes)
        end
      end

      # "host:port" strings, an Array of them, or a comma separated String -> [[host, port], ...].
      def self.parse_servers(servers)
        list = servers.is_a?(String) ? servers.split(",") : Array(servers)
        parsed = list.map(&:strip).reject(&:empty?).map do |entry|
          match = entry.match(/\A(?:\[(?<host>[^\]]+)\]|(?<host>[^:]+))(?::(?<port>\d+))?\z/) or
            raise ConfigError, "invalid bootstrap server #{entry.inspect} (expected host:port)"
          [match[:host], match[:port] ? Integer(match[:port], 10) : DEFAULT_PORT]
        end
        raise ConfigError, "bootstrap_servers is empty" if parsed.empty?
        parsed
      end

      # A connected Connection to a broker (by node id) for the given purpose. With `owner:` the connection is
      # private to that object (see #close_owner_connections): requests that may block for long, like a group's
      # JoinGroup, then never share a connection with another client of the same cluster, and cancelling one of
      # them (which closes its connection) cannot fail the requests of the others.
      def connection(node_id, purpose: :normal, owner: nil)
        raise ArgumentError, "unknown purpose #{purpose.inspect}" unless ConnectionPool::PURPOSES.include?(purpose)
        broker = broker(node_id)
        key = owner ? [node_id, purpose, owner] : [node_id, purpose]
        @pool.checkout(key, broker.host, broker.port, node_id: node_id)
      end

      # The one MetadataTracker of this cluster: per-topic freshness, stale marks and a background refresher shared
      # by every client of the cluster. Created on first use; closed with the cluster.
      def metadata_tracker
        @metadata_tracker ||= MetadataTracker.new(
          fetch: ->(topics) {refresh_metadata!(topics: topics, force: true)},
          max_age: @metadata_max_age, runtime: @runtime, seed: ->(topic) {@metadata&.topic_fetched_at&.[](topic)},
          parent: -> {@parent&.alive? ? @parent : Async::Task.current})
      end

      # Closes and forgets the connections that were opened with `owner: owner`.
      def close_owner_connections(owner)
        @pool.close_where {|key| key.size == 3 && key[2].equal?(owner)}
      end

      # Closes the one connection `owner` holds to `node_id` for `purpose` (see #connection).
      def close_owner_connection(node_id, purpose, owner)
        @pool.close_where {|key| key.size == 3 && key[0] == node_id && key[1] == purpose && key[2].equal?(owner)}
      end

      def request(node_id, message, purpose: :normal, version: nil, timeout: nil, owner: nil)
        connection(node_id, purpose: purpose, owner: owner).request(message, version: version, timeout: timeout)
      end

      # Cached metadata; fetched on first use and again once the last full (all topics) refresh is older than
      # `metadata_max_age`. A partial refresh updates its topics but does not reset that age for the others.
      # Callers that need only the broker list (`broker`, `brokers`, `connection`) do not go through here: they
      # read the cache and never block on a full refresh just because it is old.
      def metadata
        refresh_metadata!(force: true) if @metadata.nil? || @clock.call - @full_fetched_at >= @metadata_max_age
        @metadata
      end

      # The last snapshot without any network I/O (nil before the first refresh); see #topic_age for the age of a topic.
      def cached_metadata = @metadata

      # Seconds since `name` was last fetched (by a full or a partial refresh), nil when it never was. A partial
      # refresh of other topics does not make it younger.
      def topic_age(name)
        fetched = @metadata&.topic_fetched_at&.[](name)
        fetched && @clock.call - fetched
      end

      # Fetches fresh metadata for `topics` (nil = all topics). Returns the cached snapshot instead when the
      # last refresh is younger than `metadata_min_age` and already covers the topics, unless `force`.
      def refresh_metadata!(topics: nil, force: false)
        topics = topics&.map(&:to_s)&.uniq
        while (flight = @flight) && !flight.done?
          snapshot = flight.wait
          return snapshot if covers?(flight.key, topics)
        end
        return @metadata if !force && @metadata && fresh?(topics)
        run_refresh(topics)
      end

      # KIP-951: a broker that answered a request with NOT_LEADER_OR_FOLLOWER may name the new leader of the
      # partition (`leader_id`, `leader_epoch`) and the endpoints of brokers (an Array of Broker) the cache may not
      # know. Updates the cached leader at once, without a Metadata round trip, when the hinted epoch is newer than
      # the cached one and the leader is a known broker (or one of `endpoints`). Returns whether the cache changed;
      # a later refresh replaces what the hint put there.
      def apply_leader_hint(topic, partition, leader_id:, leader_epoch:, endpoints: [])
        current = @metadata or return false
        updated = current.with_leader(topic, partition, leader_id, leader_epoch, endpoints)
        return false if updated.equal?(current)
        @metadata = updated
        true
      end

      # The cache ignores Metadata answers with an older leader epoch (KIP-320). Brokers that send no topic ids (Metadata
      # below v10) cannot show that a topic was deleted and created again, which restarts its epochs: a client that keeps
      # getting UNKNOWN_LEADER_EPOCH for the epoch the cache has calls this, and the next refresh of these topics is
      # taken as it is, whatever its epochs.
      def forget_leader_epochs(topics)
        (@epoch_resets ||= Set.new).merge(topics.map(&:to_s))
        nil
      end

      # The brokers of the cached metadata (loaded on first use; never refreshed for being old).
      def brokers = (@metadata || metadata).brokers.values
      def topics = metadata.topics.values
      def topic(name) = metadata.topics[name]

      # The Broker with this node id, from the cached broker list. Only when the node is not in it, the broker list
      # is refreshed (a Metadata request for no topics, single-flight, and subject to `metadata_min_age`), once; a
      # node that is still missing raises BROKER_NOT_AVAILABLE. Age alone never triggers a refresh here.
      def broker(node_id)
        found = @metadata&.brokers&.[](node_id)
        return found if found
        snapshot = @metadata ? refresh_metadata!(topics: []) : metadata # the very first load is a full one
        snapshot.brokers.fetch(node_id) do
          raise Errors.exception_for(Errors::Code::BROKER_NOT_AVAILABLE, "node #{node_id} is not in the cluster metadata")
        end
      end

      # The leader Broker of a partition. Raises a (retriable) Errors:: error when the topic or partition is
      # unknown or has no leader; the caller should refresh metadata and retry.
      # Reads the cached snapshot (fetching it only when there is none yet): it never blocks on the full refresh that
      # `metadata` runs once the last one is `metadata_max_age` old. Keeping a topic young is the caller's business
      # (`metadata_tracker.ensure_fresh` / `stale!`).
      def leader_for(topic_name, partition)
        snapshot = @metadata || metadata
        what = "#{topic_name}-#{partition}"
        topic = snapshot.topics[topic_name] or
          raise Errors.exception_for(Errors::Code::UNKNOWN_TOPIC_OR_PARTITION, "topic #{topic_name.inspect} is not in the cached metadata")
        Errors.raise_for(topic.error_code, "topic #{topic_name.inspect}")
        info = topic.partition(partition) or raise Errors.exception_for(Errors::Code::UNKNOWN_TOPIC_OR_PARTITION, "partition #{what} does not exist")
        unless info.leader?
          raise Errors.exception_for(info.error_code.zero? ? Errors::Code::LEADER_NOT_AVAILABLE : info.error_code, "partition #{what} has no leader")
        end
        snapshot.brokers.fetch(info.leader) do
          raise Errors.exception_for(Errors::Code::BROKER_NOT_AVAILABLE, "leader #{info.leader} of #{what} is not in the cluster metadata")
        end
      end

      def close
        @metadata_tracker&.close
        @pool.close
        self
      end

      def closed? = @pool.closed?

      # The open connections (diagnostics).
      def connections = @pool.connections

      private

      # Whether a refresh of `fetched` (nil = all topics) fetches everything a caller asking for `topics` needs.
      def covers?(fetched, topics)
        fetched.nil? || (!topics.nil? && (topics - fetched).empty?)
      end

      # Whether the cache is younger than `metadata_min_age` for what a caller asking for `topics` needs: every
      # named topic fetched within the floor (a refresh of other topics does not count); all topics (nil) fetched
      # by a full refresh within it; no topics ([], brokers only) a refresh of any kind within it.
      def fresh?(topics)
        now = @clock.call
        if topics.nil?
          @full && now - @full_fetched_at < @metadata_min_age
        elsif topics.empty?
          now - @refreshed_at < @metadata_min_age
        else
          topics.all? {|name| (fetched = @metadata.topic_fetched_at[name]) && now - fetched < @metadata_min_age}
        end
      end

      # The fetch runs in a task of its own, not in the caller's fiber: a refresh holds the shared :normal
      # connection, and cancelling a caller mid-request (a closing consumer group member, a producer's wait)
      # would terminate that connection and fail every unrelated request in flight on it. The caller only waits
      # for the flight, so cancelling it merely stops the waiting; the refresh finishes and caches its answer.
      def run_refresh(topics)
        flight = @flight = SingleFlight.new(topics)
        owner = @parent&.alive? ? @parent : Async::Task.current
        owner.async(annotation: "kafka metadata refresh") {fly(flight, topics)}
        flight.wait
      end

      def fly(flight, topics)
        completed = false
        begin
          update = ClusterMetadata.from_response(fetch_metadata(topics), fetched_at: @clock.call)
          previous = @metadata
          # a broker that lags behind must not take the cache back to an older leader (KIP-320)
          update = update.without_epoch_regressions(previous, except: @epoch_resets)
          if topics.nil? || @metadata.nil?
            @metadata = update
            @full = topics.nil?
            @full_fetched_at = update.fetched_at
          else
            @metadata = @metadata.merge_topics(update)
          end
          @refreshed_at = update.fetched_at
          @epoch_resets = topics.nil? ? nil : @epoch_resets&.subtract(topics)
          drop_moved_brokers(previous, @metadata)
          completed = true
          flight.finish(value: @metadata)
        rescue StandardError => e
          completed = true
          flight.finish(error: e) # the waiters re-raise it; nobody may be waiting any more
        ensure
          flight.finish(error: Error.new("metadata refresh was interrupted")) unless completed
          # A woken waiter may already have started the next flight; only clear our own.
          @flight = nil if @flight.equal?(flight)
        end
      end

      # Closes the connections of nodes that disappeared or now have another host:port; they are reopened
      # lazily by the next `connection` call.
      def drop_moved_brokers(old, new)
        return unless old
        moved = old.brokers.select {|id, b| new.brokers[id]&.address != b.address}.keys
        @pool.close_where {|key| moved.include?(key[0])} unless moved.empty?
      end

      # Tries the known brokers' :normal connections, then the bootstrap addresses. A bootstrap connection
      # is closed as soon as it has delivered metadata (simplest: no idle sockets; if every known broker
      # is unreachable the bootstrap list is dialed again).
      def fetch_metadata(topics)
        failures = []
        candidates.each do |key, host, port, node_id|
          connection = @pool.checkout(key, host, port, node_id: node_id)
          version = connection.version_for(Protocol::Messages::MetadataRequest)
          if version < MIN_METADATA_VERSION # as the Java client: refuse rather than let a Metadata request create topics
            raise UnsupportedVersionError, "#{host}:#{port} supports Metadata only up to v#{version}; " \
              "v#{MIN_METADATA_VERSION} is needed to disable automatic topic creation"
          end
          response = connection.request(metadata_request(topics), version: version)
          Errors.raise_for(response.error_code, "Metadata request to #{host}:#{port}")
          @pool.close_where {|k| k == key} if key.first == :bootstrap
          return response
        rescue ConnectionError => e
          failures << ["#{host}:#{port}", e]
        end
        # Every address failed with a security protocol mismatch: a configuration mistake, which callers must not
        # retry, so it is not hidden inside the (retriable) NoBrokerAvailableError.
        raise failures.first.last if failures.any? && failures.all? {|_, e| e.is_a?(SecurityProtocolMismatchError)}
        raise NoBrokerAvailableError.new(failures)
      end

      def candidates
        known = @metadata ? @metadata.brokers.values.map {|b| [[b.node_id, :normal], b.host, b.port, b.node_id]} : []
        bootstrap = @bootstrap_servers.map {|host, port| [[:bootstrap, host, port], host, port, nil]}
        known + bootstrap
      end

      def metadata_request(topics)
        klass = Protocol::Messages::MetadataRequest
        names = topics&.map {|name| klass::MetadataRequestTopic.new(name: name)}
        klass.new(topics: names, allow_auto_topic_creation: false)
      end
    end
  end
end
