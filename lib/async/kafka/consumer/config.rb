# frozen_string_literal: true

require_relative "../errors"
require_relative "../options"
require_relative "../validate"
require_relative "assignors"
require_relative "fetcher"
require_relative "group/settings"

module Async
  module Kafka
    class Consumer
      ISOLATION_LEVELS = %i[read_uncommitted read_committed].freeze
      OFFSET_RESETS = %i[earliest latest none].freeze
      MIB = 1024 * 1024
      DEFAULT_ASSIGNORS = %i[range roundrobin].freeze
      GROUP_PROTOCOLS = %i[classic consumer].freeze

      # The options of a Consumer: what `Consumer.new` takes besides `bootstrap_servers:` / `cluster:` and the
      # Cluster's own options (Cluster::OPTIONS). The options of the "Groups" section are only validated when a
      # `group_id:` is given. Declaration order is validation order.
      OPTIONS = Options::Schema.new("Consumer").tap do |schema|
        schema.option :key_deserializer, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "turns the bytes of a (non-nil) key into the record's `key`; the bytes stay in `raw_key` (default: binary Strings)"
        schema.option :value_deserializer, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "like key_deserializer, for values"
        schema.option :isolation_level, default: :read_uncommitted, unit: ":read_uncommitted or :read_committed",
          java: "isolation.level", doc: "with :read_committed aborted transactions are skipped and only records below the last stable offset are returned",
          check: ->(name, value) {
            Validate.one_of!(name, value, ISOLATION_LEVELS,
              "isolation_level must be :read_uncommitted or :read_committed (got #{value.inspect})")
          }
        schema.option :auto_offset_reset, default: :latest, unit: ":earliest, :latest or :none", java: "auto.offset.reset",
          doc: "where a partition without a position starts, or restarts after OFFSET_OUT_OF_RANGE; :none raises NoOffsetError / OffsetOutOfRangeError (LogTruncationError after a log truncation, KIP-320) from poll instead",
          check: ->(name, value) {
            Validate.one_of!(name, value, OFFSET_RESETS,
              "auto_offset_reset must be :earliest, :latest or :none (got #{value.inspect})")
          }
        schema.option :fetch_min_bytes, default: 1, unit: "bytes", java: "fetch.min.bytes",
          doc: "the broker answers a Fetch when this many bytes are ready or fetch_max_wait passed",
          check: ->(name, value) {
            Validate.positive!(name, value, allow_zero: true)
            Validate.int32!(name, value)
          }
        schema.option :fetch_max_wait, default: 0.5, unit: "seconds", java: "fetch.max.wait.ms",
          doc: "see fetch_min_bytes; must be shorter than request_timeout",
          check: ->(name, value) {
            Validate.positive!(name, value, allow_zero: true)
            Validate.int32!(name, (value * 1000).round, "#{name} (in milliseconds)")
          }
        schema.option :fetch_max_bytes, default: 50 * MIB, unit: "bytes", java: "fetch.max.bytes",
          doc: "upper bound of one Fetch response (soft: the first batch is always sent)",
          check: ->(name, value) {
            Validate.positive!(name, value)
            Validate.int32!(name, value)
          }
        schema.option :max_partition_fetch_bytes, default: MIB, unit: "bytes", java: "max.partition.fetch.bytes",
          doc: "per partition and request; also the size at which a partition's buffer counts as full. A larger batch makes the consumer ask for more (doubling) before RecordTooLargeError",
          check: ->(name, value) {
            Validate.positive!(name, value)
            Validate.int32!(name, value)
          }
        schema.option :fetch_sessions, default: true, check: Validate::BOOLEAN, unit: "true or false",
          doc: "use incremental fetch sessions (KIP-227): after a full first Fetch, a request carries only the partitions that changed, which cuts the request size and the broker's work on a consumer with many partitions per broker. false sends every partition in every Fetch (the Java client has no option for this)"
        schema.option :max_buffered_bytes, default: 64 * MIB, check: Validate::POSITIVE, unit: "bytes",
          doc: "bound on decoded records not yet returned by poll (an estimate: key + value + headers + 128 per record; soft)"
        schema.option :max_buffered_records, default: 50_000, check: Validate::POSITIVE, unit: "records",
          doc: "bound on decoded records not yet returned by poll (soft)"
        schema.option :connections_max_idle, default: 600, check: Validate::POSITIVE, unit: "seconds",
          java: "connections.max.idle.ms (here only for brokers that lead none of the assigned partitions; Java's default is 540 s)",
          doc: "a broker that led none of the assigned partitions for this long gets its fetch fiber and connection released (they come back if it leads one again)"
        schema.option :client_rack, default: nil, nullable: true, unit: "string", java: "client.rack",
          doc: "the rack (availability zone) of this consumer; with it the consumer may fetch from a follower in the same rack when the brokers run `replica.selector.class=RackAwareReplicaSelector` (KIP-392). Sent as the Fetch `rack_id` and in the group subscription",
          check: ->(name, value) {
            raise ConfigError, "#{name} must be a non-empty String or nil (got #{value.inspect})" unless value.is_a?(String) && !value.empty?
          }
        schema.option :api_timeout, default: 30, check: Validate::POSITIVE, unit: "seconds", java: "default.api.timeout.ms",
          doc: "how long beginning_offsets & co. keep retrying retriable errors (Java's default is 60 s)"
        schema.option :compression_registry, default: nil, nullable: true, unit: "Compression::Registry",
          doc: "the codecs used to decompress fetched batches (default: `Compression.default`, the process-wide registry); a consumer with its own registry needs no global registration",
          check: ->(name, value) {
            unless value.respond_to?(:codec_for)
              raise ConfigError, "#{name} must be a Compression::Registry (got #{value.inspect})"
            end
          }
        schema.option :client_id, default: "async-kafka-consumer", unit: "string", java: "client.id",
          doc: "sent to the brokers in every request"
        schema.option :group_id, nullable: true, unit: "string", java: "group.id", section: "Groups",
          doc: "enables `subscribe`, and `commit` / `committed` (also with `assign`)",
          check: ->(_name, value) do
            unless value.is_a?(String) && !value.empty?
              raise ConfigError, "group_id must be a non-empty String (got #{value.inspect})"
            end
          end
        schema.option :group_protocol, default: :classic, unit: ":classic or :consumer", java: "group.protocol",
          section: "Groups",
          doc: "the group membership protocol: :classic (JoinGroup/SyncGroup, client-side assignors) or :consumer, the next-generation protocol of KIP-848 (ConsumerGroupHeartbeat, broker-side assignment, incremental rebalancing; experimental, needs Kafka 4.0+ with the protocol enabled). With :consumer the broker decides the assignment, the session timeout and the heartbeat interval: partition_assignors must stay unset, heartbeat_interval only paces the first heartbeat, and session_timeout only bounds how long the client waits for an answer before it treats the membership as lost",
          check: ->(name, value) {
            Validate.one_of!(name, value, GROUP_PROTOCOLS,
              "group_protocol must be :classic or :consumer (got #{value.inspect})")
          }
        schema.option :group_remote_assignor, default: nil, nullable: true, unit: "string or nil", java: "group.remote.assignor",
          section: "Groups",
          doc: "with group_protocol: :consumer, the name of the broker-side assignor (\"uniform\" or \"range\"; nil: the broker's default, uniform)",
          check: ->(name, value) {
            raise ConfigError, "#{name} must be a non-empty String or nil (got #{value.inspect})" unless value.is_a?(String) && !value.empty?
          }
        schema.option :group_instance_id, nullable: true, unit: "string", java: "group.instance.id", section: "Groups",
          doc: "static membership: restarting with the same id within session_timeout keeps the partitions without a rebalance",
          check: ->(_name, value) do
            unless value.is_a?(String) && !value.empty?
              raise ConfigError, "group_instance_id must be a non-empty String or nil (got #{value.inspect})"
            end
          end
        schema.option :session_timeout, default: 45, check: Validate::POSITIVE, unit: "seconds",
          java: "session.timeout.ms", section: "Groups", doc: "seconds without a heartbeat after which the broker drops the member"
        schema.option :heartbeat_interval, default: 3, check: Validate::POSITIVE, unit: "seconds",
          java: "heartbeat.interval.ms", section: "Groups", doc: "seconds between heartbeats; must be below session_timeout"
        schema.option :rebalance_timeout, default: 300, check: Validate::POSITIVE, unit: "seconds",
          java: "max.poll.interval.ms (for this purpose)", section: "Groups",
          doc: "most seconds the member may take after a rebalance started to finish its on_revoked callback and rejoin; also bounds every callback"
        schema.option :max_poll_interval, default: :default, default_label: "rebalance_timeout", unit: "seconds or nil",
          java: "max.poll.interval.ms", section: "Groups",
          doc: "seconds without any `poll` call after which the member leaves the group on its own (nil or false turns it off)",
          check: ->(name, value) {Validate.positive!(name, value) unless [:default, false, nil].include?(value)}
        schema.option :partition_assignors, default: DEFAULT_ASSIGNORS, unit: ":range, :roundrobin, :sticky, :cooperative_sticky or objects",
          java: "partition.assignment.strategy", section: "Groups",
          doc: "in order of preference (see Consumer::Assignors)"
        schema.option :enable_auto_commit, default: true, check: Validate::BOOLEAN, unit: "true/false",
          java: "enable.auto.commit", section: "Groups",
          doc: "commit the delivered positions every auto_commit_interval, before every rebalance and on close"
        schema.option :auto_commit_interval, default: 5, check: Validate::POSITIVE, unit: "seconds",
          java: "auto.commit.interval.ms", section: "Groups", doc: "see enable_auto_commit"
        schema.option :leave_on_close, nullable: true, default_label: "true; false for a static member", unit: "true/false",
          java: "internal.leave.group.on.close (internal, undocumented in Java)", section: "Groups", doc: "send LeaveGroup on close"
        schema.option :close_timeout, default: 10, check: Validate::POSITIVE, unit: "seconds",
          java: "close(Duration)", section: "Groups", doc: "how long `close` may spend on callbacks, the final commit and LeaveGroup"
        schema.import Options::COMMON, :request_timeout, :retry_backoff, :retry_backoff_max, :metadata_wait,
          :owner_check_interval, :clock, :random, :logger, :instrumentation
        schema.amend :request_timeout, doc: "seconds for non-fetch requests (ListOffsets)"
        schema.amend :metadata_wait, doc: "seconds a partition may stay without a leader (or its topic be unknown) before poll raises UnknownTopicOrPartition / LeaderNotAvailable for it"
        schema.amend :owner_check_interval, doc: "seconds between checks that the task that created the consumer is still alive; when it was stopped without `close` the consumer stops all its fibers and connections by itself (test hook)"
      end

      # Options that only matter (and are only validated) with a group_id.
      GROUP_ONLY = %i[session_timeout heartbeat_interval rebalance_timeout max_poll_interval partition_assignors
        enable_auto_commit auto_commit_interval leave_on_close close_timeout group_instance_id group_protocol
        group_remote_assignor].freeze

      # Builders of the settings objects from options already run through OPTIONS.resolve; they check what spans
      # several options. Problems are ConfigErrors.
      module Config
        module_function

        def settings(options)
          options => {isolation_level:, auto_offset_reset:, fetch_min_bytes:, fetch_max_wait:, fetch_max_bytes:,
            max_partition_fetch_bytes:, max_buffered_bytes:, max_buffered_records:, request_timeout:, retry_backoff:,
            retry_backoff_max:, metadata_wait:, api_timeout:, connections_max_idle:, compression_registry:, client_rack:, fetch_sessions:}
          if fetch_max_wait >= request_timeout
            raise ConfigError, "fetch_max_wait (#{fetch_max_wait}) must be shorter than request_timeout (#{request_timeout})"
          end
          Settings.new(read_committed: isolation_level.to_sym == :read_committed, auto_offset_reset: auto_offset_reset.to_sym,
            fetch_min_bytes: fetch_min_bytes, fetch_max_wait: fetch_max_wait, fetch_max_bytes: fetch_max_bytes,
            max_partition_fetch_bytes: max_partition_fetch_bytes, max_buffered_bytes: max_buffered_bytes,
            max_buffered_records: max_buffered_records, request_timeout: request_timeout,
            retry_backoff: retry_backoff, retry_backoff_max: retry_backoff_max, metadata_wait: metadata_wait,
            api_timeout: api_timeout, runtime: Runtime.from(options), connections_max_idle: connections_max_idle,
            compression_registry: compression_registry || Compression.default, client_rack: client_rack&.dup&.freeze, fetch_sessions: fetch_sessions)
        end

        # nil without a group_id (then no group option is validated, but group_instance_id is refused).
        def group_settings(options, metadata_check_interval:)
          options => {group_id:, group_protocol:, group_remote_assignor:, group_instance_id:, session_timeout:, heartbeat_interval:, rebalance_timeout:,
            max_poll_interval:, partition_assignors:, enable_auto_commit:, auto_commit_interval:, leave_on_close:,
            close_timeout:}
          if group_id.nil?
            raise ConfigError, "group_instance_id needs a group_id" unless group_instance_id.nil?
            return nil
          end
          if heartbeat_interval >= session_timeout
            raise ConfigError, "heartbeat_interval (#{heartbeat_interval}) must be shorter than session_timeout (#{session_timeout})"
          end
          max_poll_interval = rebalance_timeout if max_poll_interval == :default
          max_poll_interval = nil if max_poll_interval == false
          specs = Array(partition_assignors)
          raise ConfigError, "partition_assignors must not be empty" if specs.empty?
          assignors = specs.map {|spec| Assignors.resolve(spec)}
          names = assignors.map(&:name)
          raise ConfigError, "partition_assignors has duplicate names #{names.inspect}" if names.uniq.size != names.size
          protocol = group_protocol.to_sym
          if protocol == :consumer
            if specs != DEFAULT_ASSIGNORS
              raise ConfigError, "partition_assignors cannot be used with group_protocol: :consumer: the broker assigns " \
                "the partitions (choose its assignor with group_remote_assignor: \"uniform\" or \"range\")"
            end
          elsif !group_remote_assignor.nil?
            raise ConfigError, "group_remote_assignor needs group_protocol: :consumer"
          end
          leave_on_close = group_instance_id.nil? if leave_on_close.nil?
          Group::Settings.new(group_id: group_id.dup.freeze, group_instance_id: group_instance_id&.dup&.freeze,
            session_timeout: session_timeout, heartbeat_interval: heartbeat_interval,
            rebalance_timeout: rebalance_timeout, max_poll_interval: max_poll_interval, assignors: assignors.freeze,
            enable_auto_commit: enable_auto_commit, auto_commit_interval: auto_commit_interval,
            leave_on_close: leave_on_close, close_timeout: close_timeout,
            protocol: protocol, remote_assignor: group_remote_assignor&.dup&.freeze,
            metadata_check_interval: [metadata_check_interval, 0.01].max)
        end
      end
    end
  end
end
