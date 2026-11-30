# frozen_string_literal: true

require_relative "../errors"
require_relative "../retry"
require_relative "../partitioner"
require_relative "../options"
require_relative "../validate"

module Async
  module Kafka
    class Producer
      INT32_MAX = Options::INT32_MAX
      ACKS = {all: -1, "all" => -1, -1 => -1, 1 => 1, 0 => 0}.freeze
      MAX_IDEMPOTENT_IN_FLIGHT = 5
      # Default of `acks:`, so an explicit `acks: :all` and an omitted one can be told apart.
      ACKS_UNSET = Object.new.freeze

      MIB = 1024 * 1024

      # The options of a Producer (what `Producer.new` takes besides `bootstrap_servers:` / `cluster:` and the
      # Cluster's own options, see Cluster::OPTIONS). Declaration order is validation order.
      OPTIONS = Options::Schema.new("Producer").tap do |schema|
        schema.option :value_serializer, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "turns the `value:` given to `produce` into a String; not called for nil (default: values must be Strings)"
        schema.option :key_serializer, nullable: true, check: Validate::CALLABLE, unit: "callable",
          doc: "like value_serializer, for keys"
        schema.option :acks, default: ACKS_UNSET, default_label: ":all", unit: ":all, 1 or 0", java: "acks",
          check: ->(_name, value) do
            ACKS.fetch(value) {raise ConfigError, "acks must be :all, 1 or 0 (got #{value.inspect})"} unless ACKS_UNSET.equal?(value)
          end,
          doc: "how many replicas must acknowledge a write; an unset acks lets retries: 0 switch idempotence off, an explicit one other than :all conflicts with it"
        schema.option :idempotent, nullable: true, default_label: "true (see acks and retries)", unit: "true/false",
          java: "enable.idempotence",
          doc: "acquire a producer id and number batches so retries cannot duplicate or reorder records"
        schema.option :transactional_id, nullable: true, unit: "string", java: "transactional.id",
          doc: "makes the producer transactional (`init_transactions`, `begin_transaction`, `commit_transaction`, ...); implies " \
            "idempotence; every record must be produced inside a transaction. Producers with the same id fence each other"
        schema.option :transaction_timeout, default: 60, check: Validate::POSITIVE, unit: "seconds",
          java: "transaction.timeout.ms",
          doc: "how long the transaction coordinator waits for a transaction to be committed or aborted before it aborts it itself " \
            "(the broker's transaction.max.timeout.ms caps it); only with transactional_id"
        schema.option :linger, default: 0.01, check: Validate::NON_NEGATIVE, unit: "seconds", java: "linger.ms",
          doc: "how long a batch may wait for more records"
        schema.option :max_batch_bytes, default: 1_000_000, check: Validate::POSITIVE, unit: "bytes", java: "batch.size",
          doc: "upper bound of one record batch (a single larger record within max_message_bytes still goes alone)"
        schema.option :max_message_bytes, default: nil, nullable: true, default_label: "max_batch_bytes",
          check: Validate::POSITIVE, unit: "bytes", java: "max.request.size (Java caps a record with it too)", doc: "largest single record accepted"
        schema.option :max_buffered_records, default: 50_000, check: Validate::POSITIVE, unit: "records",
          doc: "buffer limit; `produce` waits (max_block) when it is reached"
        schema.option :max_buffered_bytes, default: 64 * MIB, check: Validate::POSITIVE, unit: "bytes",
          java: "buffer.memory", doc: "buffer limit in bytes; `produce` waits (max_block) when it is reached"
        schema.option :max_request_bytes, default: 8_000_000, check: Validate::POSITIVE, unit: "bytes",
          java: "max.request.size (Java uses it for records too; see max_message_bytes)", doc: "upper bound of one Produce request"
        schema.option :delivery_timeout, default: 120, check: Validate::POSITIVE, unit: "seconds",
          java: "delivery.timeout.ms", doc: "from the moment a record is buffered until it is acknowledged or failed; at least linger + request_timeout"
        schema.option :retries, default: INT32_MAX, check: Validate::NON_NEGATIVE, unit: "count", java: "retries",
          doc: "retries per batch, still bounded by delivery_timeout"
        schema.option :compression, default: :none, unit: ":none, :gzip, ... or a registered codec",
          java: "compression.type", doc: "batch compression codec (see Async::Kafka::Compression)",
          check: ->(_name, value) do
            Compression.default.id_for(value)
          rescue ArgumentError, KeyError, Protocol::Error => e
            raise ConfigError, "unknown compression #{value.inspect}: #{e.message}"
          end
        schema.option :partitioner, nullable: true, default_label: "Partitioner::Default.new", unit: "callable",
          java: "partitioner.class (Java takes a class name, here a callable)", doc: "chooses a record's partition (see Async::Kafka::Partitioner)",
          check: ->(_name, value) {raise ConfigError, "partitioner must respond to call" unless value.respond_to?(:call)}
        schema.option :partitioner_adaptive_partitioning, default: true, check: Validate::BOOLEAN, unit: "true/false",
          java: "partitioner.adaptive.partitioning.enable",
          doc: "KIP-794: the built-in partitioner moves keyless records to the partition with the fewest batches queued " \
            "more often (it draws the next partition at random, weighted by the queue sizes) instead of rotating evenly. " \
            "No effect on keyed records, on a custom `partitioner:`, or while all queues are equally long"
        schema.option :partitioner_availability_timeout, default: 0, check: Validate::NON_NEGATIVE, unit: "seconds",
          java: "partitioner.availability.timeout.ms",
          doc: "KIP-794: a broker that has taken no batch for this long while batches wait for it is treated as unavailable: the " \
            "built-in partitioner does not choose its partitions for new keyless records. 0 turns this off. " \
            "Only with partitioner_adaptive_partitioning"
        schema.option :partitioner_ignore_keys, default: false, check: Validate::BOOLEAN, unit: "true/false",
          java: "partitioner.ignore.keys",
          doc: "the built-in partitioner treats every record as keyless (the key is still sent); no effect on a custom `partitioner:`"
        schema.option :max_in_flight, default: 5, check: Validate::POSITIVE_INTEGER, unit: "requests",
          java: "max.in.flight.requests.per.connection", doc: "requests in flight per broker (and, with idempotence, batches per partition)"
        schema.option :retry_ambiguous, default: true, unit: "true/false",
          doc: "retry a request whose outcome is unknown (at least once); false fails those records instead (at most once)"
        schema.option :max_block, nullable: true, default_label: "nil (forever)", check: Validate::NON_NEGATIVE,
          unit: "seconds", java: "max.block.ms", doc: "how long `produce` waits for buffer room before BufferFullError"
        schema.option :metadata_max_idle, default: 300, check: Validate::POSITIVE, unit: "seconds",
          java: "metadata.max.idle.ms",
          doc: "a topic nothing was produced to for this long is forgotten (its buffer state and metadata renewal are dropped); " \
            "producing to it again works as for a new topic"
        schema.option :client_id, default: "async-kafka-producer", unit: "string", java: "client.id",
          doc: "sent to the brokers in every request"
        schema.import Options::COMMON, :request_timeout, :retry_backoff, :retry_backoff_max, :metadata_wait,
          :owner_check_interval, :clock, :random, :logger, :instrumentation
        schema.amend :metadata_wait, java: "max.block.ms (Java also uses it for the metadata wait)", doc: "how long `produce` waits for the metadata of a topic it has not seen yet " \
          "(the first attempt always runs, so 0 means a single attempt)"
      end

      # The validated, frozen settings of a Producer. `Config.build` takes the options of `Producer.new` (the
      # ones that are not the cluster's), checks them (see OPTIONS) and resolves the derived values: acks as its
      # wire value, `idempotent` as a boolean (see `resolve_idempotence`), `max_message_bytes`, `partition_limit`,
      # the retry `backoff` and the `partitioner`. Every problem is a ConfigError.
      Config = Data.define(:acks, :idempotent, :transactional_id, :transaction_timeout, :linger, :max_batch_bytes, :max_message_bytes, :max_buffered_records,
        :max_buffered_bytes, :max_request_bytes, :retries, :delivery_timeout, :request_timeout, :compression,
        :partitioner, :max_in_flight, :partition_limit, :retry_backoff, :retry_backoff_max, :retry_ambiguous,
        :max_block, :metadata_wait, :runtime, :backoff, :owner_check_interval, :value_serializer,
        :key_serializer, :metadata_max_idle, :partitioner_adaptive_partitioning, :partitioner_availability_timeout,
        :partitioner_ignore_keys) do
        # The clock and the random source of the Runtime.
        def clock = runtime.clock
        def random = runtime.random

        # `Producer.new`'s own options (those of OPTIONS), validated and with their defaults.
        def self.build(**given) = from_resolved(OPTIONS.resolve(given))

        # From options already run through `OPTIONS.resolve`: the checks that involve several options, then the
        # derived values.
        def self.from_resolved(options)
          options => {acks:, idempotent:, transactional_id:, transaction_timeout:, linger:, max_batch_bytes:, max_buffered_records:, max_buffered_bytes:,
            max_request_bytes:, retries:, delivery_timeout:, request_timeout:, compression:, max_in_flight:,
            retry_backoff:, retry_backoff_max:, retry_ambiguous:, max_block:, metadata_wait:, clock:, random:,
            owner_check_interval:, value_serializer:, key_serializer:, logger:, metadata_max_idle:,
            partitioner_adaptive_partitioning:, partitioner_availability_timeout:, partitioner_ignore_keys:}
          acks_given = !ACKS_UNSET.equal?(acks)
          acks = :all unless acks_given
          wire_acks = ACKS.fetch(acks)
          max_message_bytes = options[:max_message_bytes] || max_batch_bytes
          if delivery_timeout < linger + request_timeout
            raise ConfigError, "delivery_timeout (#{delivery_timeout}) must be at least linger + request_timeout " \
              "(#{linger + request_timeout})"
          end
          runtime = Runtime.new(logger: logger, clock: clock, random: random,
            instrumenter: Instrumentation.build(options[:instrumentation], logger))
          unless transactional_id.nil?
            raise ConfigError, "transactional_id must be a non-empty String (got #{transactional_id.inspect})" unless
              transactional_id.is_a?(String) && !transactional_id.empty?
            transactional_id = transactional_id.dup.freeze
          end
          idempotent = resolve_idempotence(idempotent, retries, max_in_flight, acks_given, wire_acks, runtime.logger,
            transactional: !transactional_id.nil?)
          partitioner = options[:partitioner] || Partitioner::Default.new

          new(acks: wire_acks, idempotent: idempotent, transactional_id: transactional_id,
            transaction_timeout: transaction_timeout, linger: linger, max_batch_bytes: max_batch_bytes,
            max_message_bytes: max_message_bytes, max_buffered_records: max_buffered_records,
            max_buffered_bytes: max_buffered_bytes, max_request_bytes: max_request_bytes, retries: retries,
            delivery_timeout: delivery_timeout, request_timeout: request_timeout, compression: compression,
            partitioner: partitioner, max_in_flight: max_in_flight, partition_limit: idempotent ? max_in_flight : 1,
            retry_backoff: retry_backoff, retry_backoff_max: retry_backoff_max, retry_ambiguous: retry_ambiguous,
            max_block: max_block, metadata_wait: metadata_wait, runtime: runtime,
            backoff: Retry::Backoff.new(initial: retry_backoff, maximum: retry_backoff_max, random: runtime.random),
            owner_check_interval: owner_check_interval, value_serializer: value_serializer,
            key_serializer: key_serializer, metadata_max_idle: metadata_max_idle,
            partitioner_adaptive_partitioning: partitioner_adaptive_partitioning,
            partitioner_availability_timeout: partitioner_availability_timeout, partitioner_ignore_keys: partitioner_ignore_keys)
        end

        # Mirrors ProducerConfig of Apache Kafka 4.0.0. `idempotent: false` is never checked. Otherwise, in this
        # order: retries 0 and an acks other than :all disable idempotence when `idempotent:` was not given (one
        # info log line each) and raise ConfigError when it was true; then max_in_flight above 5 raises in both
        # cases, even if a conflict above already disabled idempotence. A default acks never conflicts.
        # With a transactional_id idempotence is implied (as in Java): the same checks apply but a conflict always
        # raises, and `idempotent: false` is refused.
        def self.resolve_idempotence(requested, retries, max_in_flight, acks_given, acks, logger, transactional: false)
          if transactional
            raise ConfigError, "idempotent: false cannot be combined with transactional_id (transactions need idempotence)" if requested == false
            requested = true
          end
          return false if requested == false
          disable = false
          unless retries.positive?
            raise ConfigError, "retries must be greater than 0 when using the idempotent producer" if requested
            logger.info(self, "Idempotence will be disabled because retries is set to 0")
            disable = true
          end
          if acks_given && acks != -1
            raise ConfigError, "acks must be :all in order to use the idempotent producer (got #{acks}); " \
              "pass idempotent: false to use it without idempotence" if requested
            logger.info(self, "Idempotence will be disabled because acks is set to #{acks}, not set to 'all'")
            disable = true
          end
          if max_in_flight > MAX_IDEMPOTENT_IN_FLIGHT
            raise ConfigError, "to use the idempotent producer, max_in_flight must be at most " \
              "#{MAX_IDEMPOTENT_IN_FLIGHT} (got #{max_in_flight}); lower it or pass idempotent: false"
          end
          !disable
        end
        private_class_method :resolve_idempotence
      end
    end
  end
end
