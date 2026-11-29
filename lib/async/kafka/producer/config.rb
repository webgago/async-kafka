# frozen_string_literal: true

require_relative "../errors"
require_relative "../retry"
require_relative "../partitioner"

module Async
  module Kafka
    class Producer
      INT32_MAX = 0x7fff_ffff
      ACKS = {all: -1, "all" => -1, -1 => -1, 1 => 1, 0 => 0}.freeze
      MAX_IDEMPOTENT_IN_FLIGHT = 5
      # Default of `acks:`, so an explicit `acks: :all` and an omitted one can be told apart.
      ACKS_UNSET = Object.new.freeze

      # The validated, frozen settings of a Producer. `Config.build` takes the keywords of `Producer.new` (the
      # ones that are not the cluster's), checks them and resolves the derived values: acks as its wire value,
      # `idempotent` as a boolean (see `resolve_idempotence`), `max_message_bytes`, `partition_limit`, the
      # retry `backoff` and the `partitioner`. Every problem is a ConfigError.
      Config = Data.define(:acks, :idempotent, :linger, :max_batch_bytes, :max_message_bytes, :max_buffered_records,
        :max_buffered_bytes, :max_request_bytes, :retries, :delivery_timeout, :request_timeout, :compression,
        :partitioner, :max_in_flight, :partition_limit, :retry_backoff, :retry_backoff_max, :retry_ambiguous,
        :max_block, :metadata_wait, :clock, :random, :backoff, :owner_check_interval, :value_serializer,
        :key_serializer) do
        # The `Producer.new` keywords, validated in this order (the first problem is the one reported).
        def self.build(acks:, idempotent:, linger:, max_batch_bytes:, max_message_bytes:, max_buffered_records:,
          max_buffered_bytes:, max_request_bytes:, retries:, delivery_timeout:, request_timeout:, compression:,
          partitioner:, max_in_flight:, retry_backoff:, retry_backoff_max:, retry_ambiguous:, max_block:,
          metadata_wait:, clock:, random:, owner_check_interval:, value_serializer:, key_serializer:, logger:)
          {value_serializer: value_serializer, key_serializer: key_serializer}.each do |name, callable|
            raise ConfigError, "#{name} must respond to #call (got #{callable.inspect})" unless callable.nil? || callable.respond_to?(:call)
          end
          acks_given = !ACKS_UNSET.equal?(acks)
          acks = :all unless acks_given
          wire_acks = ACKS.fetch(acks) {raise ConfigError, "acks must be :all, 1 or 0 (got #{acks.inspect})"}
          positive!(:linger, linger, allow_zero: true)
          positive!(:max_batch_bytes, max_batch_bytes)
          positive!(:max_buffered_records, max_buffered_records)
          positive!(:max_buffered_bytes, max_buffered_bytes)
          positive!(:max_request_bytes, max_request_bytes)
          positive!(:delivery_timeout, delivery_timeout)
          positive!(:request_timeout, request_timeout)
          positive!(:max_in_flight, max_in_flight)
          positive!(:retry_backoff, retry_backoff)
          positive!(:retry_backoff_max, retry_backoff_max)
          positive!(:metadata_wait, metadata_wait, allow_zero: true)
          unless owner_check_interval.is_a?(Numeric) && owner_check_interval.positive?
            raise ConfigError, "owner_check_interval must be a positive number (got #{owner_check_interval.inspect})"
          end
          positive!(:retries, retries, allow_zero: true)
          positive!(:max_block, max_block, allow_zero: true) unless max_block.nil?
          max_message_bytes ||= max_batch_bytes
          positive!(:max_message_bytes, max_message_bytes)
          if delivery_timeout < linger + request_timeout
            raise ConfigError, "delivery_timeout (#{delivery_timeout}) must be at least linger + request_timeout " \
              "(#{linger + request_timeout})"
          end
          begin
            Compression.default.id_for(compression)
          rescue ArgumentError, KeyError, Protocol::Error => e
            raise ConfigError, "unknown compression #{compression.inspect}: #{e.message}"
          end
          idempotent = resolve_idempotence(idempotent, retries, max_in_flight, acks_given, wire_acks, logger)
          partitioner ||= Partitioner::Default.new
          raise ConfigError, "partitioner must respond to call" unless partitioner.respond_to?(:call)

          new(acks: wire_acks, idempotent: idempotent, linger: linger, max_batch_bytes: max_batch_bytes,
            max_message_bytes: max_message_bytes, max_buffered_records: max_buffered_records,
            max_buffered_bytes: max_buffered_bytes, max_request_bytes: max_request_bytes, retries: retries,
            delivery_timeout: delivery_timeout, request_timeout: request_timeout, compression: compression,
            partitioner: partitioner, max_in_flight: max_in_flight, partition_limit: idempotent ? max_in_flight : 1,
            retry_backoff: retry_backoff, retry_backoff_max: retry_backoff_max, retry_ambiguous: retry_ambiguous,
            max_block: max_block, metadata_wait: metadata_wait, clock: clock, random: random,
            backoff: Retry::Backoff.new(initial: retry_backoff, maximum: retry_backoff_max, random: random),
            owner_check_interval: owner_check_interval, value_serializer: value_serializer,
            key_serializer: key_serializer)
        end

        def self.positive!(name, value, allow_zero: false)
          ok = value.is_a?(Numeric) && (allow_zero ? value >= 0 : value.positive?)
          raise ConfigError, "#{name} must be #{allow_zero ? "zero or " : ""}a positive number (got #{value.inspect})" unless ok
        end
        private_class_method :positive!

        # Mirrors ProducerConfig of Apache Kafka 4.0.0. `idempotent: false` is never checked. Otherwise, in this
        # order: retries 0 and an acks other than :all disable idempotence when `idempotent:` was not given (one
        # info log line each) and raise ConfigError when it was true; then max_in_flight above 5 raises in both
        # cases, even if a conflict above already disabled idempotence. A default acks never conflicts.
        def self.resolve_idempotence(requested, retries, max_in_flight, acks_given, acks, logger)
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
