# frozen_string_literal: true

require_relative "error"
require_relative "errors/codes"
require_relative "protocol/errors"

module Async
  module Kafka
    # An error code returned by a broker. Concrete classes live in Errors (one per code).
    class KafkaError < Error
      attr_reader :code, :error_name, :context

      def initialize(code, name, message, context = nil, retriable: false)
        @code = code
        @error_name = name
        @context = context
        @retriable = retriable
        text = "#{name} (#{code}): #{message}"
        text = "#{context}: #{text}" if context
        super(text)
      end

      def retriable? = @retriable
    end

    # Transport-level failure on one broker connection.
    #
    # `request_sent?` tells whether bytes of the request may have reached the broker. A dial error
    # (nothing sent) is always safe to resend (`safe_to_resend?`); after a send the request may have been
    # applied, so `safe_to_resend?` and `retriable?` are false and `maybe_delivered?` is true.
    # The coordinator lookup (idempotent) retries those too. The failure itself is always `transient?`: another
    # attempt (a new connection, another broker) may well succeed.
    class ConnectionError < Error
      attr_reader :host, :port

      def initialize(message = nil, host: nil, port: nil, request_sent: true)
        @host = host
        @port = port
        @request_sent = request_sent
        super(message)
      end

      def request_sent? = @request_sent
      # Nothing of the request reached the broker, so sending it again cannot apply it twice.
      def safe_to_resend? = !@request_sent
      def retriable? = safe_to_resend?
      def transient? = true
      def maybe_delivered? = @request_sent

      # A copy of this error carrying its own `request_sent?` verdict. Used when one failure is fanned out to
      # several requests whose write state differs.
      def with_request_sent(flag)
        copy = dup
        copy.instance_variable_set(:@request_sent, flag ? true : false)
        copy
      end
    end

    # TCP connect (or the socket factory) failed: refused, unreachable, DNS failure, ...
    class ConnectFailedError < ConnectionError
      def initialize(message = nil, **) = super(message, request_sent: false, **)
    end

    class ConnectTimeoutError < ConnectFailedError; end

    # Raised for a request on a connection that is closed (or was closed while the request waited).
    class ConnectionClosedError < ConnectionError; end

    # Marker for every timeout this library raises, so one `rescue Async::Kafka::TimeoutError` catches them all:
    # WaitTimeoutError, DeliveryTimeoutError and RequestTimeoutError. A module, not a class, because
    # RequestTimeoutError has to stay a ConnectionError.
    module TimeoutError; end

    # The response deadline passed. The connection is closed and every request in flight on it fails.
    class RequestTimeoutError < ConnectionError
      include TimeoutError
    end

    # A response carried a correlation id that matches no request in flight. Fatal for the connection.
    class UnexpectedCorrelationIdError < ConnectionError; end

    # A response frame is larger than the configured limit. Fatal for the connection.
    class FrameTooLargeError < ConnectionError; end

    # No bootstrap or known broker could be reached. `failures` is [[address, error], ...].
    class NoBrokerAvailableError < Error
      attr_reader :failures

      def initialize(failures)
        @failures = failures
        detail = failures.map {|address, error| "#{address} (#{error.class}: #{error.message})"}.join("; ")
        super("no broker available: #{detail.empty? ? "no candidate addresses" : detail}")
      end

      def retriable? = true
    end

    # --- Security errors ---

    # SASL authentication failed or could not be attempted (wrong credentials, mechanism not enabled on the broker,
    # a broker that rejected a re-authentication, an unusable token). Never retriable: repeating the same
    # credentials cannot succeed. Carries the mechanism and broker address, never the secret.
    class AuthenticationError < Error
      attr_reader :mechanism, :host, :port, :code, :server_message

      def initialize(message = nil, mechanism: nil, host: nil, port: nil, code: nil, server_message: nil)
        @mechanism = mechanism
        @host = host
        @port = port
        @code = code
        @server_message = server_message
        super(message)
      end
    end

    # The TLS handshake failed in a way a retry cannot fix: untrusted or expired certificate, host name mismatch,
    # no common protocol version, a rejected client certificate. Not a ConnectionError, so the producer and
    # consumer surface it instead of retrying forever.
    class TlsError < Error
      attr_reader :host, :port

      def initialize(message = nil, host: nil, port: nil)
        @host = host
        @port = port
        super(message)
      end
    end

    # Positive evidence that the listener and the client disagree about TLS: the plaintext client got bytes that
    # look like a TLS record, the TLS handshake failed in a way only a non-TLS peer produces ("wrong version
    # number", an HTTP answer), or the same address closed before the first response on several fresh connections
    # in a row (see Connection::EarlyCloseTracker). A single close before the first response is NOT this error: a
    # restarting broker or a flapping proxy does that too, so it is a plain, retriable ConnectionClosedError with
    # a hint. A configuration mistake is the same on every attempt: not retriable, not transient (fail fast).
    class SecurityProtocolMismatchError < ConnectionError
      def initialize(message = nil, **) = super(message, request_sent: false, **)
      def retriable? = false
      def transient? = false
    end

    # Version negotiation found no version both sides support (or the broker lacks the API), or a message was
    # asked for a version outside its range. One class for both: it is Protocol::UnsupportedVersionError.
    UnsupportedVersionError = Protocol::UnsupportedVersionError

    # --- Producer errors (client side; broker rejections are Errors::* KafkaErrors) ---

    # Conflicting or invalid settings of the producer, consumer, processor or security options. Raised from the
    # constructor, never later. It is not an ArgumentError (that class cannot be mixed in), so `rescue
    # Async::Kafka::Error` catches it but `rescue ArgumentError` does not. Per-call bad arguments (a malformed
    # topic name, header or offset) stay plain ArgumentErrors.
    class ConfigError < Error; end

    # The producer was used outside an Async reactor.
    class ReactorRequiredError < Error; end

    # A record cannot fit the configured limits (client-side check; the broker's own MESSAGE_TOO_LARGE is
    # Errors::MessageTooLarge).
    class MessageTooLargeError < Error; end

    # `produce` waited `max_block` seconds for buffer space.
    class BufferFullError < Error; end

    # A blocking wait (DeliveryHandle#wait, Producer#flush) ran out of time. The records are not cancelled.
    class WaitTimeoutError < Error
      include TimeoutError
    end

    # Something was used (or waited for) after the producer or the consumer was closed. Parent of
    # ProducerClosedError and ConsumerClosedError.
    class ClosedError < Error; end

    # The producer was closed (or its reactor stopped) before the record was delivered.
    class ProducerClosedError < ClosedError; end

    # The producer hit an error it cannot recover from (or an internal failure); every pending record fails
    # with it and the producer refuses new records. `cause` holds the original error.
    class ProducerFatalError < Error; end

    # The producer's transactional id is used by a newer producer (PRODUCER_FENCED, or INVALID_PRODUCER_EPOCH when an
    # older epoch is used): this producer can never write transactionally again and must be closed. A ProducerFatalError;
    # `cause` holds the broker's error.
    class ProducerFencedError < ProducerFatalError; end

    # An error that ends the current transaction but not the producer: `abort_transaction` (or the `transaction` block,
    # which does it) clears it and the producer can begin another transaction. `cause` holds the original error (a
    # failed delivery, a broker answer, ...); a commit that would lose records raises this instead of committing.
    class TransactionAbortableError < Error; end

    # The error of the delivery handles of records that were still buffered (not sent yet) when their transaction was
    # aborted.
    class TransactionAbortedError < Error; end

    # delivery_timeout passed before the record was acknowledged. `last_error` is the last retriable error
    # seen for the batch (nil if it never got that far).
    class DeliveryTimeoutError < Error
      include TimeoutError

      attr_reader :last_error

      def initialize(message = nil, last_error: nil)
        @last_error = last_error
        super(message)
      end
    end

    # --- Consumer errors ---

    # The consumer was closed (or its reactor stopped); raised by poll and friends.
    class ConsumerClosedError < ClosedError; end

    # The consumer hit an internal failure it cannot recover from; `cause` holds the original error.
    class ConsumerFatalError < Error; end

    # An operation that is not allowed in the consumer's current mode: `assign` on a subscribed consumer, `subscribe`
    # on one with manual assignment, ...
    class StateError < Error; end

    # A partition was named that is not assigned to this consumer (`seek`, `pause`, `position`, ... on a partition
    # that was never assigned, or that a rebalance took away).
    class NotAssignedError < StateError
      attr_reader :topic, :partition

      def initialize(topic, partition)
        @topic = topic
        @partition = partition
        super("partition #{topic}-#{partition} is not assigned to this consumer")
      end
    end

    # An offset commit was refused because the member is no longer part of the group generation it joined (the
    # group rebalanced, the session expired, or the static instance id was taken over), or it is not a member
    # right now. The records returned by earlier polls may be (or will be) processed again by the member that gets
    # their partitions. `code` is the broker's error code when there was one.
    class CommitFailedError < Error
      attr_reader :group_id, :member_id, :generation, :code

      def initialize(message, group_id: nil, member_id: nil, generation: nil, code: nil)
        @group_id = group_id
        @member_id = member_id
        @generation = generation
        @code = code
        super(message)
      end
    end

    # A partition has no position (nothing was assigned with an offset or sought to) and
    # auto_offset_reset is :none.
    class NoOffsetError < Error
      attr_reader :topic, :partition

      def initialize(topic, partition)
        @topic = topic
        @partition = partition
        super("no offset for #{topic}-#{partition}: seek to an offset, or set auto_offset_reset to :earliest or :latest")
      end
    end

    # Raised from the consumer when the records of one partition cannot be used. The partition stops being
    # fetched until the application seeks it somewhere else; other partitions are not affected.
    class FetchError < Error
      attr_reader :topic, :partition, :offset

      def initialize(message, topic:, partition:, offset:)
        @topic = topic
        @partition = partition
        @offset = offset
        super("#{topic}-#{partition} at offset #{offset}: #{message}")
      end
    end

    # A fetched batch is corrupt, uses an unregistered compression codec, or is otherwise undecodable.
    # `cause` holds the codec error.
    class RecordDecodeError < FetchError; end

    # A `key_deserializer:` / `value_deserializer:` raised for a record (`cause` is its error). `record` is the
    # undeserialized record (`raw_value` / `raw_key` hold the bytes), `field` is :key or :value. `Consumer#poll`
    # raises it without consuming the record (see Consumer); a Processor passes it to `on_error`.
    class DeserializationError < Error
      attr_reader :record, :field, :topic, :partition, :offset

      def initialize(message, record:, field:)
        @record = record
        @field = field
        @topic = record.topic
        @partition = record.partition
        @offset = record.offset
        super("#{topic}-#{partition} at offset #{offset}: #{message}")
      end
    end

    # A single record batch is larger than the largest fetch size the consumer is willing to use.
    class RecordTooLargeError < FetchError; end

    # Table of all Kafka protocol error codes (generated, see tasks/kafka_errors.rake) and one KafkaError
    # subclass per code, e.g. Errors::LeaderNotAvailable.
    module Errors
      Entry = Data.define(:name, :code, :retriable, :message) do
        def retriable? = retriable
        def none? = code.zero?
      end

      ENTRIES = TABLE.map {|name, code, retriable, message| Entry.new(name, code, retriable, message)}.freeze
      BY_CODE = ENTRIES.to_h {|entry| [entry.code, entry]}.freeze
      BY_NAME = ENTRIES.to_h {|entry| [entry.name, entry]}.freeze

      CLASSES = {}
      ENTRIES.each do |entry|
        next if entry.none?
        klass = Class.new(KafkaError)
        const_set(entry.name.split("_").map(&:capitalize).join, klass)
        CLASSES[entry.code] = klass
      end
      CLASSES.freeze

      # An unknown code (newer broker) is reported as non-retriable.
      def self.for_code(code)
        BY_CODE.fetch(code) {Entry.new("UNKNOWN_ERROR_CODE_#{code}", code, false, "Unrecognised error code #{code}")}
      end

      def self.for_name(name) = BY_NAME.fetch(name)

      def self.exception_class(code) = CLASSES.fetch(code, KafkaError)

      def self.exception_for(code, context = nil)
        entry = for_code(code)
        exception_class(code).new(entry.code, entry.name, entry.message, context, retriable: entry.retriable?)
      end

      # Raises the exception for `code`; does nothing for 0 (NONE).
      def self.raise_for(code, context = nil)
        raise exception_for(code, context) unless code.zero?
      end
    end

    # OFFSET_OUT_OF_RANGE for a consumer with auto_offset_reset: :none (the partition waits for a seek).
    class OffsetOutOfRangeError < Errors::OffsetOutOfRange
      attr_reader :topic, :partition, :offset

      def initialize(topic:, partition:, offset:, detail: nil)
        @topic = topic
        @partition = partition
        @offset = offset
        entry = Errors.for_code(Errors::Code::OFFSET_OUT_OF_RANGE)
        super(entry.code, entry.name, "offset #{offset} is out of range for #{topic}-#{partition}#{detail && " (#{detail})"}",
          nil, retriable: false)
      end
    end

    # KIP-320: the log of a partition was truncated below the consumer's position (a leader change lost records the
    # consumer had already read) and `auto_offset_reset` is :none, so the consumer cannot move itself. `offset` is the
    # position, `divergent_offset` the first offset known to diverge (nil when the broker no longer knows the
    # position's epoch). The partition waits for a seek.
    class LogTruncationError < OffsetOutOfRangeError
      attr_reader :divergent_offset

      def initialize(topic:, partition:, offset:, divergent_offset: nil, detail: nil)
        @divergent_offset = divergent_offset
        super(topic: topic, partition: partition, offset: offset,
          detail: "the log was truncated#{divergent_offset && " to offset #{divergent_offset}"}#{detail && ", #{detail}"}")
      end
    end
  end
end
