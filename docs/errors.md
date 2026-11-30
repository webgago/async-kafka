# Errors

Everything the library raises on its own descends from `Async::Kafka::Error`, including the `Protocol::Error` tree of the
codec. Read this guide when you decide what your code should rescue and what it should retry.

## Rescuing

```ruby
begin
  producer.produce_sync("orders", payload, timeout: 5)
rescue Async::Kafka::TimeoutError, Async::Kafka::ClosedError
  # give up or reconnect
rescue Async::Kafka::Error => error
  retry if error.transient?
  raise
rescue ArgumentError
  # a malformed topic, header or offset passed to a call (ConfigError is not an ArgumentError)
end
```

Two questions cover most handlers:

- `transient?` asks whether waiting and trying again could get past the error.
- `safe_to_resend?`, on `ConnectionError`, asks whether nothing of the request reached the broker.

## The class tree

```text
Async::Kafka::Error
 |- ConfigError                    bad options, raised from constructors (not an ArgumentError)
 |- ClosedError                    ProducerClosedError, ConsumerClosedError
 |- ConnectionError                transient; ConnectFailedError, RequestTimeoutError, ConnectionClosedError, ...
 |- NoBrokerAvailableError         transient: no bootstrap or known broker could be reached
 |- AuthenticationError, TlsError  never transient: the same credentials or certificate will fail again
 |- KafkaError                     one Errors::* class per broker error code (retriable ones are transient)
 |   `- OffsetOutOfRangeError      (auto_offset_reset: :none)
 |       `- LogTruncationError     (auto_offset_reset: :none; the log was truncated below the position, KIP-320)
 |- StateError                     NotAssignedError, an operation not allowed in the consumer's current mode
 |- FetchError                     RecordDecodeError, RecordTooLargeError: one partition's records are unusable
 |- CommitFailedError, NoOffsetError, ReactorRequiredError
 |- MessageTooLargeError, BufferFullError, ProducerFatalError, ConsumerFatalError
 |   `- ProducerFencedError        a newer producer took over the transactional_id
 |- TransactionAbortableError      the transaction must be aborted; TransactionAbortedError: a record discarded by an abort
 |- WaitTimeoutError, DeliveryTimeoutError    (and RequestTimeoutError above)
 `- Protocol::Error                DecodeError, EncodeError, UnsupportedVersionError, ...
```

## Timeouts

`Async::Kafka::TimeoutError` is a module. `WaitTimeoutError`, `DeliveryTimeoutError` and `RequestTimeoutError` include it,
so `rescue Async::Kafka::TimeoutError` catches all three. It is a module because `RequestTimeoutError` has to stay a
`ConnectionError`.

## Broker error codes

Every broker error code has an `Errors::*` class, and the codes have names too:
`Async::Kafka::Errors::Code::NOT_COORDINATOR` is 16.

## Where errors surface

A protocol error, such as a record that cannot be encoded or a garbled response, fails only the batch or the partition it
belongs to. The producer and the consumer keep running.

See the [Producer](producer.md#things-to-know), [Consumer](consumer.md#errors-from-poll) and
[Security](SECURITY.md) guides for the errors each of them raises.
