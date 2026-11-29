# Errors

Everything the library raises on its own descends from `Async::Kafka::Error`, the codec's `Protocol::Error`
tree included. Two questions cover most handlers: `transient?` (could waiting and trying again get past it?) and,
for `ConnectionError`, `safe_to_resend?` (did nothing of the request reach the broker?).

```text
Async::Kafka::Error
 |- ConfigError                    bad options, raised from constructors (not an ArgumentError)
 |- ClosedError                    ProducerClosedError, ConsumerClosedError
 |- ConnectionError                transient; ConnectFailedError, RequestTimeoutError, ConnectionClosedError, ...
 |- NoBrokerAvailableError         transient: no bootstrap or known broker could be reached
 |- AuthenticationError, TlsError  never transient: the same credentials or certificate will fail again
 |- KafkaError                     one Errors::* class per broker error code (retriable ones are transient)
 |   `- OffsetOutOfRangeError      (auto_offset_reset: :none)
 |- StateError                     NotAssignedError, an operation not allowed in the consumer's current mode
 |- FetchError                     RecordDecodeError, RecordTooLargeError: one partition's records are unusable
 |- CommitFailedError, NoOffsetError, ReactorRequiredError
 |- MessageTooLargeError, BufferFullError, ProducerFatalError, ConsumerFatalError
 |- WaitTimeoutError, DeliveryTimeoutError    (and RequestTimeoutError above)
 `- Protocol::Error                DecodeError, EncodeError, UnsupportedVersionError, ...
```

`Async::Kafka::TimeoutError` is a module included by `WaitTimeoutError`, `DeliveryTimeoutError` and
`RequestTimeoutError` (a module, because `RequestTimeoutError` has to stay a `ConnectionError`), so
`rescue Async::Kafka::TimeoutError` catches all three. Broker error codes also have names:
`Async::Kafka::Errors::Code::NOT_COORDINATOR` is 16.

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

A protocol error (a record that cannot be encoded, a garbled response) fails only the batch or the partition it
belongs to; the producer and consumer keep running.
