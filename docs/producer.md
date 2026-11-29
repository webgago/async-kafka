# Producer

A fiber-based producer with batching, Java-compatible partitioning, `acks`, retries and idempotence. It must be
created and used inside an Async reactor (`Sync { ... }`); outside one it raises `ReactorRequiredError`. Without
`bootstrap_servers:` and `cluster:` the producer (like the consumer and the processor) reads the servers from the
environment variable `KAFKA_BOOTSTRAP_SERVERS` (`host:port`, comma separated); `Cluster.new` does not.
`Producer.open` yields a producer and closes it when the block ends, also on an exception; with `Producer.new` you
call `close` yourself, in an `ensure`.

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Producer.open(
    bootstrap_servers: "localhost:9092",
    acks: :all,           # :all (default), 1 or 0
    idempotent: true,     # the default; needs acks: :all, retries > 0, max_in_flight <= 5
    linger: 0.01,         # seconds a batch may wait for more records
    compression: :gzip    # :none (default), :gzip, or a codec you registered
  ) do |producer|
    handle = producer.produce("orders", "payload", key: "order-1", headers: {"trace" => "abc"})
    report = handle.wait             # => DeliveryReport(topic:, partition:, offset:, timestamp:) or raises
    producer.produce_sync("orders", "another", key: "order-2")   # produce + wait
    handles = producer.produce_many("orders", [{value: "a", key: "k1"}, {value: "b", headers: {"h" => "1"}}])
    reports = Async::Kafka::DeliveryHandle.wait_all(handles, timeout: 10)   # reports in order, or raises
    producer.flush                   # everything buffered so far is delivered or failed
  end                                # close: flush, stop the fibers, close the connections (idempotent)
end
```

* The signature is `produce(topic, value, key: nil, ...)`: the value is positional and the key a keyword, unlike
  ruby-kafka, WaterDrop or the Java client (`produce("orders", "k", "v")` raises `ArgumentError` on the extra
  argument). `produce_many(topic, records)` takes Hashes with `value:` (required, may be nil), `key:`, `headers:`,
  `timestamp:`, `partition:` and returns the handles in order; everything that does not need the broker is
  validated before the first record is buffered (a bad record raises, naming its index, and nothing is
  buffered), then the records are buffered with the same backpressure as `produce`.
  `DeliveryHandle.wait_all(handles, timeout: nil)` waits for all handles within one shared timeout and returns the
  reports in order; it waits until every handle settled and then raises the error of the first failed one
  (`WaitTimeoutError` if time ran out first). `DeliveryHandle#wait` and `CommitHandle#wait` both take `timeout:` as a keyword.
* `produce` only appends to a bounded in-memory buffer; it waits (the calling fiber, never the reactor) while
  `max_buffered_records`/`max_buffered_bytes` are reached (`max_block:` turns that into `BufferFullError`).
  A record larger than `max_buffered_bytes` or `max_message_bytes` raises `MessageTooLargeError`; a timestamp
  outside 0..2**63-1 and a header key that cannot be converted to UTF-8 raise `ArgumentError`.
  Idempotence follows the Java client's rules: if `idempotent:` is not given, an explicit `acks:` other than `:all`
  or `retries: 0` switches it off (one info log line; check `producer.idempotent?`); with `idempotent: true`
  they raise `ConfigError`. `max_in_flight` above 5 raises `ConfigError` whenever idempotence is not
  explicitly `false`.
  A block given to `produce` is called with the handle when the record is delivered or failed (in its own
  fiber, so it may call `close`). Callbacks run one after another on one fiber, so keep them short: a record's
  buffer room stays reserved until its callback has been taken off the queue, so a slow callback makes `produce`
  wait (or raise `BufferFullError` with `max_block:`) instead of letting the queue grow without limit. A callback
  that itself calls `produce` should pass `max_block:`, otherwise it can wait for room that only the callback
  fiber can free.
* Partitioning: keyed records go to `murmur2(key) % partition_count` exactly like the Java client's default
  partitioner (`Partitioner::Murmur2`); keyless records stick to one partition per batch, then rotate over the
  partitions that have a leader. Also `Partitioner::RoundRobin`, `Partitioner::Manual`, any callable
  `(topic:, key:, value:, partition_count:, available_partitions:) -> Integer`, or an explicit `partition:`.
* One sender fiber per broker puts the batches of all its partitions into one Produce request. Without
  idempotence at most one request per partition is in flight; with it up to `max_in_flight` (5), and a retried
  batch is resent byte for byte (same producer id, epoch and sequence) before any later batch.
* Retriable errors refresh the metadata (once for many concurrent failures) and retry with jittered backoff
  until `delivery_timeout`, then the records fail with `DeliveryTimeoutError` (carrying `last_error`). The limit
  holds for a batch in flight too: its request is abandoned when the batch's budget is spent, which closes that
  connection like a request timeout does and leaves the batch's outcome unknown (an idempotent producer then
  renews its producer id).
  Non-retriable errors fail only the records of that batch, with the matching `Async::Kafka::Errors::*` class.
* A request whose outcome is unknown (the connection broke after it was sent): with idempotence it is resent
  and the broker's duplicate detection keeps exactly-once per partition; without it `retry_ambiguous: true`
  (default) retries, so a record can be stored twice (at least once), and `false` fails those records with the
  `ConnectionError` (at most once). The broker's answers that come after the batch may already have been
  appended, `NOT_ENOUGH_REPLICAS_AFTER_APPEND` (20) and `REQUEST_TIMED_OUT` (7), count as ambiguous too:
  with `retry_ambiguous: false` and no idempotence they fail the records instead of resending (Java retries
  them whenever `retries > 0`; this is a deliberately stricter at-most-once mode); errors rejected before the
  append (e.g. `NOT_ENOUGH_REPLICAS`, 19) are still retried. A `DUPLICATE_SEQUENCE_NUMBER` answer counts as success; its offset is -1
  when the broker does not say where the batch is. With `acks: 0` the broker sends no response, so records
  complete as soon as they are written, with offset -1.
* If the broker forgets the producer id (`UNKNOWN_PRODUCER_ID`, `INVALID_PRODUCER_EPOCH`, `PRODUCER_FENCED`, an
  unexplained `OUT_OF_ORDER_SEQUENCE_NUMBER`, or a batch that failed or timed out after it may have reached the
  broker) the producer stops sending, waits for the requests in flight, obtains a new producer id with
  `InitProducerId`, restarts every partition's sequence at 0 and resends the queued batches in their old order.
  Per-partition order is kept; a record the broker had already stored under the old id can be delivered a second
  time. After 5 resets in a row without an acknowledged batch the producer fails with `ProducerFatalError`.
* `close(flush: false)` (or a stopped reactor) fails what is pending with `ProducerClosedError`; a handle always
  settles. The producer's fibers are transient children of the task that created it.

**Serializers.** By default `value` and `key` must be Strings (or nil); anything else raises `ArgumentError` that
names the serializer option. `value_serializer:` and `key_serializer:` take a callable that turns your object into a
String before the check (nil is not serialized, so a tombstone stays nil; an error from the serializer is raised as
`ArgumentError`, with the original as `cause`):

```ruby
producer = Async::Kafka::Producer.new(bootstrap_servers: "localhost:9092",
  value_serializer: ->(value) {JSON.generate(value)}, key_serializer: :to_s.to_proc)
producer.produce_sync("orders", {id: 1, total: 9.5}, key: 1)
```

Topics are not auto-created: producing to an unknown topic waits up to `metadata_wait` seconds (default 60) for
it to appear (the metadata request itself counts against that time; the first attempt always runs), then raises
`Errors::UnknownTopicOrPartition`, or `RequestTimeoutError` if the brokers did not answer in time.
