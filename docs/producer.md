# Producer

The producer sends records to Kafka topics. It buffers them in memory, groups them into batches and sends the batches
from background fibers, so `produce` returns quickly. Read this guide when you write to topics.

Before you start, read [Getting started](getting-started.md): the producer needs a reactor, a running broker and a
topic that already exists.

## Sending a message

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Producer.open(bootstrap_servers: "localhost:9092") do |producer|
    report = producer.produce_sync("orders", "payload", key: "order-1", headers: {"trace" => "abc"})
    puts "stored at #{report.partition}@#{report.offset}"
  end
end
```

`Producer.open` yields a producer and closes it when the block ends, also when the block raises. With `Producer.new`
you call `close` yourself, in an `ensure`.

The signature is `produce(topic, value, key: nil, ...)`. The value is positional and the key is a keyword, so
`produce("orders", "k", "v")` raises `ArgumentError` on the extra argument.

Without `bootstrap_servers:` and `cluster:`, the producer reads `KAFKA_BOOTSTRAP_SERVERS`. See
[Getting started](getting-started.md#the-default-broker-list) for the details.

## Waiting for delivery

`produce` only appends the record to a bounded in-memory buffer and returns a `DeliveryHandle`. Calling `wait` on the
handle blocks your fiber until the record is acknowledged:

```ruby
handle = producer.produce("orders", "payload", key: "order-1")
report = handle.wait(timeout: 10)   # DeliveryReport(topic:, partition:, offset:, timestamp:), or it raises
```

`produce_sync` is `produce` followed by `wait`.

You can also pass a block to `produce`. The producer calls it with the handle when the record is delivered or failed:

```ruby
producer.produce("orders", "payload") do |handle|
  puts handle.succeeded? ? "delivered at #{handle.report.offset}" : "failed: #{handle.error.message}"
end
```

`DeliveryHandle#wait` and `CommitHandle#wait` both take `timeout:` as a keyword.

## Sending many

`produce_many(topic, records)` takes an Array of Hashes and returns the handles in order. Each Hash has `value:`
(required, may be nil), and optionally `key:`, `headers:`, `timestamp:` and `partition:`.

```ruby
handles = producer.produce_many("orders", [{value: "a", key: "k1"}, {value: "b", headers: {"h" => "1"}}])
reports = Async::Kafka::DeliveryHandle.wait_all(handles, timeout: 10)   # reports in order, or raises
producer.flush   # everything buffered so far is delivered or failed
```

`flush` does not raise for records that failed: look at their handles. It raises `WaitTimeoutError` after `timeout:`
seconds, and the records stay in flight.

`produce_many` validates everything that does not need the broker before it buffers the first record. A bad record
raises and names its index, and nothing is buffered. After that the records are buffered with the same backpressure as
`produce`.

`DeliveryHandle.wait_all(handles, timeout: nil)` waits for all handles within one shared timeout. It waits until every
handle has settled, then raises the error of the first failed one. If time runs out first, it raises `WaitTimeoutError`.

## Common options

| Option | Meaning |
|---|---|
| `acks:` | `:all` (default), `1` or `0`: how many replicas must acknowledge a write |
| `idempotent:` | `true` by default; see [Idempotence](#idempotence) |
| `linger:` | seconds a batch may wait for more records (default 0.01) |
| `compression:` | `:none` (default), `:gzip`, `:snappy`, `:lz4`, `:zstd` (each needs its gem, see [Compression](#compression)), or a codec you registered |

```ruby
Async::Kafka::Producer.open(bootstrap_servers: "localhost:9092", acks: :all, linger: 0.05,
  compression: :gzip) do |producer|
  # ...
end
```

[OPTIONS.md](OPTIONS.md#producer) lists every option with its default, unit and Java equivalent.

## Batching and compression

One sender fiber per broker puts the batches of all its partitions into one Produce request. A batch may wait up to
`linger` seconds for more records, and `max_batch_bytes` caps its size. If the broker still rejects a batch with
`MESSAGE_TOO_LARGE` (for example its `max.message.bytes` is lower than the batch), the producer splits the batch in half
and resends the halves, repeatedly if needed; the rejection does not use up `retries`. A single record that is too large
fails with the broker's error. A sender is stopped once its broker leads no partition and has no request in flight.

### Compression

`:gzip` is built in. `:snappy`, `:lz4` and `:zstd` are registered too, but each needs a gem that async-kafka does not
depend on. Add the one you use to your Gemfile:

| `compression:` | Gem | Notes |
|---|---|---|
| `:snappy` | `snappy` | written with the Xerial framing the Java client uses |
| `:lz4` | `extlz4` | standard LZ4 frame; needs the system `liblz4` library |
| `:zstd` | `zstd-ruby` | |

The gem is loaded the first time the codec is used. If it is missing, `Producer.open` raises `ConfigError` that names
the gem. To use another implementation, register it for the same id with `Async::Kafka::Compression.register` (see
[Internals](INTERNALS.md#record-batches)). These codecs were checked with unit tests and the Kafka source, not against a
real broker yet; see `docs/dev/BACKLOG.md` B-07 and B-44.

Without idempotence at most one request per partition is in flight. With idempotence up to `max_in_flight` (5)
are. A retried batch is resent byte for byte, with the same producer id, epoch and sequence, before any later batch.

## Partitioning

Keyed records go to `murmur2(key) % partition_count`, exactly like the default partitioner of the Java client
(`Partitioner::Murmur2`). Keyless records stick to one partition per batch, then rotate over the partitions that have
a leader.

You can change this with the `partitioner:` option:

- `Partitioner::RoundRobin`
- `Partitioner::Manual`
- any callable `(topic:, key:, value:, partition_count:, available_partitions:) -> Integer`

An explicit `partition:` on a record wins over the partitioner.

## Serializers

By default `value` and `key` must be Strings or nil. Anything else raises `ArgumentError`, and the message names the
serializer option.

`value_serializer:` and `key_serializer:` take a callable that turns your object into a String before that check:

```ruby
producer = Async::Kafka::Producer.new(bootstrap_servers: "localhost:9092",
  value_serializer: ->(value) {JSON.generate(value)}, key_serializer: :to_s.to_proc)
producer.produce_sync("orders", {id: 1, total: 9.5}, key: 1)
```

A nil value or key is not serialized, so a tombstone stays nil. An error from the serializer is raised as
`ArgumentError`, with the original error as `cause`.

## Idempotence

An idempotent producer acquires a producer id and numbers its batches, so retries cannot duplicate or reorder records
within a partition. It is on by default. It needs `acks: :all`, `retries` above 0 and `max_in_flight` of 5 or less.

The producer follows the rules of the Java client:

- If you do not pass `idempotent:`, an explicit `acks:` other than `:all`, or `retries: 0`, switches idempotence off.
  The producer logs one info line. Check the result with `producer.idempotent?`.
- With `idempotent: true`, the same settings raise `ConfigError`.
- `max_in_flight` above 5 raises `ConfigError` whenever idempotence is not explicitly `false`.

### Recovering from OUT_OF_ORDER_SEQUENCE_NUMBER

When the broker answers a batch with `OUT_OF_ORDER_SEQUENCE_NUMBER`, the producer first checks whether an earlier batch
of the same partition is still unacknowledged. If so, the batch only arrived too early and is retried unchanged. If not,
the broker's sequence state for the partition is lost and resending the same bytes could never succeed. The producer then
bumps its epoch (KIP-360), the same way it renews the producer id after `UNKNOWN_PRODUCER_ID`:

- Nothing new is sent until the requests in flight have ended. Then `InitProducerId` (v3 or later) is sent with the
  current producer id and epoch, and whatever the broker returns (a higher epoch, or a new id) is installed.
- Every partition restarts at sequence 0, and the batches still queued are resent in their old order. Other partitions
  lose no records and get none twice because of this.
- The batch that got the error is resent when no earlier attempt of it started to write it: the broker rejected it
  before appending anything. If an earlier attempt did start to write it, that attempt may have stored it, so the
  batch fails with the broker's error instead of being sent again and stored twice.
- Other queued batches follow the rule of every producer id renewal: a batch whose earlier attempt has an unknown
  outcome can be stored a second time.
- A broker that only speaks `InitProducerId` v0 to v2 cannot bump an epoch, so the producer asks for a new producer id.
- After five renewals in a row without an acknowledged batch the producer fails with `ProducerFatalError`.

## Buffer and backpressure

`produce` waits when `max_buffered_records` or `max_buffered_bytes` is reached. Only the calling fiber waits, never the
reactor. Pass `max_block:` to turn the wait into a `BufferFullError`.

A record larger than `max_buffered_bytes` or `max_message_bytes` raises `MessageTooLargeError`. A timestamp outside
0..2**63-1 raises `ArgumentError`, and so does a header key that cannot be converted to UTF-8.

## Closing

`close` flushes the buffer, stops the producer's fibers and closes its connections. It is idempotent.

`close(flush: false)`, or a stopped reactor, fails everything that is pending with `ProducerClosedError`. A handle
always settles, one way or the other. The producer's fibers are transient children of the task that created it.

If the creating task is stopped or ends without `close`, the producer notices within `owner_check_interval` seconds
(default 1), shuts down its fibers and sockets and fails what is pending with `ProducerClosedError`.
[Consumer groups](consumer-groups.md#abrupt-death) explains why.

## Things to know

### Callbacks

A block given to `produce` runs in its own fiber, so it may call `close`. All callbacks run one after another on one
fiber, so keep them short.

The buffer room of a record stays reserved until its callback has been taken off the queue. A slow callback therefore
makes `produce` wait, or raise `BufferFullError` with `max_block:`, instead of letting the queue grow without limit.
A callback that itself calls `produce` should pass `max_block:`. Otherwise it can wait for room that only the callback
fiber can free.

### Unknown topics

Topics are not auto-created. Producing to an unknown topic waits up to `metadata_wait` seconds (default 60) for the
topic to appear. The metadata request itself counts against that time, and the first attempt always runs.

Then `produce` raises `Errors::UnknownTopicOrPartition`, or `RequestTimeoutError` if the brokers did not answer in
time. Create topics with the [Admin](admin.md) class.

### Retries

Retriable errors refresh the metadata, once for many concurrent failures, and retry with jittered backoff until
`delivery_timeout`. Then the records fail with `DeliveryTimeoutError`, which carries `last_error`.

### Leader changes

After an error that means the partition's leader moved (`NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE`,
`UNKNOWN_TOPIC_OR_PARTITION`, the epoch errors, ...) the batch is held until the metadata refresh it asked for has
completed, and is then sent to the leader of the new metadata. It is not resent to the old leader while the refresh is
still running, so a slow refresh does not use up `retries`. A held batch still ends at `delivery_timeout`. If the refresh
itself fails, the batch is retried after its backoff and asks again, as before.

When the broker answers `NOT_LEADER_OR_FOLLOWER` to a Produce v10+ request (KIP-951) it also names the new leader and its
epoch, and the endpoints of brokers the client may not know. If that epoch is newer than the cached one, the producer
updates its cached leader at once and resends to the new leader without a Metadata request. An older or equal epoch, or a
leader it cannot reach, is ignored and the normal refresh runs. Adaptive partitioning is not implemented.

The limit holds for a batch in flight too. Its request is abandoned when the batch's budget is spent. That closes the
connection, as a request timeout does, and leaves the outcome of the batch unknown. An idempotent producer then renews
its producer id.

Non-retriable errors fail only the records of that batch, with the matching `Async::Kafka::Errors::*` class. See
[Errors](errors.md).

### Requests with an unknown outcome

Sometimes the connection breaks after a request was sent, and you cannot tell whether the broker stored it.

- With idempotence the request is resent, and the broker's duplicate detection keeps exactly-once per partition.
- Without idempotence, `retry_ambiguous: true` (the default) retries. A record can then be stored twice: at least once.
- Without idempotence, `retry_ambiguous: false` fails those records with the `ConnectionError`: at most once.

Two broker answers that come after the batch may already have been appended also count as ambiguous:
`NOT_ENOUGH_REPLICAS_AFTER_APPEND` (20) and `REQUEST_TIMED_OUT` (7). With `retry_ambiguous: false` and no
idempotence they fail the records instead of resending. Java retries them whenever `retries > 0`, so this is a
deliberately stricter at-most-once mode. Errors rejected before the append, such as `NOT_ENOUGH_REPLICAS` (19), are
still retried.

A `DUPLICATE_SEQUENCE_NUMBER` answer counts as success. Its offset is -1 when the broker does not say where the batch is.
With `acks: 0` the broker sends no response, so records complete as soon as they are written, with offset -1.

### A forgotten producer id

The broker can forget the producer id. The causes are `UNKNOWN_PRODUCER_ID`, `INVALID_PRODUCER_EPOCH`,
`PRODUCER_FENCED`, an unexplained `OUT_OF_ORDER_SEQUENCE_NUMBER`, or a batch that failed or timed out after it may have
reached the broker.

The producer then stops sending, waits for the requests in flight, obtains a new producer id with `InitProducerId`,
restarts every partition's sequence at 0 and resends the queued batches in their old order.

Per-partition order is kept. A record the broker had already stored under the old id can be delivered a second time.
After 5 resets in a row without an acknowledged batch the producer fails with `ProducerFatalError`.
