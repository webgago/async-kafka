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
| `transactional_id:` | makes the producer transactional; see [Transactions](#transactions) |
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
[Internals](INTERNALS.md#record-batches)). These codecs were checked against a real Kafka 4.0.0 broker and the Java tools, in both
directions (B-07, B-44 in `docs/dev/BACKLOG.md`).

Without idempotence at most one request per partition is in flight. With idempotence up to `max_in_flight` (5)
are. A retried batch is resent byte for byte, with the same producer id, epoch and sequence, before any later batch.

## Partitioning

Keyed records go to `murmur2(key) % partition_count`, exactly like the default partitioner of the Java client
(`Partitioner::Murmur2`). Keyless records stick to one partition per batch, then move on to another partition that has
a leader.

### Adaptive partitioning (KIP-794)

Like the Java client (`partitioner.adaptive.partitioning.enable`, default true), the built-in partitioner picks the next
partition for keyless records with the load in mind. Once the producer has a queue for every partition of the topic and
the queues are not all equally long, it draws the next partition at random, weighted by the number of batches queued
for each partition (the Java client counts batches, not bytes): `largest queue + 1 - this queue`, so an empty queue is
the likeliest and a long one (a slow broker) gets fewer records. With equal queues it keeps rotating over the partitions.
Keyed records, a custom `partitioner:` and the partition a batch is still filling are not affected.

- `partitioner_adaptive_partitioning: false` goes back to rotating evenly.
- `partitioner_availability_timeout:` (seconds, Java `partitioner.availability.timeout.ms`, default 0 = off): a broker that
  has taken no batch for that long while sealed batches wait for it is left out of the draw until it takes one. Needs
  adaptive partitioning, as in Java.
- `partitioner_ignore_keys: true` (Java `partitioner.ignore.keys`) treats every record as keyless; the key is still sent.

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

## Transactions

A producer with a `transactional_id:` writes to several partitions and topics atomically: the records of a transaction
become visible to `isolation_level: :read_committed` consumers all at once when it commits, and never when it aborts.
This is the Java client's transactional producer, speaking transaction protocol v2 when the broker has it and v1 otherwise (see [Transaction protocol](#transaction-protocol)). It implies idempotence, so `idempotent: false`,
`acks:` other than `:all`, `retries: 0` and `max_in_flight` above 5 raise `ConfigError`.

```ruby
producer = Async::Kafka::Producer.new(bootstrap_servers: "localhost:9092", transactional_id: "orders-1")
producer.init_transactions               # optional; begin_transaction calls it when needed

producer.transaction do                  # commit when the block returns, abort when it raises
  producer.produce("orders", "o-1", key: "1")
  producer.produce("audit", "created o-1")
end
```

Or step by step: `begin_transaction`, `commit_transaction`, `abort_transaction`. Every record has to be produced inside a
transaction: `produce` outside one raises `StateError`. `transaction_state` tells where the producer is
(`:uninitialized`, `:initializing`, `:ready`, `:in_transaction`, `:committing`, `:aborting`, `:abortable_error`,
`:fatal_error`).

- **`init_transactions`** asks the transaction coordinator (found with FindCoordinator, key type 1) for a producer id. That
  fences every older producer with the same `transactional_id` and aborts the transaction it left open. Give every
  producer instance its own stable id; two live producers with one id fence each other.
- **Partitions** are registered with the coordinator before the first record is sent to them: in protocol v1 with
  AddPartitionsToTxn (one batched request for all the partitions that records went to, in the background; `produce` does
  not wait for it), in protocol v2 by the Produce request itself.
- **`commit_transaction`** flushes the buffer, waits for every record, then ends the transaction (EndTxn). If a record
  failed it raises `TransactionAbortableError` and commits nothing. A transaction that wrote nothing sends no EndTxn.
- **`abort_transaction`** fails the records that were not sent yet with `TransactionAbortedError`, waits for the ones in
  flight and ends the transaction. In protocol v1, when the sequence numbers of the producer are unclear afterwards (an
  unknown outcome, a forgotten producer id) it bumps the producer epoch with a new InitProducerId (KIP-360); in protocol v2
  every EndTxn bumps the epoch anyway.
- **`timeout:`** on `init_transactions`, `commit_transaction`, `abort_transaction` and `send_offsets_to_transaction` bounds
  the call (seconds, default none). `WaitTimeoutError` leaves the state as it was (`:initializing`, `:committing`,
  `:aborting`): call again to finish. `CONCURRENT_TRANSACTIONS`, a moved coordinator and the other retriable answers are
  retried inside the call.
- **`transaction_timeout:`** (default 60 s, Java `transaction.timeout.ms`) is how long the coordinator waits before it
  aborts a transaction that was neither committed nor aborted. The broker's `transaction.max.timeout.ms` caps it
  (a larger value fails `init_transactions` with `INVALID_TRANSACTION_TIMEOUT`).
- **`close`** does not flush an open transaction and never commits it; the coordinator aborts it after
  `transaction_timeout`. Commit or abort first.

### Errors

| Error | Meaning | What to do |
|---|---|---|
| `ProducerFencedError` (a `ProducerFatalError`) | another producer with the same `transactional_id` started (`PRODUCER_FENCED`, `INVALID_PRODUCER_EPOCH`) | close this producer; it cannot write again |
| `ProducerFatalError` | an authorization failure of the transactional id or cluster, `INVALID_TRANSACTION_TIMEOUT`, or any answer the protocol does not allow | close the producer |
| `TransactionAbortableError` | a record of the transaction failed (delivery timeout, topic authorization, a forgotten producer id, ...), or the group coordinator refused the offsets | `abort_transaction`, then begin a new transaction; `cause` is the original error |
| `StateError` | the call does not fit the state: `produce` outside a transaction, `begin_transaction` inside one, ... | fix the calling code |

`producer.transaction { ... }` aborts for you when the block (or the commit) raises, and raises the original error again.

### Read-process-write

`send_offsets_to_transaction(offsets, group_metadata)` adds the consumed positions of a consumer group to the open
transaction (AddOffsetsToTxn to the transaction coordinator, then TxnOffsetCommit to the group coordinator). They are
committed with the records and become visible only if the transaction commits, so a consume-transform-produce loop can
be exactly-once between topics:

```ruby
consumer = Async::Kafka::Consumer.new(bootstrap_servers: servers, group_id: "etl", enable_auto_commit: false,
  isolation_level: :read_committed)
consumer.subscribe(["in"])

loop do
  records = consumer.poll(timeout: 1.0)
  next if records.empty?
  producer.transaction do
    records.each {|record| producer.produce("out", transform(record.value), key: record.key)}
    offsets = records.group_by(&:topic_partition).transform_values {|rs| rs.last.offset + 1}
    producer.send_offsets_to_transaction(offsets, consumer.group_metadata)
  end
end
```

`offsets` maps a `TopicPartition` (or `["topic", partition]`) to the offset of the next record to read, as for
`Consumer#commit`. `consumer.group_metadata` is a snapshot of the member (group id, generation, member id, static
instance id); take it right before the call. If a rebalance moved the generation meanwhile the group coordinator refuses the offsets and the transaction becomes
abortable: `producer.transaction` aborts it and raises. The consumer's position has moved past the discarded records, so
after an abort seek each assigned partition back to its committed offset (`consumer.committed`, `consumer.seek`) before
polling again, as in Java; the loop above leaves that out for brevity.

### Transaction protocol

`init_transactions` picks the protocol, once per producer: **v2** (KIP-890 part 2) when the cluster finalized the feature
`transaction.version` at 2 or higher (reported in ApiVersions) and the transaction coordinator offers EndTxn v5 and
TxnOffsetCommit v5; **v1** otherwise, which every broker from 0.11 on speaks. A broker that reports no features, or
`transaction.version` 0 or 1, gets v1 unchanged. Kafka 4.0.0 finalizes `transaction.version=2` for a cluster formatted with
the defaults (the `apache/kafka:4.0.0` image does; `kafka-features.sh describe` shows `transaction.version` at level 2).

| | v1 | v2 |
|---|---|---|
| partitions | AddPartitionsToTxn, then Produce v11 | none: Produce v12 adds the partition at the broker |
| offsets | AddOffsetsToTxn, then TxnOffsetCommit v4 | TxnOffsetCommit v5 only |
| end | EndTxn v4 | EndTxn v5: the epoch is bumped by every EndTxn and the answer carries the new producer id and epoch |
| after an abort that lost sequence state | InitProducerId with the old id and epoch (KIP-360) | nothing extra: the EndTxn bump covers it |

In v2 the producer's epoch therefore grows by one per transaction that wrote something (a transaction that wrote nothing
sends no EndTxn), the sequence numbers start again at 0 in each transaction, and a new producer id arrives when the epoch
runs out. Fencing works as before (`ProducerFencedError`). Only a transactional producer uses Produce v12; everything else
stays at v11.

The protocol is decided once, in `init_transactions`. If the cluster's `transaction.version` is raised or lowered while the
producer runs, the producer keeps using the protocol it started with until it is closed and a new one initialised (the Java
client re-checks on every transaction and bumps the epoch when it upgrades; this one does not). Raising the feature while
a producer is running is therefore only safe with a restart of the producers.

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

## Signals and process death

What happens to records when the process around the producer is signalled or killed. Every statement here is tested
with child processes (`test/integration/process_kills.rb`, see [TESTING.md](TESTING.md)).

**SIGTERM and SIGINT, no trap needed.** Kubernetes stops a pod with SIGTERM, and Ruby's default handling of it needs
no code of yours: whatever `produce` accepted before the signal is delivered (or its handle fails with its error),
and the process still ends with the signal's own status. This holds for `Producer.open`, for `Producer.new` with
`close` in an `ensure`, and also for a producer your code never closes:

```ruby
Sync do
  Async::Kafka::Producer.open(bootstrap_servers: "localhost:9092", acks: :all) do |producer|
    loop {producer.produce("events", next_event)} # SIGTERM or Ctrl-C: the ensure of `open` flushes, then the signal goes on
  end
end
```

Tested: 200 records buffered behind a 30 s `linger:` are all delivered a few milliseconds after the signal, with
`Producer.open`, with `Producer.new` plus `close` in an `ensure`, and with a producer that is never closed, on SIGTERM and
on SIGINT. The flush is bounded by the budgets of any `close`: the records' `delivery_timeout` (default 120 s) and, for an explicit
`close(timeout:)`, that timeout. With the broker out of reach the handles fail with `DeliveryTimeoutError` when the
budget is spent; they are never left pending (tested with a broker that never answers: `delivery_timeout: 1` ends the
process about a second after the signal). Keep `delivery_timeout` below your pod's termination grace period, since
a pod is killed with SIGKILL when the grace period ends. A second signal ends the process at once and cuts the flush short.

How it works: SIGTERM raises `SignalException` in the main thread, and the Async reactor used to answer it by cancelling
every task, the producer's own fibers included, before your `ensure` could flush. The library now makes the reactor
treat SIGTERM (and SIGHUP and the other signals Ruby raises as `SignalException`) like Ctrl-C: the application's tasks
are cancelled once, the library's fibers keep running until the clients are closed, and a client still open when its
task is gone is closed (and flushed) by the library. This is a hook on the scheduler of the reactor that holds a client,
not a trap: the library never installs a signal handler, and an application that does trap keeps working the same way.
It applies to a reactor in which a client was created; the reactor ends with the original signal afterwards. The hook relies on
internals of `Async::Scheduler` (gemspec `async ~> 2.46`); the library checks them once, and with an async that differs it logs
one warning ("graceful shutdown on SIGTERM disabled") and keeps async's default behaviour, so a trap is then needed again.

If you prefer to stop on your own terms, trapping still works: trap the signal, leave your loop and call `close`
yourself (a trap handler may only set a flag):

```ruby
stop = false
%w[TERM INT].each {|name| trap(name) { stop = true }}
Sync do
  producer = Async::Kafka::Producer.new(bootstrap_servers: "localhost:9092", acks: :all)
  until stop
    producer.produce("events", next_event)
  end
  producer.close(timeout: 10) # flushes: every accepted record is acknowledged or failed with its error
end
```

Tested the same way: all 200 records delivered, `close` bounded by `timeout:`.

**SIGKILL (or a crash) of an idempotent producer.** A record that was acknowledged (its delivery callback or `wait`
reported an offset) is in the log, at that offset, exactly once. The records of one producer session that reached the
log are a gap-free prefix of what it sent, per partition: a record is never written without its predecessors (sequence
numbers), so the unacknowledged tail may be missing entirely or partly present, but never has holes, and nothing is written
twice by that session. Idempotence does not span a restart: the new process gets a new producer id, so if it resends
the records it never saw acknowledged, those the dead process had already written are in the log twice. Deduplicate on
the consumer side (a key or id in the record) when that matters, or use transactions.

**SIGKILL of a transactional producer.** Records of an open transaction are in the log but never visible to
`isolation_level: :read_committed` consumers, and they hold back the last stable offset of their partitions until the
transaction ends. The next process that calls `init_transactions` with the same `transactional_id` aborts the open
transaction at once (tested: about a second, not `transaction_timeout`) and fences the old producer; a still-living old
process gets `ProducerFencedError` from its next call. A kill during `commit_transaction` leaves the transaction
committed or aborted, never partial, and a commit that was acknowledged is visible. With
`send_offsets_to_transaction` (consume-transform-produce) the output records and the consumed offsets commit or abort
together, so after the restart every input record is reflected in the output exactly once. Read the output with
`read_committed`.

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
