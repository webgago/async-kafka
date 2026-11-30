# Consumer

The consumer reads records from Kafka partitions. Use it when you want to control the poll loop yourself, or when you
read partitions directly without a group. For a consumer that joins a group, see [Consumer groups](consumer-groups.md).
For a ready-made loop with concurrency and commits, see [Processing](processing.md).

Like every client, the consumer needs a reactor, as [Getting started](getting-started.md) explains.

## Reading from assigned partitions

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Consumer.open(bootstrap_servers: "localhost:9092", auto_offset_reset: :earliest) do |consumer|
    tp = Async::Kafka::TopicPartition["orders", 0]
    consumer.assign([tp])

    records = consumer.poll(timeout: 1.0, max_records: 500)   # Array of ConsumerRecord, [] on timeout
    records.each do |r|
      puts "#{r.topic}-#{r.partition}@#{r.offset} #{r.key.inspect} => #{r.value.inspect} #{r.headers}"
    end
  end
end
```

`Consumer.open` closes the consumer when the block ends. With `Consumer.new` you call `close` yourself.

`assign` replaces the assignment and can be called at any time. Pass starting offsets with
`consumer.assign([tp], offsets: {tp => 42})`.

`poll` returns an Array of records, or `[]` when the timeout passes.

Two options decide where reading starts and what it sees:

- `auto_offset_reset:` is `:earliest`, `:latest` (default) or `:none`. It applies to a partition without a position.
- `isolation_level:` is `:read_uncommitted` (default) or `:read_committed`.

## Looping over records

`each_record` and `each_batch` call your block until the consumer is closed:

```ruby
consumer.each_record {|record| consumer.close if record.value == "stop"}
```

`close` is idempotent. You can call it from any fiber, even from inside such a loop.

## Records

`poll` returns `ConsumerRecord`s, also named `Async::Kafka::Message`. A record has these attributes:

| Attribute | Meaning |
|---|---|
| `topic`, `partition`, `offset` | where the record lives |
| `key`, `value` | binary Strings, or nil |
| `headers` | `[[key, value], ...]` pairs |
| `timestamp`, `timestamp_type` | the timestamp in milliseconds and its type |
| `leader_epoch` | the leader epoch of the partition |

Helpers: `record.headers_hash` returns `{"trace" => "abc"}`; the last value of a repeated key wins.
`record.topic_partition` returns a `TopicPartition`. `record.time` returns a `Time`, or nil when the record has no
timestamp.

`ConsumerRecord(topic:, partition:, offset:, timestamp:, timestamp_type:, key:, value:, headers:, leader_epoch:)` is the
full constructor.

## Positions and seeking

```ruby
consumer.seek(tp, 100)
consumer.seek_to_beginning(tp)   # lazy, like seek_to_end: resolved by the next fetch or position
consumer.seek_to_end             # with no arguments: every assigned partition
consumer.position(tp)            # offset of the next record poll will return
consumer.pause(tp)
consumer.resume(tp)
consumer.assignment              # [TopicPartition["orders", 0], ...]
```

`position` moves only for records that `poll` returned. It also moves past offsets that carry no record: transaction
markers, aborted transactions and compacted-away records. The same offset is never fetched twice.

## Looking up offsets

```ruby
consumer.beginning_offsets([tp])                       # {TopicPartition["orders", 0] => 0}
consumer.end_offsets([tp])
consumer.offsets_for_times({tp => 1_700_000_000_000})  # {tp => OffsetAndTimestamp or nil}
```

`offsets_for_times` takes a `Time` or Integer milliseconds.

## Lag

```ruby
consumer.lag                  # {TopicPartition["orders", 0] => 12, TopicPartition["orders", 1] => 0}
consumer.total_lag            # 12
consumer.lag([tp])            # only these partitions
consumer.fetched_lag          # no I/O: from the last Fetch responses
```

`lag` is `end_offsets - position` per partition, for the given partitions or the whole assignment, and `total_lag` is
their sum. Both ask the brokers (like `end_offsets`), so they block the calling fiber. The rules:

- **Paused partitions** are included. Pausing moves neither the position nor the end offset, so their lag grows.
- **A partition that is not assigned** raises `NotAssignedError`. Without an assignment, `lag` is `{}` and `total_lag`
  is 0.
- **A partition without a position yet** gets it looked up first, like `position` does (`NoOffsetError` with
  `auto_offset_reset: :none`). With `:latest` that gives a lag of 0.
- **An empty log** has a lag of 0. A position beyond the end (a `seek` past it) is 0 as well, never negative.
- **With `isolation_level: :read_committed`** the end offset is the last stable offset, so open transactions are not
  counted.
- The lag counts offsets. Transaction markers and compacted-away offsets are included, so it can be larger than the
  number of records you will still receive.

`fetched_lag` needs no I/O: the high watermark of each partition's last Fetch response minus its position. A partition
that was never fetched, or has no position, is left out. The value is as old as that response (so it is stale for a
paused partition), and it uses the high watermark even under `:read_committed`. `Processor#stats` reports it.

## Partitions are TopicPartitions

`Async::Kafka::TopicPartition["orders", 0]` is what every method that names a partition takes and returns. It is a
`Data` with `topic` and `partition`.

It appears in `seek(tp, offset)`, `position(tp)`, `pause(*tps)`, `resume(*tps)`, `seek_to_beginning(*tps)`,
`seek_to_end(*tps)`, `assign`, `assignment`, `positions` and `committed`. It also appears in the callbacks' arguments,
in the Hash keys of `commit(offsets)`, `committed`, `beginning_offsets`, `end_offsets` and `offsets_for_times`, and in
`Processor#stats`, `committed_offsets` and `watermarks`.

Input also accepts a plain `["orders", 0]` pair (`TopicPartition.wrap`). Results are always `TopicPartition`s.

A `TopicPartition` is a value. `tp == TopicPartition["orders", 0]` holds, and a Hash keyed by `TopicPartition` is found
with one. A plain Array is **not** equal to a `TopicPartition`, so `consumer.positions[["orders", 0]]` is `nil`. Look
results up with `TopicPartition["orders", 0]`.

It also behaves like the pair in other ways:

- It destructures: `topic, partition = tp` (`to_ary`, and pattern matching).
- `to_s` prints `orders-0`.
- It sorts by topic, then partition.
- `to_ary` makes `Array#flatten` and `Array#join` treat it as a pair. To print a list, use `map(&:to_s)`.

The topic name must be 1-249 characters of `a-z A-Z 0-9 . _ -` and not `.` or `..`. The partition must be a
non-negative Integer. Anything else raises `ArgumentError`. The old `seek(topic, partition, offset)` and
`position(topic, partition)` forms are gone.

## Deserializers

`key_deserializer:` and `value_deserializer:` are callables that take the bytes of a non-nil key or value. They make
`record.key` and `record.value` the deserialized objects. The bytes stay in `record.raw_key` and `record.raw_value`.

```ruby
consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092",
  value_deserializer: ->(bytes) {JSON.parse(bytes)})
```

When a deserializer raises, `poll` first returns the records before the failing one. Then it raises
`Async::Kafka::DeserializationError`. The error has `topic`, `partition`, `offset`, `field` and `record`, and the
original error as `cause`.

The failing record is not consumed. The partition is rewound to it, so the error repeats until you `seek` past it.

The [Processor](processing.md#deserializers) has no such loop, so it fails only that message through `on_error`.

## Compression codecs

A consumer decodes fetched batches with `Compression.default`, the process-wide registry (`none` and `gzip` are built
in; register others with `Compression.register`). To give one consumer its own codecs, pass a registry:

```ruby
registry = Async::Kafka::Compression::Registry.new.register(:zstd, id: 4, codec: MyZstd)
consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092", compression_registry: registry)
```

The registry replaces the default one for that consumer (it starts with `none` and `gzip` only). A batch whose codec
is not in it raises `RecordDecodeError`, see "Errors from poll".

## Closing

`close` wakes blocked `poll` callers with `ConsumerClosedError`, stops every fiber and closes the connections the
consumer opened. The consumer's fibers are children of the task that created it.

A process that gets SIGTERM must call `close` itself to leave its group at once: see
[Stopping on SIGTERM](consumer-groups.md#stopping-on-sigterm).

## Things to know

### Fetching

There is one fetch fiber per broker: the one that serves the assigned partitions it hosts (it leads them, or is their
preferred read replica, see "Follower fetching" below). A connection carries one Fetch at a time, and a partition is
never in two outstanding Fetches. A partition that becomes ready while a long poll to its broker is outstanding (just
assigned, resumed, its buffer drained) is fetched at once on a second connection to that broker instead of waiting up
to `fetch_max_wait` for the poll to end, so a broker has at most two Fetches (and two Fetch connections) in flight.

The consumer uses Fetch v13, negotiated down: v4-v12 brokers work too. From v13 a Fetch names each topic by its id
(KIP-516, taken from the cached metadata); a topic that was deleted and created again gets a new id, which the consumer
picks up from refreshed metadata. The positions of the partitions of such a topic belong to the old topic, so they are
resolved again with `auto_offset_reset` (`:none`: `poll` raises `LogTruncationError`). Older versions name topics, and so does a request whose topics have no id in the
metadata (a rolling upgrade can leave metadata from a broker below Metadata v10).

Fetch requests use incremental fetch sessions (KIP-227, Fetch v7+) by default. Each fetch connection of a broker (the
two lanes above) has its own session: the first request lists every partition and asks the broker for a session; the
next ones list only the partitions that changed (a new partition, a new fetch offset or size, a resumed partition) and
name the ones that are no longer fetched (paused, buffer full, revoked, moved to another broker) as forgotten. The broker
answers only for partitions that have news, so a partition missing from an answer is simply unchanged. A session the broker
dropped (`FETCH_SESSION_ID_NOT_FOUND`, `INVALID_FETCH_SESSION_EPOCH`) is replaced by a full request at once. A lost
connection starts over: the first request on the new connection closes the old session on the broker and the one after
it opens a new one. `close` asks the brokers to drop the sessions (best effort). With `fetch_sessions: false` every
request lists its partitions in full, as before. This matters on a consumer with many partitions per broker: an
unchanged partition costs nothing in a request.

### Follower fetching

With `client_rack: "us-east-1a"` the consumer may read from a follower in its own rack instead of the leader (KIP-392),
which saves cross-zone traffic. The brokers must be set up for it: `broker.rack` on every broker and
`replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector`. Without that the leader never names
a replica and nothing changes.

The rack goes out as the `rack_id` of every Fetch request (v11+) and, for a group member, in the group subscription
(consumer protocol v3). When the leader answers a partition with a `preferred_read_replica`, the next Fetches for that
partition go to that broker. Positions, offsets and ordering are unchanged. The consumer goes back to the leader when:

- the replica is not in the metadata, or the metadata refresh drops it;
- a request to the replica fails (connection error, `NOT_LEADER_OR_FOLLOWER`, `REPLICA_NOT_AVAILABLE`,
  `OFFSET_NOT_AVAILABLE`, ...), after the usual backoff;
- the replica answers `OFFSET_OUT_OF_RANGE`: the position is not reset, the leader is asked instead (a follower may lag
  behind the leader) and the position is validated against the leader's log (see "Log truncation");
- the leader of the partition changes;
- `metadata_max_age` has passed since the leader last named the replica (every answer from the leader that names it
  renews it).

Without `client_rack` (the default) every Fetch goes to the leader and sends an empty `rack_id`.

### Log truncation (KIP-320)

After a leader change the new leader's log can be shorter than what the consumer already read: records that were not
replicated in time are lost. The consumer notices this the way the Java client does and moves its position instead of
silently skipping or re-reading the wrong offsets.

- It remembers the leader epoch of the last record batch it read for every partition and sends it as
  `last_fetched_epoch` in every Fetch (v12+, together with the current leader epoch from the metadata). A broker whose log
  no longer continues that epoch at the fetch offset answers with a `diverging_epoch`: the offset where that epoch ends.
- When the leader epoch of an assigned partition goes up in the metadata, the consumer asks the leader where the log of
  its position's epoch ends (`OffsetsForLeaderEpoch`, API 23) before it fetches again. The same check runs when a
  preferred read replica (follower fetching) answered `OFFSET_OUT_OF_RANGE`. The position is only checked when its epoch is
  known: it is not after a `seek`, and a position resolved by `auto_offset_reset` or `seek_to_*` takes the epoch
  ListOffsets returned. An offset read from a committed offset has no epoch yet.

When the log ends below the position, the position moves back to that end offset, a warning says how many records
that delivered may no longer exist (and will be read again from the new leader), and fetching goes on. Whatever was
buffered ahead is dropped. With `auto_offset_reset: :none` the consumer cannot move itself: `poll` raises
`LogTruncationError` (a subclass of `OffsetOutOfRangeError` with `divergent_offset`) and the partition waits for a
`seek`. If the leader does not know the position's epoch at all, `auto_offset_reset` applies as for an offset out of
range (`:earliest` or `:latest`, or `LogTruncationError` for `:none`).

Brokers without Fetch v12 or without `OffsetsForLeaderEpoch` v3 (Kafka before 2.1) cannot report truncation: the
consumer behaves as before there.

### Backpressure

Fetched records wait in per-partition buffers. A broker is not asked for more while the buffers hold
`max_buffered_bytes` (default 64 MiB, an estimate) or `max_buffered_records` (default 50 000). It is also not asked while
one partition alone holds `max_partition_fetch_bytes`.

The bound is soft by one response, because a Fetch always returns whole record batches. `poll` hands records out in
per-partition order and rotates the starting partition, so a busy partition cannot starve the others.

### Seek, assign, pause and resume

Seek, assign, pause, resume and revoke drop buffered data and make late responses harmless. `pause` drops the buffered
records of the partition, so memory stays bounded. `resume` refetches from the position.

### Transactions

`read_committed` skips the data of aborted transactions, using the algorithm of the Java client. It stops at the last
stable offset. Control records are never returned in either mode.

### Errors from poll

- **Offset out of range.** `auto_offset_reset` is applied once what was already buffered has been delivered. With
  `:none`, `poll` raises `OffsetOutOfRangeError` and the partition waits for a seek. A partition without a position
  raises `NoOffsetError`.
- **Log truncation.** See "Log truncation" above: the position moves back to the truncation point, or with
  `auto_offset_reset: :none` `poll` raises `LogTruncationError`.
- **Leader changes.** `NOT_LEADER_OR_FOLLOWER`, fenced or unknown epochs and broker connection errors unroute the
  partition. The consumer refreshes the metadata once for all affected partitions and retries with jittered backoff,
  never in a hot loop. When the broker's `NOT_LEADER_OR_FOLLOWER` or `FENCED_LEADER_EPOCH` answer names the new leader
  and its epoch (KIP-951, Fetch v12+; the endpoints of unknown brokers come with v16+) and that epoch is newer than the
  cached one, the consumer updates the cached leader at once and fetches the partition from the new leader without a
  Metadata request; the position is then validated against the new epoch (KIP-320). An older or equal epoch, or a leader
  it does not know, is ignored and the refresh above runs. A hint also ends a preferred read replica.
- **A topic that does not exist yet.** The consumer waits for it up to `metadata_wait`. Then `poll` raises
  `Errors::UnknownTopicOrPartition` and keeps waiting.
- **Other broker errors.** Non-retriable errors are raised from `poll` for that partition only and retried after the
  backoff.
- **Undecodable data.** A corrupt batch, or one with an unregistered compression codec, raises `RecordDecodeError` after
  the records before it. A batch bigger than the largest fetch size raises `RecordTooLargeError`. The fetch size of the
  partition doubles first, up to `max(fetch_max_bytes, max_partition_fetch_bytes)`. These partitions wait for a seek.
  Batches compressed with snappy, lz4 or zstd are decoded when the matching gem is installed (`snappy`, `extlz4`,
  `zstd-ruby`; async-kafka does not depend on them). Without it the batch fails with a `RecordDecodeError` whose message
  names the gem to add. By default the consumer uses the default compression registry; see "Compression codecs" above for a registry of its own.

See [Errors](errors.md) for the full list of classes.
