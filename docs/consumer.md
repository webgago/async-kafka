# Consumer

A fiber-based consumer: manual partition assignment, or consumer groups (see below). Like the producer it has
`Consumer.open` (closes on exit) next to `Consumer.new` + `close`, and it needs a reactor.

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Consumer.open(
    bootstrap_servers: "localhost:9092",
    auto_offset_reset: :earliest,        # :earliest, :latest (default) or :none
    isolation_level: :read_committed     # :read_uncommitted (default)
  ) do |consumer|
    tp = Async::Kafka::TopicPartition["orders", 0]                  # every partition is a TopicPartition
    consumer.assign([tp, Async::Kafka::TopicPartition["orders", 1]])  # replaces the assignment, any time
    consumer.assign([tp], offsets: {tp => 42})                      # with starting offsets

    records = consumer.poll(timeout: 1.0, max_records: 500)         # => Array<ConsumerRecord>, [] on timeout
    records.each {|r| puts "#{r.topic}-#{r.partition}@#{r.offset} #{r.key.inspect} => #{r.value.inspect} #{r.headers}"}

    consumer.seek(tp, 100)
    consumer.seek_to_beginning(tp)               # lazy, like seek_to_end: resolved by the next fetch / position
    consumer.seek_to_end                         # no arguments: every assigned partition
    consumer.position(tp)                        # offset of the next record poll will return
    consumer.pause(tp); consumer.resume(tp)
    consumer.assignment                          # => [TopicPartition["orders", 0], ...]
    consumer.beginning_offsets([tp])             # => {TopicPartition["orders", 0] => 0}
    consumer.end_offsets([tp])
    consumer.offsets_for_times({tp => 1_700_000_000_000})  # => {tp => OffsetAndTimestamp or nil}

    consumer.each_record {|record| consumer.close if record.value == "stop"}  # also each_batch; ends on close
  end                                          # close: idempotent, also callable from any fiber, even inside a loop
end
```

**Records.** `poll` returns `ConsumerRecord`s, also named `Async::Kafka::Message`: `topic`, `partition`, `offset`,
`key`, `value`, `headers` (`[[key, value], ...]` pairs), `timestamp` (ms), `timestamp_type`, `leader_epoch`, plus
helpers `record.headers_hash` (`{"trace" => "abc"}`, the last value of a repeated key wins), `record.topic_partition`
(a `TopicPartition`) and `record.time` (a `Time`; `nil` when the record has no timestamp). `offsets_for_times` takes a
`Time` or Integer milliseconds. `key_deserializer:` and `value_deserializer:` (callables taking the bytes of a non-nil
key or value) make `record.key` / `record.value` the deserialized objects; the bytes stay in `record.raw_key` /
`record.raw_value`. When a deserializer raises, `poll` returns the records before the failing one, then raises
`Async::Kafka::DeserializationError` (`topic`, `partition`, `offset`, `field`, `record`, the original error as `cause`)
without consuming the record: the partition is rewound to it, so the error repeats until you `seek` past it. The
Processor, which has no such loop, fails just that message through `on_error` (see Processing).

```ruby
consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092", value_deserializer: ->(bytes) {JSON.parse(bytes)})
```

**Partitions are `TopicPartition`s.** `Async::Kafka::TopicPartition["orders", 0]` (a `Data` with `topic` and
`partition`) is what every method that names a partition takes and returns: `seek(tp, offset)`, `position(tp)`,
`pause(*tps)`, `resume(*tps)`, `seek_to_beginning(*tps)`, `seek_to_end(*tps)`, `assign`, `assignment`, `positions`,
`committed`, the callbacks' arguments, the Hash keys of `commit(offsets)`, `committed`, `beginning_offsets`,
`end_offsets`, `offsets_for_times`, and `Processor#stats` / `committed_offsets` / `watermarks`. Input also accepts a
plain `["orders", 0]` pair (`TopicPartition.wrap`), but results are always `TopicPartition`s, and they are values:
`tp == TopicPartition["orders", 0]` and a Hash keyed by `TopicPartition` is found with one. A plain Array is **not**
equal to a `TopicPartition`, so `consumer.positions[["orders", 0]]` is `nil`: look results up with
`TopicPartition["orders", 0]`. A `TopicPartition` destructures like the pair (`topic, partition = tp`, `to_ary`,
pattern matching), prints as `orders-0` (`to_s`) and sorts by topic, then partition. Beware that `to_ary` makes
`Array#flatten` and `Array#join` treat it as a pair; use `map(&:to_s)` to print a list. The topic name must be 1-249
characters of `a-z A-Z 0-9 . _ -` and not `.` or `..`, the partition a non-negative Integer; anything else raises
`ArgumentError`. The old `seek(topic, partition, offset)` and `position(topic, partition)` forms are gone.

`ConsumerRecord(topic:, partition:, offset:, timestamp:, timestamp_type:, key:, value:, headers:, leader_epoch:)`:
keys and values are binary Strings or nil, headers `[[key, value], ...]`, timestamps milliseconds.

* One fetch fiber per broker (the leader of the assigned partitions it hosts), at most one Fetch outstanding per
  broker, on its own connection. Fetch v12 (negotiated; v4-v11 brokers work too), no fetch sessions yet
  (`session_id` 0: every request lists its partitions in full).
* Backpressure: fetched records wait in per-partition buffers and a broker is not asked for more while the buffers
  hold `max_buffered_bytes` (default 64 MiB, an estimate) or `max_buffered_records` (50 000), or while one
  partition alone holds `max_partition_fetch_bytes`. The bound is soft by one response: a Fetch always returns
  whole record batches. `poll` hands records out in per-partition order and rotates the starting partition so a
  busy partition cannot starve the others.
* `position` moves only for records `poll` returned, and past offsets that carry no record (transaction markers,
  aborted transactions, compacted-away records), so the same offset is never fetched twice. Seek, assign, pause,
  resume and revoke drop buffered data and make late responses harmless. `pause` drops the partition's buffered
  records (memory stays bounded); `resume` refetches from the position.
* `read_committed` skips the data of aborted transactions (the Java client's algorithm) and stops at the last
  stable offset; control records are never returned in either mode.
* Errors: OFFSET_OUT_OF_RANGE applies `auto_offset_reset` once what was already buffered has been delivered (`:none`
  raises `OffsetOutOfRangeError` from `poll` and the partition waits for a seek; a partition without position
  raises `NoOffsetError`). Leader changes (`NOT_LEADER_OR_FOLLOWER`, fenced/unknown epochs, broker connection
  errors, ...) unroute the partition, refresh the metadata once for all affected partitions and retry with jittered
  backoff, never in a hot loop. A topic that does not exist yet is waited for up to `metadata_wait`, then `poll`
  raises `Errors::UnknownTopicOrPartition` (and keeps waiting). Non-retriable broker errors are raised from `poll`
  for that partition only and retried after the backoff. Undecodable batches (corrupt, unregistered compression
  codec) raise `RecordDecodeError` after the records before them; a batch bigger than the largest fetch size raises
  `RecordTooLargeError` (the partition's fetch size doubles first, up to `max(fetch_max_bytes,
  max_partition_fetch_bytes)`); those partitions wait for a seek.
* `close` wakes blocked `poll` callers with `ConsumerClosedError`, stops every fiber and closes the connections
  the consumer opened. Fibers are children of the task that created the consumer.
