# Processing

`Async::Kafka::Processor` is the layer most applications want. It joins a consumer group, runs your block for every
message under an ordering rule and a concurrency limit, tracks which offsets are finished and commits them.
`Async::Kafka.consume` is the same thing in one call. Read this guide when you build a service that handles a stream of
messages.

## Handling messages

```ruby
require "async/kafka"

Sync do
  Async::Kafka.consume(["orders"], bootstrap_servers: "localhost:9092", group_id: "billing",
    auto_offset_reset: :earliest, commit: :batch, ordering: :partition, concurrency: 100) do |message|
    puts "#{message.partition}@#{message.offset}: #{message.value}"
  end
end
```

The block receives a `ConsumerRecord`, also named `Async::Kafka::Message`. `consume` runs until the surrounding task is
stopped. The processor owns the consumer's commits, so `enable_auto_commit` is always `false`.

Three options shape the behaviour, and each has its own section below:

- `commit:` is `:batch` (default) or `:message`.
- `ordering:` is `:partition` (default), `:key` or `:none`.
- `concurrency:` is the number of handlers that run at once (default 100).

[OPTIONS.md](OPTIONS.md#processor) lists every Processor option. Everything that is not a Processor option goes to the
`Consumer` it builds, so the [consumer options](consumer-groups.md#group-options) work here too.

## The handler contract

The processor calls `handler.call(message)` with exactly one argument, the `ConsumerRecord`. There is no second
"processor" argument. Earlier versions guessed it from the block's parameters.

A handler that needs the processor (`stop`, `stats` or `commit_now`) must own it. Create the processor yourself and run
it:

```ruby
Sync do
  processor = Async::Kafka::Processor.new(["orders"], bootstrap_servers: "localhost:9092", group_id: "billing")
  stats = processor.run do |message|
    puts message.value
    processor.stop if message.value == "stop"
  end
  puts "processed #{stats.processed} messages"
end
```

`Async::Kafka.consume(topics, **options) {|message| ...}` is the same in one call for handlers that never need the
processor. With async-runner, the running processor is `kafka_processor` on the job.

## Committing offsets

The committed offset is always the last finished message plus 1. `commit:` chooses when to commit.

| | `commit: :batch` (default) | `commit: :message` |
|---|---|---|
| When | every `commit_interval` (5 s) or `commit_threshold` (1000) finished messages, whichever comes first | as soon as a message has finished |
| Also | always on revoke, on shutdown and after a handler error | one request in flight; messages that finish meanwhile are covered by the next one (latest watermark wins), never delayed by a timer |
| A crash repeats | what finished since the last commit, plus what was running | what was running, and at most one commit round trip of finished messages |
| Cost | few requests, fast | a request per message under light load, coalesced under load |

With `ordering: :key` or `:none`, a crash repeats more than the table says. The committed watermark stops at the oldest
unfinished message of a partition, so everything that finished after it is replayed too. That is at most
`max_outstanding_records` per partition.

## Ordering

`ordering:` decides which messages may run at the same time.

- `:partition` (default) runs one message at a time per partition, in order. Partitions run in parallel.
- `:key` keeps messages with the same key (within a partition) in order and runs different keys in parallel. Messages
  without a key form one serial lane per partition.
- `:none` runs every message as its own task. It is unsafe for order-sensitive work.

Offsets are committed only up to the contiguous finished prefix of each partition. A message that is still running or
failed is never skipped by a commit. Holes in the log, such as compaction or transaction markers, never hold a commit
back.

## Concurrency and backpressure

At most `concurrency` handlers run at once (default 100). Several limits keep memory bounded:

- The dispatcher polls only while fewer than `max_queued_records` messages (default 2 x `concurrency`) are queued or
  running.
- A partition whose queue reached `max_lane_records` is paused until it drains. This happens only while another
  partition has fetched records waiting for room, because pausing drops the fetch buffer.
- The consumer's fetch buffer is capped at `max_buffered_records`, which is 4 x `max_queued_records`.

With `ordering: :key` or `:none`, a message that stays blocked holds the watermark of its partition while later messages
finish. The processor remembers each finished offset behind it. A partition with `max_outstanding_records` such offsets
(default 10 000, never below 2 x `max_queued_records`) is paused until the watermark has caught up to half of that. One
stuck handler therefore cannot grow memory without bound. The default `:partition` ordering never gets near this limit.

While nothing is polled, the processor calls `Consumer#keepalive!`, so a busy handler never exceeds `max_poll_interval`.
The heartbeat is independent anyway.

`spawn: ->(&block) {...}` replaces the internal semaphore. Your callable runs the block as a concurrent task, and blocks
the caller while your own limit is reached.

## Handling errors

`on_error:` decides what happens when the handler raises.

- `:raise` (default) stops the processor. See below.
- `:skip` logs at error level and counts the message as finished.
- A callable `->(error, message) {}` handles the error when it returns, and fails the processor when it raises.

With `:raise`, the processor stops dispatching and finishes the running handlers. It waits `shutdown_timeout` (default
30 s), then cancels them. It commits what finished below the failed message, leaves the group and closes. Then `consume`
raises the original error, extended with `kafka_topic`, `kafka_partition` and `kafka_offset`.

Cancellation is not an error. Stopping the task, `Interrupt` and `Terminate` trigger the same graceful shutdown: drain,
commit, LeaveGroup, close. Then the cancellation continues.

The default of `on_error:` is `:raise` in the core gem. With async-runner it is the job's `rescue_from` handlers. See
[async-runner](runner.md).

### Dead-letter queue

A dead-letter queue is a callable that produces the failed message somewhere else. `raw_value` and `raw_key` are the
original bytes, before any deserializer.

```ruby
Sync do
  Async::Kafka::Producer.open(bootstrap_servers: "localhost:9092") do |dlq|
    Async::Kafka.consume(["orders"], bootstrap_servers: "localhost:9092", group_id: "billing",
      on_error: ->(error, message) {
        dlq.produce_sync("orders.dlq", message.raw_value, key: message.raw_key,
          headers: {"error" => error.class.name, "source" => "#{message.topic}/#{message.partition}/#{message.offset}"})
      }) {|message| handle(message)}
  end
end
```

If the callable returns, the message counts as handled and its offset advances. If it raises, because the DLQ produce
failed, the processor fails as with `:raise`. The message is not lost.

## Deserializers

`value_deserializer:` and `key_deserializer:` work as on the [Consumer](consumer.md#deserializers). `message.value` is
what the callable returned, and `message.raw_value` holds the bytes.

The processor applies them in the handler's task, right before the handler. A failing deserializer fails only that
message: `DeserializationError` goes to `on_error` with the raw message, so you can skip or dead-letter it like any
handler error.

## Rebalances

On revoke, the processor drops the queued messages of the revoked partitions and waits for their running handlers. It
waits `revoke_timeout` (80% of `rebalance_timeout`), then cancels them. Then it commits their watermarks synchronously
before the callback returns, so the rejoin waits for it. Nothing is lost, and nothing below the committed watermark is
repeated.

With `ordering: :key`, the queued messages of other lanes are dropped as well. A message that already finished beyond a
dropped queued offset is delivered again to the next owner: at-least-once.

With cooperative rebalancing (`partition_assignors: [:cooperative_sticky]`, see
[consumer-groups.md](consumer-groups.md)) `on_revoked` and `on_assigned` get only the partitions that leave or arrive.
Everything above applies to those partitions alone: the processor drains and commits just the revoked partitions'
handlers, and the handlers and queues of the partitions the member keeps are not touched. They go on processing
through the whole rebalance, without a pause. Your own `on_revoked:` / `on_assigned:` callbacks get the same smaller lists.

When the membership is lost, nothing is committed and the handlers are cancelled. Their results are discarded.

Your `on_assigned:`, `on_revoked:` and `on_lost:` callbacks run after the processor's own work.

## Stopping the process

`Async::Kafka.consume` and `Processor#run` shut down gracefully when the task is cancelled or a signal arrives:
the running handlers finish (at most `shutdown_timeout`), the finished offsets are committed, the member leaves the
group and the connections close. Ctrl-C (SIGINT) and SIGTERM (what Kubernetes sends) both do that with Ruby's default
handling, no `trap` needed: the library makes the reactor treat SIGTERM like Ctrl-C (see
[Signals and process death](producer.md#signals-and-process-death)). `consume` returns nil on Ctrl-C; on SIGTERM it
re-raises the `SignalException` after the shutdown, so the process still ends with the signal's own status (143 in a
shell, "terminated by signal 15" for a supervisor). A second signal during the shutdown ends the process at once.

```ruby
Async::Kafka.consume(["orders"], bootstrap_servers: "localhost:9092", group_id: "billing") {|message| handle(message)}
```

Tested with a second group member and a 30 s session timeout, with and without `trap("TERM") { Thread.main.raise(Interrupt) }`
(what `examples/consume_standalone.rb` and `async-runner` do; it still works): after SIGTERM the process exits within a
fraction of a second, the other member owns all partitions in under a second, the handlers that were running finished, the
committed offsets equal the finished messages (even with `commit_interval: 60`, because shutdown commits), and
nothing is lost or processed twice. After a SIGKILL the window of repeated messages is the one in
[Committing offsets](#committing-offsets).

## Statistics

`processor.stats` returns a `ProcessorStats` with these fields: `delivered`, `processed`, `failed`, `skipped`,
`in_flight`, `queued`, `commits`, `stale_commits`, `committed_offsets`, `watermarks`, `paused`, `assigned` and `lag`. It is meant
for tests and operators.

`lag` is a Hash `{TopicPartition => offsets behind}` from `Consumer#fetched_lag`: the high watermark of the partition's
last Fetch response minus the consumer's position, with no request to the broker. It is as old as that response, it
leaves out a partition that was never fetched, and it is `{}` once the processor has shut down and revoked its
partitions. For an exact figure call `consumer.lag` on a consumer you own (see [Consumer](consumer.md#lag)).

## Testing your handlers

### One handler

You do not need a broker to test a handler. Build the records yourself:

```ruby
record = Async::Kafka::ConsumerRecord.build(topic: "orders", value: '{"id":1}', key: "k", partition: 2, offset: 7,
  headers: {"trace" => "abc"}, timestamp: Time.now)
handler.call(record)
```

`build` takes `topic:` and `value:`. It defaults to `partition: 0, offset: 0, key: nil, headers: [], timestamp: Time.now`.
The timestamp can be a `Time` or milliseconds, and the headers a Hash or pairs.

### A whole processor, without a broker

`require "async/kafka/testing"` (it is not loaded by `require "async/kafka"`) gives you in-memory test doubles. **API status:
experimental.** The methods below are meant to stay, but they may change in a minor release while real use shapes them.

`Async::Kafka::Testing::Consumer` goes into `Processor.new(topics, consumer: ...)`: the processor runs unchanged, with
its ordering, concurrency, commit policy and statistics. You feed the consumer with `push` and read what the processor
committed:

```ruby
require "async/kafka/testing"

Sync do |task|
  consumer = Async::Kafka::Testing::Consumer.new
  processor = Async::Kafka::Processor.new(["orders"], consumer: consumer, commit: :message)
  consumer.push("orders", value: '{"id":1}', key: "k1", headers: {"trace" => "abc"})   # partition 0, offset 0
  consumer.push("orders", value: '{"id":2}', partition: 1)

  seen = []
  run = task.async {processor.run {|message| seen << message.value}}
  sleep 0.01 until processor.stats.processed == 2

  sleep 0.01 until consumer.committed_offsets.size == 2
  consumer.committed_offsets # => {TopicPartition["orders", 0] => 1, TopicPartition["orders", 1] => 1}
  processor.stop
  run.wait
end
```

- `push(topic, value:, partition: 0, key: nil, headers: nil, timestamp: Time.now)` appends to the in-memory log of the
  partition (offsets count up from 0) and returns the `ConsumerRecord`. Records may be pushed before or after the
  processor starts. A partition with records is assigned by the next `poll` (and `on_assigned` runs).
- `commits` lists every successful commit (`{TopicPartition => next offset}`; the processor may batch partitions into one), `committed_offsets` is the latest state,
  `log(topic, partition)` the records pushed.
- Rebalances: `revoke(*partitions)` (all by default) runs `on_revoked`, which for a processor waits for running handlers and
  commits their watermarks; `assign(*partitions)` gives partitions back (they start at the committed offset, so
  unfinished records come again: at-least-once); `lose(*partitions)` is a lost membership (`on_lost`, no commit).
  Revoked or lost partitions stay unassigned until you `assign` them or push a new record to them. Subscribing to other topics
  revokes the partitions of topics that are no longer subscribed (`on_revoked` runs); a Regexp must match the whole topic name.
  `fail_next_commit` makes the next commit raise `CommitFailedError`, which shows up as `stale_commits`.
- It also works as a consumer for your own code: `poll`, `pause`, `resume`, `seek`, `position`, `positions`,
  `assignment`, `paused`, `commit`, `committed`, `lag`, `close`. It does not model fetch buffers, transactions, deserializers
  (records are what you push) or time.

`Async::Kafka::Testing::Producer` has the sending half of `Producer` (`produce`, `produce_many`, `produce_sync`,
`flush`, `close`). It sends nothing: it records `ProducedRecord`s (`topic`, `partition`, `key`, `value`, `headers`,
`timestamp`, `offset`) and returns handles already settled with a `DeliveryReport`. Records without `partition:` go
to partition 0, and serializers are not applied.

```ruby
producer = Async::Kafka::Testing::Producer.new
publish_order(producer)                              # your code
producer.records("orders").map(&:value)              # => ['{"id":1}']
producer.fail_next(Async::Kafka::DeliveryTimeoutError.new("timed out"))   # the next record fails
```

Both are fakes: they do not check a real broker's behaviour. Keep a few integration tests (see [Testing](TESTING.md))
for what only a broker can show, such as real rebalances.
