# Processing

`Async::Kafka::Processor` (and `Async::Kafka.consume`, the same in one call) is the layer most applications want: it
joins the group, runs your block for every message under an ordering rule and a concurrency limit, tracks which
offsets are finished and commits them. It owns the consumer's commits (`enable_auto_commit: false`).

```ruby
Sync do
  Async::Kafka.consume(["orders"], bootstrap_servers: "localhost:9092", group_id: "billing",
    commit: :batch,          # or :message
    ordering: :partition,    # or :key, :none
    concurrency: 100) do |message|
    handle(message)          # a ConsumerRecord (alias Async::Kafka::Message)
  end
end
```

**Handler contract.** The handler is always called as `handler.call(message)` with exactly one argument, the
`ConsumerRecord`; there is no second "processor" argument (earlier versions guessed it from the block's parameters). A
handler that needs the processor (`stop`, `stats`, `commit_now`) owns it: create it with `Async::Kafka::Processor.new(topics, **options)`
and call `processor.run {|message| ... processor.stop ...}`. `Async::Kafka.consume(topics, **options) {|message| ...}` is
the same in one call for handlers that never need it: it runs until the surrounding task is stopped. With
async-runner, the running processor is `kafka_processor` on the job.

**Deserializers.** `value_deserializer:` and `key_deserializer:` work as on the Consumer (`message.value` is what the
callable returned, `message.raw_value` the bytes), but are applied in the handler's task right before the handler: a
failing deserializer fails only that message, with `DeserializationError` going to `on_error` (with the raw message), so
it can be skipped or dead-lettered like any handler error.

**Testing a handler.** Build the records yourself, no broker needed:

```ruby
record = Async::Kafka::ConsumerRecord.build(topic: "orders", value: '{"id":1}', key: "k", partition: 2, offset: 7,
  headers: {"trace" => "abc"}, timestamp: Time.now)   # timestamp: a Time or ms; headers: a Hash or pairs
handler.call(record)
```

`build` takes `topic:` and `value:` and defaults to `partition: 0, offset: 0, key: nil, headers: [], timestamp: Time.now`.

**Commit mode: one option, `commit:`.** The committed offset is always last finished message + 1.

| | `commit: :batch` (default) | `commit: :message` |
|---|---|---|
| When | every `commit_interval` (5 s) or `commit_threshold` (1000) finished messages, whichever is first; always on revoke, on shutdown and after a handler error | as soon as a message finished; one request in flight, messages that finish meanwhile are covered by the next one (latest watermark wins), never delayed by a timer |
| A crash repeats | what finished since the last commit, plus what was running | what was running (and at most one commit round trip of finished messages) |
| Cost | few requests, fast | a request per message under light load, coalesced under load |

With `ordering: :key` or `:none` a crash repeats more than the table says: the committed watermark stops at the
oldest unfinished message of a partition, so everything that finished after it is replayed too (at most
`max_outstanding_records` per partition).

**Ordering: `ordering:`.** `:partition` (default) runs one message at a time per partition, in order, partitions in
parallel. `:key` keeps messages with the same key (within a partition) in order and runs different keys in parallel;
messages without a key form one serial lane per partition. `:none` runs every message as its own task (unsafe for
order-sensitive work). Offsets are committed only up to the contiguous finished prefix of each partition, so a
message that is still running or failed is never skipped by a commit, and holes in the log (compaction, transaction
markers) never hold it back.

**Concurrency and backpressure.** At most `concurrency` handlers run (default 100); the dispatcher polls only while
fewer than `max_queued_records` (2 x concurrency) messages are queued or running, a partition whose queue reached
`max_lane_records` is paused until it drains (only while another partition has fetched records waiting for room: pausing drops the fetch buffer), and the consumer's fetch buffer is capped (`max_buffered_records`, 4 x
`max_queued_records`). With `ordering: :key` or `:none` a message that stays blocked holds its partition's watermark
while later ones finish, and the processor remembers each finished offset behind it; a partition with
`max_outstanding_records` such offsets (default 10 000, never below 2 x `max_queued_records`) is paused until the
watermark has caught up to half of that, so one stuck handler cannot grow memory without bound (the default
`:partition` ordering never gets near it). While nothing is polled the processor calls `Consumer#keepalive!`, so a busy handler never
exceeds `max_poll_interval` (the heartbeat is independent anyway). `spawn: ->(&block) {...}` replaces the internal
semaphore: run the block as a concurrent task and block the caller while your own limit is reached.

**Errors (`on_error:`).** `:raise` (default): the processor stops dispatching, finishes the running handlers
(`shutdown_timeout`, default 30 s, then cancels them), commits what finished below the failed message, leaves the
group, closes, and `consume` raises the original error (extended with `kafka_topic`/`kafka_partition`/`kafka_offset`).
`:skip` logs at error level and counts the message as finished. A callable `->(error, message) {}` handles the error
when it returns and fails the processor when it raises.

Cancellation (stopping the task, Interrupt, Terminate) is not
an error: it triggers the same graceful shutdown (drain, commit, LeaveGroup, close), then continues.

A dead-letter queue is a callable that produces the failed message elsewhere (`raw_value` and `raw_key` are the
original bytes, before any deserializer). If it returns, the message counts as handled and its offset advances; if it
raises (the DLQ produce failed), the processor fails as with `:raise`, so the message is not lost:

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

The default of `on_error:` is `:raise` in the core gem. With async-runner it is the job's `rescue_from` handlers
(see [Optional: async-runner](runner.md)).

**Rebalances.** On revoke the queued messages of the revoked partitions are dropped, their running handlers awaited
(`revoke_timeout`, 80% of `rebalance_timeout`, then cancelled) and their watermarks committed synchronously before the
callback returns, so the rejoin waits for it: no loss, and nothing below the committed watermark is repeated. With
`ordering: :key` the queued messages of other lanes are dropped as well, so a message that already finished beyond a
dropped queued offset is delivered again to the next owner (at-least-once). On lost membership
nothing is committed and the handlers are cancelled (their results are discarded). `on_assigned:`, `on_revoked:`
and `on_lost:` of yours run after the processor's own work. `stats` returns a `ProcessorStats` (delivered, processed, failed, skipped, in_flight, queued, commits,
stale_commits, committed_offsets, watermarks, paused, assigned); it is for tests and operators.
