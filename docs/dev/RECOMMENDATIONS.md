# Review recommendations

A code review of async-kafka at `bd93529` (2026-11-28), version 0.0.1 (pre-1.0, unreleased). It covers the
internal design of `lib/async/kafka/` (the generated codecs in `protocol/messages/` excluded) and the
user-facing API. Paths are relative to `lib/async/kafka/` unless they start with another top-level folder. The
line numbers belong to that commit. Claims marked **(verified)** were re-checked by hand against the code; the
others come from a careful read and are worth confirming before you act on them.

Priorities: **High** pays off the most or blocks other work, **Medium** is worth doing before 1.0, **Low** is
cleanup. "Breaking" marks public API changes; since the gem is unreleased, they are cheapest now.

## Contents

- [What already works well](#what-already-works-well)
- [Part 1: Internal design](#part-1-internal-design)
- [Part 2: Public API and DSL](#part-2-public-api-and-dsl)
- [Suggested order](#suggested-order)

## What already works well

- **Accumulator is pure** (`producer/accumulator.rb`): no I/O, no fibers, an injected clock. Batch serials
  leave a 2³² gap so a batch can be split in place, and the sequence bookkeeping is explicit. It is the most
  testable part of the producer.
- **The ambiguous-outcome tracking is careful and correct.** Each request in `Connection` records whether it
  was written (`write_started` / `on_write`), `with_request_sent` copies that when one failure fails several
  requests, and `Batch#written?` feeds the idempotence decisions in `Sender`.
- **Races are handled with simple primitives.** A token on each partition's state (`positions.rb:45-47`) makes
  late fetch responses harmless. The level-triggered `Wakeup` and the counted `Notifier` (`wakeup.rb`) cannot
  lose a wakeup. `Deadline.within` shares one budget across steps, and its exception is not a StandardError, so
  an inner `rescue` cannot swallow it. Connections keyed by owner keep one client's cancellations from failing
  another client's requests.
- **Two layers that make sense.** `Async::Kafka.consume` / `Processor` (run a handler per message, commit
  finished offsets) sits over a Java-like `Consumer`. The commit rule is easy to state (last finished
  message + 1), there are only two knobs (`commit:` and `ordering:`), and the default `ordering: :partition` is
  the safe one.
- **Consistent conventions.** Every duration is in seconds. Option errors name the option and the bad value.
  `on_error:` takes `:raise`, `:skip` or a callable. The security options are the same on every client, and
  secrets are filtered from `inspect`. `Producer.open` / `Consumer.open` exist, and so do enumerator forms of
  `each_record` / `each_batch`.

---

## Part 1: Internal design

### High

#### I-H1. Metadata refresh is written four times or more, with different freshness rules

- **Producer:** `start_refresh`, `request_refresh`, `refresh_topic` and `wait_for_topic` (`producer.rb:307-317`,
  `491-547`, `626-716`). That is about 150 lines and 9 instance variables of bookkeeping (`producer.rb:176-185`).
- **Fetcher:** a second, different algorithm based on sequence numbers (`fetcher.rb:427-440`, `509-565`).
- **Single-flight helpers:** `Cluster::Flight` (`cluster.rb:27-53`) and `Coordinator::Flight`
  (`consumer/group/coordinator.rb:50-71`) are near copies.
- **Ad-hoc refreshes:** `Member#check_topics` and `#record_snapshot` (`member.rb:358-373`, `658-668`), and
  `Offsets#refresh` (`offsets.rb:145-149`).
- **Freshness is measured differently.** The producer ages each topic on its own (`producer.rb:638`), while the
  fetcher uses the age of the whole snapshot (`fetcher.rb:510`). `ClusterMetadata#merge_topics` resets
  `fetched_at` on every partial refresh (`metadata.rb:51-54`), so on a shared `Cluster` a refresh of another
  topic makes the consumer's topics look fresh.
- **A stall every 5 minutes (verified).** `Cluster#connection` calls `broker(node_id)`, which calls `metadata`
  (`cluster.rb:122-125`, `154-158`). That runs a metadata request for every topic in the cluster with
  `force: true` once the last full refresh is older than `metadata_max_age` (300 s), and partial refreshes never
  reset that timer. So every 300 s a sender's connect or a fetch blocks on a request that can return megabytes
  on a large cluster.

**Refactor:** one `Cluster::MetadataTracker` that owns the age of each topic, a
`mark_stale(topics, sent_at:)` call that returns an epoch to wait for, a single coalescing background refresher
with backoff, and a `SingleFlight` primitive. The producer and the fetcher then only call `watch(topics)`,
`stale!(topics, sent_at)` and `epoch_reached?(n)`. `broker(node_id)` should read the cached broker list and
refresh only when the node is missing.

#### I-H2. The error hierarchy is inconsistent

- **`retriable?` means two different things.** `ConnectionError#retriable?` means "safe to resend this
  request" (`!request_sent`, `errors.rb:45-47`), but callers usually ask "is this problem temporary?". The
  difference is worked around by hand at `producer.rb:694`, `fetcher.rb:416` and `fetcher.rb:552`, and by about
  15 lists like `rescue ConnectionError, NoBrokerAvailableError, KafkaError` (`member.rb:365/469/625/663/734`,
  `committer.rb:104/145`, `heartbeat.rb:109`, `offsets.rb:96`, `producer.rb:507/759`).
- **A separate protocol tree (verified).** `Protocol::Error < StandardError` (`protocol/errors.rb:6`) is not
  under `Async::Kafka::Error`, and there are two `UnsupportedVersionError` classes (`errors.rb:129`,
  `protocol/errors.rb:19`).
  - `Protocol::Message#encode` raises the protocol one (`protocol/message.rb:46`).
  - `Sender#deliver` rescues only the Kafka one and `Error`, then falls through to
    `rescue StandardError => e; @producer.fatal!(e)` (`producer/sender.rb:105-114`).
  - `BrokerFetcher` has the same shape (`consumer/broker_fetcher.rb:50-66`).
  - So an encoding error or a garbled response shuts down the whole client instead of failing one batch or
    partition.
- **`ConfigError < ArgumentError` (verified, `errors.rb:134`)** sits outside `Error`. On top of that, the
  producer raises a plain `ArgumentError` for most configuration problems (`producer.rb:133-141`, `158`,
  `357-360`) and `ConfigError` only for acks and idempotence, while the consumer always raises `ConfigError`
  (`consumer.rb:598-601`). `rescue Async::Kafka::Error` catches neither.

**Refactor:**
- Add `Error#transient?` (it defaults to `retriable?`; `ConnectionError` and `NoBrokerAvailableError` return
  true) and keep `request_sent?` for the idempotency question. The rescue lists then become
  `rescue Error => e; raise unless e.transient?`.
- Make `Protocol::Error` inherit from `Kafka::Error`, or wrap it at the `Connection` boundary as
  `Kafka::ProtocolError`, and merge the two `UnsupportedVersionError` classes.
- Raise `ConfigError` everywhere. See also A-H4.

#### I-H3. `Group::Member` keeps its state in flags and has six overlapping shutdown paths

- **The state is spread over 8 variables:** `@state`, `@mode`, `@lost`, `@idle`, `@closing`, `@in_callback`,
  `@rejoin_reason` and `@snapshot` (`member.rb:83-104`). `closed?` returns `@closing` (`member.rb:109`), which
  is not the same as `state == :closed`. The transitions are scattered: `:rebalancing` at lines 395 and 411,
  `:joining` at 489, `:syncing` at 541, `:stable` at 640, `:closed` at 194, 259 and 269.
- **Six ways to shut down:** `unsubscribe` (201-242), `close` + `final_steps` (247-260, 738-763), `abandon!`
  (266-274), `orphaned!` (189-198), `leave_idle` (392-404) and `fail!` (788-796). Each repeats its own subset
  of: stop the heartbeat, stop the task, drop the connection, hold the positions, run a callback, commit,
  revoke, forget, leave the group, reset the identity.
- **Copy-paste pairs:** `run_callback` and `run_callback_for_close` (688-705, 765-777); `auto_commit`,
  `commit_on_revoke` and `commit_now` (345-355, 434-444, 779-786) differ only in their log text.
- **Orphan detection lives in three places:** `OwnerWatch` (`consumer.rb:198`), the member fiber
  (`member.rb:308`, `330`) and the heartbeat (`heartbeat.rb:62`).

**Refactor:** a table of states and allowed transitions with a `transition!(to)` that rejects illegal moves.
Then one `give_up_assignment(callback: :on_revoked | :on_lost | nil, commit:)`, one
`stop_fibers(drop_connection:)`, one `safe_commit(context)` and one `invoke_callback(name, partitions)`. Keep
`OwnerWatch` as the only orphan detector.

#### I-H4. `Producer` is a god object, and `Sender` reaches into it (done)

**Done:** `Producer::Config`, `RecordInput`, `Lifecycle` (`:open`/`:closing`/`:closed`/`:failed`), `Dispatcher` and
`Sender::Context` now exist, and producer id management lives in `Idempotence`; `producer.rb` is 847 -> 466 lines.
Corrections to the text below: the readers were 13 `attr_reader`s plus 5 `@api private` methods (`random` and
`retry_backoff` were never readers).

- `producer.rb` (814 lines) holds: option checking (98-170), input normalization (394-465), waiting for topic
  metadata (478-547), the dispatcher (573-622), refresh bookkeeping (626-716), `InitProducerId` (730-785), the
  callback fiber (555-569) and shutdown (791-811).
- 16 `@api private` readers (67-69) exist so that `Sender` can reach `accumulator`, `idempotence`, `retries`,
  `random`, `retry_backoff`, `delivery_timeout` and more (`producer/sender.rb:76-83`, `122`, `139`, `172`,
  `286-291`).
- The lifecycle is four flags (`@closing`, `@closed`, `@close_done`, `@fatal`, lines 186-190). The `ensure` in
  `dispatch_loop` flips three of them at once (585-589), and `check_open!` (389-392) works the state out from
  them.

**Refactor:**
- `Producer::Config` (a validated Data object) and `Producer::RecordInput` (topic, bytes, headers, timestamp,
  partition).
- Move `start_init_producer_id`, `init_producer_id` and `reset_producer_id` into `Idempotence`, which becomes an
  IdempotenceManager.
- A `Producer::Dispatcher` for scheduling, expiry and senders, with metadata handled as in I-H1.
- Hand `Sender` a narrow context (config, accumulator, idempotence, plus `on_refresh`, `on_fatal` and `wake`
  lambdas).
- Replace the four flags with one lifecycle value: `:open`, `:closing`, `:closed` or `:failed`.

### Medium

#### I-M1. Producer and Consumer set up the same way but close differently

- **Duplicated setup:** the reactor check and the `bootstrap_servers:` / `cluster:` exclusivity
  (`producer.rb:105-108`, `consumer.rb:140-144`), `self.open` (71-78, 77-84), building a cluster the client owns
  (161-163, 188-189), `OwnerWatch` (196, 198), and closing owned connections and the cluster
  (`producer.rb:805-806`, `consumer.rb:476-477`, and again at 493-494). `Consumer#close` and `#abandon`
  (457-482, 487-495) duplicate each other.
- **Different semantics for a second close:** a second `Producer#close` waits for the first one to finish
  (`producer.rb:274-278`). A second `Consumer#close` returns at once (`return self if closed?`,
  `consumer.rb:458`), while the first is still running callbacks and committing and the sockets are still open.

**Refactor:** a `ClientLifecycle` mixin with `setup_cluster!`, `start_owner_watch` and `close_once { ... }`,
which runs the body once and makes every later caller wait for it.

**Done:** `lib/async/kafka/client_lifecycle.rb` (`Producer` and `Consumer` include it). `setup_cluster!` checks the
reactor and the `bootstrap_servers:` / `cluster:` rules, splits and validates the options, and builds the owned
cluster; `start_owner_watch`, `release_cluster!` (owned connections, then the cluster if the client built it) and
`self.open` are shared too. `close_once` is a `CloseLatch` (first caller runs the body, the rest wait, also when the
body raised or was cancelled); `Producer::Lifecycle` keeps that same latch as its `done!`/`wait_done`, so "closing
started" and "shutdown done" are stored once. `Consumer#close` and `#abandon` end in one `release!`, and a second
`Consumer#close` now waits for the first. A rebalance callback that calls `close` while a close waits for it returns
at once (the consumer tracks the tasks running its callbacks; no change to `member.rb` was needed).

#### I-M2. Option checking and defaults are scattered

- There are three different `positive!` helpers (`producer.rb:357` raises `ArgumentError`, `consumer.rb:598`
  raises `ConfigError`, `processor.rb:298-304` has two more), plus `Connection.validate_max_in_flight!` and an
  inline check for `owner_check_interval` (`producer.rb:125-127`).
- Shared defaults are repeated in both signatures: `retry_backoff: 0.1`, `retry_backoff_max: 1.0`,
  `request_timeout: 30`, `metadata_wait: 60`, `owner_check_interval: 1.0`. `consumer.rb:186` hard-codes
  Cluster's `metadata_max_age` default (300) a second time.
- Cluster options (`metadata_min_age`, `metadata_max_age`, `connect_timeout`, `request_timeout_overhead`) are
  not checked at all.
- Topic names are checked by different rules: the producer rejects `"."` and `".."` (`producer.rb:59`, `395`),
  the consumer does not (`consumer.rb:69`, `253`, `631`).

**Refactor:** a small `Config` module with option schemas (name, default, check) shared by Producer, Consumer
and Cluster, and a single `Validate.topic!`. Pair it with the single `ConfigError` from I-H2.

**Done:** `Async::Kafka::Options` (`Schema`, `COMMON`, `partition`) and `Async::Kafka::Validate`. `Producer::OPTIONS`,
`Consumer::OPTIONS`, `Processor::OPTIONS` and `Cluster::OPTIONS` hold name, default, check, unit, Java name and a
description; the shared defaults exist once in `Options::COMMON`, and the consumer's group-settings fallback reads
the cluster's real `metadata_max_age`. The Cluster options are validated now. Three of the claims above were
already out of date: the producer's `positive!` had become a `ConfigError` with I-H2 (it was in `Producer::Config`,
not `producer.rb:357`), and the consumer did reject `"."` and `".."` (it called `TopicPartition.check_topic!`, which
has the same test), so the only real duplicate was `RecordInput.validate_topic!`, now removed in favour of
`Validate.topic!`. The name `Config` was not used for the module: `Producer::Config` already names the validated
settings object.

#### I-M3. Retry and backoff code is copy-pasted

- `Retry.backoff(n, retry_backoff, retry_backoff_max, 2, 0.2, random)` with the literal `2, 0.2` appears at 12
  call sites (`producer.rb:513/634/678/774`, `sender.rb:290`, `fetcher.rb:405/489/536`, `committer.rb:115/149`,
  `heartbeat.rb:85`, `member.rb:484`, `offsets.rb:116`).
- Six loops are written by hand, each with its own deadline, attempt counter, backoff and `last_error`:
  `Committer#commit` and `#fetch` (`committer.rb:76-155`), `Offsets#lookup` (`offsets.rb:80-122`),
  `Producer#wait_for_topic` (491-517) and `#init_producer_id` (744-776), and `Member#join_and_sync` (453-481).
- `Retry.run` is used exactly once (`coordinator.rb:168`).

**Refactor:** a `Backoff` value built once from the settings (`backoff.delay(attempt)`), and a
`Retry.until_deadline(deadline, classify:) { |attempt| ... }` that keeps `last_error`. The six loops shrink to
their real logic.

#### I-M4. Timed waits and single-flight are reimplemented about 8 times

- The same pattern, a private `Expired` exception plus `with_timeout` plus a condition loop, appears in
  `Wakeup` (`wakeup.rb:11-36`), `Notifier` (49-76), `Accumulator#wait_for` (`accumulator.rb:334-343`),
  `DeliveryHandle` (`producer/delivery.rb:15-45`), `Processor#wait_until` (`processor.rb:96`, `409-415`),
  `Coordinator::Flight::Expired`, `Producer::MetadataWaitExceeded` (519) and `Sender::DeliveryBudgetExceeded`.
- `Cluster::Flight` and `Coordinator::Flight` are the same class.

**Refactor:** one `Waiting.wait(condition, timeout) { done? } -> true/false` and one `SingleFlight`. Less code,
and fewer places for cancellation bugs to hide.

#### I-M5. The producer callback queue is unbounded and bypasses backpressure (verified, done)

**Done:** a settled record with a callback keeps its buffer room until the callback fiber takes it off the queue.

`@callbacks = Async::Queue.new` (`producer.rb:191`) is filled in `entry_settled` (557), but the buffer space is
released before that, in `settle_batch` (`accumulator.rb:283-285`). With a slow callback, `produce` never
blocks while the queue (callback + handle + report per record) grows without limit.

**Fix:** a bounded queue (`Async::LimitedQueue` sized to `max_buffered_records`), or keep the record's buffer
space reserved until its callback has been taken off the queue.

#### I-M6. Hot paths rescan everything on each wakeup, and some tables never shrink (done; see docs/PERFORMANCE.md)

- **Consumer:** `Fetcher#take` wakes every broker fiber on each poll that returns records (`fetcher.rb:310`).
  Each fiber then scans all partition states (`fetchable`, 232-239; `idle_timeout`, 242-250), so a poll costs
  O(brokers × partitions). The manager's `schedule` scans all states four times (`route` 468, `start_resets`
  579, `ensure_brokers` 568, `refresh_schedule` 513).
- **Processor:** `pause_if_full` calls `@consumer.buffered_partitions` (`consumer.rb:387`, which allocates over
  all states) once per partition (`processor.rb:423`, `472`): O(P²) on each loop while saturated.
- **Producer:** each wakeup runs `leaderless_topics` (`accumulator.rb:163`), `expire` (229) and `next_deadline`
  (256) over all queues, plus the topic ages (`producer.rb:638`), and a wakeup follows every completed request
  (`sender.rb:68`).
- **Tables that never shrink:** the Accumulator's `@queues`, the Producer's `@known_topics` and
  `@partition_cache`, and the Fetcher's `@brokers`. `@known_topics` also drives the age-based refresh (643), so
  the producer keeps refreshing every topic it ever wrote to.

**Refactor:** index the partition states by leader in `Positions`; wake only the broker whose partitions
changed; keep a set of partitions that have buffered data; give the Accumulator a deadline heap and a
leaderless set; drop idle queues and topics after a TTL.

#### I-M7. Each produced byte is copied 5-6 times (done except two items measured without gain; see docs/PERFORMANCE.md)

- `RecordBatch.build` wraps every record again even when it already is a `Record`
  (`record_batch.rb:109-113`), builds a fresh `Encoder` and calls `to_s` per record (172-188), copies the
  payload into `tail` (134-137) and `tail` into `out` (140-143).
- Then the `ProduceRequest` encode copies it, `header.encode(...) + body` copies it (`connection.rb:359`), and
  `Framing.frame` copies it once more with `[len].pack << payload.b` (`protocol/header.rb:116-118`; `.b` always
  copies).
- The `Encoder` primitives allocate an Array and a String per call (`[v].pack`, `encoder.rb:24-55`).
  `write_varint` allocates a String per byte (`.chr`, 199-206), and `raw` checks `ascii_only?` on every value
  (181).

**Refactor:** build the batch in one buffer and patch the length and CRC afterwards (`pack(..., buffer:)` or
`bytesplice`); skip the re-wrap for real `Record`s; write with `io.write(prefix, header, body)` instead of
concatenating; add a one-byte fast path for varints below 128.

**Status:** done, with the measurements in docs/PERFORMANCE.md. `RecordBatch.build` writes one buffer and patches the
length and CRC afterwards (`bytesplice`), does not re-wrap `Record`s, and computes each record's length from its
field sizes instead of encoding it twice (-46% without the CRC); `Connection#write_request` writes
`io.write(prefix, header, body)`; `write_varint` no longer allocates a String per byte (-15% to -30%); `Encoder#raw`
skips the `ascii_only?` check and copy on Ruby 3.4+ (-30% to -50%). Two items were measured and left out:
`pack(..., buffer:)` for the fixed-width ints (no gain) and skipping the `.b` in `Framing.frame` (no gain; the claim
above that `.b` always copies is wrong: it shares the buffer copy-on-write, the real copies were `<<` and
`header + body`). A separate one-byte varint branch was not needed: the loop already takes it. Also note what the
numbers showed: the pure-Ruby CRC is 62-93% of `build`, so the copies together were about 1.3 ms of a 3.3-19 ms
batch of 500 records; see I-M8.

#### I-M8. Decoding runs a pure-Ruby CRC on every batch and builds two objects per record (done; the retained-slice concern is narrower than written; see docs/PERFORMANCE.md)

- `CRC32C.pure` runs on every batch built and every batch fetched (`record_batch/crc32c.rb:41-70`;
  `record_batch.rb:138`, `213`). An `implementation=` hook exists, but nothing plugs in a native implementation
  automatically.
- `decode_records` builds a `Record` and a headers Array per record (`record_batch.rb:242-266`), and
  `FetchParser.collect` then builds a second object, `ConsumerRecord`, for each one
  (`consumer/fetch_parser.rb:92-99`).
- Not measured: keys and values are `byteslice`s of the decompressed or response buffer. In CRuby a slice past
  the embedded size shares its parent string, so one small value an application keeps can hold a whole fetch
  response in memory.

**Refactor:** detect a native CRC-32C behind the existing hook (as an optional dependency); let
`decode_records` take a record factory so `FetchParser` builds `ConsumerRecord`s directly; possibly `dup`
values that are much smaller than their buffer.

**Status:** done. `CRC32C` picks up an installed `digest-crc` (`digest/crc32c`) automatically, inside a rescue of
`LoadError`, with no gemspec dependency, and `ASYNC_KAFKA_PURE_CRC32C=1` forces pure Ruby (a native CRC makes the CRC
step 14x faster: 500 KB in 1.25 ms instead of 17.9 ms, and consume/produce of 1 KB records 4x in the macro run).
`RecordBatch.decode` / `decode_all` take `record_factory:` and `FetchParser` builds `ConsumerRecord`s directly (-12%
per record). **The retained-slice claim was wrong as written:** on Ruby 3.4.7 only a slice that reaches the end of its
parent shares it (200 mid-buffer slices of 100 B hold 31 KB, tail slices 195 MB). In the decoder that can only be the
last header value of the last record of a batch; that one value is now copied (13.2 MB retained by 50 kept values
before, 14 KB now). No other value is copied. Also added: a one-byte fast path in `Decoder#uvarint`/`#varint`.

### Low

#### I-L1. The removed `batch_sealed` hook is still half there (verified)

- `Partitioner::Default#batch_sealed` is still public (`partitioner.rb:74-76`), and the producer still wires it
  up for any `Partitioner::Default` (`producer.rb:169`). A user subclass that overrides it is still called,
  which contradicts the CHANGELOG's "removed".
- The rescue-and-log in `Accumulator#notify_sealed` (`accumulator.rb:383-387`) only made sense for user code.
- Other leftovers: stale comments (`accumulator.rb:42-43` names collaborators that don't exist; line 86
  documents a `closed_check` argument that is really a block), the `producer/wakeup.rb` shim that is still
  required (`producer.rb:20`, `sender.rb:8`), the unused `Accumulator#unsettled_count`, a dangling comment at
  `fetcher.rb:41`, and an unused `_topics` parameter (`fetcher.rb:559`).

**Fix:** keep the sticky partition inside the producer. The Accumulator already knows when it seals a batch,
so it can own the sticky partition per topic and pass it to `Default` (e.g. `sticky:`). `Default` then has no
state and the callback disappears.

**Done:** all of it. The accumulator keeps `topic => Sticky(partition, open)`, closes it when it seals the batch of
that partition and drops it with the topic's last queue (eviction), so it is bounded like the queues. `Default#call`
takes `sticky:` (the open sticky partition) and `after:` (where the rotation goes on from) and is stateless; the
rotation is "the next available partition after `after`" instead of a per-topic cursor. Only `Default` (and
subclasses) receive the extra keywords; every other callable gets the documented ones. `RoundRobin` still keeps a
cursor per topic ever seen (it is not wired to the producer; left as it is). The stale comments, the
`producer/wakeup.rb` shim, `unsettled_count` and the dangling fetcher comment are gone; the `_topics` parameter of
`fetcher.rb` no longer existed. Also removed the `logger:` argument of `Accumulator`, whose only use was the rescue.

#### I-L2. Error codes are hard-coded numbers even though a generated table exists

The constants in `sender.rb:17-26`, `Group::Codes` (`coordinator.rb:15-29`), and literals at
`fetcher.rb:322`, `497-501`, `619`, `cluster.rb:156-173` and `producer.rb:504-505`, `769`. Generate named
constants (for example `Errors::Code::NOT_COORDINATOR`) from `TABLE` in `errors/codes.rb`.

#### I-L3. The injected logger and clock are only partly used

- The producer accepts `logger:` but calls `Console` directly in `fatal!`, `run_callbacks` and the refresh code
  (`producer.rb:342`, `566`, `679`). Consumer, Fetcher and Member have no logger at all (23 `Console` calls in
  `member.rb`).
- There are 7 separate `MONOTONIC_CLOCK` / `CLOCK` definitions. `Consumer#close` uses the constant instead of
  `settings.clock` (`consumer.rb:465`, `504`), and `Processor#drain` ignores its injected clock
  (`processor.rb:380`).

**Fix:** one runtime context (logger, clock, random) passed down the object graph.

**Done:** `Async::Kafka::Runtime = Data.define(:logger, :clock, :random)` (`lib/async/kafka/runtime.rb`; defaults
`Runtime::LOGGER`, `Runtime::CLOCK`, `Runtime::RANDOM`). `logger`, `clock` and `random` are options of
`Options::COMMON`, so `Producer`, `Consumer`, `Processor` and `Cluster` all take them; each builds its Runtime once
(`Producer::Config#runtime`, `Consumer::Settings#runtime`, `Cluster#runtime`, the Processor's `@runtime`) and hands it
down: the producer's `fatal!` and callback loop, the consumer's `Fetcher`, `Member`, `Heartbeat`, `Coordinator` (through
the settings), the `Cluster`'s `Connection`s, `MetadataTracker` and `Security`, and `Consumer#close` and
`Processor#drain`. No `Console` call remains outside `runtime.rb`, and there is one clock definition
(`test/async/kafka/runtime.rb` greps `lib` for both). Clients now pass the whole runtime to the Cluster they build.
A shared `cluster:` keeps its own runtime for what it creates (connections, tracker, metadata ages); the client's runtime
serves the client's own components. Kept on purpose: `Deadline` and the heartbeat session clock use the real monotonic
clock (they bound real `with_timeout` timers or the broker's real session), and the leaf helpers `Retry`, `Offsets`,
`Accumulator` and `CommitPolicy` still take a plain `clock:` / `random:`.

What the review text got wrong: `Member` had 22 `Console` calls (not 23), the metadata refresh code (tracker) already
logged through an injected logger, the line numbers were stale, and it did not list the `Console` calls of `Fetcher`,
`Coordinator`, `Heartbeat` and `Consumer#commit_async`. The producer's `@logger` was assigned but never used.

#### I-L4. The processor uses `ArgumentError` for control flow

`pause_if_full` and `resume_if_drained` rescue `ArgumentError` (`processor.rb:476`, `485`) to notice that a
partition is no longer assigned (raised at `fetcher.rb:298`). That also swallows `ConfigError` and real
programming errors. Use a `NotAssignedError < StateError`, or check `consumer.assigned?(tp)` first.

#### I-L5. `Connection` mixes request multiplexing with SASL re-authentication

The logic that admits, parks and replays requests around a re-authentication (`admitted`, `park`,
`replay_parked`, `reauthenticate`; `connection.rb:381-420`, `541-615`) lives inside the multiplexer. Move it to
a `ReauthGate` object that owns `@admitted`, `@parked`, `@drained` and `@slot_freed`. Separately, the success
path builds diagnostic strings for every request (`connection.rb:168`, `261`); build them only when needed.

**Done:** `Connection::ReauthGate` (`lib/async/kafka/connection/reauth_gate.rb`) owns `@active`, `@admitted`,
`@parked`, `@drained` and `@slot_freed` and has `admit`, `drain`, `replay`, `release_all`; `Connection` keeps the SASL
exchange and the timer (`reauthenticate`, `reauth_loop`). `connection.rb` went from 637 to about 570 lines. The
diagnostics are lazy: `Deadline.within` takes a callable message (called with a `detail` only when the deadline is
missed) and `perform` / `send_without_response` / `deadline_for` build no text on success (one lambda per request
instead of up to four interpolated strings).

---

## Part 2: Public API and DSL

### High

#### A-H1. The README has no quick start and opens with internals

`README.md` starts with "Work in progress", then protocol codegen, RecordBatch, Cluster and Retry. The first
producer example is at line 173, after about 95 lines of security reference. A first-time user meets protocol
internals before anything they would call.

- Reorder: install, quick start, producer, consumer, processing, security, runner. Move codecs and protocol to
  `docs/INTERNALS.md`, the test setup to `docs/TESTING.md` and the security option reference to
  `docs/SECURITY.md`.
- State the reactor requirement (`Sync do ... end`) once, up front. Move the async-runner Gemfile details under
  "Optional".
- Add an install line, the supported Ruby version (3.3+) and the supported broker versions.
- The "Try it" section and [`examples/README.md`](../../examples/README.md) are a first step.

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Producer.open(bootstrap_servers: "localhost:9092") do |producer|
    producer.produce_sync("orders", {id: 1}.to_json, key: "1")
  end

  Async::Kafka.consume(["orders"], bootstrap_servers: "localhost:9092", group_id: "demo",
    auto_offset_reset: :earliest) {|message| puts message.value}
end
```

#### A-H2. There is no admin API, so a first try fails at step one

Topics are not auto-created (README "Producer"). Without the Kafka CLI, a new user's first `produce` waits
`metadata_wait` (60 s) and then raises `UnknownTopicOrPartition`. The examples work around this with a
`CreateTopicsRequest` helper (`examples/support.rb`). Non-breaking proposal:

```ruby
Async::Kafka::Admin.open(bootstrap_servers: "localhost:9092") do |admin|   # or Admin.new(cluster: cluster)
  admin.create_topic("orders", partitions: 3, replication_factor: 1,
    config: {"retention.ms" => "86400000"}, if_not_exists: true)
  admin.topics                     # => [TopicInfo, ...]
  admin.delete_topic("orders")
  admin.describe_group("billing")
  admin.delete_group("billing")
end
```

At the very least, make the `UnknownTopicOrPartition` message say "topics are not auto-created; create it
first".

#### A-H3. A topic-partition is a bare `["orders", 0]` Array, used inconsistently (breaking unless both forms stay)

**Done** (consumer and processor): `Async::Kafka::TopicPartition`; the three-argument `seek`/`position` forms were removed, not deprecated.

- `seek(topic, partition, offset)` (`consumer.rb:351`) and `position(topic, partition)` (363) take separate
  arguments. `pause(*partitions)`, `resume` and `seek_to_*` take Arrays, and a heuristic tells one pair from a
  list of pairs (a private helper, since removed). `assign`, `beginning_offsets` and `commit` take Arrays,
  or Hashes keyed by Arrays.
- An invalid pair raises "expected [\"topic\", partition]" without saying anything about the topic-name rule
  enforced by `normalize_tp` (`consumer.rb:629`).

Proposal: `TopicPartition = Data.define(:topic, :partition)` that also destructures like an Array
(`to_ary`, `deconstruct`). Accept both forms everywhere, and return `TopicPartition` from `assignment`,
`positions`, `committed` and the processor stats.

```ruby
tp = Async::Kafka::TopicPartition["orders", 0]
consumer.seek(tp, 100)              # seek(["orders", 0], 100) also works
consumer.position(tp)
consumer.seek("orders", 0, 100)     # kept as a deprecated form
```

Decide before 1.0: these Arrays already appear as Hash keys in `commit(offsets)`, `committed_offsets` and
`watermarks`.

#### A-H4. Users can't tell what to rescue (breaking, small)

- `ConfigError < ArgumentError` (`errors.rb:134`), so `rescue Async::Kafka::Error` misses it (see I-H2).
- `WaitTimeoutError` (`errors.rb:147`) and `RequestTimeoutError` (69) are unrelated classes.
  `ProducerClosedError`, `ConsumerClosedError`, `StateError` and `ReactorRequiredError` sit next to
  `ConnectionError` and `KafkaError` with no grouping classes between them.
- The README never says what to rescue.

Proposal: add an "Errors" section with the tree, and grouping classes:

```text
Async::Kafka::Error
 ├─ ConfigError                 # include a marker module so `rescue ArgumentError` keeps working
 ├─ ClosedError                 # ProducerClosedError, ConsumerClosedError
 ├─ TimeoutError                # WaitTimeoutError, DeliveryTimeoutError, RequestTimeoutError
 ├─ ConnectionError, AuthenticationError, TlsError
 ├─ KafkaError                  # Errors::* broker codes
 └─ CommitFailedError, ConsumerFatalError, ProducerFatalError, ...
```

#### A-H5. The processor is passed by guessing the handler's arity

**Done:** `|message|` is the only form (`takes_processor?` is gone, no shim). A handler that needs the processor creates it (`Processor.new(...)` + `run`); the runner keeps `kafka_processor`.

`processor.rb:737-751` checks the handler's parameters (`takes_processor?`) to decide whether to call it with
`(message, processor)`. That has edge cases the code has to handle specially (`proc {|m, p = nil|}`,
`|*args|`, `&:sym`). It also behaves differently from the runner's `consume`, which passes the block straight
to `Processor#run` and exposes the processor as `kafka_processor` instead. Proposal: make it explicit
(`with_processor: true`), or make `|message|` the only form and offer the processor through a documented
accessor. Either way, document it in the README; today it is only a code comment.

### Medium

#### A-M1. No serialization helpers; the record shape is raw

**Done** (`headers_hash`, `topic_partition`, `time`, `raw_key`/`raw_value`, `Message` alias, producer serializers, consumer/processor deserializers). The `Record` vs `ConsumerRecord` split is only documented, not merged.

`ConsumerRecord` (`consumer/record.rb:11`) gives binary Strings and headers as `[[key, value], ...]`, so every
user writes `JSON.parse(record.value)` and `record.headers.to_h`. `Producer#produce` requires a String value
(`bytes_arg`), and `produce("t", {a: 1})` raises an `ArgumentError` that doesn't suggest serializing.
`Record` (`record_batch/record.rb`) and `ConsumerRecord` are different classes, which confuses people.

```ruby
# Additive helpers on ConsumerRecord
record.headers_hash        # => {"trace" => "abc"} (last value wins; #headers stays as pairs)
record.topic_partition     # => TopicPartition
record.time                # => Time

# Optional serializers (the default stays raw)
Async::Kafka::Producer.new(..., value_serializer: ->(v) {JSON.generate(v)})
Async::Kafka.consume(["orders"], ..., value_deserializer: ->(bytes) {JSON.parse(bytes)}) {|m| m.value}
```

#### A-M2. Committing by hand is error-prone

`commit(offsets = nil, sync: true)` (`consumer.rb:287`) takes `{["t", 0] => next_offset}`, so the caller must
compute `record.offset + 1`, the classic off-by-one. `commit` returns the offsets, but `commit(sync: false)`
returns a `CommitHandle`: two return types from one method.

```ruby
consumer.commit(record)               # stores record.offset + 1 for its partition
consumer.commit([record_a, record_b])
consumer.commit_async(offsets)        # => CommitHandle; commit(sync: false) stays
```

**Done:** `commit(what = nil)` takes a record, an Array of records, a Hash or nil and always returns the offsets; `commit_async(what = nil)` replaces `commit(sync: false)` (the `sync:` flag is removed, no shim). The "`commit(sync: false)` stays" line above was wrong for the final design: keeping it would have kept the two return types.

#### A-M3. Small inconsistencies in the produce and handle API

- `CommitHandle#wait(timeout = nil)` is positional (`consumer/group/commit_handle.rb:33`), while
  `DeliveryHandle#wait(timeout: nil)` takes a keyword. Make both keywords (breaking, tiny).
- `produce(topic, value, key:)` (`producer.rb:215`) differs from what ruby-kafka, WaterDrop and the Java
  client users are used to; `produce("orders", "k", "v")` raises `ArgumentError`. The current form is fine;
  document it and consider a `produce_many(topic, records)`.
- Add a helper to wait on many handles: `DeliveryHandle.wait_all(handles)`.

**Done:** `CommitHandle#wait(timeout: nil)`, `DeliveryHandle.wait_all(handles, timeout: nil)` (waits for all, then raises the first failure in order), `Producer#produce_many(topic, records)` (up-front validation). The `produce(topic, value, key:)` form is documented in the README. Line numbers quoted above were off (`produce` is at `producer.rb:221`).

#### A-M4. The option lists are huge and flat

- `Producer#initialize` takes 27 keywords (`producer.rb:98-104`), `Consumer#initialize` about 37
  (`consumer.rb:131-139`) plus `**cluster_options`, and `Processor` about 25 more. Test hooks (`clock:`,
  `random:`, `owner_check_interval:`) sit next to user options.
- A misspelled keyword lands in `**cluster_options` and fails in `Cluster#initialize` with a bare
  `unknown keyword` error.

Proposal: an options reference per class in `docs/OPTIONS.md` (name, default, unit, Java equivalent), built
from the comments at `producer.rb:78-96` and `consumer.rb:91-128`; mark the test hooks `@api private`; add a
"did you mean" hint for unknown keywords. Optionally, frozen `Producer::Config` / `Consumer::Config` objects
that can be shared.

**Done:** `docs/OPTIONS.md` is generated from the schemas (`rake docs:options`; a test compares the checked-in file
with the generator output and so also fails when an option is added without regenerating). A misspelled option
raises `ConfigError` with a "did you mean" hint, for `Producer`, `Consumer`, `Processor` and `Cluster`; the test
hooks (`clock:`, `random:`, `logger:`, `owner_check_interval:`, `parent:`) are `api_private` in the schema and
listed apart in the reference. `Producer::Config` is the frozen settings object (it was already one); a
`Consumer::Config` was not added (the consumer keeps `Settings` and `Group::Settings`). The counts above were a bit
off: `Producer.new` took 28 keywords and `Consumer.new` 32 (not 27 and about 37). There is no `Admin` class, so no
Admin section.

#### A-M5. Lifecycle: the reactor requirement and missing `ensure` in the README

- Every client raises `ReactorRequiredError` outside a reactor (`producer.rb:105`, `consumer.rb:140`), and
  `Async::Kafka.consume` doesn't wrap `Sync` itself, so the smallest script needs `Sync do ... end`.
- The README examples use `new` and a manual `close` without `ensure`; `Producer.open` / `Consumer.open` exist
  but are not shown.
- When you press Ctrl-C, the `Interrupt` is raised in the reactor's main loop, not inside your task. The
  client still shuts down gracefully, but scripts have to rescue `Interrupt` outside `Sync` to avoid a
  backtrace (see `examples/04_consumer_group.rb`).

Proposal: let `Async::Kafka.consume` wrap `Sync` when no reactor is running (inside one, `Sync` just runs the
block); use `.open` in every README example; document the `Interrupt` pattern, or handle it in `consume`.

#### A-M6. Handlers are hard to test

**Partly done:** `ConsumerRecord.build` and the README stats list. Still open: an `async/kafka/testing` module exposing the fake broker, and a `Processor` that accepts a ready-made record source.

`Processor.new` always builds a real `Consumer` (`processor.rb:180`), and the in-process fake broker
(`test/async/kafka/fake_broker.rb`) is not shipped. A user testing a handler has to build a `ConsumerRecord`
with nine required fields by hand. Proposal: a documented
`ConsumerRecord.build(topic:, value:, partition: 0, offset: 0, key: nil, headers: [], timestamp: Time.now)`, and
optionally an `async/kafka/testing` module that exposes the fake broker. The README list of `stats` fields
(10) has already drifted from `ProcessorStats` (12; `stale_commits` and `assigned` are missing).

#### A-M7. `on_error` needs more documentation, and its default differs in the runner

`on_error:` takes `:raise`, `:skip` or `callable(error, message)`; "returns = handled, raises = fail" is
only described in prose. Add a dead-letter example:

```ruby
on_error: ->(error, message) {
  dlq.produce_sync("orders.dlq", message.value, key: message.key, headers: {"error" => error.class.name})
}
```

In the runner (`runner.rb:70-85`) the default is the job's `rescue_from`, while the core default is `:raise`.
State that next to the runner docs.

**Done:** the README (Processing, "Errors") has the dead-letter example and the runner section states the default.
(The README did not have a dead-letter example before, only a passing mention.)

### Low

#### A-L1. Seconds and milliseconds are mixed in the record API

**Done:** `offsets_for_times` accepts a `Time`, `record.time` exists.

Durations are seconds, but timestamps are milliseconds. `produce(timestamp:)` accepts a `Time`, while
`offsets_for_times` accepts only Integer milliseconds (`consumer.rb:438-441`). Accept `Time` there too, and add
`record.time`.

#### A-L2. Runner DSL

- `consume(topics, group:, ...)` (`runner.rb:70`) vs the core `consume(topics, group_id:, ...)`: accept
  `group_id:` as an alias in the runner.
- `ASYNC_KAFKA_COMMIT` overrides `kafka_defaults commit:`, which surprises people (it is documented).
- `KAFKA_BOOTSTRAP_SERVERS` is read only by the runner; the core could default `bootstrap_servers:` to it too.
- `kafka_defaults` keys are not checked until the first `consume`; check them when they're set.
- The `LoadError` message in `runner.rb` should name the required async-runner version (>= 0.2.0, GitHub only
  for now); 0.1.x from RubyGems fails later with a confusing `job_id` error.

**Done:** `group_id:` alias; `kafka_defaults` names are checked when set (`Options.partition` against the
Processor, Consumer and Cluster schemas, so the "did you mean" hint comes for free; values are still checked at
`consume`); the `LoadError` names async-runner 0.2.0 and the GitHub source, and a loaded async-runner older than
0.2.0 raises it too (checked with `Async::Runner::VERSION`); `Producer` and `Consumer` default `bootstrap_servers:`
to `ENV["KAFKA_BOOTSTRAP_SERVERS"]` in `ClientLifecycle#setup_cluster!` (not in `Cluster`, which is the low-level
object; documented in the README and `docs/OPTIONS.md`). `ASYNC_KAFKA_COMMIT` stays as documented.

#### A-L3. Small naming points

- The handler parameter is called `message` everywhere, but the class is `ConsumerRecord`. Consider an
  `Async::Kafka::Message` alias.
- `each_record(**options)` forwards only `timeout:` and `max_records:`; spell them out in the signature.
- Check whether `seek_to_beginning` with no arguments means "every assigned partition", as in Java (not
  verified).

**Done:** `each_record(timeout:, max_records:)` spells the keywords out (`each_batch` already did; unknown keywords now raise `ArgumentError` for both). The `Message` alias exists. `seek_to_beginning` without arguments already means every assigned partition (verified in `consumer.rb`, `reset`).

#### A-L4. Mark `Cluster` and `Retry` as advanced

`Cluster#request(node_id, message)` takes generated protocol messages, and the README shows it as a main API.
Mark `Cluster#connection`, `#request` and `Retry` as advanced in the docs. Sharing a `cluster:` between clients
is a good feature that is only mentioned inside a code comment; document it.

---

## Suggested order

1. **Errors and shared primitives (I-H2, A-H4, I-M3, I-M4).** Small and cheap, and they make the larger
   refactors easier.
2. **First-run experience (A-H1, A-H2).** Reorder the README, add a minimal `Admin`, and improve the
   unknown-topic error.
3. **Metadata tracker (I-H1).** The biggest payoff: it removes duplicated logic from both the producer and the
   fetcher and fixes the stall every 300 s.
4. **Public types before 1.0 (A-H3, A-H5, A-M1, A-M2, A-M3).** `TopicPartition`, an explicit handler contract,
   record helpers, `commit(record)`, keyword `wait`.
5. **Split the big classes (I-H3, I-H4, I-M1, I-M2).** A state table for `Member`, splitting `Producer`, a
   shared client lifecycle and option schemas.
6. **Performance (I-M5, I-M6, I-M7, I-M8; I-M6 to I-M8 done).** Bound the callback queue first (it is a memory-safety issue), then
   measure with `examples/07_benchmark.rb` before and after each hot-path change.
7. **Cleanup (I-L*, A-L*).**
