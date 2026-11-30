# async-kafka plan

A pure-Ruby, fiber-based Kafka client written from scratch on the [`async`](https://github.com/socketry/async) gem.
Nothing is taken from `ruby-kafka`. The design draws on research into franz-go (Go), kafkajs and platformatic/kafka
(JavaScript), and the official Kafka protocol definitions. Findings were gathered by reading public source and docs;
see "Unverified" at the end.

## Status as of 0.2.0

Version 0.2.0 is prepared and not yet released (`CHANGELOG.md`). Milestones 1 to 8 are done; milestone 9 is built
(cooperative-sticky and incremental rebalancing, B-19, PR #73; KIP-848 phase 1, opt-in, B-18, PR #77, with its
out-of-scope items open); milestone 10 is split into 10a (producer transactions, phase 1 built: protocol v1, B-12, PR #76)
and 10b (Admin, partial: topics, groups, configs and partitions, B-37). The notes below were written while the milestones were built: where the code
has moved on, a **Today** line says so. What is open is listed once, in [`BACKLOG.md`](BACKLOG.md), and the notes point
to its ids instead of repeating it. How to run things and where they live: [`STATUS.md`](STATUS.md). The review that
reshaped the code after 0.0.1 is [`RECOMMENDATIONS.md`](RECOMMENDATIONS.md).

## 1. Decisions

- Pure Ruby (>= 3.3), `async` 2.x, no `librdkafka`.
- The core depends only on `async`. The `async-runner` integration is an optional file.
- Two commit modes, switched with one setting (`commit:`).
- Per-partition ordering is the default (`ordering:`).
- Target brokers: Kafka 3.x and 4.x (KRaft). Protocol versions are negotiated per broker. **Today:** the unit suite, the
  codegen and most runs use 4.0.0; the CI integration matrix also runs 3.9.2 (PR #66); other 3.x brokers were not
  exercised (B-43).

## 2. What the research changes

| Finding | Design decision |
|---|---|
| Kafka ships machine-readable message definitions (`clients/src/main/resources/common/message/*.json`). franz-go generates codecs from a schema; kafkajs's hand-written per-version files are heavily copy-pasted. | Generate Ruby codecs from the official JSON: one class per message with `write`/`read` taking a version. A round-trip test checks them against the schema. |
| Wire quirks: the client-id in the request header is never compact; the ApiVersions response header is always v0; flexible request headers add an empty tagged-field byte. | Handle these in the header code with golden-byte tests. |
| franz-go and kafkajs pick the highest version both sides support; kafkajs ignores the broker's minimum. | `min(client max, broker max, user cap)`; raise a clear error if the result is below our minimum. |
| franz-go splits connections by request class so long polls do not block other requests. | One reader fiber per connection with writes serialised by a mutex (no writer fiber, see the milestone 4 notes), responses matched by correlation ID. Separate connections for fetch, produce and group traffic. |
| Fetch and JoinGroup need a read timeout longer than their own wait time. | Every request gets a deadline equal to its timeout plus overhead; a timeout closes the connection and fails everything in flight on it. |
| kafkajs only heartbeats as handlers make progress, so one slow handler triggers a group-wide rebalance. | A dedicated heartbeat fiber, independent of handlers. |
| kafkajs restarts the whole fetch pipeline on one handler error. | Failure and recovery are scoped to one partition. |
| kafkajs retries by count only; no cooperative rebalance or static membership. | Jittered backoff with a retry count and an overall deadline. Static membership from the start. |

## 3. Architecture

1. **Codec layer**: primitives and generated messages. RecordBatch v2 with CRC-32C. Gzip via `zlib`; snappy, lz4 and
   zstd are optional plug-ins registered by the user.
2. **Connection**: one reader fiber (writes are serialised by a mutex), an in-flight map, a configurable limit on
   pipelined requests. TLS via `OpenSSL::SSL`. SASL PLAIN, SCRAM and OAUTHBEARER with stdlib OpenSSL.
   Re-authentication drains in-flight requests and queues new ones in order (`Connection::ReauthGate`).
3. **Cluster**: a single metadata fiber with coalesced refresh requests and a minimum refresh interval (today
   `Cluster::MetadataTracker`, with per-topic freshness). Error classification with a retriable flag per error code.
   Leader-epoch tracking (today: the epoch is stored and sent as `current_leader_epoch`, and KIP-320 truncation detection
   is built: `last_fetched_epoch`, `diverging_epoch` and OffsetsForLeaderEpoch validation, PR #63, B-02).
4. **Producer**: bounded buffer per partition with a linger time. Murmur2 partitioning compatible with the Java client.
   Idempotence by default: up to 5 in-flight batches per partition, sequences assigned at send time, retried batches
   stay at the head of the queue.
5. **Consumer**: one fetch fiber per broker, at most one fetch outstanding (**today** up to two per broker, on two
   connections, so a newly ready partition does not wait for a long poll, PR #64, B-05), backpressure from handlers. Group
   coordination with the heartbeat in its own fiber. Pause and resume per partition.
6. **Admin**: basic topic and group calls. **Today:** `Admin` creates, lists and deletes topics, lists, describes and deletes
   groups, reads topic and broker configs, adds partitions, alters configs (SET/DELETE) and lists, alters, resets and deletes group offsets; the rest is not built (B-37).

API versions to target (confirmed against the JSON definitions and fixed in `ClientVersions::PREFERRED_MAX`,
`lib/async/kafka/versions.rb`): Metadata v12, Produce up to v11 (v13 needs Kafka 4.1+ brokers), Fetch v12, JoinGroup v7,
OffsetCommit v8, OffsetFetch v8 (**today** both v9 for every consumer, PR #77), ApiVersions v3 (B-04).

## 4. Consumer semantics

**Ordering (`ordering:`)**

- `:partition` (default). One message at a time per partition, in order. Different partitions run concurrently,
  bounded by the concurrency limit.
- `:key` (opt-in; implemented). Same key stays in order, different keys run concurrently. Offsets are committed up to the
  contiguous processed watermark.
- `:none` (opt-in; implemented). Maximum throughput, same watermark commit. Documented as unsafe for order-sensitive work.

Running one partition's messages in parallel reorders processing and makes "commit the next offset" unsafe, which is why
it is not the default.

**Commit modes (`commit:`)**

- `:batch` (default). Resolve offsets in memory after each message; commit on an interval or threshold. Always commit
  on revoke, on shutdown, and after a handler error for the offsets already done. At-least-once, fast.
- `:message`. Commit after each message finishes. Safer, slower.

The committed offset is always last processed + 1. A commit on revoke is synchronous and the rejoin waits for it.

**Shutdown.** Idempotent and safe to call from inside a handler: stop fetching, wait for in-flight tasks, commit, send
LeaveGroup.

## 5. async-runner integration (optional, `async/kafka/runner`)

- Adds a `consume` helper to the runner script DSL. The consumer is created inside each instance, never in `setup`
  (which runs before fork).
- Concurrency uses the job's existing `--jobs` semaphore as the backpressure limit.
- `job_id` sets `client.id` and the static group instance id, so restarts keep their partitions.
- `Terminate` and `Interrupt` trigger the shutdown above. A handler exception goes to the job's `rescue_from`: if
  handled, the offset advances; if unhandled, the instance fails and the offset is not committed, so the message is
  redelivered.

## 6. Milestones

Each ran in its own worktree under `.worktrees/` (current conventions: `STATUS.md` section 6).

1. Skeleton: gemspec, `sus`, Docker Compose KRaft broker, CI. **Done** (`config/sus.rb`, `docker-compose.yml`,
   `.github/workflows/test.yaml`).
2. Schema codegen and primitives, with golden-byte tests. **Done** (`protocol/codegen/`, `tasks/kafka_schemas.rake`,
   `test/async/kafka/golden_encoding.rb`).
3. RecordBatch v2 and CRC-32C, compared against `kafka-dump-log` output. **Done** (`record_batch.rb`,
   `test/fixtures/kafka-4.0.0-*.log`, `test/async/kafka/broker_fixtures.rb`).
4. Connection, ApiVersions and Metadata: first contact with a real broker. **Done** (see notes below).
5. Producer MVP, then idempotence. **Done** (see notes below).
6. Consumer MVP (manual assignment, **6a done**, see notes below), then groups (classic eager protocol, **6b done**, see
   notes below), then `commit:` and `ordering:` plus the runner integration (**6c done**, see notes below).
7. Runner integration and `examples/consume.rb`, tested with `--forked` and `--threaded`. **Done in 6c.**
8. TLS and SASL (PLAIN, SCRAM, OAUTHBEARER, re-authentication). **Done** (see notes below). The compression codecs for
   snappy, lz4 and zstd were not built (B-07).
9. KIP-848 (new group protocol), then cooperative-sticky rebalancing if needed. **Built:** cooperative-sticky and
   incremental rebalancing (B-19, PR #73); KIP-848 phase 1, opt-in with `group_protocol: :consumer` (B-18, PR #77;
   client-side assignors, server-side regex, live protocol migration and the LeaveGroup reason are not built).
10. Transactions and admin, now two items:
    - 10a. Producer transactions. **Phase 1 built** (PR #76, B-12): transaction protocol v1 with
      `send_offsets_to_transaction`; protocol v2 (KIP-890 part 2) and brokers older than 4.0 are open.
    - 10b. Admin. **Partial:** `Admin` creates, lists and deletes topics, lists, describes and deletes groups, reads
      configs, creates partitions, alters configs and handles group offsets (`lib/async/kafka/admin.rb`); the rest is B-37 (B-36 and B-38 are
      done).

### Milestone 4 notes

- One reader fiber per connection; writes are serialised by a mutex rather than a writer fiber (same ordering
  guarantee, no extra fiber). Responses are matched by correlation id; an unknown id is fatal.
- An ApiVersions request answered with error 35 is decoded as a v0 body (KIP-511) and retried at the broker's max.
- The pool is keyed by `[node_id, purpose]` for brokers found via metadata and `[:bootstrap, host, port]` for
  bootstrap addresses, which are never shared. A bootstrap connection is closed once it has delivered metadata (and
  dialed again only if every known broker is unreachable). If a refresh shows a node at a new host:port (or gone),
  that node's connections are closed and reopened lazily.
- A caller cancelled while its request is in flight terminates that connection (like a timeout does): the response
  would otherwise arrive unclaimed while the in-flight permit is already free. Callers sharing the connection get
  `ConnectionClosedError` (`request_sent: true`) and reconnect on their next request.
- Metadata needs v4+ (`allow_auto_topic_creation`); a broker that offers less raises `UnsupportedVersionError`.
- `Retry.run(idempotent: true)` also retries errors that may have reached the broker (`maybe_delivered?`). **Today:**
  `Retry.run` is gone (PR #48, B-26); the coordinator lookup retries `maybe_delivered?` errors through the classifier
  of `Retry.until_deadline`.
- Error table generated from `Errors.java` 4.0.0; retriable = exception class descends from `RetriableException`.
- Verified live against Kafka 4.0.0 (`rake test:integration`).
- **Today:** a client's Produce, Fetch and group connections are keyed by `[node_id, purpose, owner]` (PR #13), so one
  client's cancellations never fail another client's requests on a shared `Cluster` (`cluster.rb:117-122`).

### Milestone 5 notes

- Producer layout (as built for milestone 5; **today** see the next bullet): `Producer` (API, dispatcher fiber,
  InitProducerId) / `Accumulator` (per-partition queues, buffer accounting, draining, expiry) / `Sender` (one fiber per
  leader broker; one child fiber per in-flight request) / `Idempotence` / `Batch` / `DeliveryHandle`. Ready batches leave a partition's queue only from its head; a retried
  batch is reinserted by its `serial`, so it always precedes newer batches.
- **Today** (after the producer split, RECOMMENDATIONS I-H4): `Producer` is the API; `Producer::Config` (validated
  settings), `RecordInput`, `Lifecycle` (`:open`/`:closing`/`:closed`/`:failed`), `Dispatcher` (the scheduling fiber:
  leaders, expiry, metadata, senders), `Sender` (with a narrow `Sender::Context`), `Idempotence` (the producer id
  manager and its state machine), `Accumulator`, `Batch`, `TimerHeap` (deadlines) live in `producer/`;
  `DeliveryHandle` is `Async::Kafka::DeliveryHandle` in `producer/delivery.rb`, not under `Producer::`.
- Sequences are assigned (and the batch encoded) when a batch is first drained for sending and kept for every
  retry. They are only renumbered by a producer id reset (all in-flight requests finished, new id from
  InitProducerId, every partition restarts at 0). A batch the broker definitely rejected (non-retriable error)
  gives its sequence back when nothing was sequenced after it; otherwise a reset is requested. Timeouts and
  broker-unknown outcomes always reset.
- Metadata: leaders come from `Cluster#cached_metadata`; a failure requests a refresh by topic, coalesced in the
  dispatcher (a failure of a request sent before the running refresh started is ignored). Leaderless partitions are
  polled with backoff.
- Produce is spoken at the negotiated version (3..11; 4.0 brokers offer 3..12). Idempotence
  needs InitProducerId v4 (non-transactional, `transaction_timeout_ms` = Int32 max like the Java client).
- `Connection#request(response: false)` was added for acks=0: verified live that Kafka 4.0.0 sends no response.
- Verified live against Kafka 4.0.0: keyed placement equals the Java console producer's (33 keys, 6 partitions) and
  our Murmur2; reports' offsets match console-consumer and `kafka-dump-log` output; idempotent batches carry a real
  producerId with contiguous baseSequence per partition; gzip batches are flagged; 20 fibers x 500 records keep
  order; a broker restart in the middle of a run loses and duplicates nothing (no producer id reset needed).
- Not done at the time: transactions (B-12; **today** phase 1 is built, PR #76; an OUT_OF_ORDER_SEQUENCE_NUMBER the batch cannot be explained by now bumps the epoch, PR #72, B-10), using `current_leader`/`node_endpoints` from Produce responses (v10+) to
  skip a metadata round trip (**today** done for `NOT_LEADER_OR_FOLLOWER`, PR #60) and sticky partitioner load
  statistics (still not built; B-14), batch splitting after a broker
  MESSAGE_TOO_LARGE (B-13; records fail instead). SASL/TLS was done in milestone 8. A client-side split of a batch whose
  compressed encoding exceeds the limit exists (`producer/accumulator.rb`, `prepare` and `split`).

### Milestone 6a notes (consumer core)

- Layout: `Consumer` (facade: validation, public API) / `Fetcher` (manager fiber: routing from cached metadata,
  coalesced single-flight refreshes, offset resets, "topic missing" reporting; `poll`) / `BrokerFetcher` (one fiber per
  leader, `:fetch` connection, one request outstanding) / `Positions` + `PartitionState` (state per partition, no I/O)
  / `PartitionBuffer` (decoded records as chunks; a chunk also carries the offset after the batches it covered) /
  `FetchParser` (pure: offsets below the fetch offset, control batches, compaction gaps, aborted transactions, partial
  batches) / `Offsets` (ListOffsets v7: single request for resets, leader-routed retrying lookups for the helpers).
- Each partition has a `token`; seek, pause, resume, revoke, leader change bump it and every answer carries the token
  it was requested under, so late responses are dropped. `position` (delivered) and `fetch_offset` (requested) are kept
  apart; they meet again when the buffer is empty.
- Deferred actions: OFFSET_OUT_OF_RANGE and a decode error found after good batches in the same response are applied
  only once the records buffered before them were handed out.
- Decoding does not use `RecordBatch.decode_all`: it is all-or-nothing and does not tell how big an incomplete first
  batch is. `FetchParser` walks the batches itself (`RecordBatch.decode` per complete batch), so good batches before a
  bad one are still delivered and a too-small `max_partition_fetch_bytes` grows (doubling, then the batch's real size)
  up to `max(fetch_max_bytes, max_partition_fetch_bytes)`.
- Fetch v12 only is exercised on the wire by the unit tests and Kafka 4.0.0; the code uses no field that is missing
  from v4-v11. Not done: fetch sessions (`session_id` 0 always, B-01), `last_fetched_epoch` / truncation detection
  (KIP-320, always -1 at the time; **today built**, PR #63, B-02), follower fetching (**today built**: `client_rack`, `preferred_read_replica`, B-03), fetch v13+ (topic ids,
  B-04), interrupting a long poll when the assignment changes (a new partition on a broker waited for that broker's
  current Fetch, at most `fetch_max_wait`; **today** it is fetched on a second connection, PR #64, B-05), consumer-level compression registry (uses `Compression.default`,
  B-08), lag metrics (B-06; **today** the lag API and the `instrumentation:` option with `Metrics` exist, PR #75).
- Hooks for 6b/6c: `Fetcher#assign(tps, offsets)`, `Fetcher#revoke(tps)` (drops buffers, stops fetching, late
  answers ignored), `Fetcher#snapshot` / `Consumer#positions` (`{tp => next offset}`, i.e. what a commit stores),
  `PartitionState#seek`. 6b still needs: FindCoordinator, JoinGroup/SyncGroup/Heartbeat (own fiber), OffsetCommit/
  OffsetFetch, rebalance callbacks calling assign/revoke (with a commit on revoke), static membership, a
  `Consumer#subscribe`. 6c still needs: `commit:` modes (offset watermark tracking on top of `snapshot`), the
  `ordering:` dispatch (per-partition workers fed from `Positions#take`-like per-partition access, which needs a
  per-partition `take`), and the async-runner integration.
- Verified live against Kafka 4.0.0 (`test/integration/consumer.rb`; the details are in the commit history); a real
  aborted transaction was produced by killing `kafka-producer-perf-test.sh` mid-transaction with a 3 s transaction
  timeout so the coordinator wrote the ABORT marker.

### Milestone 6b notes (consumer groups)

- Layout (`consumer/group/`): `Coordinator` (FindCoordinator, single-flight lookups with jittered backoff, the `:group`
  connection of the coordinator node) / `Committer` (OffsetCommit and OffsetFetch with retries, the in-memory "already
  committed" map) / `Heartbeat` (one fiber per generation) / `Member` (the member fiber: state machine, rebalances,
  auto-commit, poll-interval and topic-change checks, callbacks, close) / `CommitHandle` / `Settings`. Assignors are in
  `consumer/assignors.rb`, the subscription/assignment blobs in `protocol/consumer_protocol.rb` on top of two generated
  messages (the codegen learned API-less `"type": "data"` definitions and `zeroCopy`).
- Versions: FindCoordinator v4, JoinGroup v7, SyncGroup v5, Heartbeat v4, LeaveGroup v4, OffsetCommit v8, OffsetFetch v8
  (`require_stable`; **today** LeaveGroup v5, OffsetCommit and OffsetFetch v9), all through the existing negotiation (the Committer and Member also handle the pre-v4/v8 shapes).
  Subscription blobs are written as consumer protocol v0 and decoded up to v3 (a newer version is read as v3, like
  Java); assignment blobs the same.
- Assignors are ports of `RangeAssignor` / `RoundRobinAssignor` (4.0.0, no rack awareness; **today** `Range` and
  `Sticky` take racks into account, with this project's own matching, PR #59, B-20); the unit vectors are the
  ones from `RangeAssignorTest` / `RoundRobinAssignorTest`. A custom assignor is any object with `#name` and
  `#assign(members, partitions)` (documented in `assignors.rb`; `Member` already carries owned partitions and the
  generation of v1+ subscriptions for a later sticky assignor). **Today:** `Assignors::Sticky` (eager, PR #49, B-19)
  uses them, and a member whose assignor answers `#subscription_metadata` writes a v2 subscription (v3 with a
  `client_rack`, B-03); other members write v0, or v3 when they have a `client_rack`.
- Deviations from the brief / decisions: (1) `close(commit: nil)` commits only with `enable_auto_commit` unless
  `commit: true` is passed (Java does not commit on close without auto-commit); the revoke path likewise commits only
  with auto-commit, so a manual committer commits its own watermark from `on_revoked`. (2) The heartbeat keeps running
  during the revoke callbacks (as Java's does) and is stopped only when JoinGroup is sent; it uses real time, not the
  injected clock. (3) `commit` while the member is not in a generation (joining, syncing, ...) raises
  `CommitFailedError` at once instead of queueing behind the JoinGroup on the same connection (the broker answers a
  connection's requests in order, so it would time out and close the connection). (4) A transient fiber outlives a
  stopped parent in async 2.x (children are re-parented), so `OwnerWatch` (one fiber per Consumer and per Producer,
  `owner_check_interval`, default 1 s) notices that the creating task is gone and shuts everything down (group member:
  no LeaveGroup, the broker's session timeout evicts it; producer: `close(flush: false)`). **Today** `OwnerWatch` is a
  module (`owner_watch.rb`) started through `ClientLifecycle#start_owner_watch`, and it is the only orphan detector
  (the member and heartbeat checks of the first version were removed, RECOMMENDATIONS I-H3). Covered by
  `test/async/kafka/owner_gone.rb`. (5) `unsubscribe` was added
  afterwards (same rules as `close`).
- Positions: `Fetcher#assign(tps, offsets, hold: true)` adds partitions that are not fetched until `release` (the
  `on_assigned` callback runs in between and may seek); `hold` stops fetching and drops buffers but keeps positions
  (used while revoking). Only "committable" positions (moved by `poll` or set by `seek`) are auto-committed, never a
  position that only came from a committed offset or `auto_offset_reset`.
- Verified live against Kafka 4.0.0 (`test/integration/consumer_groups.rb`): three members' assignments equal
  `kafka-consumer-groups.sh --describe --members --verbose`, exactly-once consumption across a 4th member joining and
  one leaving, interoperability with `kafka-console-consumer.sh` in both leader roles, commits visible to the tool and
  resumed from, static member restart without a generation change, a 15 s handler with a 6 s session timeout without a
  rebalance, abrupt death recovered after the session timeout, and a broker restart in the middle of a run.
- For 6c: the processing layer should call `consumer.commit(offsets)` with its processed-offset watermark (explicit
  offsets are supported, unchanged ones skipped, CommitFailedError on a lost generation) from its `on_revoked` callback
  (which runs before the auto-commit step, and the state allows commits during it) and before `close` (`close(commit:
  false)` if it committed itself); it must turn off `enable_auto_commit` for `commit: :batch`/`:message`. It needs a
  per-partition `take` from `Positions` and a hook to learn about assignment changes (`Fetcher#assignment_changed`
  already wakes polls; `on_assigned`/`on_revoked` are the natural places to start and stop per-partition workers).
- Not done at the time: cooperative/sticky assignors (B-19), rack-aware assignment (B-20), pattern subscriptions (B-21),
  KIP-848 (B-18), follower fetching (B-03), LeaveGroup reasons beyond a fixed text (B-29), a per-consumer compression
  registry (B-08). Since then B-08, B-21, B-03 and B-29 are built, the eager sticky assignor of B-19 exists
  (cooperative-sticky does not), B-20 is built (rack-aware Range and Sticky, PR #59), and B-18 is still not built. **Since then** cooperative-sticky
  and incremental rebalancing are built (PR #73, B-19) and KIP-848 phase 1 is built as a second member class,
  `ConsumerProtocolMember` (PR #77, B-18). **Today** the member's state is a transition table (`Member::TRANSITIONS`, `transition!`) and a `TopicWatch`
  object notices partition-count changes (RECOMMENDATIONS I-H3, I-H1).

### Milestone 6c notes (processing layer, runner integration)

- Layout: `Processor` (`processor.rb`; `Async::Kafka.consume` is `Processor.new(...).run`) / `Processing::OffsetTracker`
  (pure: delivered offsets, done/skip/fail, watermark = lowest unfinished delivered offset or last delivered + 1;
  holes never block it) / `Processing::CommitPolicy` (`BatchCommit`, `MessageCommit`, injectable clock) /
  `runner.rb` (optional, `Runner::JobExtension` included into `Async::Runner::Job`).
- Fibers (children of the task that calls `run`): a dispatcher (`poll`, route into per-partition/per-key lanes), a
  scheduler (round-robin over lanes with work, one message per slot through the `spawn` hook, so a blocking hook
  such as the runner's `--jobs` semaphore blocks only the scheduler, never the poll loop), a commit loop. Handler
  tasks are whatever the hook creates. `stop` only sets a flag; the fiber in `run` shuts down (also when `run` is
  cancelled: the work is in an `ensure`, which async allows to block, verified with the real runner).
- Commits are serialised (one request in flight, offsets read when it is sent). `:message` mode is "due as soon as
  anything finished", so load coalesces commits; `:batch` is interval/threshold. Revoke: drop queued, await running
  handlers (80% of rebalance_timeout, then cancel), sync commit, only then return from the callback. Lost: cancel,
  discard, no commit. A commit refused with CommitFailedError is counted and dropped (the group redelivers).
- Backpressure: poll only while queued + running < `max_queued_records`, in small polls (the consumer serves partitions
  round-robin per call); `Consumer#keepalive!` (new, with `auto_commit?`, `rebalance_timeout`, `max_poll_interval`,
  `buffered_partitions`) while saturated; poll timeout and keepalive are capped at max_poll_interval / 4. A full
  lane is paused only while another partition has fetched records waiting (a pause drops the fetch buffer and a
  resumed partition waited for the broker's current Fetch, **today** it is fetched on a second connection, B-05:
  pausing unconditionally cost ~7x throughput in the live run). `max_outstanding_records` (default max(10_000, 2 x max_queued_records)) also pauses a partition whose
  tracker holds that many delivered offsets past a blocked watermark (`:key`/`:none`), resuming at half.
  The consumer's fetch buffer bound is soft (one response per partition, up to `max_partition_fetch_bytes`).
- Decisions: null keys with `ordering: :key` are one serial lane per partition (same key in different partitions is
  not ordered); the error raised from `run` is the original exception object, extended with `MessageFailure`
  (`kafka_topic/partition/offset`); an error raised by `on_error` is logged and the original error is raised;
  `ASYNC_KAFKA_COMMIT` is honoured only when the script passes no `commit:` (and wins over `kafka_defaults`).
- Runner: signals reach the `run` block as `Async::Cancel` (the controller sends SIGINT to instances; forked, threaded
  and hybrid alike); `consume` drains/commits/leaves in its `ensure` before the job's `rescue_from Interrupt` runs.
  Handler errors go to `Job#handle_exception` through `on_error`, so a matching `rescue_from` means "handled".
  async-runner 0.2.0 (`job_id`) is on GitHub, not on rubygems (0.1.2), hence the optional `:runner` group in `gems.rb`
  (B-41).
- Needs from async-runner: nothing required. A `--commit` CLI flag (or a generic `-o key=value` passthrough to the
  script) would need a change there; the environment variable covers it meanwhile. Note `Job#async` makes the handler
  tasks children of the calling task (Barrier without a parent), which is why the scheduler outlives the handlers.
- Not done at the time of 6c (since then TLS/SASL, milestone 8, and a topic `Admin` exist): KIP-848 (B-18),
  cooperative-sticky rebalancing, revokes are eager (B-19), compression gems for snappy/lz4/zstd (B-07), transactions
  (B-12) and the rest of admin (B-36, B-37). Since then KIP-848 phase 1, cooperative-sticky and transactions phase 1
  are built (PRs #77, #73, #76) and the compression gems work (B-07).

### Milestone 8 notes (TLS, SASL, re-authentication)

- Layout: `Security` (immutable config, `Security.resolve` turns `security:` / `security_protocol:`+`ssl:`+`sasl:` into one
  object; `Security::Secret` masks), `Security::Tls` (`Config` builds the SSLContext, `Tls.connect` dials, handshakes
  and verifies), `Security::Sasl` (`Config`, `Authenticator`, `Plain`, `Scram`, `OAuthBearer`). `Cluster` accepts the
  options and hands one `Security` to every `Connection` it creates (all pool purposes and the bootstrap
  connections), so Producer, Consumer, Processor, `Async::Kafka.consume` and the runner helpers get it through their
  existing `**cluster_options`.
- TLS: `OpenSSL::SSL::SSLSocket` works under the fiber scheduler of Ruby 3.4.7 + async 2.46 without any
  `*_nonblock` code (verified: a stalled handshake does not stop other fibers; several-MB frames and pipelined
  requests pass). Host name verification is done explicitly after the handshake (`post_connection_check`), because the
  built-in check silently needs `hostname=` and SNI must not carry IP literals. `OP_IGNORE_UNEXPECTED_EOF` is set
  (Kafka frames detect truncation themselves).
- SASL runs inside `Connection#connect` after ApiVersions, under the connect mutex: concurrent callers share one
  authentication and nobody sees the connection before it is authenticated; a failed one closes it.
  SaslHandshake v1 (v0 refused), SaslAuthenticate v2 preferred.
- Re-authentication: one timer fiber per authenticated connection (stopped by `terminate`); `@reauthenticating`
  parks new requests (**today** `Connection::ReauthGate`, `reauth_gate.rb`, with `ReauthGate::Ticket`, a struct of two
  queues, per parked request), the timer waits for `@admitted` to reach zero (drain), runs
  the SASL exchange with `gated: false`, then replays the parked requests one at a time, each only after its frame
  is written, while later arrivals keep queuing behind them (strict arrival order, also for `max_in_flight`
  smaller than the backlog). Failure: `terminate(AuthenticationError)`; parked requests get a retriable
  ConnectionClosedError. A request sent after the deadline but before the timer fiber ran closes the gate itself
  (`Connection#begin_reauth_if_due`, PR #31; `INVESTIGATIONS.md` section 5).
- Error design (deviation from "KafkaError family"; **today** the root is `Async::Kafka::Error`, `error.rb`, and
  `KafkaError < Error` is the class of broker error codes): `AuthenticationError` and `TlsError` derive from `Error`, NOT
  from `ConnectionError`, because every retry loop in the producer/consumer/group code retries ConnectionErrors forever.
  `SecurityProtocolMismatchError` IS a ConnectionError (an EOF on the first read also happens when a broker restarts).
- Bugs fixed on the way (separate commit): the producer sender retried any non-retriable `Error` raised while
  dialing a broker until the delivery timeout; a background metadata refresh that failed for good was only logged at
  debug level (producer: batches waited for the delivery timeout, consumer: polls waited silently). They now fail the
  batches / surface from `poll`.
- Verified live (apache/kafka 4.0.0, `test/integration/security/`): every protocol and mechanism including
  OAUTHBEARER with the broker's default unsecured JWT validator, mutual TLS, wrong CA, wrong host name, protocol
  mismatches, three or more re-authentications with a 5 s lifetime, ACL denial; see the milestone report for numbers.
- Not done at the time: GSSAPI (B-31), SASLprep (B-32; since then an opt-in, `sasl: {saslprep: true}`), OAUTHBEARER token acquisition (OIDC) and `sasl_authzid` for OAUTHBEARER
  (B-33; since then built, PR #74: `OAuth::ClientCredentials`, `authzid:`), delegation tokens, TLS context reload, session resumption tuning and per-broker overrides (B-34), compression
  gems (B-07), KIP-848 (B-18).

## 7. Unverified

- Snappy's Xerial framing and which lz4 gem to use (B-44). **Today** checked against a real Kafka 4.0.0 broker and the
  Java tools in both directions (PR #62).
- CRC-32C: resolved with a table-driven slice-by-8 in pure Ruby (`CRC32C.implementation=` can swap in a native one),
  verified against real Kafka 4.0.0 segments (`test/async/kafka/broker_fixtures.rb`). **Today** an installed `digest-crc`
  is picked up automatically and `ASYNC_KAFKA_PURE_CRC32C` keeps pure Ruby (`record_batch/crc32c.rb`).
- The default `group.version` for KIP-848 on 4.0 brokers (B-45). **Today** answered from the 4.0.0 container (PR #77):
  finalized at level 1, `classic,consumer` protocols enabled by default.
- The kafkajs consumer and the transaction code were not read in full (B-46).
