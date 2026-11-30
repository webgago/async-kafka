# async-kafka plan

A pure-Ruby, fiber-based Kafka client written from scratch on the [`async`](https://github.com/socketry/async) gem.
Nothing is taken from `ruby-kafka`. The design draws on research into franz-go (Go), kafkajs and platformatic/kafka
(JavaScript), and the official Kafka protocol definitions. Findings were gathered by reading public source and docs;
see "Unverified" at the end. This file records the decisions and the design reasoning behind the code; it is not a
status report. What is built and what is not: [`STATUS.md`](STATUS.md); what is open: [`BACKLOG.md`](BACKLOG.md).

## 1. Decisions

- Pure Ruby (>= 3.3), `async` 2.x, no `librdkafka`.
- The core depends only on `async`. The `async-runner` integration is an optional file.
- Two commit modes, switched with one setting (`commit:`).
- Per-partition ordering is the default (`ordering:`).
- Target brokers: Kafka 3.x and 4.x (KRaft). Protocol versions are negotiated per broker. The unit suite, the codegen and
  most runs use 4.0.0; the CI integration matrix also runs 3.9.2; other 3.x brokers were not exercised (B-43).

## 2. What the research changes

| Finding | Design decision |
|---|---|
| Kafka ships machine-readable message definitions (`clients/src/main/resources/common/message/*.json`). franz-go generates codecs from a schema; kafkajs's hand-written per-version files are heavily copy-pasted. | Generate Ruby codecs from the official JSON: one class per message with `write`/`read` taking a version. A round-trip test checks them against the schema. |
| Wire quirks: the client-id in the request header is never compact; the ApiVersions response header is always v0; flexible request headers add an empty tagged-field byte. | Handle these in the header code with golden-byte tests. |
| franz-go and kafkajs pick the highest version both sides support; kafkajs ignores the broker's minimum. | `min(client max, broker max, user cap)`; raise a clear error if the result is below our minimum. |
| franz-go splits connections by request class so long polls do not block other requests. | One reader fiber per connection with writes serialised by a mutex (no writer fiber), responses matched by correlation ID. Separate connections for fetch, produce and group traffic. |
| Fetch and JoinGroup need a read timeout longer than their own wait time. | Every request gets a deadline equal to its timeout plus overhead; a timeout closes the connection and fails everything in flight on it. |
| kafkajs only heartbeats as handlers make progress, so one slow handler triggers a group-wide rebalance. | A dedicated heartbeat fiber, independent of handlers. |
| kafkajs restarts the whole fetch pipeline on one handler error. | Failure and recovery are scoped to one partition. |
| kafkajs retries by count only; no cooperative rebalance or static membership. | Jittered backoff with a retry count and an overall deadline. Static membership from the start. |

## 3. Architecture

1. **Codec layer**: primitives and generated messages. RecordBatch v2 with CRC-32C. Gzip via `zlib`; snappy, lz4 and
   zstd are optional codecs (they need the `snappy`, `extlz4` or `zstd-ruby` gem) in a plug-in registry.
2. **Connection**: one reader fiber (writes are serialised by a mutex rather than a writer fiber: same ordering
   guarantee, no extra fiber), an in-flight map matched by correlation id (an unknown id is fatal), a configurable limit
   on pipelined requests. TLS via `OpenSSL::SSL`. SASL PLAIN, SCRAM and OAUTHBEARER with stdlib OpenSSL, run inside
   `Connection#connect` after ApiVersions under the connect mutex, so nobody sees a connection before it is
   authenticated. Re-authentication drains in-flight requests and queues new ones in order (`Connection::ReauthGate`); a
   request sent after the deadline but before the timer fiber ran closes the gate itself
   (`Connection#begin_reauth_if_due`, `INVESTIGATIONS.md` section 4). A caller cancelled while its request is in flight
   terminates that connection (the response would arrive unclaimed while the in-flight permit is already free). The
   pool is keyed by `[node_id, purpose, owner]` (purposes `normal`, `fetch`, `produce`, `group`), so one client's
   cancellations never fail another client's requests on a shared `Cluster`.
3. **Cluster**: a single metadata fiber with coalesced refresh requests and a minimum refresh interval
   (`Cluster::MetadataTracker`, with per-topic freshness). Error classification with a retriable flag per error code.
   Leader-epoch tracking: the epoch is stored, sent as `current_leader_epoch` and used for KIP-320 truncation
   detection.
4. **Producer**: bounded buffer per partition with a linger time. Murmur2 partitioning compatible with the Java client.
   Idempotence by default: up to 5 in-flight batches per partition, sequences assigned (and the batch encoded) when a
   batch is first drained for sending and kept for every retry, retried batches stay at the head of the queue. Split
   into `Producer` (API), `Config`, `Lifecycle`, `Dispatcher` (the scheduling fiber), `Sender` (one fiber per leader
   broker), `Idempotence`, `Transaction`, `Accumulator`, `Batch`.
5. **Consumer**: one fetch fiber per broker with up to two outstanding fetches on two connections (so a newly ready
   partition does not wait for a long poll), backpressure from handlers. Every partition has a `token` that seek, pause,
   resume, revoke and a leader change bump, and every answer carries the token it was requested under, so late
   responses are dropped. `FetchParser` walks the batches itself instead of `RecordBatch.decode_all`, so good batches
   before a bad one are still delivered and a too-small `max_partition_fetch_bytes` grows. Group coordination
   (`consumer/group/`) has the heartbeat in its own fiber and the member as a state machine (`Member::TRANSITIONS`);
   `close(commit: nil)` commits only with `enable_auto_commit`, as Java does, and `OwnerWatch` shuts a client down when
   the task that created it is gone (an async 2.x child outlives a stopped parent). Pause and resume per partition. The
   KIP-848 member is a second class with the same interface (`ConsumerProtocolMember`).
6. **Admin**: topic, group, config, partition and group-offset calls through the controller or the group coordinator
   (B-37 lists what is missing); every call has a retry budget (`api_timeout`).

API versions to target (confirmed against the JSON definitions and fixed in `ClientVersions::PREFERRED_MAX`,
`lib/async/kafka/versions.rb`): Metadata v12, Produce up to v12 (v12 only for transaction protocol v2; topic ids in Produce are v13, which needs
Kafka 4.1+ schemas, B-04), Fetch v13 (topic ids, with a fallback to names), JoinGroup v7, OffsetCommit and OffsetFetch
v9, ApiVersions v3.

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
A signal ends the process through the same path without a `trap` of the application's: Ruby's default SIGTERM and SIGHUP
raise `SignalException` in the main thread, which async answers by cancelling every task including the clients' own fibers,
so `Teardown` (`lib/async/kafka/teardown.rb`) makes the scheduler of a reactor that holds a client treat them like
Ctrl-C (stop, run until finished) and closes the clients that are still open. It rests on `Async::Scheduler`
internals (B-54); the producer's flush is bounded by `delivery_timeout` (B-55).

**Backpressure and revokes.** The processor polls only while queued plus running records are below `max_queued_records`.
A full lane is paused only while another partition has fetched records waiting (pausing drops the fetch buffer). On
revoke it drops the queued work, waits for running handlers (80% of the rebalance timeout, then cancels), commits
synchronously and only then returns from the callback; on a lost partition it cancels and does not commit.

## 5. async-runner integration (optional, `async/kafka/runner`)

- Adds a `consume` helper to the runner script DSL. The consumer is created inside each instance, never in `setup`
  (which runs before fork).
- Concurrency uses the job's existing `--jobs` semaphore as the backpressure limit.
- `job_id` sets `client.id` and the static group instance id, so restarts keep their partitions.
- `Terminate` and `Interrupt` trigger the shutdown above. A handler exception goes to the job's `rescue_from`: if
  handled, the offset advances; if unhandled, the instance fails and the offset is not committed, so the message is
  redelivered.

## 5. async-runner integration (optional, `async/kafka/runner`)

- Adds a `consume` helper to the runner script DSL. The consumer is created inside each instance, never in `setup`
  (which runs before fork).
- Concurrency uses the job's existing `--jobs` semaphore as the backpressure limit.
- `job_id` sets `client.id` and the static group instance id, so restarts keep their partitions.
- Signals reach the `run` block as `Async::Cancel`; `Terminate` and `Interrupt` trigger the shutdown above. A handler exception goes to the job's `rescue_from`: if
  handled, the offset advances; if unhandled, the instance fails and the offset is not committed, so the message is
  redelivered.

## 6. Unverified

- The research on kafkajs's consumer and on the transaction code of those clients was not read in full (B-46). Every
  other claim that used to be listed here was checked against a real broker or the Java tools and is recorded in its
  backlog entry (B-44, B-45) or in the tests.
