# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions 0.0.1, 0.1.0 and 0.2.0 were never published
(0.2.0 was prepared but not pushed to RubyGems), so 0.3.0 is the first release and everything below is part of it.
Entries marked "breaking" describe changes relative to those unpublished drafts, not to a released version.

## Unreleased

Changes made after 0.3.0 was prepared (pull requests #82 to #91, then the robustness round: #35 and #96 to #103). They are listed here, not in 0.3.0, because 0.3.0 is
not published yet; fold them into it when it is.

### Behaviour changes on upgrade

- **Adaptive partitioning is on by default** for records without a key (`partitioner_adaptive_partitioning: true`, as in
  Java): the sticky partitioner now favours partitions with a shorter queue. Set `partitioner_adaptive_partitioning:
  false` for the old, uniform choice.
- **Transactional producers use transaction protocol v2** (KIP-890 part 2: Produce v12, EndTxn v5, TxnOffsetCommit v5, an
  epoch bump per transaction) on brokers whose finalized `transaction.version` is 2 or more. Kafka 4.0's default is 2, so
  against a 4.0 or newer broker a producer that ran protocol v1 before now runs v2; Kafka 3.9.2 reports 0 and stays on
  v1. The protocol is chosen once, at `init_transactions`.
- **Admin calls raise `Deadline::Exceeded` when their retries run out**, with the last broker error as its `cause`,
  instead of raising that error at once. `Deadline::Exceeded` is a `ConnectionError` (a `RequestTimeoutError`), so code
  that rescues the broker error class of a retriable error must also rescue it. A persistent retriable error (for
  example a controller that is not available) now takes up to `api_timeout` (default 60 s) to surface; pass `timeout:` to
  a call, or `api_timeout:` to `Admin.new`, to shorten it.
- **Fetch v13 topic ids and incremental fetch sessions are on by default.** The consumer names topics by id against
  brokers that offer Fetch 13 and falls back to names otherwise. Fetch requests after the first one list only what
  changed. Pass `fetch_sessions: false` to `Consumer.new` to turn sessions off.
- **Gzip decoding returns every concatenated member** (before, all but the first were silently dropped) and **rejects a
  corrupt trailing member**: trailing bytes that start with the gzip magic number but are not a valid member raise
  `Protocol::DecodeError`. Other trailing bytes are still ignored.
- **A consumer resets its position when a topic is deleted and created again** under the same name (its topic id
  changes): the position is resolved again with `auto_offset_reset`, or, with `:none`, the partition raises
  `LogTruncationError`. Before, the old position was kept: a shorter new log was taken for a truncation and skipped to
  its end, a longer one silently lost its first records (PR #94).
- **A close before the first response frame is a retriable `ConnectionClosedError`**, not `SecurityProtocolMismatchError`
  (PR #101). Before, any connection that was closed before the first response (a restarting broker, a proxy that flaps)
  raised the mismatch error ("probably expects TLS"), which `Admin` did not retry. Now `Admin` retries it like any
  connection failure, and `SecurityProtocolMismatchError` (`retriable?` and `transient?` are false) is raised only on
  evidence: a plaintext client that reads a TLS record, a TLS handshake that a non-TLS peer answers, or a successful
  probe of the other protocol (a plaintext connection for a TLS client, a TLS handshake for a plaintext one) at the
  second early close in a row to one address, then at every tenth. Code that rescued `SecurityProtocolMismatchError` to
  catch every early close must also rescue `ConnectionClosedError`. `Cluster#early_closes` exposes the tracker
  (`Connection::EarlyCloseTracker`, one per `Cluster`).
- **SIGTERM, SIGHUP and SIGINT now shut clients down gracefully without a `trap`** (PR #103), in a reactor that holds a
  `Producer`, `Consumer` or `Admin`. Before, Ruby's default SIGTERM cancelled every fiber, the clients' own included:
  `Producer.open` lost all buffered records and a group consumer never left the group (the member held its partitions
  until the session timeout). Now `Producer.open`, `Producer.new` with `close` in an `ensure` and a producer that is never
  closed deliver every accepted record, and consumers commit and send LeaveGroup. **`Async::Kafka.consume` drains its
  handlers, commits and leaves, then re-raises the `SignalException`**, so the process still ends with the signal's own
  status (before, SIGTERM killed it without the drain); a Ctrl-C of a `consume` that started its own reactor still
  returns nil. A second signal ends the process at once. The producer's flush is bounded by `delivery_timeout`
  (there is no producer `close_timeout`): keep it below the pod's termination grace period. Applications that trap the
  signal themselves are unchanged. The hook uses internals of `Async::Scheduler` (`async ~> 2.46`) behind a
  compatibility check; on an incompatible async it is switched off with one warning. Not covered: `exit`/`SystemExit`.
  Backlog B-54, B-55.

### Added

- **Robustness test suites** (PRs #97 to #100, test and CI only, no change to the gem): process kills and signals in
  child processes against a real broker (SIGKILL of idempotent and transactional producers and of a
  consume-transform-produce loop, SIGTERM and SIGINT of producers and group members, `docker kill` of the group
  coordinator); chaos on a three-broker cluster (a frozen broker, a rolling restart, a full outage, a broker that comes
  back on a new IP; the `cluster-chaos` CI job); network faults through Toxiproxy (latency, slow close, bandwidth limits,
  cuts mid-frame, resets, a black hole, half-open connections, a proxy that goes down; the `network` CI job); and a leak
  soak (nightly, 30 minutes, `soak/run.rb`). No unbounded leak was found; two defects were (the two entries above in
  "Behaviour changes on upgrade" and "Fixed"). What they do not cover: backlog B-53, B-56.
- **Ruby 4.0** (PR #35): the unit tests run on Ruby 4.0.10 in CI. The integration jobs still run Ruby 3.3 and 3.4 only.
- **Admin: more calls** (PR #91): `describe_cluster`, `describe_acls`, `create_acls`, `delete_acls`, `delete_records`
  and `remove_group_members`; `alter_configs` takes `append:` and `subtract:` (IncrementalAlterConfigs APPEND and
  SUBTRACT). Still missing: partition reassignment, describing log dirs, the legacy `AlterConfigs`. Backlog B-37.
- **Admin: delegation tokens** (PR #82): `create_delegation_token`, `renew_delegation_token`,
  `expire_delegation_token` and `describe_delegation_tokens`, and SCRAM sign-in with a token
  (`sasl: {tokenauth: true}`). Backlog B-34.
- **TLS certificate reload** (PR #82): `ssl: {reload_interval:}` (default 10 s) checks the certificate, key and CA files
  (modification time, size, inode) before a new connection and rebuilds the context when one changed; `ssl_context:`
  also accepts a callable. Open connections keep their session. Rotation against a real broker and CA was not run.
- **Admin retry budget** (PR #84): the `api_timeout` option (default 60 s) and a per-call `timeout:`. Backlog B-51.
- **Fetch sessions** (PR #89): `consumer/fetch_session.rb` and the `fetch_sessions` option (default true), KIP-227. A
  Fetch of 1000 partitions encodes to 33048 bytes in full and 29 bytes incrementally. Epoch wrap and closing the session
  of a busy lane were not tested end to end; cluster tests (PR #94) run sessions across a leader change on three brokers. Backlog B-01.
- **Fetch v13 topic ids** (PR #83), with UNKNOWN_TOPIC_ID and INCONSISTENT_TOPIC_ID refreshing the metadata. Produce
  stays at v12 (topic ids in Produce are v13, Kafka 4.1). Backlog B-04.
- **Leader hints in Fetch answers** (PR #85): the consumer follows `current_leader`. No real broker was seen sending it.
  **Adaptive partitioning** (KIP-794): the options `partitioner_adaptive_partitioning`,
  `partitioner_availability_timeout` and `partitioner_ignore_keys`. Backlog B-14.
- **KIP-848** (PR #87): broker-side regex subscriptions (ConsumerGroupHeartbeat v1 `SubscribedTopicRegex`) for patterns
  that cannot match a name starting with `_` (any other pattern is resolved on the client and logged),
  `consumer.rebalance` instrumentation events from the new member, and `Admin#describe_group` through
  ConsumerGroupDescribe for groups on the consumer protocol. Backlog B-18.
- **CI integration matrix** (PR #88): Kafka 4.0.0 (Ruby 3.3 and 3.4), 3.9.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0; the
  security, restart and cluster jobs run on 4.0.0 and 4.4.0. Kafka 3.0 to 3.8 are still not exercised. Backlog B-43.

### Changed

- Producer transactions run protocol v2 when the broker allows it (see "Behaviour changes on upgrade"). Backlog B-12.
  Remaining: the protocol is not re-checked per transaction, and the abort path of a coordinator failover was not seen
  on a real cluster.
- `ConsumerGroupHeartbeat` and `ConsumerGroupDescribe` are negotiated up to v1; `Produce` up to v12 and `Fetch` up to
  v13; `EndTxn` and `TxnOffsetCommit` up to v5 (used only with transaction protocol v2).
- The acks=0 integration test waits for the partitions to be ready before producing. The client limit it showed is
  unchanged (backlog B-11).

### Fixed

- **Security: `Security::Sasl::Token` leaked the OAUTHBEARER bearer token in YAML on Ruby 4.0** (PR #35). Psych dumps the
  members of a `Data` object, so `to_yaml` (and anything built on it) of a `Token`, or of an object holding one,
  printed the token value. `Token#encode_with` and `#as_json` now mask it, as `Secret` does; `inspect` and `to_s` were
  already masked. Upgrade if you run Ruby 4.0 and may dump configuration or errors to YAML or JSON.
- `Admin` calls retry a connection that was closed before its first response instead of failing at once (PR #101; see
  "Behaviour changes on upgrade").
- Records buffered by a producer, and the group membership of a consumer, were lost when the process got Ruby's default
  SIGTERM or SIGHUP (PR #103; see "Behaviour changes on upgrade"). Also fixed there: a client could not open a connection
  (for example to a new leader) after the task that created it had finished (`Connection#start_reader` parented its
  reader fiber to a finished task).
- Test-only: the re-authentication clients test no longer fails now and then (PR #102; the fake broker gets a 200 ms
  expiry grace, the cause was a stalled test reactor, not a client defect), and the restart integration test no longer
  assumes a restart takes more than a second (PR #96; Kafka 4.4 restarts in under a second). The fake broker hangs up
  with a socket shutdown instead of a cross-fiber close, for Ruby 4.0 (PR #35).
- Gzip decoding no longer drops concatenated members after the first (PR #90; see "Behaviour changes on upgrade").
- A consumer that was closed no longer keeps redialling a failing coordinator lookup until `api_timeout`
  (`Coordinator#ensure!(abandon:)`, PR #90).

### Verified, no change

PR #90 checked the accepted limits of the 2026-11 handoff (backlog B-30): a partition never has more than five batches in
flight; a commit already on the wire is not recalled (client side only); after a `docker stop` of a producer's leader
there were no dials and no Produce requests to it, after `docker kill` 10 to 12 refused dials over about 10 s and no
Produce written, and holding the retry would not help while the controller still lists the dead leader (B-50). The
re-authentication late timer is also tested with a real GC pause (B-35).

## 0.3.0 (release date to be set when published)

The first published release; it contains everything in 0.2.0 (below) plus the following.

### Breaking (relative to the unpublished 0.2.0 draft)

Nothing was published before, so no released API is broken. Compared with the 0.2.0 draft:

- `Retry.run` and `Retry::Annotation` are removed (`Retry.until_deadline` and `Retry::Backoff` remain). `Retry` is
  documented as an advanced building block in `docs/INTERNALS.md`; code that called `Retry.run` must move to
  `Retry.until_deadline`.
- `Admin` now validates its options: a misspelled or unknown option raises `ConfigError` (with a "did you mean" hint),
  and the messages of an invalid `request_timeout:` or `metadata_wait:` changed.
- Behaviour changes an upgrader from the draft can notice (details under "Changed"): up to two Fetch connections per
  broker (one more handshake and authentication with TLS or SASL), `OffsetCommit` and `OffsetFetch` negotiated up to v9
  for every consumer, and a producer that bumps its epoch (KIP-360) on `OUT_OF_ORDER_SEQUENCE_NUMBER` instead of
  resending unchanged. None changes a method signature.

### Added

- **Snappy, LZ4 and ZSTD codecs.** `Compression.default` now registers snappy (id 2), lz4 (id 3) and zstd (id 4). They
  are optional and lazy: add the `snappy`, `extlz4` or `zstd-ruby` gem to use one; without its gem the codec raises
  `Protocol::UnsupportedCompressionError` naming the gem (a `Producer` with that `compression:` raises `ConfigError` at
  start-up). No new runtime dependency. Snappy uses the Xerial `SnappyOutputStream` framing the Java client writes.
  `Compression::Registry.standard` is a new registry with these codecs. They were checked against a Kafka 4.0.0 broker
  and the Java tools in both directions, with no codec change needed. See BACKLOG B-07 and B-44.
- Producer: a batch the broker rejects with `MESSAGE_TOO_LARGE` is split in half and resent (keeping idempotent
  sequence numbers); a single record that is too large still fails with the error.
- Producer: the sender fiber of a broker that no longer leads any partition is stopped once its requests finish.
- **Admin: `list_groups`, `describe_group`, `delete_group` and `describe_configs`.** Typed results
  (`Admin::GroupInfo`, `GroupDescription`, `GroupMember`, `ConfigEntry`). Group requests go to the group's
  coordinator (FindCoordinator, looked up again when it moves), `list_groups` asks every broker. The
  `DescribeGroups`, `ListGroups` and `DeleteGroups` messages are now generated (Kafka 4.0.0).
- Consumer: `compression_registry:` option, a per-consumer codec registry for decoding fetched batches (default
  `Compression.default`). Backlog B-08.
- Consumer: `lag`, `total_lag` (end offset minus position, per partition and summed) and `fetched_lag` (no I/O).
  `ProcessorStats` has a new `lag` field. Backlog B-06 (client metrics in general are still not built).
- **Consumer: pattern subscriptions.** `subscribe` (and `Processor` / `Async::Kafka.consume` `topics`) accepts Regexps,
  alone or mixed with topic names. A pattern must match the whole topic name, like Java (`/orders/` does not match
  "orders-dlq"); internal topics never match. Matches are resolved again on every join and every `metadata_max_age`,
  and a topic created or deleted that changes the matches makes the member rejoin. Backlog B-21.
- **Consumer: the `sticky` assignor** (`partition_assignors: [:sticky]`): eager rebalancing that keeps each member's
  partitions where it can and moves as few as possible. It sends the owned partitions and generation in its
  subscription and a Java `StickyAssignor` user-data blob, which a Java member accepted in both join orders when it was
  run against Kafka 4.0.0 (the cooperative variant is listed below). Backlog B-19.
- **Consumer: follower fetching (KIP-392) with the new `client_rack:` option.** The rack is sent as the Fetch `rack_id`
  and in the group subscription; when the brokers name a preferred read replica the consumer fetches from it and falls
  back to the leader when the replica disappears, fails, answers OFFSET_OUT_OF_RANGE or after `metadata_max_age`.
  Run against three real Kafka 4.0.0 brokers with `RackAwareReplicaSelector` (Fetch requests go to the follower of the
  consumer's rack, and to the leader after the follower stops). Backlog B-03.
- **Consumer: LeaveGroup reasons.** `Consumer#close(reason:)` and `Consumer#unsubscribe(reason:)` take an optional text
  for the broker's logs; the defaults say "the consumer is closing", "the consumer unsubscribed" and, when the poll
  interval was exceeded, how long there was no `poll`. Backlog B-29.
- **Admin: `create_partitions(topic, count, validate_only:)` and `alter_configs(:topic | :broker, name, set:, delete:)`**
  (CreatePartitions and IncrementalAlterConfigs SET/DELETE). The two messages are generated from Kafka 4.0.0. Backlog B-37.
- **SASL: `saslprep: true`** for the SCRAM mechanisms prepares the user name and password with SASLprep (RFC 4013).
  Off by default, like the Java client, which does not apply it; NFKC uses the Unicode version of your Ruby. Backlog B-32.
- **Admin: group offsets.** `list_group_offsets(group_id, partitions: nil)`, `alter_group_offsets(group_id, offsets)`,
  `reset_group_offsets(group_id, topic, to: :earliest | :latest | Time)` and `delete_group_offsets(group_id, partitions)`
  (OffsetFetch, OffsetCommit, and the new OffsetDelete API, generated from Kafka 4.0.0). Altering, resetting and deleting
  are for a group with no running consumers: the broker refuses them otherwise and the error says so. Backlog B-37.
- **Consumer: log truncation detection (KIP-320).** The consumer sends `last_fetched_epoch` and handles `diverging_epoch`
  and, after a leader change, checks its position with OffsetsForLeaderEpoch. When the new leader's log is shorter than
  what was read, the position moves back to the truncation point (with a warning); with `auto_offset_reset: :none`,
  `poll` raises the new `Errors::LogTruncationError` (a subclass of `OffsetOutOfRangeError`, with `divergent_offset`).
  A position restored from a committed offset is checked only after its first fetched batch. An unclean leader election
  on three real brokers produced the truncation as described. Backlog B-02.
- **Consumer: rack-aware `range` and `sticky` assignment (KIP-881 style).** With `client_rack:` set on the members, the
  group leader prefers a member whose rack holds a replica of the partition, after balance (and, for `sticky`, after
  stickiness). A custom assignor can take an optional `partition_racks:` keyword. The matching is this project's own
  and may differ from Java's tie-breaking. Backlog B-20.
- **Producer: leader hints (KIP-951).** A `NOT_LEADER_OR_FOLLOWER` answer to Produce v10+ names the new leader; the
  producer updates its cached leader and resends without a Metadata round. Adaptive partitioning is not built. A leader
  change on three real brokers loses and duplicates nothing, but that test does not show that the hint itself was used.
  Backlog B-14.
- **`async/kafka/testing` (experimental).** `require "async/kafka/testing"` gives `Testing::Consumer` and
  `Testing::Producer`, in-memory doubles to test handlers and a whole `Processor` without a broker; `Processor.new(topics,
  consumer:)` now accepts any object with the methods it calls. Backlog B-24.
- **Producer transactions (phase 1).** New options `transactional_id:` and `transaction_timeout:` (default 60 s), and
  `init_transactions`, `begin_transaction`, `commit_transaction`, `abort_transaction`, `transaction { ... }` (aborts and
  re-raises on an error), `send_offsets_to_transaction(offsets, group_metadata)` for consume-transform-produce loops,
  `transaction_state` and `transactional?`. New `Async::Kafka::GroupMetadata` and `Consumer#group_metadata`; new errors
  `ProducerFencedError` (a `ProducerFatalError`), `TransactionAbortableError` and `TransactionAbortedError`. A
  transactional id implies idempotence and requires `acks: :all` (other settings raise `ConfigError`); `produce` outside
  a transaction raises `StateError`. This is transaction protocol v1 (all brokers); the KIP-890 part 2 protocol is not
  implemented, and only Kafka 4.0.0 was tested. Backlog B-12.
- **Consumer: the cooperative-sticky assignor and incremental rebalancing (KIP-429).** `partition_assignors:
  [:cooperative_sticky]` (protocol name `cooperative-sticky`, as in Java). When every configured assignor is
  cooperative, a rebalance only revokes the partitions that move: `on_revoked` and `on_assigned` receive just those, the
  partitions a member keeps are never paused or seeked, and `Processor` keeps processing them. One eager assignor in
  the list keeps the group eager. The upgrade path from `range` (`[:range, :cooperative_sticky]`, then
  `[:cooperative_sticky]`) is documented. Run against Kafka 4.0.0 with three of our members and with a Java console
  consumer. Backlog B-19.
- **Consumer: the next-generation group protocol (KIP-848), opt-in.** `Consumer.new(group_protocol: :consumer,
  group_remote_assignor: nil | "uniform" | "range")` (Java `group.protocol`, `group.remote.assignor`); the default is
  still `:classic`. Needs a broker that offers the API (Kafka 4.0 does; a broker without it gives a `ConfigError` that suggests `:classic`).
  Rebalances are incremental and the broker assigns the partitions, so `partition_assignors` cannot be combined with it.
  Experimental, phase 1: no client-side assignors, regex patterns are resolved by the client, a live group cannot be
  migrated between protocols, and it emits no instrumentation events yet. `ConsumerGroupHeartbeat` and
  `ConsumerGroupDescribe` are generated. Backlog B-18, B-45.
- **Client instrumentation and metrics.** The `instrumentation:` option of `Producer`, `Consumer`, `Processor`, `Admin`
  and `Cluster` takes anything with `call(event, payload)` or `instrument(event, payload)` (a lambda,
  `ActiveSupport::Notifications`). Events (`request.async_kafka`, `producer.batch_sent.async_kafka`,
  `consumer.fetch.async_kafka`, `processor.handler.async_kafka`, ...) are emitted per request, batch, fetch, commit or
  handler, never per record, and nothing is built without the option. `Async::Kafka::Metrics` is an opt-in subscriber
  with counters, gauges and histograms and a `#snapshot`. New guide `docs/metrics.md`. Backlog B-06.
- **SASL: an OAuth 2.0 client-credentials token provider for OAUTHBEARER.**
  `Security::OAuth::ClientCredentials` (pass it as `token:`) fetches a token from the token endpoint, caches it and
  refreshes it at 80 % of its lifetime, and drops a token the broker rejected. `Security::OAuth::Jwt` reads claims
  without verifying the signature. `authzid:` is now accepted for OAUTHBEARER (it used to raise). Not tested against a
  TLS token endpoint. Backlog B-33.
- A warning is now logged once per client when Cluster options (`connect_timeout:`, `socket_factory:`, ...) are passed
  together with `cluster:`; they were already ignored without a message. Backlog B-23.

### Changed

- **The consumer holds up to two Fetch connections per broker.** A partition that becomes ready (assigned, resumed,
  buffer drained) while a long poll to its broker is outstanding is fetched at once on a second connection instead of
  waiting up to `fetch_max_wait`. A consumer therefore opens one more connection to each broker it fetches from (with TLS
  or SASL, one more handshake and authentication). No new option. Backlog B-05.
- **Producer: retries wait for the metadata round.** After a stale-leader error (`NOT_LEADER_OR_FOLLOWER` and the like)
  the batch is held until the metadata round it asked for is done, then sent to the new leader, instead of being resent
  to the old one after `retry_backoff` and using up `retries`. `delivery_timeout` still applies. Backlog B-49.
- **`OffsetCommit` and `OffsetFetch` are negotiated up to v9 for every consumer** (they were v8), so a consumer that
  uses the classic protocol sends v9 to brokers that support it. Nothing else about the classic commit path changed.
- **Producer: `OUT_OF_ORDER_SEQUENCE_NUMBER` no longer stalls a partition.** A batch the broker rejects with error 45 that
  no earlier unacknowledged batch explains used to be resent unchanged until `delivery_timeout`, with every later batch
  of the partition queued behind it. The producer now bumps its epoch (KIP-360, `InitProducerId` with the current id and
  epoch) and resends the queued batches in order, falling back to a new producer id when the broker refuses or is too
  old. A batch an earlier attempt had started to write is failed with the broker's error instead of being resent.
  Backlog B-10.
- **A Metadata answer with an older leader epoch is ignored for that partition** (KIP-320), so a lagging broker can no
  longer take the producer, consumer and admin back to a previous leader. On Fetch, `UNKNOWN_LEADER_EPOCH` (the broker
  is behind) is retried on the same leader instead of refreshing metadata; a partition whose metadata names another
  leader at a newer epoch stops being fetched from the old one at once. Backlog B-17.
- **`Admin` is built like `Producer` and `Consumer`**: it reads `KAFKA_BOOTSTRAP_SERVERS` when neither
  `bootstrap_servers:` nor `cluster:` is given, validates its options against a schema (`Admin::OPTIONS`, with a
  "did you mean" hint for a misspelling) and is listed in `docs/OPTIONS.md`. New options: `retry_backoff:` and
  `retry_backoff_max:` (used for the coordinator lookups of group calls). The messages of an invalid
  `request_timeout:` or `metadata_wait:` changed.
- The option reference (`docs/OPTIONS.md`) notes where a Java default or meaning differs (`api_timeout`,
  `connections_max_idle`, `leave_on_close`, `max_in_flight`, `partitioner`, `max_request_bytes`). Backlog B-39.
- Internal: the group coordinator lookup uses `Retry.until_deadline`; `Retry.run` and `Retry::Annotation` are removed.
  An error raised by a failed lookup no longer carries `retry_attempts`. Backlog B-26.

### Fixed

- **Admin: group calls survive a fresh broker.** The group-coordinator lookup of `list_group_offsets`,
  `alter_group_offsets`, `delete_group_offsets`, `reset_group_offsets`, `describe_group` and `delete_group` is repeated up
  to 8 times with an exponential backoff (about 4.5 s with the default `retry_backoff:`), up from 3 attempts. The first
  call for a new group on Kafka 4.0 could fail with `NotCoordinator` while `__consumer_offsets` was being created.
- **Producer: `KAFKA_STORAGE_ERROR` refreshes the metadata.** It was retried to the same broker without a refresh.
  Backlog B-17.
- **ListOffsets sends the cached leader epoch** (it sent -1), so a stale view gets `FENCED_LEADER_EPOCH` or
  `UNKNOWN_LEADER_EPOCH` as in Java. Backlog B-17.
- **Admin: `NOT_CONTROLLER` is retried up to 5 times with a growing pause** (0.1 s to 1 s), and so is a connection
  failure to the controller when nothing was sent; it was one retry with no pause. Backlog B-17.
- Consumer: one Metadata round, not two, when a topic starts being watched.
- **LeaveGroup is negotiated up to v5.** The preferred maximum was v4, so the reason field (v5+) was never sent to
  brokers that support it.

## 0.2.0 (never published)

The first release. In short:

- A pure-Ruby Kafka client on fibers: a producer (batching, idempotence, compression, Java-compatible partitioning),
  a consumer (manual assignment and consumer groups), and a processor that runs a handler per message with ordering,
  concurrency limits and offset commits.
- TLS and SASL (PLAIN, SCRAM-SHA-256/512, OAUTHBEARER) with re-authentication, and an `Admin` client for topics.
- Typed public API (`TopicPartition`, `ConsumerRecord`, serializers) and one error hierarchy under
  `Async::Kafka::Error` with `transient?`.
- Per-topic metadata freshness (no 300 s stalls) and hot-path performance work.
- Documentation split into a short README and guides under `docs/`.

### Fixed

- **A request sent after a connection's SASL re-authentication deadline is parked, even if the timer fiber is
  late.** It used to go out on the old session when the timer woke late (GC pause, busy reactor) and the broker
  could already have expired the session; now the request itself closes the gate, and the timer fiber finds it
  already closed.

### Documentation

- The README is now a short entry point; the details moved into guides under `docs/`.

### Changed (one runtime for the logger, clock and random source; I-L3)

- **New `Async::Kafka::Runtime`** (`logger`, `clock`, `random`; defaults Console, the monotonic clock, `Random`).
  `Producer`, `Consumer`, `Processor` and `Cluster` build one from their `logger:`, `clock:` and `random:` options
  and pass it to what they create; the library no longer calls `Console` or reads the system clock on its own. The
  default clock is defined once (`Runtime::CLOCK`): the `MONOTONIC_CLOCK` constants of `Options`, `Producer`,
  `Consumer`, `Cluster`, `Retry`, `Processing`, `Cluster::MetadataTracker` and `Deadline::CLOCK` are gone
  (`Deadline.now` replaces the last one).
- **`logger:` is now an option of `Consumer` and `Cluster`** (and `random:` of `Processor` and `Cluster`). Everything
  that was logged to `Console` before (group member warnings, fetcher and coordinator debug lines, the producer's
  fatal error and callback errors, the processor's lines) goes to the injected logger, with the same messages and
  levels. A `Processor` hands the `logger:`, `clock:` and `random:` it was given to the `Consumer` it builds (a
  `consumer:` you pass keeps its own).
- **The clients now give their `Cluster` the whole runtime.** A `Consumer` used to give its cluster neither the
  `clock:` nor a `random:`; a `Producer` gave only the clock. A shared `cluster:` keeps the runtime it was created
  with for its connections, metadata tracker and metadata ages; the client's own runtime serves the client's
  components.
- Fixed: `Consumer#close` and `Processor#drain` measured their deadline with the system clock instead of the injected
  one. `Security.new` without `logger:` has no logger of its own any more (a connection then logs to its client's
  runtime); `Connection.new` takes `runtime:` instead of `random:`; `Cluster::MetadataTracker.new` takes `runtime:`
  instead of `clock:` and `logger:`.
- Deadlines that bound a real timer (`Deadline.within`, the budgets of connection requests, the heartbeat session
  clock, `DeliveryHandle.wait_all`) still use the real monotonic clock: an injected clock must not make them expire
  early or never.

### Changed (producer callbacks, partitioner, runner; I-M5, I-L1, I-L5, A-M7, A-L2)

- **The producer's delivery-callback queue is bounded.** A record's buffer room stays reserved until its delivery
  callback has been taken off the queue, not only until the broker answered, so a slow callback now applies
  backpressure to `produce` instead of letting the queue grow without limit. A callback that itself calls `produce`
  should pass `max_block:` (otherwise it can wait for room that only the callback queue draining can free).
  `buffered_records` and `buffered_bytes` include records whose callback has not been dequeued yet.
- **`Partitioner::Default` is stateless (breaking for subclasses).** The `batch_sealed` method is gone (it had been
  documented as removed, but the producer still called it on `Default` and its subclasses). The producer's
  accumulator, which knows when it seals a batch, keeps the sticky partition per topic and passes it to `Default#call`
  as the new `sticky:` and `after:` keywords; custom partitioners (any callable, `RoundRobin`, `Manual`) still get
  exactly the documented keywords. The sticky state is dropped with the topic's last queue (`metadata_max_idle`), so it
  is bounded like the queues; the rotation of an evicted topic starts over at its first available partition. A user
  subclass of `Default` that overrides `call` must accept the two new keywords.
- Removed internals: `Producer::Accumulator#unsettled_count`, the `on_batch_sealed:` and `logger:` arguments of
  `Accumulator.new`, and the `async/kafka/producer/wakeup` require shim (`Async::Kafka::Wakeup` is unchanged).
- `Connection` hands the SASL re-authentication gating (admit, park, replay) to a new `Connection::ReauthGate`;
  behavior is unchanged. The diagnostic text of a missed deadline (`Deadline.within` now also takes a callable as its
  message) is built only when the deadline is missed, not for every request.
- **`bootstrap_servers:` defaults to `ENV["KAFKA_BOOTSTRAP_SERVERS"]`** in `Producer`, `Consumer` (and so `Processor`,
  `Async::Kafka.consume`) when neither `bootstrap_servers:` nor `cluster:` is given; the runner already did this.
  `Cluster.new` does not read the environment. The `ConfigError` for "nothing given" names the variable.
- **Runner:** `consume` also takes `group_id:` as an alias of `group:` (two different values, or neither, raise `ArgumentError`);
  `kafka_defaults` checks its names when it is called (unknown ones raise `ConfigError` with a "did you mean" hint)
  instead of at the first `consume`; requiring `async/kafka/runner` raises a `LoadError` that names the needed
  async-runner version (0.2.0 or newer, GitHub only for now) when async-runner is missing or older.
- README: a dead-letter `on_error:` example, and a note that the runner's `on_error` default is the job's
  `rescue_from` handlers while the core default is `:raise`.

### Performance (I-M7, I-M8)

- Building and decoding record batches is faster: batches are encoded in one buffer, requests are written without
  concatenating the body, the consumer builds its records in one step. Producing 100-byte records is about 15%
  faster in the example benchmark (docs/PERFORMANCE.md).
- The CRC-32C of record batches uses the `digest-crc` gem (its C extension) when it is installed, which makes
  producing and consuming 1 KB records about 4 times faster. Nothing new is required: add `gem "digest-crc"` to your
  own Gemfile to opt in; without it the built-in pure Ruby version is used as before. Set
  `ASYNC_KAFKA_PURE_CRC32C=1` to keep the pure Ruby version. New `CRC32C.implementation_name` and
  `CRC32C.detect_native`.
- `RecordBatch.decode` and `decode_all` accept `record_factory:` to build their own record objects.
- A header value you keep from a fetched batch no longer keeps the whole fetch response in memory.
- New example `examples/08_codec_benchmark.rb` (no broker needed).

### Performance and memory (I-M6)

- The Accumulator keeps deadline heaps and a set of leaderless queues instead of scanning every queue on each
  wakeup; the Processor no longer scans all partitions once per partition while saturated; the consumer indexes
  partition states by leader and wakes only the broker fibers a poll affected. Numbers: docs/PERFORMANCE.md.
- New option `Producer` `metadata_max_idle:` (default 300 s): idle topics lose their metadata watch, caches and
  queues. New option `Consumer` `connections_max_idle:` (default 600 s): fetch fibers and connections of brokers that
  lead none of the assigned partitions are released.
- New public `Consumer#buffered_besides?(tp)` (O(1)); `buffered_partitions` no longer scans all partitions.

### Added

- **Protocol.** Wire primitives and request/response codecs generated from the Apache Kafka 4.0.0 message
  definitions (`rake kafka:schemas:fetch` and `rake kafka:schemas:generate`), including flexible versions and tagged
  fields. The error-code table is generated from Kafka's `Errors.java` (`rake kafka:errors:generate`).
- **Record batches.** RecordBatch v2 with CRC-32C (pure-Ruby slice-by-8, replaceable), and a compression registry:
  gzip is built in; snappy, lz4 and zstd are plug-ins registered by the application.
- **Connections and cluster.** Pipelined connections with a reader fiber and per-request deadlines, ApiVersions
  negotiation, a connection pool keyed by node, purpose and owner, cluster metadata with single-flight refresh, and
  retries with jittered backoff bounded by a deadline.
- **Producer.** Batching, Java-compatible murmur2 and sticky partitioning, idempotence (Java 4.0 configuration
  semantics), `acks` 0, 1 and all, delivery timeout and producer-id recovery.
- **Consumer.** Manual assignment and a per-broker fetch loop with backpressure, `read_committed`, and the classic
  (eager) consumer-group protocol with range and round-robin assignment, static membership and commit modes.
- **Processing.** `Async::Kafka.consume` with commit policies, per-partition ordering by default, bounded
  outstanding records and backpressure, plus an optional `async/kafka/runner` integration with `async-runner`.
- **Security.** TLS (including mutual TLS), SASL PLAIN, SCRAM-SHA-256/512 and OAUTHBEARER, re-authentication
  (KIP-368), and configuration objects that mask secrets.
- **Admin.** `Async::Kafka::Admin` (`Admin.open(bootstrap_servers:) {|admin| ...}` or `Admin.new(cluster:)`, which
  does not close a cluster it was given) with `create_topic(name, partitions:, replication_factor:, config:,
  if_not_exists:)`, `topics` (an Array of `Admin::TopicInfo(name, partitions, internal)`) and `delete_topic(name)`.
  Requests go to the controller and are retried once after NOT_CONTROLLER; broker error codes surface as `Errors::`
  classes, and `if_not_exists: true` swallows only TOPIC_ALREADY_EXISTS. Topics are still never auto-created.
  `describe_group` and `delete_group` are not included yet (their protocol messages are not generated).
- **`Async::Kafka.consume` outside a reactor** now runs its own (`Sync`), so the smallest script needs no `Sync do`;
  Ctrl-C there stops the consumer gracefully (running handlers finish, offsets are committed, the group is left) and
  `consume` returns nil instead of raising `Interrupt`. Inside a reactor nothing changes.

- **Metadata.** `Cluster#metadata_tracker`: one `Cluster::MetadataTracker` per cluster that owns the age of each
  topic, `stale!` marks that return an epoch to wait for, and a single coalescing background refresher with backoff.
  Watches are reference-counted per topic, so clients that share a `Cluster` never stop each other's renewals.
  The producer, the consumer's fetcher, `Offsets` lookups and the group member (`check_topics`, `record_snapshot`)
  all use it for their metadata refreshing; no client keeps a refresh algorithm of its own any more.
  `MetadataTracker#ensure_fresh(topics, max_age:)` fetches only the topics older than `max_age`.

- **Options reference and schemas.** `docs/OPTIONS.md` lists every option of `Producer`, `Consumer`, `Processor`
  and `Cluster` with its default, unit and Java equivalent. It is generated from the option schemas
  (`Producer::OPTIONS`, `Consumer::OPTIONS`, `Processor::OPTIONS`, `Cluster::OPTIONS`, built with
  `Async::Kafka::Options::Schema`) by `rake docs:options`, and a test fails when the file is out of date. The
  defaults shared by several classes (`request_timeout`, `retry_backoff`, `retry_backoff_max`, `metadata_wait`,
  `owner_check_interval`) are declared once, and one `Async::Kafka::Validate` replaces the separate `positive!`
  helpers.
- **`Async::Kafka::ClientLifecycle`**, shared by `Producer` and `Consumer`: the reactor check, the `bootstrap_servers:` /
  `cluster:` rules, the cluster the client owns, the owner watch and `close_once`.

### Changed (options and close, breaking)

- **A misspelled option raises `ConfigError`** (it used to be a bare `ArgumentError: unknown keyword` from `Cluster`),
  with a hint: `unknown option for Producer: :retry_backof (did you mean retry_backoff:?)`. The same goes for
  `Cluster.new` and `Processor.new`.
- **Cluster options are validated**: `metadata_min_age`, `metadata_max_age`, `connect_timeout`,
  `request_timeout_overhead`, `max_frame_size` and `socket_factory` raise `ConfigError` for nonsense values;
  `max_in_flight` (also `Connection.new`) raises `ConfigError` instead of `ArgumentError`. `Processor` refuses a
  non-positive `revoke_timeout`, and `shutdown_timeout`'s message now reads "zero or a positive number".
- **A second `Consumer#close` waits for the first one** (callbacks, final commit, LeaveGroup, closed sockets), like
  `Producer#close` always did; it used to return at once while the first was still running. A rebalance callback that
  calls `close` while a close is waiting for that callback still returns at once.
- **Gone:** `Producer::RecordInput.validate_topic!` and `Producer::TOPIC_NAME` (use `Async::Kafka::Validate.topic!`,
  one rule for the producer, the consumer and `TopicPartition`: 1-249 characters of `a-z A-Z 0-9 . _ -`, not `.` or `..`).
  `Producer::Config.build` now fills in defaults for options it is not given.

### Removed

- **`Cluster#metadata_age`.** Nothing uses it; use `Cluster#topic_age(name)` (per topic) instead.
- **Producer: the `batch_sealed(topic, partition)` partitioner hook.** A custom partitioner that defines it is no
  longer called, and nothing warns about it. The built-in partitioner keeps its sticky behaviour (keyless records
  stay on one partition until its batch is sealed, then move), now wired internally. An explicit `partition:` still
  bypasses the partitioner.

### Changed

- The `UnknownTopicOrPartition` that `Producer#produce` and `Consumer#poll` raise after `metadata_wait` for a topic
  that does not exist now says that topics are not auto-created and to create it first (with
  `Async::Kafka::Admin#create_topic`). The error class is unchanged.

### Changed (public types, breaking)

- **`Async::Kafka::TopicPartition`** (`Data.define(:topic, :partition)`) replaces the bare `["orders", 0]` Array
  everywhere the consumer and the processor name a partition. It validates the topic name (the producer's rule, so
  `.` and `..` are refused) and a non-negative Integer partition with `ArgumentError`, destructures like the pair
  (`to_ary`, `deconstruct`), prints as `orders-0`, is `Comparable` (topic, then partition), and
  `TopicPartition.wrap` normalizes a `TopicPartition` or a two-element Array.
- Input stays flexible: `seek`, `position`, `pause`, `resume`, `seek_to_beginning`, `seek_to_end`, `assign`,
  `committed`, `commit(offsets)`, `beginning_offsets`, `end_offsets` and `offsets_for_times` accept `TopicPartition`s
  or `["orders", 0]` pairs. The return values are always `TopicPartition`s: `assignment`, `positions`, `paused`,
  `buffered_partitions`, the keys of `committed`, `commit`, `beginning_offsets`, `end_offsets`,
  `offsets_for_times`, `Processor#committed_offsets`, `#watermarks`, `ProcessorStats#committed_offsets`,
  `#watermarks`, `#paused`, `#assigned`, and the arguments of `on_assigned`, `on_revoked` and `on_lost`. Built-in
  assignors return `TopicPartition`s too (custom ones may still return pairs).
- **Breaking:** the Hashes above are keyed by `TopicPartition`, and a plain Array no longer finds an entry
  (`consumer.positions[["t", 0]]` is `nil`; use `TopicPartition["t", 0]`). `seek(topic, partition, offset)` and
  `position(topic, partition)` are gone (use `seek(tp, offset)` and `position(tp)`), and so is the heuristic that told
  one pair from a list of pairs in `pause`/`resume`/`seek_to_*`: they take one partition per argument, so
  `pause([tp1, tp2])` is an error, use `pause(tp1, tp2)` or `pause(*list)`. Invalid input now raises
  `ArgumentError` that names the `TopicPartition` form and the topic-name rule.
- `seek_to_beginning` and `seek_to_end` without arguments now move every assigned partition (as in Java); they used
  to do nothing. `subscribe` refuses the topic names `.` and `..` like the producer does.

### Changed (handler contract and records, breaking)

- **A handler is always called with one argument.** `Async::Kafka.consume` no longer inspects the block's parameters
  to pass the `Processor` as a second argument (`takes_processor?` is gone; `|message, processor|` now raises
  `ArgumentError` on a lambda or gets `nil` on a proc). A handler that needs `stop` or `stats` creates the processor
  itself: `processor = Async::Kafka::Processor.new(...)`, `processor.run {|message| ...}`. `consume` runs until the
  surrounding task is stopped and no longer returns stats; use the `Processor` for that. With the runner it stays
  `kafka_processor`.
- `ConsumerRecord` gains `headers_hash`, `topic_partition`, `time`, `raw_key`, `raw_value` (two new members,
  defaulting to `key` and `value`) and `ConsumerRecord.build(topic:, value:, ...)` for testing handlers;
  `Async::Kafka::Message` is an alias of it.
- `Consumer#offsets_for_times` accepts a `Time` as well as Integer milliseconds.
- The `ArgumentError` for a non-String key or value now mentions `value_serializer:` / `key_serializer:`.

### Added (serializers)

- `Producer.new(value_serializer:, key_serializer:)`, `Consumer.new(value_deserializer:, key_deserializer:)` and the
  same deserializers on `Processor` / `Async::Kafka.consume` (callables; the default stays raw bytes). A failing
  deserializer raises `Async::Kafka::DeserializationError` from `Consumer#poll` (the record is not consumed) and
  goes to `on_error` in a `Processor`.

### Changed (commit and handle API, breaking)

- **`Consumer#commit(what = nil)`** takes a `ConsumerRecord` or an Array of them (stores `record.offset + 1` per
  partition, the highest offset winning), a Hash `{TopicPartition => next_offset}`, or nil (current positions). It
  always waits and returns the stored offsets: the `sync:` keyword is removed.
- **`Consumer#commit_async(what = nil)`** replaces `commit(sync: false)` and returns a `CommitHandle`.
- **`CommitHandle#wait(timeout: nil)`** takes a keyword, like `DeliveryHandle#wait` (it was positional).
- **`each_record`** spells out `timeout:` and `max_records:` instead of `**options`; unknown keywords raise
  `ArgumentError` at the call (also without a block).

### Added (batch producing)

- **`Producer#produce_many(topic, records)`**: Hashes with `value:`, `key:`, `headers:`, `timestamp:`, `partition:`;
  returns the `DeliveryHandle`s in order. Everything that needs no broker is validated before the first record is
  buffered, so a bad record buffers nothing. Serializers and backpressure work as in `produce`.
- **`DeliveryHandle.wait_all(handles, timeout: nil)`**: one shared timeout; waits until every handle settled, then
  returns the reports in order or raises the first failure (in the order given); `WaitTimeoutError` when time runs out.

### Changed (error hierarchy, breaking)

- `Error#transient?` (defaults to `retriable?`; always true for `ConnectionError` and `NoBrokerAvailableError`) is the
  question to ask when deciding whether to try again. `ConnectionError#retriable?` keeps meaning "safe to resend"
  and is now also available as `safe_to_resend?`; `request_sent?` and `maybe_delivered?` are unchanged. Internal
  retry loops use `rescue Error` with `transient?` instead of hand-written class lists.
- `Protocol::Error` (and so `DecodeError`, `EncodeError`, ...) now inherits from `Async::Kafka::Error`, and the two
  `UnsupportedVersionError` classes are one (`Protocol::UnsupportedVersionError`, also reachable as
  `Async::Kafka::UnsupportedVersionError`). A producer batch that cannot be encoded, a garbled Produce response, or a
  garbled Fetch response now fails that batch or hands the error to `poll` for that partition instead of failing the
  whole producer or consumer.
- `ConfigError` is an `Async::Kafka::Error`, no longer an `ArgumentError`. The producer, consumer and bootstrap-server
  checks raise it for configuration problems (they raised `ArgumentError` before); bad per-call arguments (topic
  names, headers, offsets) are still `ArgumentError`.
- New grouping: `ClosedError` (parent of `ProducerClosedError` and `ConsumerClosedError`) and the module
  `TimeoutError` (included by `WaitTimeoutError`, `DeliveryTimeoutError` and `RequestTimeoutError`).
- `seek`, `pause`, `position` and friends raise `NotAssignedError` (a `StateError`) for a partition that is not
  assigned, instead of `ArgumentError`; the processor rescues exactly that.
- `Errors::Code` holds a named constant per Kafka error code (`Errors::Code::NOT_COORDINATOR`), generated by
  `rake kafka:errors:generate` and used in place of numeric literals. The tree is in `docs/errors.md`.

### Changed (stricter input than the first draft)

- `max_in_flight` must be an Integer of at least 1; bootstrap ports are parsed in base 10 (`host:010` is port 10).
- Consumer: `fetch_min_bytes`, `fetch_max_bytes`, `max_partition_fetch_bytes` and `fetch_max_wait` must be Integers
  that fit the protocol's int32; offsets given to `seek` and `assign` must be within `0..2**63-1`.
- Security: `verify:` must be exactly `true` or `false`; `security:` and `security_protocol:` treat only `nil` as
  "not given", so `false` raises; `authzid:` is rejected for OAUTHBEARER; an OAUTHBEARER extension with an empty or
  nil value is rejected; passwords, user names and authzids are converted to UTF-8, and text that is invalid in its
  own encoding is rejected instead of being sent as raw bytes.
- Producer: with `idempotent: false` and `retry_ambiguous: false`, broker errors that mean the batch may already be
  stored (`NOT_ENOUGH_REPLICAS_AFTER_APPEND`, `REQUEST_TIMED_OUT`) fail the batch instead of retrying it (the Java
  client retries them; this is a deliberate at-most-once mode). A batch that was already written fails as "outcome
  unknown" after a later connection-setup failure, which can cost an extra producer-id reset.
- `Consumer#close` shares one absolute deadline between settling asynchronous commits and the member's graceful
  shutdown, and reports `on_lost` (not `on_revoked`) when the membership was already lost.
- Consumer byte backpressure keeps a fetched chunk's whole byte charge until all of its records have been returned.
- `YAML.dump` of configuration, client and cluster objects shows `[FILTERED]` where a SASL secret was, and
  `Marshal.dump` of a `Sasl::Token` raises `TypeError`.
- Each `Producer`, and each consumer's fetcher, now opens its own Produce, Fetch and InitProducerId connection per
  broker, so a shared `Cluster` holds more sockets. `cluster.connection(node, purpose: :produce)` or `:fetch`
  called without `owner:` returns a different connection than the clients use.

### Fixed

- **Consumer: metadata freshness is per topic.** The fetcher used the age of the whole cluster snapshot, so on a
  shared `Cluster` a refresh of another topic made the consumer's topics look fresh and they were not renewed.
- **No 300 s stall in offset lookups.** `beginning_offsets`, `end_offsets`, `offsets_for_times` and `position`
  resolved leaders through `Cluster#metadata`, which fetched every topic of the cluster whenever the last full
  refresh was `metadata_max_age` old. `Cluster#leader_for` now reads the cache, and only a topic that is itself old is
  fetched.
- A stall every `metadata_max_age` (300 s by default): once the last full refresh was that old, the next
  `Cluster#connection` or `#broker` (a sender connecting, a fetch) blocked on a Metadata request for every topic in the
  cluster, which can be megabytes on a large cluster. Both now read the cached broker list and refresh it, for the
  brokers only, when the node is missing. `Cluster#brokers` no longer refreshes an old cache either.
- A refresh of some topics no longer makes the rest of the cached snapshot look fresh: `ClusterMetadata` keeps the
  fetch time of each topic (`topic_fetched_at`) and `merge_topics` leaves `fetched_at` (the time of the full refresh)
  alone; the `metadata_min_age` floor is applied per topic.
- Closing one `Producer` or consumer on a `Cluster` shared with other clients no longer fails their in-flight
  Produce or Fetch requests (for a non-idempotent producer that also removes a duplicate write).
- Secrets no longer appear in YAML, `as_json` or Marshal dumps of configuration objects.
- A late successful commit response after a partition was reassigned can no longer put a stale offset back into the
  processor's or the committer's cache.
- A metadata request that waited for an in-flight slot no longer raises `ArgumentError` when an enclosing deadline
  expires; it raises the timeout error.
- Many smaller defects found in review of the protocol, record batch, connection, producer, consumer, group,
  processing and security code, each with a regression test.
