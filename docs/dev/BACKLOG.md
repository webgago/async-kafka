# Backlog

One register of everything that is open or unverified, as of version 0.3.0 (prepared, not published), `main` at `c8102f1`
(the merge of PR #70). It records facts, not priorities: the order is by area, the ids are stable (`B-01`, ...) and
never renumbered, and nothing here says what to do first. Flaky tests are not listed unless one was seen failing in CI:
the test suite is otherwise treated as stable.

Entries that were open and are now built or fixed are removed; their ids stay resolvable in the "Done" table at the end
(git history has the full text). Status values: **NOT BUILT** (a feature that does not exist), **PARTIAL** (exists, with a
stated gap), **KNOWN LIMIT** (behaviour that is accepted or deliberate, may be revisited), **UNVERIFIED** (a claim or
behaviour nobody has checked). "Evidence" names files and symbols (line numbers drift and are given only where they
were checked on this tree), relative to the repository root. Where an item rests on a report that was not re-checked, it
says so. Detailed findings with reproductions are in [`INVESTIGATIONS.md`](INVESTIGATIONS.md); the current state is in
[`STATUS.md`](STATUS.md).

## Index

| Id | Title | Status | Area |
|---|---|---|---|
| B-01 | Fetch sessions | NOT BUILT | Protocol/Fetch |
| B-04 | Fetch v13+ and Produce v12+ (topic ids) | NOT BUILT | Protocol/Fetch |
| B-09 | `Cluster#metadata` can still force a full refresh | KNOWN LIMIT | Protocol/Fetch |
| B-11 | acks=0 records are lost when the broker rejects the request | KNOWN LIMIT | Producer |
| B-12 | Producer transactions | PARTIAL | Producer |
| B-14 | Produce response leader hints and adaptive partitioning | PARTIAL | Producer |
| B-16 | `Partitioner::RoundRobin` cursor never shrinks and is not wired in | KNOWN LIMIT | Producer |
| B-18 | KIP-848 (new group protocol) | PARTIAL | Consumer/Groups |
| B-22 | Only `Async::Kafka.consume` starts its own reactor | KNOWN LIMIT | Consumer/Groups |
| B-23 | Cluster options passed together with `cluster:` are ignored (with a warning) | KNOWN LIMIT | Consumer/Groups |
| B-25 | `ConfigError` is not an `ArgumentError` | KNOWN LIMIT | Consumer/Groups |
| B-27 | Explicit rescue lists left on purpose | KNOWN LIMIT | Consumer/Groups |
| B-28 | Several shutdown entry points and two wait sentinels remain | KNOWN LIMIT | Consumer/Groups |
| B-30 | Accepted behaviour limits carried over from the 2026-11 handoff | KNOWN LIMIT / UNVERIFIED | Consumer/Groups |
| B-31 | GSSAPI/Kerberos | NOT BUILT | Security |
| B-34 | TLS context reload, session resumption tuning, per-broker overrides, delegation tokens | NOT BUILT | Security |
| B-35 | The re-authentication late-timer fix was tested with a CPU spin only | UNVERIFIED | Security |
| B-37 | Admin: everything beyond create/list/delete topic | PARTIAL | Admin |
| B-39 | Java option-name accuracy notes in the option schemas | PARTIAL | Docs |
| B-41 | async-runner 0.2.0 is GitHub-only; no `--commit` CLI flag | KNOWN LIMIT | Tooling/Environment |
| B-42 | The examples broker is unsuitable for the group integration tests | PARTIAL | Tooling/Environment |
| B-43 | Kafka 3.x was never exercised | PARTIAL | Compatibility |
| B-46 | Research sources not read in full | UNVERIFIED | Compatibility |
| B-50 | A connection loss to a producer leader does not hold the retry for the metadata round | KNOWN LIMIT | Producer |
| B-51 | Admin has no general retry budget (only NOT_CONTROLLER and coordinator lookups retry) | KNOWN LIMIT | Admin |

The other 26 ids (B-02, B-03, ...) are in [Done](#done).

## Protocol/Fetch

### B-01. Fetch sessions

- **Status:** NOT BUILT
- **What:** Every Fetch request lists all of its partitions in full (`session_id` 0, `session_epoch` -1,
  `forgotten_topics_data` empty), so no incremental fetch sessions (KIP-227) are used.
- **Evidence:** `consumer/broker_fetcher.rb` (`build_request`).
- **Known / not known:** Known: it is the documented current design. Not known: what it costs on a consumer with many
  partitions per broker (never measured).
- **Repro:** n/a.

### B-04. Fetch v13+ and Produce v12+ (topic ids)

- **Status:** NOT BUILT
- **What:** The preferred maximum versions are Fetch 12 and Produce 11, below the versions that identify topics by id.
  Kafka 4.0 brokers offer Produce up to 12 (from an earlier read of the schema; not re-checked here).
- **Evidence:** `versions.rb` (`PREFERRED_MAX`); `protocol/codegen/apis.rb` generates from the 4.0.0 schemas.
- **Known / not known:** Known: negotiation takes `min(preferred max, broker max)`. Not known: which broker versions
  would need a higher version to keep working (Kafka 4.1+ and newer were not exercised).
- **Repro:** n/a.

### B-09. `Cluster#metadata` can still force a full refresh

- **Status:** KNOWN LIMIT
- **What:** `Cluster#metadata` runs a forced refresh of *all* topics when the last full snapshot is older than
  `metadata_max_age` (default 300 s). `connection` and `broker` do not call it; it is reached only through
  `Cluster#topics`, `#topic` and the first load. `Admin` calls `refresh_metadata!(force: true)` directly.
- **Evidence:** `cluster.rb` (`metadata`); `admin.rb` (`refresh_metadata!(force: true)` calls).
- **Known / not known:** Not known whether any caller of `topics`/`topic` runs often enough on a big cluster for this
  to matter.
- **Repro:** n/a.

## Producer

### B-11. acks=0 records are lost when the broker rejects the request

- **Status:** KNOWN LIMIT
- **What:** With `acks: 0` the producer treats a completed socket write as delivery. When the broker cannot serve the
  request (observed: a partition whose log does not exist yet, right after topic creation) it drops that partition's
  records and closes the connection; the producer has already settled the handles with offset -1, and `flush`/`close`
  return normally. The integration test that creates a topic and produces with acks 0 immediately has the same shape.
- **Evidence:** `producer/sender.rb` (the acks 0 branch of `deliver`, `acknowledge_unconfirmed`),
  `connection.rb` (`send_without_response`, `write_request`, `DEFAULT_SOCKET_FACTORY`), `test/integration/producer.rb`
  (the `acks=0` scenario and its read-back comment).
- **Known / not known:** Known: mechanism, rate on one machine (2 to 3 of 60 iterations), controls. Not known: the exact
  moment the broker closes the connection; the integration test itself was not run under instrumentation.
- **Repro:** `docs/dev/repro/acks0_fake_repro.rb` (deterministic), `acks0.rb`, `acks0_trace.rb`, `acks0_trace2.rb`
  (real broker); details in INVESTIGATIONS section 1.

### B-12. Producer transactions

- **Status:** PARTIAL (phase 1, transaction protocol v1, is built)
- **What:** Built: `transactional_id:` and `transaction_timeout:`, `init_transactions`, `begin_transaction`,
  `commit_transaction`, `abort_transaction`, `transaction { }`, `send_offsets_to_transaction` (with
  `Consumer#group_metadata`), the state machine `Producer::Transaction`, fencing and abortable errors; see
  `docs/producer.md` ("Transactions"). Reading transactional data (`isolation_level: :read_committed`) worked before.
- **Missing:** transaction protocol v2 (KIP-890 part 2: EndTxn v5, TxnOffsetCommit v5, an epoch bump on every
  transaction, `transaction.version=2`) is not implemented, so on a 4.0 broker the producer runs protocol v1
  (`docs/producer.md` says so); the preferred versions of the four transaction APIs are 3, 4, 4, 4.
- **Evidence:** `producer/transaction.rb`, `producer.rb` (the transaction methods), `versions.rb` (`"EndTxn" => 4`,
  `"TxnOffsetCommit" => 4`); tests `test/async/kafka/producer_transactions.rb` (a fake transaction coordinator) and
  `test/integration/transactions.rb` (commit, abort, multi-partition, fencing, `send_offsets_to_transaction`; run
  against Kafka 4.0.0 only).
- **Known / not known:** Known: nobody has shown the producer on anything but a single Kafka 4.0.0 broker. The CI
  integration matrix also runs 3.9.2 and `transactions.rb` is part of `rake test:integration`, but no run on 3.9.2 is
  recorded here. Not known: fiber cancellation inside `transaction { }`; behaviour with several brokers and coordinator
  failover on a real cluster (the cluster suite has no transaction test). The transaction tests need a broker with fast
  transaction settings or they wait 40 to 45 s (`docs/TESTING.md`).
- **Repro:** `bundle exec sus test/async/kafka/producer_transactions.rb`; against a broker,
  `KAFKA_CONTAINER=... bundle exec sus test/integration/transactions.rb`.

### B-14. Produce response leader hints and adaptive partitioning

- **Status:** PARTIAL (the leader hint is used; adaptive partitioning is not built; a real leader change was run but did not prove the hint)
- **What:** On `NOT_LEADER_OR_FOLLOWER` in a Produce v10+ answer, `current_leader` and `node_endpoints` (KIP-951) update
  the cached leader at once (`Cluster#apply_leader_hint`) when the hinted epoch is newer, and the batch is retried
  without a Metadata round; otherwise the hold-and-refresh path runs. Not built: adaptive partitioning (the sticky
  partitioner has no load statistics), and the same hints in Fetch responses (`current_leader` of Fetch v12+ is
  generated but the consumer does not read it).
- **Evidence:** `producer/sender.rb` (`leader_hinted?`), `cluster.rb` (`apply_leader_hint`), `metadata.rb`
  (`with_leader`), `partitioner.rb` (sticky only); tests in `test/async/kafka/producer_delivery.rb` (fake broker) and
  `test/integration/cluster/producer_leader_change.rb` (three real brokers); `docs/producer.md` ("Leader changes").
- **Known / not known:** Known: a hint is applied only to the cached metadata; a later refresh replaces it. The cluster
  test stops the leader's container while a producer writes about 900 records: every record is acknowledged, read back
  once and in order, and the producer id is never reset. Not verified: that a real broker sends `current_leader` and
  `node_endpoints` in a Produce answer and that the client then needs no Metadata round. `docker stop` is a controlled
  shutdown (leadership moves first), so the old leader answers NOT_LEADER_OR_FOLLOWER only if it is still reachable, and
  the test prints the Metadata request count instead of asserting it. The fake broker's hint follows the reading of
  KIP-951, not a broker's behaviour.
- **Repro:** `bundle exec sus test/async/kafka/producer_delivery.rb`.

### B-16. `Partitioner::RoundRobin` cursor never shrinks and is not wired in

- **Status:** KNOWN LIMIT
- **What:** `RoundRobin` keeps a cursor per topic ever seen and never drops it. It is a standalone partitioner (any
  callable can be passed as `partitioner:`); the producer's own sticky logic does not use it.
- **Evidence:** `partitioner.rb` (`RoundRobin`, `@cursor = Hash.new(-1)`; lines 76-86 on this tree).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-50. A connection loss to a producer leader does not hold the retry for the metadata round

- **Status:** KNOWN LIMIT
- **What:** When the connection to a leader fails (`Sender#connection_failed`), the producer asks for a metadata round and
  retries the batches after the backoff, but does not hold them for that round as it does after a stale-leader code
  (B-49). The first retry may therefore reach the dead leader once more. The Java client treats a network error as
  invalid metadata too and does not hold either (recollection, not checked against its source), so this is the same as
  Java.
- **Evidence:** `producer/sender.rb` (`connection_failed` calls `retry_or_fail` without `refresh: true`),
  `producer/accumulator.rb` (`hold`).
- **Known / not known:** Known: the code path. Not known: how many wasted requests it costs after a broker crash (the
  leader-change test prints Metadata counts but does not count Produce calls to the dead leader).
- **Repro:** n/a.

## Consumer/Groups

### B-18. KIP-848 (new group protocol)

- **Status:** PARTIAL (phase 1: opt-in and experimental; the items below are not built)
- **What:** `Consumer.new(group_protocol: :classic | :consumer, group_remote_assignor: nil | "uniform" | "range")`; the
  default stays `:classic`. `Consumer::Group::ConsumerProtocolMember` has the interface of the classic `Member` and
  uses ConsumerGroupHeartbeat (68) and ConsumerGroupDescribe (69); see `docs/consumer-groups.md` ("The consumer group
  protocol (KIP-848, experimental)"). A broker without API 68 gives a `ConfigError` that suggests
  `group_protocol: :classic`. OffsetCommit and OffsetFetch are negotiated up to v9 for every consumer (member epoch
  fields).
- **Missing:** client-side assignors with the new protocol (sticky, roundrobin, custom; only the broker's `uniform` and
  `range`); server-side regex subscriptions (a pattern is resolved on the client against the cluster's topics every
  `metadata_max_age` and the names are sent); upgrade or downgrade of a live group between the protocols, and mixing
  `group_protocol`s in one group (not supported, not tested); the LeaveGroup `reason` is only logged (the heartbeat has
  no field); `Admin` does not use ConsumerGroupDescribe; the member emits no instrumentation events.
- **Evidence:** `consumer/group/consumer_protocol_member.rb`, `consumer.rb` (`group_member`), `consumer/config.rb`
  (`group_protocol`, `group_remote_assignor`), `versions.rb`; tests `test/async/kafka/group_consumer_protocol.rb` on
  `fake_consumer_protocol.rb`, and `test/integration/consumer_groups.rb` (two of our `:consumer` members plus the Java
  console consumer with `group.protocol=consumer`; the test skips itself on 3.9).
- **Known / not known:** Known: run by hand and by the integration test against Kafka 4.0.0 (join, rebalance with only
  the difference revoked and assigned, close). Not verified: Kafka 3.9.2 (it does not advertise API 68; the integration
  test skips there), the 5 s default heartbeat on CI (docker-compose sets 1 s for speed), any broker above 4.0.0.
- **Repro:** `bundle exec sus test/async/kafka/group_consumer_protocol.rb`; against a broker,
  `KAFKA_CONTAINER=... bundle exec sus test/integration/consumer_groups.rb`.

### B-22. Only `Async::Kafka.consume` starts its own reactor

- **Status:** KNOWN LIMIT
- **What:** `Async::Kafka.consume` runs a `Sync` when called outside a reactor and returns `nil` on `Interrupt`. `Producer`,
  `Consumer` and `Admin` (`new` and `open`) and the other entry points raise `ReactorRequiredError` outside one, so the
  smallest producer script still needs `Sync { ... }`.
- **Evidence:** `processor.rb` (`Async::Kafka.consume`, `Processor#run`); `client_lifecycle.rb` (`setup_cluster!`),
  `admin.rb`, `producer.rb` (`produce`, `produce_many`), `consumer.rb` (`poll`).
- **Known / not known:** Known: documented in `docs/getting-started.md`. It is a design choice, not a defect, unless
  the owner decides otherwise.
- **Repro:** n/a.

### B-23. Cluster options passed together with `cluster:` are ignored (with a warning)

- **Status:** KNOWN LIMIT (a warning is logged; the options are still ignored)
- **What:** `Producer.new`, `Consumer.new` (and so `Processor`) and `Admin.new` accept Cluster options (`connect_timeout:`,
  `metadata_min_age:`, `socket_factory:`, `security_protocol:`, ...). With `cluster:` they are accepted by name (an
  unknown name still raises with a "did you mean" hint) but their values are dropped: the shared cluster keeps its own
  settings. One warning per client construction names the ignored options. Only options passed explicitly warn; options
  that are both client and cluster options (`client_id`, `clock`, `random`, `logger`) are never reported. There is no
  raise.
- **Evidence:** `client_lifecycle.rb` (`setup_cluster!`, `warn_ignored_cluster_options`), `options_reference.rb`,
  `docs/OPTIONS.md`, `docs/admin.md`; tests in `test/async/kafka/ignored_cluster_options.rb` (producer, consumer,
  no-warn cases; Admin goes through the same method, not covered by its own test there).
- **Known / not known:** Not known: whether the values of such options are validated (`Cluster.new` is not called when
  a cluster is given, so probably not; not tested).
- **Repro:** `bundle exec sus test/async/kafka/ignored_cluster_options.rb`.

### B-25. `ConfigError` is not an `ArgumentError`

- **Status:** KNOWN LIMIT
- **What:** The review proposed a marker module so that `rescue ArgumentError` keeps catching configuration errors. It
  was not adopted: `ConfigError < Error`, and `errors.rb` explains why it cannot be mixed in.
- **Evidence:** `errors.rb` (`ConfigError`); `docs/errors.md`.
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-27. Explicit rescue lists left on purpose

- **Status:** KNOWN LIMIT
- **What:** The review proposed `rescue Error => e; raise unless e.transient?` everywhere. A few sites still list
  `ConnectionError, NoBrokerAvailableError, ...` explicitly, each with a comment explaining why a retriable
  `KafkaError` must (or must not) propagate there.
- **Evidence:** `consumer/group/coordinator.rb` (`request`, `lookup_retry`), `consumer/group/member.rb`,
  `consumer/group/consumer_protocol_member.rb`, `consumer/group/topic_watch.rb`, `consumer/offsets.rb`, `producer.rb`
  (grep `rescue ConnectionError`).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-28. Several shutdown entry points and two wait sentinels remain

- **Status:** KNOWN LIMIT
- **What:** `Group::Member` has a state table (`TRANSITIONS`) and shared primitives (`give_up_assignment`, `stop_fibers`,
  `safe_commit`, `invoke_callback`), but `unsubscribe`, `close`, `abandon!`, `orphaned!`, `leave_idle` and `fail!` still
  exist as separate entry points that sequence their own steps. `Producer::MetadataWaitExceeded` and
  `Sender::DeliveryBudgetExceeded` remain as private exception sentinels for `Retry.until_deadline` and `with_timeout`
  (they are not condition waits).
- **Evidence:** `consumer/group/member.rb` (the methods above, `TRANSITIONS`), `producer.rb` (`MetadataWaitExceeded`),
  `producer/sender.rb` (`DeliveryBudgetExceeded`).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-30. Accepted behaviour limits carried over from the 2026-11 handoff

- **Status:** KNOWN LIMIT (some UNVERIFIED)
- **What:** The list is in `STATUS.md` section 7: the singleton oversized batch (re-verified), more than five batches in
  flight after an unacknowledged one, trailing bytes after gzip data tolerated, replay after SASL re-authentication
  longer than the session lifetime (the guide describes chunked release), a commit already on the wire not recalled, a
  failing lookup redialling after a consumer closed until `api_timeout`.
- **Evidence:** `producer/accumulator.rb` (`prepare`, `split_rejected`), `connection.rb` (the replay loop breaks when
  `reauth_due?`), `docs/SECURITY.md`; the others were not re-checked.
- **Known / not known:** Not re-verified: the in-flight window, gzip trailing bytes, the commit and lookup limits.
- **Repro:** n/a.

## Security

### B-31. GSSAPI/Kerberos

- **Status:** NOT BUILT
- **What:** Configuring it raises a `ConfigError` naming the supported mechanisms.
- **Evidence:** `security/sasl.rb` (`MECHANISMS`, the `ConfigError` text).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-34. TLS context reload, session resumption tuning, per-broker overrides, delegation tokens

- **Status:** NOT BUILT
- **What:** A running client cannot reload certificates (build a new `Security`/client); there are no per-broker TLS or
  SASL overrides and no delegation-token mechanism.
- **Evidence:** `docs/SECURITY.md` ("Not supported" paragraph after the re-authentication section); a search of
  `security/` finds none of them.
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-35. The re-authentication late-timer fix was tested with a CPU spin only

- **Status:** UNVERIFIED
- **What:** `Connection#begin_reauth_if_due` closes the gate from the request path when the deadline has passed and the
  timer fiber is late. The tests make the timer fiber late by blocking the reactor in a CPU spin, and, in the flaky-test
  work, with a thread that holds the GVL in 80 to 200 ms bursts; a real GC pause or a real broker under a busy reactor
  was not exercised.
- **Evidence:** `connection.rb` (`begin_reauth_if_due`, `reauth_due?`, called from `perform` and
  `send_without_response`); `test/async/kafka/security_reauth.rb` ("a request sent after the re-authentication
  deadline, before the timer fiber ran", `spin_past_expiry`).
- **Known / not known:** See INVESTIGATIONS section 4. The one CI failure of a re-authentication test (B-47) was traced
  to the fake's expiry timing, not to this code path.
- **Repro:** `bundle exec sus test/async/kafka/security_reauth.rb` (part of the unit suite).

## Admin

### B-37. Admin: everything beyond create/list/delete topic

- **Status:** PARTIAL
- **What:** Built: `describe_configs(:topic | :broker, name, keys:)` (read-only), `describe_group`, `delete_group`,
  `create_partitions(topic, count, validate_only: false)`, `alter_configs(:topic | :broker, name, set: {}, delete: [])`
  (IncrementalAlterConfigs SET and DELETE), and the group offset calls `list_group_offsets`, `alter_group_offsets`,
  `delete_group_offsets` (OffsetDelete) and `reset_group_offsets(group_id, topic, to: :earliest | :latest | Time)`;
  group calls go through `with_group_coordinator` (8 attempts, exponential backoff). See `docs/admin.md`.
- **Missing:** APPEND and SUBTRACT operations of IncrementalAlterConfigs and the legacy `AlterConfigs`, partition
  reassignment, ACLs, describing a cluster or log dirs, consumer-group member removal, delegation tokens. The group
  offset calls have no leader-epoch or metadata arguments (offsets only), `reset_group_offsets` takes one topic per call
  and only `:earliest`, `:latest` or a Time (explicit offsets go through `alter_group_offsets`), and altering the
  offsets of a group that has members is refused by the broker, not supported.
- **Evidence:** `admin.rb`, `protocol/codegen/apis.rb`, `versions.rb`; tests in `test/async/kafka/admin.rb` (fake broker)
  and `test/integration/admin.rb`.
- **Known / not known:** `describe_configs` does not request synonyms or documentation, and `:broker_logger` resources
  are not offered. The APPEND/SUBTRACT omission is read from the code (`set:` and `delete:` are the only parameters).
  `describe_group`, `list_groups` and `delete_group` were not run against a real broker. The group-offset calls,
  `create_partitions` and `alter_configs` were run against Kafka 4.0.0 (and 3.9.2 in the CI integration job). A manual
  run confirmed `UnknownMemberId` (alter) and `GroupSubscribedToTopic` (delete) for a group with a running consumer;
  there is no test of that in the repository.
- **Repro:** `bundle exec sus test/async/kafka/admin.rb`; against a broker, `bundle exec rake test:integration` (the file
  `test/integration/admin.rb`).

### B-51. Admin has no general retry budget

- **Status:** KNOWN LIMIT
- **What:** `Admin` retries only NOT_CONTROLLER and a connection failure to the controller (`with_controller`, 5 attempts)
  and the group-coordinator lookups (8 attempts, B-37). Other retriable errors of an admin call surface at once. The Java
  `AdminClient` retries every retriable error within `default.api.timeout.ms`. A general budget would be a larger change.
- **Evidence:** `admin.rb` (`with_controller`, `CONTROLLER_ATTEMPTS`, `GROUP_ATTEMPTS`, the coordinator retry).
- **Known / not known:** Known: the code. Not known: which admin calls hit other retriable errors in practice.
- **Repro:** n/a.

## Docs

### B-39. Java option-name accuracy notes in the option schemas

- **Status:** PARTIAL (the other accuracy notes were applied in PR #44; this one is left on purpose)
- **What:** All 41 Java option names claimed in `docs/OPTIONS.md` exist; none is wrong. Row 7 of the notes found is not
  applied: `linger` defaults to 10 ms here and Java 4.0's `linger.ms` default is 5 ms
  (`java: "linger.ms"` in `producer/config.rb`). The entry stays PARTIAL until someone decides whether the default
  should follow Java. To change it, edit the schema source and regenerate with `bundle exec rake docs:options` (the
  checked-in file is generated and checked by a test).
- **Evidence:** `producer/config.rb` (`linger`); the Java defaults are from the Kafka 4.0 producer and consumer
  configuration pages as summarised second-hand and not re-fetched after PR #44 (INVESTIGATIONS section 3).
- **Known / not known:** Not checked: the Java security configs page (`ssl.*`, `sasl.*`), the Java Admin client configs,
  and the Processor and Admin options.
- **Repro:** n/a.

## Tooling/Environment

### B-41. async-runner 0.2.0 is GitHub-only; no `--commit` CLI flag

- **Status:** KNOWN LIMIT
- **What:** `gems.rb` takes `async-runner` from GitHub (or `ASYNC_RUNNER_PATH`) because 0.2.0 (with `job_id`) is not on
  RubyGems (0.1.x is). A `--commit` flag or a generic key/value passthrough would need a change in async-runner; the
  `ASYNC_KAFKA_COMMIT` variable covers it meanwhile.
- **Evidence:** `gems.rb` (the `:runner` group), `runner.rb` (the LoadError text and version check, `ENV_COMMIT`).
- **Known / not known:** Known as of the 2026-11 handoff; whether a newer async-runner has been published since was not
  checked.
- **Repro:** n/a.

### B-42. The examples broker is unsuitable for the group integration tests

- **Status:** PARTIAL (fixed in the file; a broker created from the old file must be recreated)
- **What:** A broker created from an old `examples/docker-compose.yml` lacks `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000`,
  so the dead-member test in `consumer_groups.rb` and the two crash tests in `processing.rb` (session timeouts of 3 to
  4 s) fail with `INVALID_SESSION_TIMEOUT`. The file now sets it (the examples use a 10 s session timeout, so it changes
  nothing for them); `docs/TESTING.md` and STATUS section 5 say so.
- **Evidence:** `docker-compose.yml` and `examples/docker-compose.yml` (`KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS`),
  `test/integration/consumer_groups.rb` (the dead-member test), `docs/TESTING.md`.
- **Known / not known:** Known and verified with a temporary broker. Not known: the full pass totals on the
  misconfigured broker (output was truncated).
- **Repro:** see INVESTIGATIONS section 2.

## Compatibility

### B-43. Kafka 3.x was never exercised

- **Status:** PARTIAL (Kafka 3.9.2 runs in the CI integration matrix; older 3.x brokers are still not exercised)
- **What:** The design targets Kafka 3.x and 4.x with per-broker version negotiation. The `integration` job runs the
  integration suite on 4.0.0 (Ruby 3.3 and 3.4) and on `apache/kafka:3.9.2` (KRaft, Ruby 3.4); the root
  `docker-compose.yml` reads `image: apache/kafka:${KAFKA_VERSION:-4.0.0}` (`KAFKA_VERSION=3.9.2 docker compose up -d`,
  `docs/TESTING.md`). The schema codegen (`KAFKA_TAG`) and the unit suite use 4.0.0 definitions and the fake broker.
- **Evidence:** `.github/workflows/test.yaml` (the `integration` matrix), `docker-compose.yml`, `docs/TESTING.md`
  (`KAFKA_VERSION`), `protocol/codegen/apis.rb`, `tasks/kafka_schemas.rake`, `versions.rb`.
- **Known / not known:** Known: the client needed no change for 3.9.2. The KIP-848 integration test skips itself on 3.9.2
  (no API 68), and the transaction tests (B-12) were run locally on 4.0.0 only. Not known: Kafka 3.0 to 3.8, Kafka 4.1
  and later (B-04), any broker that is not the `apache/kafka` KRaft image.
- **Repro:** `KAFKA_VERSION=3.9.2 docker compose up -d`, then `KAFKA_VERSION=3.9.2 bundle exec rake test:integration`.

### B-46. Research sources not read in full

- **Status:** UNVERIFIED
- **What:** The design notes in `PLAN.md` draw on franz-go, kafkajs and platformatic/kafka. The kafkajs consumer and the
  transaction code of those clients were not read in full; the research findings are from public source and docs, not
  checkable from this repository.
- **Evidence:** `docs/dev/PLAN.md` section "Unverified".
- **Known / not known:** n/a.
- **Repro:** n/a.

## Done

Built or fixed; the entry text is in git history (`git log -S"### B-nn" -- docs/dev/BACKLOG.md`). "Closed by" names the
pull request(s) or the change.

| Id | Title | Closed by |
|---|---|---|
| B-02 | KIP-320 truncation detection | PR #63; checked on a real three-broker cluster by PR #78 |
| B-03 | Follower fetching, rack-aware fetch | PR #51; checked on a real three-broker cluster by PR #78 |
| B-05 | A long poll is not interrupted when the assignment changes | PR #64 (a second Fetch connection) |
| B-06 | No client metrics (lag API, `instrumentation:`, `Metrics`) | the lag API; PR #75 |
| B-07 | Snappy, LZ4 and ZSTD codecs | built earlier; checked against a real broker by PR #62 |
| B-08 | The consumer always decodes with the default compression registry | `Consumer.new(compression_registry:)` |
| B-10 | OUT_OF_ORDER_SEQUENCE_NUMBER retry loop | PR #72 |
| B-13 | Broker-side MESSAGE_TOO_LARGE batch splitting | `Accumulator#split_rejected` |
| B-15 | Retired senders are never removed | `Dispatcher#retire_senders` |
| B-17 | Stale-leader handling was never audited | PR #71 (follow-ups B-50, B-51) |
| B-19 | Sticky and cooperative-sticky assignors | PRs #49, #59, #67, #73 |
| B-20 | Rack-aware assignment | PR #59 |
| B-21 | Pattern subscriptions | PRs #47, #67 |
| B-24 | No shipped testing module; `Processor` needs a real consumer | PR #61 (`async/kafka/testing`, experimental) |
| B-26 | The coordinator lookup is the one retry loop not on `until_deadline` | PR #48 |
| B-29 | LeaveGroup reasons are fixed text | PRs #46, #67 |
| B-32 | SASLprep for SCRAM | PRs #52, #67 (opt-in) |
| B-33 | OAUTHBEARER: token acquisition (OIDC) and `authzid` | PR #74 |
| B-36 | Admin: `describe_group` and `delete_group` | PR #68 |
| B-38 | Admin is outside `ClientLifecycle`, `Options` and `KAFKA_BOOTSTRAP_SERVERS` | `Admin` includes `ClientLifecycle` |
| B-40 | Examples, security suite and restart suite are not run by CI | PRs #37, #42, #66, #78 |
| B-44 | Snappy Xerial framing and the lz4 gem choice | PR #62 |
| B-45 | Default `group.version` for KIP-848 on 4.0 brokers | PR #77 |
| B-47 | A SASL re-authentication ordering test failed once in CI | PRs #54, #68 (test and fake timing, no client change) |
| B-48 | A second Metadata round when the fetcher's "no leader yet" mark races the tracker's first round | PR #65 |
| B-49 | Producer retries reach the old leader while a metadata round is in flight | PR #60 |
