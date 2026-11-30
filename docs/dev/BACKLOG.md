# Backlog

One register of everything that is open or unverified, as of version 0.3.0 (prepared, not published), `main` at `6e1b0d0`
(the merge of PR #103; the robustness round is PRs #35 and #96 to #103, on top of round 4, PRs #82 to #91). It records facts, not priorities: the order is by area, the ids are stable (`B-01`, ...) and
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
| B-04 | Produce topic ids (Produce v13, Kafka 4.1); Fetch topic ids are built | PARTIAL | Protocol/Fetch |
| B-09 | `Cluster#metadata` can still force a full refresh | KNOWN LIMIT | Protocol/Fetch |
| B-11 | acks=0 records are lost when the broker rejects the request | KNOWN LIMIT | Producer |
| B-12 | Producer transactions: protocol chosen once; failover abort path unseen | PARTIAL | Producer |
| B-14 | Leader hints (Produce, Fetch) and adaptive partitioning: not proven against a real broker | PARTIAL / UNVERIFIED | Producer |
| B-16 | `Partitioner::RoundRobin` cursor never shrinks and is not wired in | KNOWN LIMIT | Producer |
| B-18 | KIP-848 (new group protocol) | PARTIAL | Consumer/Groups |
| B-22 | Only `Async::Kafka.consume` starts its own reactor | KNOWN LIMIT | Consumer/Groups |
| B-23 | Cluster options passed together with `cluster:` are ignored (with a warning) | KNOWN LIMIT | Consumer/Groups |
| B-25 | `ConfigError` is not an `ArgumentError` | KNOWN LIMIT | Consumer/Groups |
| B-27 | Explicit rescue lists left on purpose | KNOWN LIMIT | Consumer/Groups |
| B-28 | Several shutdown entry points and two wait sentinels remain | KNOWN LIMIT | Consumer/Groups |
| B-30 | Accepted behaviour limits carried over from the 2026-11 handoff | KNOWN LIMIT / UNVERIFIED | Consumer/Groups |
| B-31 | GSSAPI/Kerberos | NOT BUILT | Security |
| B-34 | Per-broker TLS/SASL overrides, session resumption tuning | PARTIAL | Security |
| B-37 | Admin: reassignment, log dirs and legacy AlterConfigs are missing | PARTIAL | Admin |
| B-39 | Java option-name accuracy notes in the option schemas | PARTIAL | Docs |
| B-41 | async-runner 0.2.0 is GitHub-only; no `--commit` CLI flag | KNOWN LIMIT | Tooling/Environment |
| B-42 | The examples broker is unsuitable for the group integration tests | PARTIAL | Tooling/Environment |
| B-43 | Kafka 3.0 to 3.8 were never exercised | PARTIAL | Compatibility |
| B-46 | Research sources not read in full | UNVERIFIED | Compatibility |
| B-50 | A connection loss to a producer leader does not hold the retry for the metadata round | KNOWN LIMIT | Producer |
| B-52 | Tests that failed once in CI and passed on rerun (flakes) | UNVERIFIED | Tooling/Environment |
| B-53 | RSS steps after broker restarts in the soak; no plateau shown over more than 30 minutes | UNVERIFIED | Tooling/Environment |
| B-54 | Graceful shutdown on SIGTERM hooks `Async::Scheduler` internals (`async ~> 2.46`) | KNOWN LIMIT | Consumer/Groups |
| B-55 | The producer has no `close_timeout`: a flush at close is bounded by `delivery_timeout` only | KNOWN LIMIT | Producer |
| B-56 | Fault suites do not cover real packet loss, TLS through the proxy, multi-broker network faults, transactional producers under faults, KIP-848; integration jobs run Ruby 3.3 and 3.4 only | PARTIAL | Tooling/Environment |

The other 29 ids (B-01, B-02, ...) are in [Done](#done).

## Protocol/Fetch

### B-04. Produce topic ids (Produce v13, Kafka 4.1)

- **Status:** PARTIAL (Fetch names topics by id since PR #83; Produce still names them)
- **What:** Built: Fetch is negotiated up to v13 (`PREFERRED_MAX` `"Fetch" => 13`), the first version that identifies a
  topic by id (KIP-516). The consumer sends ids when the broker offers Fetch 13 or more and every fetched topic has an
  id in the metadata; otherwise it falls back to names (`BrokerFetcher#topic_ids?`, the version is capped below 13 for
  that request). UNKNOWN_TOPIC_ID and INCONSISTENT_TOPIC_ID answers refresh the metadata. Missing: Produce stays at v12
  (the generated 4.0.0 schemas end at v12; topic ids in Produce are v13, which needs Kafka 4.1), so produce requests
  still name topics.
- **Evidence:** `versions.rb` (`PREFERRED_MAX`, with the comment on Produce), `consumer/broker_fetcher.rb`
  (`TOPIC_IDS_FROM`, `topic_ids?`), `protocol/codegen/apis.rb` generates from the 4.0.0 schemas; tests
  `test/async/kafka/consumer_topic_ids.rb` (fake broker).
- **Known / not known:** Known: negotiation takes `min(preferred max, broker max)`. Not known: whether a future broker
  drops Produce v12; Produce v13 needs schemas regenerated from Kafka 4.1 or later (`KAFKA_TAG`).
- **Repro:** `bundle exec sus test/async/kafka/consumer_topic_ids.rb`.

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
  (the `acks=0` scenario and its read-back comment; the test now waits until the partitions are ready,
  `it_wait_partitions_ready`, so the test no longer loses records itself; the client limit is unchanged).
- **Known / not known:** Known: mechanism, rate on one machine (2 to 3 of 60 iterations), controls. Not known: the exact
  moment the broker closes the connection; the integration test itself was not run under instrumentation.
- **Repro:** `docs/dev/repro/acks0_fake_repro.rb` (deterministic), `acks0.rb`, `acks0_trace.rb`, `acks0_trace2.rb`
  (real broker); details in INVESTIGATIONS section 1.

### B-12. Producer transactions: protocol chosen once; failover abort path unseen

- **Status:** PARTIAL (transaction protocols v1 and v2 are built; two gaps remain)
- **What:** Built: `transactional_id:` and `transaction_timeout:`, `init_transactions`, `begin_transaction`,
  `commit_transaction`, `abort_transaction`, `transaction { }`, `send_offsets_to_transaction` (with
  `Consumer#group_metadata`), the state machine `Producer::Transaction`, fencing and abortable errors; see
  `docs/producer.md` ("Transactions"). Transaction protocol v2 (KIP-890 part 2: Produce v12, EndTxn v5,
  TxnOffsetCommit v5, an epoch bump per transaction) is used when the broker's finalized `transaction.version` is 2 or
  more (Kafka 4.0's default is 2, so 4.0 brokers use v2; 3.9.2 reports 0 and the producer stays on v1; PR #86).
  Reading transactional data (`isolation_level: :read_committed`) worked before.
- **Missing:** the protocol is chosen once, at `init_transactions` (the Java client checks again for every
  transaction), so a cluster whose `transaction.version` changes while a producer runs keeps the old choice until the
  next `init_transactions`; the abort path of a transaction-coordinator failover was never seen on a real cluster.
- **Evidence:** `producer/transaction.rb` (`protocol_v2?`, `TRANSACTION_VERSION_FEATURE`), `producer.rb` (the
  transaction methods), `versions.rb` (`"EndTxn" => 5`, `"TxnOffsetCommit" => 5`; the producer caps them to the v1
  versions when v1 runs); tests `test/async/kafka/producer_transactions.rb` (a fake transaction coordinator),
  `test/integration/transactions.rb` (commit, abort, multi-partition, fencing, `send_offsets_to_transaction`; part of the
  CI integration matrix, so it runs on 3.9.2 with v1 and on the 4.x brokers with v2) and
  `test/integration/cluster/transaction_coordinator_failover.rb` (three brokers; only the commit path was seen).
- **Known / not known:** Known: the commit path across a coordinator failover on the three-broker cluster. Not known:
  the abort path of that failover; fiber cancellation inside `transaction { }`. The transaction tests need a broker
  with fast transaction settings or they wait 40 to 45 s (`docs/TESTING.md`).
- **Repro:** `bundle exec sus test/async/kafka/producer_transactions.rb`; against a broker,
  `KAFKA_CONTAINER=... bundle exec sus test/integration/transactions.rb`; the failover test through
  `bundle exec rake test:integration:cluster`.

### B-14. Leader hints (Produce, Fetch) and adaptive partitioning: not proven against a real broker

- **Status:** PARTIAL / UNVERIFIED (hints and adaptive partitioning are built; that a real broker sends a hint is not shown)
- **What:** Built: on `NOT_LEADER_OR_FOLLOWER` in a Produce v10+ answer, `current_leader` and `node_endpoints`
  (KIP-951) update the cached leader at once (`Cluster#apply_leader_hint`) when the hinted epoch is newer, and the batch
  is retried without a Metadata round; otherwise the hold-and-refresh path runs. The consumer reads `current_leader` of
  Fetch v12+ answers the same way (`Consumer::Fetcher#leader_hinted?`, PR #85). Adaptive partitioning (KIP-794) is
  built for keyless records: `partitioner_adaptive_partitioning` (default true, as in Java),
  `partitioner_availability_timeout` and `partitioner_ignore_keys`; the queue is measured in batches, like Java
  (`Partitioner::Default` takes a `load:` of queued batches per partition).
- **Missing:** the proof against a real broker (below). The `node_endpoints` of a Fetch answer need Fetch v16+ and Fetch
  is capped at v13, so a Fetch hint can only name a node whose address is already known.
- **Evidence:** `producer/sender.rb` (`leader_hinted?`), `consumer/fetcher.rb` (`leader_hinted?`), `cluster.rb`
  (`apply_leader_hint`), `metadata.rb` (`with_leader`), `partitioner.rb` (`Default`), `producer/config.rb` and
  `producer.rb` (the `partitioner_*` options); tests in `test/async/kafka/producer_delivery.rb`,
  `test/async/kafka/adaptive_partitioning.rb` and `test/async/kafka/partitioner.rb` (fake broker) and
  `test/integration/cluster/producer_leader_change.rb` (three real brokers); `docs/producer.md` ("Leader changes").
- **Known / not known:** Known: a hint is applied only to the cached metadata; a later refresh replaces it. The cluster
  test stops the leader's container while a producer writes about 900 records: every record is acknowledged, read back
  once and in order, and the producer id is never reset. Not verified: that a real broker sends `current_leader` (in a
  Produce or a Fetch answer) and `node_endpoints`, and that the client then needs no Metadata round. `docker stop` is a
  controlled shutdown (leadership moves first), so the old leader answers NOT_LEADER_OR_FOLLOWER only if it is still
  reachable, and the test prints the Metadata request count instead of asserting it. The fake broker's hint follows the
  reading of KIP-951, not a broker's behaviour. The effect of adaptive partitioning on a skewed real cluster was not
  measured.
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
  (B-49). A retry may therefore dial the dead leader again (the dial is refused). The Java client treats a network error as
  invalid metadata too and does not hold either (recollection, not checked against its source), so this is the same as
  Java.
- **Evidence:** `producer/sender.rb` (`connection_failed` calls `retry_or_fail` without `refresh: true`),
  `producer/accumulator.rb` (`hold`).
- **Known / not known:** Known: the code path, and its cost as counted by `test/integration/cluster/producer_leader_change.rb`
  (Produce connection checkouts and requests to the dead leader): after `docker stop` there were 0 dials and 0 Produce
  requests to the dead leader; after `docker kill` there were 10 to 12 refused dials over about 10 s and 0 Produce
  requests written. Holding the retry for the metadata round would not help: the controller still lists the dead broker
  as the leader until its session times out (about 9 s), so the refreshed metadata names the same node.
- **Repro:** n/a.

### B-55. The producer has no `close_timeout`: a flush at close is bounded by `delivery_timeout` only

- **Status:** KNOWN LIMIT
- **What:** `Consumer.new` takes `close_timeout` (default 10 s); `Producer` has no such option. `close` (and the
  graceful close after SIGTERM, B-54) waits until every accepted record is acknowledged or failed: the bound is the
  records' `delivery_timeout` (default 120 s) or the `timeout:` given to an explicit `close(timeout:)`. With a broker out
  of reach a producer therefore spends up to `delivery_timeout` closing. A pod's termination grace period (30 s by
  default in Kubernetes) ends with SIGKILL, so `delivery_timeout` must be kept below it; `docs/producer.md`
  ("Signals and process death") says so.
- **Evidence:** `producer/config.rb` and `producer.rb` (no `close_timeout` option; `close(timeout:)`),
  `consumer/config.rb` (`close_timeout`), `teardown.rb` (the guard closes producers with the ordinary `close`),
  `test/async/kafka/signal_teardown.rb` (unreachable broker with `delivery_timeout: 1`: handles fail with
  `DeliveryTimeoutError`, the process ends about 1 s after the signal), `test/integration/process_kills.rb`.
- **Known / not known:** Known: the bound, and the 1 s case above. Not known: whether a `close_timeout` option is wanted.
- **Repro:** n/a.

## Consumer/Groups

### B-18. KIP-848 (new group protocol)

- **Status:** PARTIAL (opt-in and experimental; the items below are not built)
- **What:** `Consumer.new(group_protocol: :classic | :consumer, group_remote_assignor: nil | "uniform" | "range")`; the
  default stays `:classic`. `Consumer::Group::ConsumerProtocolMember` has the interface of the classic `Member` and
  uses ConsumerGroupHeartbeat (68, up to v1) and ConsumerGroupDescribe (69); see `docs/consumer-groups.md` ("The consumer
  group protocol (KIP-848, experimental)"). A broker without API 68 gives a `ConfigError` that suggests
  `group_protocol: :classic`. OffsetCommit and OffsetFetch are negotiated up to v9 for every consumer (member epoch
  fields). Since PR #87: a broker-side regex subscription (`SubscribedTopicRegex` of heartbeat v1) for a pattern that
  cannot match a name starting with `_` (`Consumer::Group::Re2Pattern`; any other pattern is resolved on the client
  against the cluster's topics every `metadata_max_age`, and that is logged); `consumer.rebalance` instrumentation
  events from the new member; `Admin#describe_group` asks ConsumerGroupDescribe for a consumer-protocol group.
- **Missing:** client-side assignors with the new protocol (sticky, roundrobin, custom; only the broker's `uniform` and
  `range`); upgrade or downgrade of a live group between the protocols, and mixing `group_protocol`s in one group (not
  supported, not tested); the LeaveGroup `reason` is only logged (the heartbeat has no field).
- **Evidence:** `consumer/group/consumer_protocol_member.rb`, `consumer/group/re2_pattern.rb`, `consumer.rb`
  (`group_member`), `consumer/config.rb` (`group_protocol`, `group_remote_assignor`), `admin.rb` (the
  ConsumerGroupDescribe branch of `describe_group`), `versions.rb`; tests `test/async/kafka/group_consumer_protocol.rb`,
  `group_consumer_protocol_regex.rb` and `group_consumer_protocol_events.rb` on `fake_consumer_protocol.rb`, and
  `test/integration/consumer_groups.rb` (two of our `:consumer` members plus the Java console consumer with
  `group.protocol=consumer`; the test skips itself on 3.9).
- **Known / not known:** Known: run by hand and by the integration test (join, rebalance with only the difference
  revoked and assigned, close). Not verified: Kafka 3.9.2 (it does not advertise API 68; the integration test skips
  there), the 5 s default heartbeat on CI (docker-compose sets 1 s for speed); the results of the integration test on
  the 4.1 to 4.4 brokers of the CI matrix were not looked up.
- **Repro:** `bundle exec sus test/async/kafka/group_consumer_protocol.rb`; against a broker,
  `KAFKA_CONTAINER=... bundle exec sus test/integration/consumer_groups.rb`.

### B-54. Graceful shutdown on SIGTERM hooks `Async::Scheduler` internals (`async ~> 2.46`)

- **Status:** KNOWN LIMIT
- **What:** `Teardown` (PR #103) makes Ruby's default SIGTERM/SIGHUP behave like Ctrl-C in a reactor that holds a client:
  it extends that scheduler object with a `scheduler_close` hook and a `cancel` override and starts one guard task, and
  relies on `Scheduler#stop`, `#run`, `#children`, `#closed?` and on how async's `run_loop` and `terminate` treat a
  `SignalException`. None of that is public async API. `Teardown.incompatibility` checks the methods and parameter
  shapes of the scheduler class once per class (remembered); when something is missing it logs one warning ("graceful
  shutdown on SIGTERM disabled: unsupported async version ...") and no hook is installed, so SIGTERM behaves as before
  (buffered records lost, no LeaveGroup). The check looks at signatures, not at behaviour: a new async version that keeps
  them and changes the semantics would not be noticed. The gemspec allows `async ~> 2.46`. Also not covered:
  `exit`/`SystemExit` or another non-signal exception escaping a task (same terminate path as before), and a
  consumer that auto-commits and is cancelled mid-batch commits the position `poll` handed out (the usual auto-commit
  edge).
- **Evidence:** `teardown.rb` (`Hook`, `State`, `incompatibility`, `check`, `watch`), `test/async/kafka/signal_teardown.rb`
  (18 tests, fake broker, the signal raised into the main thread from another thread), `test/integration/process_kills.rb`
  (real broker, child processes), `async-kafka.gemspec`.
- **Known / not known:** Known: traced against async 2.46.0 and io-event 1.22.3 (PR #103). Not known: behaviour with other
  async 2.x versions or Ruby versions other than the CI ones (3.3, 3.4; unit tests also on 4.0.10); the integration
  process-kill suite was not run on Ruby 4.0 (B-56).
- **Repro:** `bundle exec sus test/async/kafka/signal_teardown.rb`.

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

- **Status:** KNOWN LIMIT (checked in PR #90; one part not re-examined)
- **What:** The list is in `STATUS.md` section 7. PR #90 checked each part against the code: "more than five batches in
  flight" is not as described (the count never goes above 5, so it is not a limit); trailing bytes after gzip data are
  tolerated (confirmed; concatenated members are now all decoded and a corrupt trailing member raises `DecodeError`); a
  commit already on the wire is not recalled (confirmed, client side only); a failing coordinator lookup after the
  consumer closed redialled until `api_timeout` (fixed: `Coordinator#ensure!(abandon:)`). Still listed: the singleton
  oversized batch (re-verified), the commit on the wire, and replay after SASL re-authentication longer than the
  session lifetime (the guide describes chunked release; not re-examined).
- **Evidence:** `producer/accumulator.rb` (`prepare`, `split_rejected`), `record_batch/compression.rb` (gzip
  `decompress`), `consumer/group/committer.rb` and `consumer/group/coordinator.rb` (`ensure!`), `connection.rb` (the
  replay loop breaks when `reauth_due?`), `docs/SECURITY.md`.
- **Known / not known:** Not re-examined: the replay after re-authentication. Not known: what a broker does with an older
  commit that arrives after a newer one.
- **Repro:** n/a.

## Security

### B-31. GSSAPI/Kerberos

- **Status:** NOT BUILT
- **What:** Configuring it raises a `ConfigError` naming the supported mechanisms.
- **Evidence:** `security/sasl.rb` (`MECHANISMS`, the `ConfigError` text).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-34. Per-broker TLS/SASL overrides, session resumption tuning

- **Status:** PARTIAL (certificate reload and delegation tokens are built; the rest is not)
- **What:** Built (PR #82): TLS certificate reload (`ssl: {reload_interval:}`, default 10 s: the files named by
  `ca_file`, `ca_path`, `cert_file` and `key_file` are checked by modification time, size and inode before a new
  connection and the `SSLContext` is rebuilt when one changed; a callable `ssl_context:` is called at the same interval;
  open connections keep their session); delegation tokens (`Admin#create_delegation_token`, `#renew_delegation_token`,
  `#expire_delegation_token`, `#describe_delegation_tokens`, and SCRAM `sasl: {tokenauth: true}`); a security
  integration test. Missing: per-broker TLS or SASL overrides, TLS session-resumption tuning.
- **Evidence:** `security/tls.rb` (`reload_interval`, `ssl_context`), `security/sasl.rb` (`tokenauth`),
  `admin/delegation_tokens.rb`, `versions.rb` (the four delegation-token APIs), `docs/SECURITY.md` ("Certificate
  reload", "Delegation tokens", "Not supported"); tests `test/async/kafka/security_tls_reload.rb`,
  `security_delegation_tokens.rb` and `test/integration/security.rb`.
- **Known / not known:** Not verified: certificate rotation against a real broker with a real CA.
- **Repro:** `bundle exec sus test/async/kafka/security_tls_reload.rb test/async/kafka/security_delegation_tokens.rb`.

## Admin

### B-37. Admin: reassignment, log dirs and legacy AlterConfigs are missing

- **Status:** PARTIAL
- **What:** Built: `describe_configs(:topic | :broker, name, keys:)` (read-only), `describe_group` (through
  ConsumerGroupDescribe for a consumer-protocol group), `delete_group`, `create_partitions(topic, count, validate_only:
  false)`, `alter_configs(:topic | :broker, name, set: {}, delete: [], append: {}, subtract: {})`
  (IncrementalAlterConfigs SET, DELETE, APPEND, SUBTRACT), the group offset calls `list_group_offsets`,
  `alter_group_offsets`, `delete_group_offsets` (OffsetDelete) and `reset_group_offsets(group_id, topic, to: :earliest
  | :latest | Time)`, and, since PR #91, `describe_cluster`, `describe_acls`, `create_acls`, `delete_acls`,
  `delete_records` and `remove_group_members`. Group calls go through `with_group_coordinator`. See `docs/admin.md`.
- **Missing:** partition reassignment, describing log dirs, the legacy `AlterConfigs`. The group offset calls have no
  leader-epoch or metadata arguments (offsets only), `reset_group_offsets` takes one topic per call and only
  `:earliest`, `:latest` or a Time (explicit offsets go through `alter_group_offsets`), and altering the offsets of a
  group that has members is refused by the broker, not supported.
- **Evidence:** `admin.rb`, `admin/acl.rb`, `protocol/codegen/apis.rb`, `versions.rb`; tests in
  `test/async/kafka/admin.rb` and `admin_apis.rb` (fake broker) and `test/integration/admin.rb`.
- **Known / not known:** `describe_configs` does not request synonyms or documentation, and `:broker_logger` resources
  are not offered. Not verified: removing a static member by instance id on a KIP-848 group; the de-duplication of
  APPEND on brokers older than 4.0. `describe_group`, `list_groups` and `delete_group` were not run against a real
  broker. The group-offset calls, `create_partitions` and `alter_configs` were run against Kafka 4.0.0 (and 3.9.2 in the
  CI integration job). A manual run confirmed `UnknownMemberId` (alter) and `GroupSubscribedToTopic` (delete) for a group
  with a running consumer; there is no test of that in the repository.
- **Repro:** `bundle exec sus test/async/kafka/admin.rb`; against a broker, `bundle exec rake test:integration` (the file
  `test/integration/admin.rb`).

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

### B-43. Kafka 3.0 to 3.8 were never exercised

- **Status:** PARTIAL (Kafka 3.9.2 and 4.0.0 to 4.4.0 run in the CI matrix; older 3.x brokers are not exercised)
- **What:** The design targets Kafka 3.x and 4.x with per-broker version negotiation. The `integration` job runs the
  integration suite on 4.0.0 (Ruby 3.3 and 3.4) and, on Ruby 3.4, on `apache/kafka` 3.9.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0
  (KRaft; PR #88); the `security`, `restart` and `cluster` jobs run on 4.0.0 and 4.4.0. The root `docker-compose.yml`
  reads `image: apache/kafka:${KAFKA_VERSION:-4.0.0}` (`KAFKA_VERSION=3.9.2 docker compose up -d`, `docs/TESTING.md`).
  The schema codegen (`KAFKA_TAG`) and the unit suite use 4.0.0 definitions and the fake broker. Kafka 4.4's CLI tools
  print "Option ... is deprecated" lines; the test that parses their output filters them out
  (`test/integration/security.rb`).
- **Evidence:** `.github/workflows/test.yaml` (the `integration`, `security`, `restart` and `cluster` matrices),
  `docker-compose.yml`, `docs/TESTING.md` (`KAFKA_VERSION`), `protocol/codegen/apis.rb`, `tasks/kafka_schemas.rake`,
  `versions.rb`.
- **Known / not known:** Known: the client needed no change for 3.9.2. The KIP-848 integration test skips itself on 3.9.2
  (no API 68). Not known: Kafka 3.0 to 3.8, any broker that is not the `apache/kafka` KRaft image; the results of the CI
  runs on 4.1 to 4.4 are not visible from the repository.
- **Repro:** `KAFKA_VERSION=3.9.2 docker compose up -d`, then `KAFKA_VERSION=3.9.2 bundle exec rake test:integration`.

### B-46. Research sources not read in full

- **Status:** UNVERIFIED
- **What:** The design notes in `PLAN.md` draw on franz-go, kafkajs and platformatic/kafka. The kafkajs consumer and the
  transaction code of those clients were not read in full; the research findings are from public source and docs, not
  checkable from this repository.
- **Evidence:** `docs/dev/PLAN.md` section "Unverified".
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-52. Tests that failed once in CI and passed on rerun (flakes)

- **Status:** UNVERIFIED (seen in CI, not reproduced locally; no cause established for the three below)
- **What:** (1) `test/async/kafka/runtime.rb`, "bounds Consumer#close: a clock that is past the deadline at once cancels
  a stalled async commit immediately" (the test starts at line 159): the assertion at line 178 saw a `handle.error` that
  was not `ConsumerClosedError`. Seen twice: CI run 46425732584 (a pull-request run) and run 46489238775 (branch
  `sigterm-close`, job `test (3.3)`; the `test (4.0.10)` job of that run passed); both passed on rerun or in other jobs.
  (2) `test/async/kafka/producer.rb`, "groups the batches of all partitions of one broker into one request" (the test
  starts at line 273; `linger: 0.1`): the assertions at lines 277 and 278 failed in run 46476277293 (job `test (3.4)`,
  branch `network-faults`), which is the second time this test failed (the first run id is not recorded). The test
  depends on the six `produce` calls landing in one linger window. (3) `test/async/kafka/group_commit.rb` near line 190
  (a 0.01 s request timeout) failed once on Ruby 3.3 in CI run 46432956366 and passed on later runs.
- **Explained, no longer open:** `test/async/kafka/security_clients.rb`, "keeps a producer and a group consumer correct
  across several re-authentications" (an `:expired` event was seen; CI runs 46415538930 and others): not a client
  defect. The fake judges a request when it processes it, on the reactor shared with the client; with 300 ms lifetimes
  the client re-authenticates 15 to 45 ms before the session ends, so one stalled turn of more than 15 ms made a punctual
  request look expired. Fixed in the test (PR #102): `secured_run` passes `expiry_grace_ms: 200`, and a deterministic
  test with an injected clock shows grace 0 + 40 ms late is `:expired`, grace 200 + 40 ms is not, grace 200 + 400 ms is.
  The integration test "appends to and subtracts from cleanup.policy" on Kafka 4.1.2 (run 46439665711) was a stale read
  right after the alter; the test now re-reads until the value shows (PR #95).
- **Evidence:** the three test files above; the run ids (GitHub Actions of the repository). B-47 is an earlier,
  different failure of a re-authentication test.
- **Known / not known:** Known: the failures happened and passed on rerun. Not known: the cause of (1) to (3), the
  failure rate, whether it is timing in the test or a client defect.
- **Repro:** none; run `bundle exec sus test/async/kafka/runtime.rb`, `test/async/kafka/producer.rb` and
  `test/async/kafka/group_commit.rb` repeatedly.

### B-53. RSS steps after broker restarts in the soak; no plateau shown over more than 30 minutes

- **Status:** UNVERIFIED
- **What:** The soak (`soak/run.rb`, PR #97) found no unbounded leak: in a 10-minute run on `main` (workflow run
  46493399611, passed) the heap grew by 1.8 %, and file descriptors, `Connection` objects and live tasks stayed flat. RSS
  went from 51.6 MB to 72.0 MB, inside the slack of the check (20 % plus 16 MB), stepping at the broker restarts (every 4
  minutes in CI). The steps are attributed to malloc high-water marks of the batches buffered while the broker is
  down; that attribution was not verified, and whether RSS plateaus or keeps growing slowly after many restarts was not
  established: no run was longer than about 30 minutes. A slow growth below the slack over that window would not show.
  Note: finished tasks stay referenced by closed `Connection` objects (bounded by the pool's slots); the soak prints
  them at the end of a run (`finished_task_report`) and `live_tasks` excludes them.
- **Evidence:** `soak/run.rb` (`LIMITS`, `rss_kb`, `finished_task_report`), `soak/analysis.rb`, `test/soak_analysis.rb`,
  `.github/workflows/soak.yaml` (nightly 30 minutes, `workflow_dispatch` with `duration_minutes` and
  `restart_every_minutes`), `docs/TESTING.md` ("The soak"). The 25-minute runs in PR #97 (46480334592, 46486765933)
  passed; run 46474490626 failed on tasks and buffers before the slack was widened.
- **Known / not known:** Known: the figures above. Not known: the cause of the RSS steps, behaviour beyond 30 minutes;
  not covered by the soak at all: multi-broker leader changes, TLS/SASL, transactions, KIP-848, compression codecs.
- **Repro:** `SOAK_DURATION=3600 bundle exec rake soak` against a broker whose container is restarted every few minutes
  (see `docs/TESTING.md`).

### B-56. Fault suites do not cover real packet loss, TLS through the proxy, multi-broker network faults, transactional producers under faults, KIP-848; integration jobs run Ruby 3.3 and 3.4 only

- **Status:** PARTIAL
- **What:** The process-kill suite (PR #98), the chaos cluster suite (PR #99) and the network suite (PR #100) found no
  client bug; what they do not cover: real packet loss and reordering (Toxiproxy cannot drop packets; stalls and slices
  stand in for loss), TLS or SASL through the proxy, several brokers behind the proxy, a proxy that corrupts bytes, DNS failures, a transactional producer under
  faults (the chaos and network workloads use an idempotent producer; the process-kill suite kills transactional
  producers, but not under network faults), KIP-848 under the network faults (the chaos suite runs a second consumer
  group with `group_protocol: :consumer`). The unit tests run on Ruby 3.3, 3.4 and 4.0.10 (PR #35), but every integration
  job (`integration`, `examples`, `security`, `restart`, `cluster`, `cluster-chaos`, `network`, `soak`) runs Ruby 3.3 or
  3.4 only: nothing real-broker was run on Ruby 4.0, including the SIGTERM and process-kill tests.
- **Evidence:** `docs/TESTING.md` (the network suite's "not covered" list), `.github/workflows/test.yaml` (matrix of the
  `test` job: `3.3`, `3.4`, `4.0.10`; `ruby-version` of the other jobs), `test/integration/network/`,
  `test/integration/cluster/chaos_*.rb`, `test/integration/process_kills.rb`.
- **Known / not known:** Known: the lists above. Not known: whether any of them would show a defect.
- **Repro:** n/a.

## Done

Built or fixed; the entry text is in git history (`git log -S"### B-nn" -- docs/dev/BACKLOG.md`). "Closed by" names the
pull request(s) or the change.

| Id | Title | Closed by |
|---|---|---|
| B-01 | Fetch sessions | PR #89 (`consumer/fetch_session.rb`, option `fetch_sessions`, default true); a Fetch of 1000 partitions is 33048 B full and 29 B incremental (encoding only). Not tested end to end: epoch wrap, closing the session of a busy lane; cluster tests across a leader change and a topic recreate in PR #94 |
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
| B-35 | The re-authentication late-timer fix was tested with a CPU spin only | PR #90 (also tested with a real GC pause; a real broker under a busy reactor was not exercised) |
| B-36 | Admin: `describe_group` and `delete_group` | PR #68 |
| B-38 | Admin is outside `ClientLifecycle`, `Options` and `KAFKA_BOOTSTRAP_SERVERS` | `Admin` includes `ClientLifecycle` |
| B-40 | Examples, security suite and restart suite are not run by CI | PRs #37, #42, #66, #78 |
| B-44 | Snappy Xerial framing and the lz4 gem choice | PR #62 |
| B-45 | Default `group.version` for KIP-848 on 4.0 brokers | PR #77 |
| B-47 | A SASL re-authentication ordering test failed once in CI | PRs #54, #68 (test and fake timing, no client change) |
| B-48 | A second Metadata round when the fetcher's "no leader yet" mark races the tracker's first round | PR #65 |
| B-49 | Producer retries reach the old leader while a metadata round is in flight | PR #60 |
| B-51 | Admin has no general retry budget | PR #84 (`api_timeout` 60 s, per-call `timeout:`, exhausted budget raises `Deadline::Exceeded` with the last error as cause) |
