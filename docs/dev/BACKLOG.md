# Backlog

One register of everything that is open or unverified, as of version 0.2.0 (`07c3069`) plus the changes merged since (PRs #37 to #68, main at `b1ea123`, the merge of #68). It records facts, not priorities:
the order is by area, the ids are stable (`B-01`, ...), and nothing here says what to do first. Flaky tests are not
listed unless one was seen failing in CI (B-47): the test suite is otherwise treated as stable.

Status values: **DONE** (was open, now built or fixed; the entry stays so that its id and history do not move),
**NOT BUILT** (a feature that does not exist), **PARTIAL** (exists, with a stated gap), **KNOWN LIMIT**
(behaviour that is accepted or deliberate, may be revisited), **UNVERIFIED** (a claim or behaviour nobody has checked).
"Evidence" is `file:line` on this tree, relative to the repository root. Where an item rests on a report of an earlier
read-only audit that was not re-checked, it says so. Detailed findings with reproductions are in
[`INVESTIGATIONS.md`](INVESTIGATIONS.md); the current state is in [`STATUS.md`](STATUS.md).

## Index

| Id | Title | Status | Area |
|---|---|---|---|
| B-01 | Fetch sessions | NOT BUILT | Protocol/Fetch |
| B-02 | KIP-320 truncation detection | DONE | Protocol/Fetch |
| B-03 | Follower fetching, rack-aware fetch | DONE | Protocol/Fetch |
| B-04 | Fetch v13+ and Produce v12+ (topic ids) | NOT BUILT | Protocol/Fetch |
| B-05 | A long poll is not interrupted when the assignment changes | DONE | Protocol/Fetch |
| B-06 | No lag metrics | PARTIAL | Protocol/Fetch |
| B-07 | Snappy, LZ4 and ZSTD codecs | DONE | Protocol/Fetch |
| B-08 | The consumer always decodes with the default compression registry | DONE | Protocol/Fetch |
| B-09 | `Cluster#metadata` can still force a full refresh | KNOWN LIMIT | Protocol/Fetch |
| B-10 | OUT_OF_ORDER_SEQUENCE_NUMBER retry loop | PARTIAL | Producer |
| B-11 | acks=0 records are lost when the broker rejects the request | KNOWN LIMIT | Producer |
| B-12 | Producer transactions | NOT BUILT | Producer |
| B-13 | Broker-side MESSAGE_TOO_LARGE batch splitting | DONE | Producer |
| B-14 | Produce response leader hints and adaptive partitioning | PARTIAL | Producer |
| B-15 | Retired senders are never removed | DONE | Producer |
| B-16 | `Partitioner::RoundRobin` cursor never shrinks and is not wired in | KNOWN LIMIT | Producer |
| B-17 | Stale-leader handling was never audited | UNVERIFIED | Producer |
| B-18 | KIP-848 (new group protocol) | NOT BUILT | Consumer/Groups |
| B-19 | Sticky and cooperative-sticky assignors | PARTIAL | Consumer/Groups |
| B-20 | Rack-aware assignment | DONE | Consumer/Groups |
| B-21 | Pattern subscriptions | DONE | Consumer/Groups |
| B-22 | Only `Async::Kafka.consume` starts its own reactor | KNOWN LIMIT | Consumer/Groups |
| B-23 | Cluster options passed together with `cluster:` are ignored (with a warning) | KNOWN LIMIT | Consumer/Groups |
| B-24 | No shipped testing module; `Processor` needs a real consumer | DONE | Consumer/Groups |
| B-25 | `ConfigError` is not an `ArgumentError` | KNOWN LIMIT | Consumer/Groups |
| B-26 | The coordinator lookup is the one retry loop not on `until_deadline` | DONE | Consumer/Groups |
| B-27 | Explicit rescue lists left on purpose | KNOWN LIMIT | Consumer/Groups |
| B-28 | Several shutdown entry points and two wait sentinels remain | KNOWN LIMIT | Consumer/Groups |
| B-29 | LeaveGroup reasons are fixed text | DONE | Consumer/Groups |
| B-30 | Accepted behaviour limits carried over from the 2026-11 handoff | KNOWN LIMIT / UNVERIFIED | Consumer/Groups |
| B-31 | GSSAPI/Kerberos | NOT BUILT | Security |
| B-32 | SASLprep for SCRAM | DONE | Security |
| B-33 | OAUTHBEARER: token acquisition (OIDC) and `authzid` | NOT BUILT | Security |
| B-34 | TLS context reload, session resumption tuning, per-broker overrides, delegation tokens | NOT BUILT | Security |
| B-35 | The re-authentication late-timer fix was tested with a CPU spin only | UNVERIFIED | Security |
| B-36 | Admin: `describe_group` and `delete_group` | DONE | Admin |
| B-37 | Admin: everything beyond create/list/delete topic | PARTIAL | Admin |
| B-38 | Admin is outside `ClientLifecycle`, `Options` and `KAFKA_BOOTSTRAP_SERVERS` | DONE | Admin |
| B-39 | Java option-name accuracy notes in the option schemas | PARTIAL | Docs |
| B-40 | Examples, security suite and restart suite are not run by CI | DONE | Tooling/Environment |
| B-41 | async-runner 0.2.0 is GitHub-only; no `--commit` CLI flag | KNOWN LIMIT | Tooling/Environment |
| B-42 | The examples broker is unsuitable for the group integration tests | PARTIAL | Tooling/Environment |
| B-43 | Kafka 3.x was never exercised | PARTIAL | Compatibility |
| B-44 | Snappy Xerial framing and the lz4 gem choice | DONE | Compatibility |
| B-45 | Default `group.version` for KIP-848 on 4.0 brokers | UNVERIFIED | Compatibility |
| B-46 | Research sources not read in full | UNVERIFIED | Compatibility |
| B-47 | A SASL re-authentication ordering test failed once in CI | DONE | Security |
| B-48 | A second Metadata round when the fetcher's "no leader yet" mark races the tracker's first round | DONE | Protocol/Fetch |
| B-49 | Producer retries reach the old leader while a metadata round is in flight | DONE | Producer |

## Protocol/Fetch

### B-01. Fetch sessions

- **Status:** NOT BUILT
- **What:** Every Fetch request lists all of its partitions in full (`session_id` 0, `session_epoch` -1,
  `forgotten_topics_data` empty), so no incremental fetch sessions (KIP-227) are used.
- **Evidence:** `lib/async/kafka/consumer/broker_fetcher.rb:93,105-106`.
- **Origin:** PLAN milestone 6a notes ("Not done").
- **Known / not known:** Known: it is the documented current design. Not known: what it costs on a consumer with many
  partitions per broker (never measured).
- **Repro:** n/a.

### B-02. KIP-320 truncation detection

- **Status:** DONE (unreleased, PR #63), with the limits below
- **What:** Each partition tracks the leader epoch of the last record batch it read (`PartitionState#position_epoch` and
  `#fetch_epoch`, fed by `PartitionBuffer#epoch` and `FetchParser::Parsed#epoch`). Fetch v12 sends it as
  `last_fetched_epoch` (it was always -1; a broker below v12 still gets -1). A `diverging_epoch` in a Fetch answer drops
  the data buffered ahead; when the position is beyond the reported end offset it moves back to that end offset, with a
  warning that says how many already delivered records may no longer exist and will be read again. With
  `auto_offset_reset: :none` the partition raises the new `LogTruncationError` (a subclass of `OffsetOutOfRangeError`,
  with `divergent_offset`; Java's `LogTruncationException`). OffsetsForLeaderEpoch (API 23, preferred max v4,
  `Offsets#epoch_ends`) validates a position (a) when the leader epoch of an assigned partition goes up in the metadata
  (on re-route, and for routed partitions once per metadata snapshot when the same broker names a higher epoch) and
  (b) when a preferred read replica answered OFFSET_OUT_OF_RANGE. An end offset below the position gets the truncation
  handling above; an epoch the broker does not know applies `auto_offset_reset` (an error for `:none`); a broker without
  the API (or without v3) is skipped. A position resolved by ListOffsets (`auto_offset_reset`, `seek_to_*`, `position`)
  takes the epoch ListOffsets returned; `seek` clears it.
- **Evidence:** `consumer/broker_fetcher.rb` (`last_fetched_epoch`), `consumer/fetcher.rb` (`partition_completed`,
  `diverged`, `start_validations`, `validate_positions`, `validated`), `consumer/positions.rb` (`validate`,
  `position_epoch`, `fetch_epoch`), `consumer/offsets.rb` (`epoch_ends`), `errors.rb` (`LogTruncationError`),
  `versions.rb` (`"OffsetForLeaderEpoch" => 4`), `protocol/codegen/apis.rb` (key 23); tests in
  `test/async/kafka/consumer_truncation.rb` (13 tests on the fake broker, which keeps an epoch history in
  `fake_logs.rb`) and `consumer_buffers.rb`; `docs/consumer.md` ("Log truncation"), `docs/errors.md`.
- **Origin:** PLAN 6a notes; PLAN section 3 item 3.
- **Known / not known:** Known limits (PR #63 body; the first two also in `docs/consumer.md`): a position restored from a
  committed offset has no epoch, because OffsetFetch's `committed_leader_epoch` is not read by the consumer and
  OffsetCommit sends -1 (`consumer/group/committer.rb`), so such a position is validated only after its first fetched
  batch; a partition that moved to another broker is validated only after the failure of its next request re-routes it,
  not on the metadata alone (from the PR text, not re-read in the code); fetch sessions are still unused (B-01). Not
  verified: any real broker. The unit tests use the fake broker, and `test/integration/` has no truncation test (the
  PR says the integration job was not run for it). The `diverging_epoch` and `OffsetsForLeaderEpoch` answers follow the
  fake broker's reading of KIP-320.
- **Repro:** `bundle exec sus test/async/kafka/consumer_truncation.rb`.

### B-03. Follower fetching, rack-aware fetch

- **Status:** DONE (unreleased, PR #51), with the limits below
- **What:** The consumer option `client_rack` (String, default nil, Java `client.rack`) is sent as the Fetch `rack_id`
  (it was always `""`) and as `rack_id` in the group subscription (ConsumerProtocolSubscription v3, written only when the
  option is set; without it the subscription is still v0). `preferred_read_replica` (Fetch v11+, we negotiate up to v12)
  is honoured: the node a partition is fetched from is its preferred replica or its leader (`Positions::PartitionState#fetch_node`);
  `Positions` indexes partitions by that node, so the per-broker fetch fibers, eviction and wake-ups are unchanged, and
  positions and offsets are untouched. The consumer goes back to the leader when the replica is not in the metadata (at
  once, or when a refresh drops it), when a request to it fails with a transient or connection error (after the usual
  backoff), when it answers OFFSET_OUT_OF_RANGE (the position is not reset, the leader is asked), when the leader
  changes, and when `metadata_max_age` has passed since the leader last named the replica (each answer that names it
  renews that).
- **Evidence:** `consumer/config.rb` (`client_rack`), `consumer/broker_fetcher.rb` (`rack_id: settings.client_rack || ""`),
  `consumer/fetcher.rb` (`follow_preferred_replica`, `back_to_leader`, `expire_replicas`, `from_replica?`),
  `consumer/positions.rb` (`prefer_replica`, `fetch_node`), `consumer/group/member.rb` (subscription blob),
  `protocol/consumer_protocol.rb`; tests in `test/async/kafka/consumer_follower_fetching.rb` (the fake broker has replicas
  that serve a shared log); the option guide section "Follower fetching" is in `docs/consumer.md`.
- **Origin:** PLAN 6a and 6b notes.
- **Known / not known:** Known: since PR #63 the position is validated when a replica answers OFFSET_OUT_OF_RANGE
  (`last_fetched_epoch` is sent and OffsetsForLeaderEpoch asks the leader, B-02); the follower gap listed here earlier
  is closed, with the limits of B-02. `rack_id` is sent in subscriptions and, since PR #59, used by the Range and Sticky
  assignors (B-20). Not verified: a real broker running `replica.selector.class=RackAwareReplicaSelector` (the unit
  tests use the fake broker only).
- **Repro:** `bundle exec sus test/async/kafka/consumer_follower_fetching.rb`.

### B-04. Fetch v13+ and Produce v12+ (topic ids)

- **Status:** NOT BUILT
- **What:** The preferred maximum versions are Fetch 12 and Produce 11, below the versions that identify topics by id.
  Kafka 4.0 brokers offer Produce up to 12 (PLAN, from an earlier read of the schema; not re-checked here).
- **Evidence:** `versions.rb:11-16`; `protocol/codegen/apis.rb:9-28` generates from the 4.0.0 schemas.
- **Origin:** PLAN section 3 (API versions) and 6a notes.
- **Known / not known:** Known: negotiation takes `min(preferred max, broker max)`. Not known: which broker versions
  would need a higher version to keep working (Kafka 4.1+ and newer were not exercised).
- **Repro:** n/a.

### B-05. A long poll is not interrupted when the assignment changes

- **Status:** DONE (unreleased, PR #64), by a second connection, not by interrupting the poll
- **What:** A partition that became ready while a Fetch to its broker was outstanding (just assigned, resumed, its buffer
  drained) waited for that Fetch to end, at most `fetch_max_wait`; PR #64 measured about 0.90 s before the change and
  about 0.13 s after, with a 1.0 s long poll on the fake broker. The poll is still not interrupted (a broker answers the
  requests of a connection in order, and cancelling means closing and redialling). `BrokerFetcher` now has two lanes
  (`LANES = 2`): lane 0 uses the Fetcher's `:fetch` connection, lane 1 a second `:fetch` connection owned by the
  `BrokerFetcher` (`side_owner`). Each connection carries one Fetch at a time; the partitions of every outstanding
  Fetch are tracked by `TopicPartition` and left out of the next request, so a partition is never in two in-flight
  Fetches. A late answer of a revoked partition is still dropped by the token check.
- **Connection count (user-visible):** a consumer that fetches from a broker can now hold up to two `:fetch`
  connections to it instead of one (the second is dialled when a second Fetch is needed, closed when the broker is
  evicted for `connections_max_idle` and on `Fetcher#close`), so up to two Fetches are in flight per broker. With
  TLS or SASL each connection authenticates on its own. Group, produce and metadata connections are unchanged.
- **Evidence:** `consumer/broker_fetcher.rb` (`LANES`, `@busy`, `@in_flight`, `start_fetch`, `fetch_states`, `stop`),
  `consumer/fetcher.rb` (the close of the second lane's connection, `close_owner_connections(broker.side_owner)`);
  tests in `test/async/kafka/consumer_assignment_fetch.rb` (a new partition arrives well under `fetch_max_wait`, no
  partition in two concurrent Fetches measured at the fake broker, a revoked partition's late answer discarded, a
  revoked and re-added partition not fetched twice); `docs/consumer.md` ("Fetching").
- **Origin:** PLAN 6a notes.
- **Known / not known:** Known: the same lane logic covers `resume` and a drained buffer, so the "a resumed partition
  waits for the broker's current Fetch" cost noted in PLAN 6c is gone as well. Not known: the cost of the extra
  connection on a cluster with many brokers or with TLS/SASL (not measured); behaviour against a real broker was not
  tested for it specifically (the integration suite passed on main with it, see B-43).
- **Repro:** `bundle exec sus test/async/kafka/consumer_assignment_fetch.rb`.

### B-06. No lag metrics

- **Status:** PARTIAL (unreleased: the lag API exists, general client metrics do not)
- **What:** `Consumer#lag(partitions = nil)` and `#total_lag` give `end_offsets - position` per partition and in total
  (blocking, asks the brokers); `Consumer#fetched_lag` gives the same from the last Fetch responses without I/O and
  `ProcessorStats#lag` reports it. There are still no client metrics in general (no counters, no per-fetch latency,
  no `records-lag-max`-style gauges).
- **Evidence:** `consumer.rb` (`lag`, `total_lag`, `fetched_lag`), `consumer/fetcher.rb` (`fetched_lag`),
  `processor.rb` (`ProcessorStats#lag`); tests in `test/async/kafka/consumer_lag.rb`. Rules (paused, unassigned,
  empty log, no position, read_committed) are in `docs/consumer.md`.
- **Origin:** PLAN 6a notes.
- **Known / not known:** Known: `fetched_lag` uses the high watermark, so under `:read_committed` it differs from
  `lag` (last stable offset); it is stale for a paused partition and `{}` after the processor's consumer was closed.
- **Repro:** n/a.

### B-07. Snappy, LZ4 and ZSTD codecs

- **Status:** DONE (the real-broker gap closed by PR #62), with the limits below
- **What:** Built: `Compression.default` (and `Compression::Registry.standard`) register snappy (id 2), lz4 (id 3) and
  zstd (id 4). Each codec is optional and lazy: it needs its gem (`snappy`, `extlz4`, `zstd-ruby`), loaded on first use;
  without the gem the codec raises `Protocol::UnsupportedCompressionError` naming the gem (the producer reports it as a
  `ConfigError` at start-up, the consumer as a `RecordDecodeError`). None of the gems is a runtime dependency
  (`async-kafka.gemspec` is unchanged; they are in the `development, test` group of `gems.rb`). A bare `Registry.new`
  still has only `none` and `gzip` (call `register_optional_codecs`, or use `Registry.standard`). Since PR #62 the codecs
  have run against a real Kafka 4.0.0 broker and the Java tools in both directions (`test/integration/compression.rb`,
  12 tests; B-44 lists what was checked); no codec change was needed.
- **Evidence:** `record_batch/compression.rb` (`Registry.standard`, `#register_optional_codecs`, `#id_for`),
  `record_batch/compression/{optional,snappy_codec,lz4_codec,zstd_codec}.rb`, `test/async/kafka/compression_codecs.rb`,
  `test/integration/compression.rb`, `docs/TESTING.md`.
- **Origin:** PLAN milestone 8 ("Compression codecs ... remain"), the 2026-11 handoff (section 5.6).
- **Known / not known:** Known: the gem names and versions below were looked up on rubygems; round trips and
  size-limit and corruption handling are unit tested. Size limit: snappy refuses a block whose declared size exceeds the
  limit before inflating, zstd refuses a frame whose header declares too much; lz4 (no declared size to read) and a zstd
  frame without a declared size are checked only after decompression, so their peak memory is not bounded by
  `max_decompressed_size`. Not known: behaviour on very large batches (never measured), `extlz4` on platforms without a
  system `liblz4` (on macOS it was built with `bundle config set --local build.extlz4 --with-opt-dir=$(brew --prefix lz4)`). Not measured either: the peak memory of
  a very large batch (PR #62 did not measure it).
- **Gems (rubygems, 2026-11-29):** `snappy` 0.5.2 (MIT), `extlz4` 0.3.5 (BSD-2-Clause, published 2025-05-27),
  `zstd-ruby` 2.0.10 (BSD-3-Clause). `extlz4` emits "literal string will be frozen" warnings from its own
  `lib/extlz4.rb` on Ruby 3.4 when loaded with warnings on; they do not come from async-kafka.
- **Repro:** `bundle exec sus test/async/kafka/compression_codecs.rb`; against a broker,
  `KAFKA_CONTAINER=... bundle exec sus test/integration/compression.rb` (needs the three gems).

### B-08. The consumer always decodes with the default compression registry

- **Status:** DONE (unreleased)
- **What:** `Consumer.new(compression_registry:)` takes a `Compression::Registry` used to decode fetched batches; the
  default (`nil`) is `Compression.default`, so codecs registered globally keep working. `Producer` still takes only
  a `compression:` name.
- **Evidence:** `consumer/config.rb` (option and `Settings#compression_registry`), `consumer/fetcher.rb` (`accept`
  passes it to `FetchParser.parse`); test "decodes a codec only the consumer's own compression_registry knows" in
  `test/async/kafka/consumer.rb`.
- **Origin:** PLAN 6a and 6b notes ("a per-consumer compression registry").
- **Known / not known:** Known: a custom registry replaces the default one, it does not extend it. Not done: a
  per-producer registry.
- **Repro:** n/a.

### B-09. `Cluster#metadata` can still force a full refresh

- **Status:** KNOWN LIMIT
- **What:** `Cluster#metadata` runs a forced refresh of *all* topics when the last full snapshot is older than
  `metadata_max_age` (default 300 s). The 300 s stall of I-H1 is gone because `connection`/`broker` no longer call it;
  it is reached only through `Cluster#topics`, `#topic` and the first load. `Admin` calls
  `refresh_metadata!(force: true)` directly.
- **Evidence:** `cluster.rb:151-154,180-181`; `admin.rb:87,154`.
- **Origin:** RECOMMENDATIONS I-H1 (audit remainder).
- **Known / not known:** Not known whether any caller of `topics`/`topic` runs often enough on a big cluster for this
  to matter.
- **Repro:** n/a.

## Producer

### B-10. OUT_OF_ORDER_SEQUENCE_NUMBER retry loop

- **Status:** PARTIAL
- **What:** An idempotent batch answered with error 45 whose `base_sequence` differs from `queue.acked_sequence` goes to
  `retry_or_fail` unchanged: same bytes, same producer id, same sequence, until `delivery_timeout`. Only the equal case
  resets the producer id. Later batches of the partition queue behind it. Whether a real broker sends 45 in the
  "behind" case was not shown.
- **Evidence:** `producer/sender.rb:230-258` (`handle_partition`, the branch at 239-246), `:302-313` (`retry_or_fail`),
  `:315-318` (`reset_and_retry`), `producer/dispatcher.rb:134-139` (expiry resets the id), `producer/batch.rb:18`
  (`Sequence.later?`, used only at `sender.rb:273`).
- **Origin:** investigation of 2026-11 (INVESTIGATIONS section 1).
- **Known / not known:** Known: measured behaviour in the fake broker (40 or 41 retries, `DeliveryTimeoutError` at
  2.0 s). Not known: a real broker producing that state; what the Java client does exactly (labelled recollection).
- **Repro:** `docs/dev/repro/oosn_repro.rb`.

### B-11. acks=0 records are lost when the broker rejects the request

- **Status:** KNOWN LIMIT
- **What:** With `acks: 0` the producer treats a completed socket write as delivery. When the broker cannot serve the
  request (observed: a partition whose log does not exist yet, right after topic creation) it drops that partition's
  records and closes the connection; the producer has already settled the handles with offset -1, and `flush`/`close`
  return normally. The integration test that creates a topic and produces with acks 0 immediately has the same shape.
- **Evidence:** `producer/sender.rb:112-116` (acks 0 branch), `:198-206` (`acknowledge_unconfirmed`),
  `connection.rb:269-285,344-358` (`send_without_response`, `write_request`), `connection.rb:41` (plain TCP socket),
  `test/integration/producer.rb:154-163,173` (the acks=0 scenario and its read-back comment).
- **Origin:** investigation of 2026-11 (INVESTIGATIONS section 2).
- **Known / not known:** Known: mechanism, rate on one machine (2 to 3 of 60 iterations), controls. Not known: the exact
  moment the broker closes the connection; the integration test itself was not run under instrumentation.
- **Repro:** `docs/dev/repro/acks0_fake_repro.rb` (deterministic), `acks0.rb`, `acks0_trace.rb`, `acks0_trace2.rb`
  (real broker).

### B-12. Producer transactions

- **Status:** NOT BUILT
- **What:** `transactional_id` is always `nil`; `InitProducerId` (v4) is used for idempotence only, and there are no
  `AddPartitionsToTxn`, `EndTxn` or `AddOffsetsToTxn` messages in the generated API list. Reading transactional data
  (`isolation_level: :read_committed`) works.
- **Evidence:** `producer/idempotence.rb:160`, `producer/sender.rb:193`, `protocol/codegen/apis.rb:9-28`,
  `consumer/config.rb:26`.
- **Origin:** PLAN milestone 10 (10a).
- **Known / not known:** Not known: nothing beyond that the transaction code of other clients was not read in full
  (B-46).
- **Repro:** n/a.

### B-13. Broker-side MESSAGE_TOO_LARGE batch splitting

- **Status:** DONE
- **What:** When the broker answers `MESSAGE_TOO_LARGE` (non-retriable) for a batch of two or more records,
  `Sender#handle_partition` now calls `Accumulator#split_rejected`: the batch is split in half and both halves go back to
  the head of the partition's queue (a half that is still too large is split again on its next rejection). The rejection
  does not count as a retry. With idempotence the halves take over the rejected batch's sequence numbers (first half its
  base sequence, second half the rest), so `next_sequence` and later in-flight batches stay valid. A batch of one record
  still fails with the broker's error. The client-side split of an oversized compressed batch (`Accumulator#prepare`)
  is unchanged.
- **Evidence:** `producer/sender.rb` (`handle_partition`), `producer/accumulator.rb` (`split_rejected`, `halve`); tests in
  `test/async/kafka/producer_hardening.rb`.
- **Origin:** PLAN milestone 5 notes ("Not done").
- **Known / not known:** Not known: how often a real broker rejects a batch the client considered within limits.
- **Repro:** n/a.

### B-14. Produce response leader hints and adaptive partitioning

- **Status:** PARTIAL (unreleased, PR #60: the leader hint is used, adaptive partitioning is not built)
- **What:** On `NOT_LEADER_OR_FOLLOWER` in a Produce v10+ answer (we negotiate up to v11), `current_leader` and
  `node_endpoints` (KIP-951) are used: when the hinted epoch is newer than the cached one and the leader is a known
  broker or one listed in `node_endpoints` (an unknown broker is added), `Cluster#apply_leader_hint` (with
  `ClusterMetadata#with_leader`) updates the cached leader at once, `Accumulator#assign_leaders` routes the partition,
  and the batch is retried without a Metadata round. An equal or older epoch, a negative leader id or epoch, or a hint
  that changes nothing is ignored and the hold-and-refresh path of B-49 runs. Not built: adaptive partitioning (the
  sticky partitioner has no load statistics, as before), and the same hints in Fetch responses (`current_leader` of
  Fetch v12+ is generated but the consumer does not read it: a search of `consumer/` finds no use).
- **Evidence:** `producer/sender.rb` (`leader_hinted?`), `cluster.rb` (`apply_leader_hint`), `metadata.rb`
  (`with_leader`), `partitioner.rb` (sticky only); tests in `test/async/kafka/producer_delivery.rb` (a hint with no
  Metadata request, a hint that adds a broker from `node_endpoints`, an equal-epoch hint ignored, the `apply_leader_hint`
  rules) on the fake broker; `docs/producer.md` ("Leader changes").
- **Origin:** PLAN milestone 5 notes.
- **Known / not known:** Known: with the lib changes of the PR removed, the changed and new tests fail (PR body: 3 failed,
  1 errored). Not verified: any real broker. The fake broker's hint follows the PR author's reading of KIP-951, not a
  broker's behaviour. A hint is applied only to the cached metadata; a later refresh replaces it.
- **Repro:** `bundle exec sus test/async/kafka/producer_delivery.rb`.

### B-15. Retired senders are never removed

- **Status:** DONE
- **What:** `Dispatcher#retire_senders` (run on every scheduling round) stops and forgets a sender whose broker leads no
  partition any more and that has no request in flight. `Accumulator` drops a leader's bucket when its last queue leaves
  it, so `Accumulator#leaders` lists only brokers that lead something. A broker that leads again gets a new sender. The
  sender's throttle deadline is not carried over to the new one.
- **Evidence:** `producer/dispatcher.rb` (`retire_senders`), `producer/accumulator.rb` (`retire_from_leader`),
  `producer/sender.rb` (`idle?`); test in `test/async/kafka/producer_hardening.rb`.
- **Origin:** the 2026-11 handoff (section 5.3) (a bot comment on PR #5 that was merged unfixed).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-16. `Partitioner::RoundRobin` cursor never shrinks and is not wired in

- **Status:** KNOWN LIMIT
- **What:** `RoundRobin` keeps a cursor per topic ever seen and never drops it. It is a standalone partitioner (any
  callable can be passed as `partitioner:`); the producer's own sticky logic does not use it.
- **Evidence:** `partitioner.rb:76-86` (`@cursor = Hash.new(-1)` at 78).
- **Origin:** RECOMMENDATIONS I-L1 (left as is).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-17. Stale-leader handling was never audited

- **Status:** UNVERIFIED
- **What:** A bot review summary of PR #9 said "stale leader handling" without any detail; it was never investigated.
  The producer classifies `NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE`, `UNKNOWN_TOPIC_OR_PARTITION` and a few
  more as "our leader is stale" and requests a metadata refresh with the retry; whether that covers every case (and the
  consumer side) was not reviewed.
- **Evidence:** `producer/sender.rb:23-28` (`STALE_METADATA_CODES`), `:250` (use in `handle_partition`).
- **Origin:** the 2026-11 handoff (section 5.3).
- **Known / not known:** Known: handling exists. Not known: whether it is complete; the lead is "probably look at how the
  producer reacts to NOT_LEADER responses and metadata that names a stale leader" (the earlier handoff's words).
- **Repro:** n/a.

## Consumer/Groups

### B-18. KIP-848 (new group protocol)

- **Status:** NOT BUILT
- **What:** Only the classic group protocol (JoinGroup/SyncGroup/Heartbeat) exists. No `ConsumerGroupHeartbeat` message
  is generated.
- **Evidence:** `protocol/codegen/apis.rb:9-28`; the only mention is an error text at `errors/codes.rb:130`.
- **Origin:** PLAN milestone 9.
- **Known / not known:** See B-45 for the unverified broker default.
- **Repro:** n/a.

### B-19. Sticky and cooperative-sticky assignors

- **Status:** PARTIAL (unreleased, PR #49: the eager sticky assignor is built, cooperative-sticky is not; PR #59 made it rack-aware, PR #67 checked it against a real broker and a Java member)
- **What:** `Assignors::Sticky` (protocol name `sticky`, eager, selected with `partition_assignors: [:sticky]` or a
  `Sticky.new` instance) keeps each member's previous partitions while they are still valid (still subscribed, the
  partition exists), settles conflicting claims by the highest generation (a tie goes to the smaller member id), gives
  unowned partitions to the least-loaded eligible member, then moves partitions, directly or along a chain of members,
  until the counts differ by at most one where the subscriptions allow. It is deterministic. `Group::Member` remembers
  its last assignment and generation and, for an assignor that answers `#subscription_metadata`, sends them as owned
  partitions and generation in a v2 subscription (v3 with a `client_rack`) plus a user-data blob in the layout of Java's
  `StickyAssignor` (`Sticky.encode_user_data`), which the assignor also reads when a Java member sends no owned
  partitions. Racks (B-20) break ties for unowned partitions and balancing moves only; stickiness and balance come
  first. Still missing: cooperative-sticky (incremental cooperative rebalancing; rebalances stay eager and revoke
  everything), and the other assignors are unchanged (`Range`, `RoundRobin`).
- **Evidence:** `consumer/assignors.rb` (`Sticky`, `Sticky.encode_user_data` / `.decode_user_data`, `Member`),
  `consumer/group/member.rb` (`subscription_metadata` use), `protocol/consumer_protocol.rb` (`encode_subscription`
  with `owned_partitions:`, `generation_id:`); tests `test/async/kafka/group_sticky_assignor.rb`, `group_assignors.rb`,
  `group_basic.rb` (two-member sticky group); real broker: `test/integration/consumer_groups.rb` (PR #67).
- **Origin:** PLAN milestones 6b notes and 9; README status line.
- **Known / not known:** Verified against Kafka 4.0.0 (PR #67, CI run 46350100515): two `sticky` members split 6
  partitions 3/3 and the group tool reports `sticky`; a third joiner gives 2/2/2 and the old members only gave
  partitions away; a group with the Java console consumer (`partition.assignment.strategy=...StickyAssignor`) works in
  both join orders and through a second rebalance (ours leaves, Java holds all six, a newcomer joins): 3/3, strategy
  `sticky`. So the user-data layout is accepted by a Java member and a Java member's is read here. Not known: how it
  behaves on a very large group (never measured); how Java's tie-breaking compares (see B-20).
- **Repro:** `bundle exec sus test/async/kafka/group_sticky_assignor.rb`.

### B-20. Rack-aware assignment

- **Status:** DONE (unreleased, PR #59), with the limits below
- **What:** The group leader now uses `rack_id` (sent by members with `client_rack`, B-03). `Member#compute_assignments`
  builds `partition_racks` ({TopicPartition => [racks of the brokers holding a replica]}) from the cached metadata, and
  `Assignors.call` passes it as the keyword `partition_racks:` only to assignors whose `#assign` accepts it, and only
  when some member has a rack and some replica rack is known; two-argument custom assignors are unchanged. `Range` gives
  each member the same number of partitions of a topic as before but chooses which ones by a maximum bipartite matching
  on racks (the ranges are then no longer consecutive). `Sticky` keeps stickiness and balance first; racks decide which
  of the least loaded members takes an unowned partition and which partition moves to even out counts, plus a swap pass
  over partitions that were not retained. `RoundRobin` ignores racks (as in Java). With no racks anywhere the output is
  identical to the old one (regression tests compare).
- **Evidence:** `consumer/assignors.rb` (`Assignors.call`, `rack_aware?`, `match_racks`, `Range#assign`,
  `Sticky#assign`, `swap_for_racks`), `consumer/group/member.rb` (`partition_racks`); tests in
  `test/async/kafka/group_assignors.rb`; `docs/consumer-groups.md` ("Rack-aware assignment (KIP-881)").
- **Origin:** PLAN milestone 6b notes.
- **Known / not known:** The matching is this project's own design in the spirit of KIP-881; it may differ from Java's
  `RangeAssignor` and `StickyAssignor` tie-breaking, so a mixed Java and Ruby group with racks may not compute the same
  result (the leader's result is the one used, so the group still gets one consistent assignment). The racks come from the metadata the
  leader force-refreshed for the subscribed topics just before assigning (`compute_assignments`), the replica list of
  each partition and `broker.rack` of each replica's broker; a broker without a rack contributes none. Not verified: any real broker (the PR says the integration suite was not
  run; the unit tests use the fake broker's racks).
- **Repro:** `bundle exec sus test/async/kafka/group_assignors.rb`.

### B-21. Pattern subscriptions

- **Status:** DONE (unreleased, PR #47), with the limits below
- **What:** `Consumer#subscribe` takes Regexps, alone or mixed with topic names (`Processor` and `Async::Kafka.consume`
  pass `topics` straight through). A Regexp must match the whole topic name like Java's `Pattern#matches` (an anchored
  copy is built once per subscribe: `/orders/` does not match "orders-dlq", `/orders.*/` does). Patterns are resolved
  against full cluster metadata (a forced refresh); internal topics (`is_internal`) and topics with an error never match.
  The JoinGroup subscription lists concrete names: the matches plus the explicit names (kept even if that topic does
  not exist yet), sorted. Patterns are resolved again on every join and at each `metadata_max_age` check of the topic
  watch; a changed set of matches (topic created or deleted) requests a rejoin, a new non-matching or internal topic
  does not. A pattern with no match joins with an empty subscription (no partitions) and keeps watching.
- **Evidence:** `consumer.rb` (`subscribe`), `consumer/group/member.rb` (`anchored`, `resolve_topics`,
  `pattern_changed?`), `processor.rb` (doc comments); tests in `test/async/kafka/group_patterns.rb` (fake broker);
  `docs/consumer-groups.md` ("Pattern subscriptions").
- **Origin:** PLAN milestone 6b notes.
- **Known / not known:** Known: new matching topics are noticed at the next `metadata_max_age` check (default 300 s) or
  join, not at once; every check is a forced refresh of all topics. Run against Kafka 4.0.0 in PR #67
  (`test/integration/consumer_groups.rb`): a Regexp consumer with `metadata_max_age: 2` picks up a matching topic
  created after it joined (the generation bumps, the group tool agrees, records flow), and topics that match only part
  of the name are ignored. A Regexp is matched with Ruby semantics, not Java's `java.util.regex`; the dialects differ
  for some constructs.
- **Repro:** `bundle exec sus test/async/kafka/group_patterns.rb`.

### B-22. Only `Async::Kafka.consume` starts its own reactor

- **Status:** KNOWN LIMIT
- **What:** `Async::Kafka.consume` runs a `Sync` when called outside a reactor and returns `nil` on `Interrupt`. `Producer`,
  `Consumer` and `Admin` (`new` and `open`) and the other entry points raise `ReactorRequiredError` outside one, so the
  smallest producer script still needs `Sync { ... }`.
- **Evidence:** `processor.rb:794-803`; `client_lifecycle.rb:80`, `admin.rb:46,117`, `producer.rb:133,156`,
  `consumer.rb:363`, `processor.rb:259`.
- **Origin:** RECOMMENDATIONS A-M5 (remainder).
- **Known / not known:** Known: documented in `docs/getting-started.md`. It is a design choice, not a defect, unless
  the owner decides otherwise.
- **Repro:** n/a.

### B-23. Cluster options passed together with `cluster:` are ignored (with a warning)

- **Status:** KNOWN LIMIT (unreleased, PR #45: a warning was added, the options are still ignored)
- **What:** `Producer.new`, `Consumer.new` (and so `Processor`) and `Admin.new` accept Cluster options (`connect_timeout:`,
  `metadata_min_age:`, `socket_factory:`, `security_protocol:`, ...). With `cluster:` they are accepted by name (an
  unknown name still raises with a "did you mean" hint) but their values are dropped: the shared cluster keeps its
  own settings. Now one warning per client construction is logged through the client's logger (Console by default),
  naming the ignored options and saying the shared cluster keeps its own settings. Only options passed explicitly
  warn; options that are both client and cluster options (`client_id`, `clock`, `random`, `logger`) are treated as
  client options and never reported. There is no raise.
- **Evidence:** `client_lifecycle.rb` (`setup_cluster!`, `warn_ignored_cluster_options`), `options_reference.rb`,
  `docs/OPTIONS.md`, `docs/admin.md`; tests in `test/async/kafka/ignored_cluster_options.rb` (producer, consumer,
  no-warn cases; Admin goes through the same method, not covered by its own test there).
- **Origin:** RECOMMENDATIONS A-L4 follow-up (re-verified in this audit).
- **Known / not known:** Not known: whether the values of such options are validated (`Cluster.new` is not called when
  a cluster is given, so probably not; not tested).
- **Repro:** `bundle exec sus test/async/kafka/ignored_cluster_options.rb`.

### B-24. No shipped testing module; `Processor` needs a real consumer

- **Status:** DONE (unreleased, PR #61; the module is marked experimental), with the limits below
- **What:** `require "async/kafka/testing"` (not loaded by `require "async/kafka"`; part of the gem, which ships
  `lib/**`) gives `Testing::Consumer` and `Testing::Producer`. `Testing::Consumer` is an in-memory stand-in for the
  consumer interface the `Processor` uses: `push(topic, value:, partition:, key:, headers:, timestamp:)` feeds it,
  `assign` / `revoke` / `lose` simulate rebalances (the callbacks run; a reassigned partition restarts at its committed
  offset, so unfinished records are redelivered), `commits`, `committed_offsets` and `log` expose what the processor did,
  `fail_next_commit` simulates a refused commit; `poll` is round-robin over partitions and honours pause and
  `max_records`. `Testing::Producer` records produced records (`records(topic)`, `clear`), returns settled delivery
  handles with per-partition offsets and has `fail_next(error)`; it has no serializers or partitioners. `Processor`
  takes such a consumer through `consumer:`: `build_consumer` now accepts any object that responds to
  `PROCESSOR_CONSUMER_API` instead of only `is_a?(Consumer)`. The in-process fake broker is deliberately not shipped (it
  is a wire-protocol server tied to the test helpers).
- **Evidence:** `testing.rb`, `testing/consumer.rb`, `testing/producer.rb`, `processor.rb` (`PROCESSOR_CONSUMER_API`,
  `build_consumer`), `consumer/record.rb` (`build`); tests in `test/async/kafka/testing_consumer.rb` (12 tests: the
  helper is not loaded by default, keys and headers, commits and stats, revoke and assign redelivery, `on_lost` without
  a commit, a refused commit counted as `stale_commits`, pause under pressure, a standalone consumer, poll wake-up, a
  non-consumer rejected, the producer); `docs/processing.md` ("Testing your handlers"), `README.md`.
- **Origin:** RECOMMENDATIONS A-M6.
- **Known / not known:** Known: the double implements the methods the processor calls, not the whole `Consumer`
  interface, and a `Processor` run against it does not exercise the wire, fetching or the group protocol. Experimental
  means the methods may change in a minor release. Not checked: how closely `Testing::Consumer` matches the real
  consumer's ordering and redelivery under every rebalance sequence (the tests cover the cases listed above only).
- **Repro:** `bundle exec sus test/async/kafka/testing_consumer.rb`.

### B-25. `ConfigError` is not an `ArgumentError`

- **Status:** KNOWN LIMIT
- **What:** The review proposed a marker module so that `rescue ArgumentError` keeps catching configuration errors. It
  was not adopted: `ConfigError < Error`, and `errors.rb` explains why it cannot be mixed in.
- **Evidence:** `errors.rb:141-146`; `docs/errors.md`.
- **Origin:** RECOMMENDATIONS A-H4 / I-H2.
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-26. The coordinator lookup is the one retry loop not on `until_deadline`

- **Status:** DONE (unreleased, PR #48)
- **What:** `Coordinator#lookup` now runs on `Retry.until_deadline` (absolute limit on the settings clock,
  `Retry::Backoff.from(settings)`, jitter 0.2). Its classifier keeps the old policy: retry the broker's `retriable?`
  answers and connection failures that are `maybe_delivered?` (the lookup is idempotent), raise anything else as it
  is; `attempts` still bounds the attempts. `Retry.run`, `Retry::Annotation` (`retry_attempts`), `NEVER_RETRIED`,
  `retryable?` and `retriable_error?` were removed (no callers left). The `on_retry` metadata refresh on
  `NoBrokerAvailableError` and its explicit rescue are kept (B-27). Admin (3 attempts at the time; PR #68 raised them to 8) and the heartbeat
  (`attempts: 1`) use the same code and behave as before.
- **Evidence:** `consumer/group/coordinator.rb` (`lookup`, `lookup_classifier`, `lookup_retry`), `retry.rb`;
  tests in `test/async/kafka/coordinator_lookup.rb`,
  `test/async/kafka/retry.rb`.
- **Origin:** RECOMMENDATIONS I-M3 (remainder, now closed).
- **Known / not known:** Behaviour difference: the re-raised error no longer carries `retry_attempts` (nothing read
  it). PR #53 (merged) made two of the new tests independent of machine speed: they used a real
  0.1 s deadline that also bounds dialling, which failed under CPU load.
- **Repro:** `bundle exec sus test/async/kafka/coordinator_lookup.rb`.

### B-27. Explicit rescue lists left on purpose

- **Status:** KNOWN LIMIT
- **What:** The review proposed `rescue Error => e; raise unless e.transient?` everywhere. A few sites still list
  `ConnectionError, NoBrokerAvailableError, ...` explicitly, each with a comment explaining why a retriable
  `KafkaError` must (or must not) propagate there.
- **Evidence:** `consumer/group/coordinator.rb` (`rescue ConnectionError, NoBrokerAvailableError` in `request` and in `lookup_retry`; method names, the lines moved with PR #48), `consumer/group/member.rb:703-704`,
  `consumer/group/topic_watch.rb:51-52,66-67`, `consumer/offsets.rb:153,164-166`, `producer.rb:360`.
- **Origin:** RECOMMENDATIONS I-H2 (remainder).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-28. Several shutdown entry points and two wait sentinels remain

- **Status:** KNOWN LIMIT
- **What:** `Group::Member` has a state table and shared primitives (`give_up_assignment`, `stop_fibers`, `safe_commit`,
  `invoke_callback`), but `unsubscribe`, `close`, `abandon!`, `orphaned!`, `leave_idle` and `fail!` still exist as
  separate entry points that sequence their own steps. `Producer::MetadataWaitExceeded` and
  `Sender::DeliveryBudgetExceeded` remain as private exception sentinels for `Retry.until_deadline` and `with_timeout`
  (they are not condition waits).
- **Evidence:** `consumer/group/member.rb:213,224,257,272,380,730` (entry points), `:56` (`TRANSITIONS`), `:410-422,
  618,644,658` (primitives); `producer.rb:385`, `producer/sender.rb:154-155`.
- **Origin:** RECOMMENDATIONS I-H3 and I-M4 (remainders).
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-29. LeaveGroup reasons are fixed text

- **Status:** DONE (unreleased, PR #46)
- **What:** LeaveGroup now says why the member leaves. Defaults: `close` "the consumer is closing", `unsubscribe` "the
  consumer unsubscribed", and a leave caused by the poll interval "poll interval exceeded: no poll call for <n>s
  (max_poll_interval); ...". `Consumer#close(commit:, reason:)` and `Consumer#unsubscribe(reason:)` take an optional
  String (a non-String raises `ArgumentError`); it is cut to 255 characters (a non-UTF-8 reason is converted first).
  The fatal-error, `abandon!` and `orphaned!` paths send no LeaveGroup at all, so they have no reason. Found on the
  way: `ClientVersions::PREFERRED_MAX` capped LeaveGroup at v4, so the reason field (v5+) was never on the wire; it is
  now 5. Negotiation still takes the minimum with the broker's maximum, and below v5 no reason is sent.
- **Evidence:** `consumer/group/member.rb` (`DEFAULT_REASONS`, `clamp_reason`, `leave_group`, `leave_idle`),
  `consumer.rb` (`close`, `unsubscribe`, `check_reason!`), `versions.rb` (`"LeaveGroup" => 5`); tests in
  `test/async/kafka/group_shutdown.rb` assert the reason on the wire (defaults, custom, poll interval, truncation, type
  check, v4 without a reason, abandon without a LeaveGroup); `docs/consumer-groups.md` ("The LeaveGroup reason").
- **Origin:** PLAN milestone 6b notes.
- **Known / not known:** Checked against Kafka 4.0.0 in PR #67 (`test/integration/consumer_groups.rb`):
  `close(reason:)` leaves at once (the group is empty in under 5 s instead of the 45 s session timeout, state Empty) and
  the broker log (`docker logs`) shows `client reason: <reason>` for both members. The default texts, the 255-character cut
  and the v4 case are checked on the fake broker only.
- **Repro:** `bundle exec sus test/async/kafka/group_shutdown.rb`.

### B-30. Accepted behaviour limits carried over from the 2026-11 handoff

- **Status:** KNOWN LIMIT (some UNVERIFIED)
- **What:** The list is in `STATUS.md` section 7: the singleton oversized batch (re-verified), more than five batches in
  flight after an unacknowledged one, trailing bytes after gzip data tolerated, replay after SASL re-authentication
  longer than the session lifetime (the guide now describes chunked release), a commit already on the wire not
  recalled, a failing lookup redialling after a consumer closed until `api_timeout`.
- **Evidence:** `producer/accumulator.rb:532`, `connection.rb:538`, `docs/SECURITY.md:114-120`; the others were not
  re-checked.
- **Origin:** the 2026-11 handoff (section 5.4).
- **Known / not known:** Not re-verified: the in-flight window, gzip trailing bytes, the commit and lookup limits.
- **Repro:** n/a.

## Security

### B-31. GSSAPI/Kerberos

- **Status:** NOT BUILT
- **What:** Configuring it raises a `ConfigError` naming the supported mechanisms.
- **Evidence:** `security/sasl.rb:13,109`.
- **Origin:** PLAN milestone 8; README status line.
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-32. SASLprep for SCRAM

- **Status:** DONE (unreleased, PR #52), as an opt-in, with the limits below
- **What:** `sasl: {saslprep: true}` (SCRAM only; any other mechanism raises `ConfigError`) prepares the user name and
  the password with SASLprep (RFC 4013) before use: map B.1 to nothing and C.1.2 to a space, NFKC, reject the
  prohibited classes (C.2.1, C.2.2, C.3, C.4, C.6 to C.9) and apply the bidirectional rule. Prohibited input raises
  `ConfigError` at configuration time (for a callable password, when it is resolved), naming the field and never the
  value. The default is `false`, for parity with Kafka's Java client, which does not apply SASLprep: the raw UTF-8
  bytes are used. (The PR's first commit applied it by default; a later commit of the same PR made it opt-in.)
- **Evidence:** `security/sasl/saslprep.rb`, `security/sasl/saslprep/tables.rb` (generated from RFC 3454 tables),
  `security/sasl.rb` (`Sasl.saslprep`, `Config` option `saslprep`), `security/sasl/scram.rb`; tests in
  `test/async/kafka/security_saslprep.rb` (RFC 4013 section 3 examples, prohibited classes, bidi, unassigned code
  points, ASCII identity, no value in messages, SCRAM proofs for non-ASCII passwords computed with Python);
  `docs/SECURITY.md` ("SASLprep").
- **Origin:** PLAN milestone 8 notes.
- **Known / not known:** Known limits: NFKC uses the Unicode version of the running Ruby, not Unicode 3.2 as the RFC
  pins (a few rare characters normalise differently, as in most SASLprep libraries); the bidi tables D.1 and D.2
  follow the current Unicode Bidi_Class (generated with Python's `stringprep`), not the 3.2 lists; unassigned code points
  are allowed (the RFC's query-string rule). With `saslprep: true` a credential that differs
  after NFKC reaches a broker in prepared form, which fails against a broker that stored the raw form. Run against
  Kafka 4.0.0 in PR #67 (`test/integration/security.rb`, `security/container_start.sh`: SCRAM users with an NFKC-stable
  non-ASCII password, fullwidth letters and ASCII, SCRAM-SHA-256 and -512 over SASL_PLAINTEXT and SASL_SSL):
  `saslprep: false` sends the raw UTF-8 and works for what Kafka's own tools stored; `saslprep: true` sends the prepared
  form (a decomposed a-umlaut, fullwidth A plus a soft hyphen reach the stored value); the opposite combinations fail with
  `AuthenticationError` without leaking the password. So the option has to match how the credential was created (in
  that test, with the raw form for what Kafka's tools stored). Not known: other brokers' behaviour.
- **Repro:** `bundle exec sus test/async/kafka/security_saslprep.rb`.

### B-33. OAUTHBEARER: token acquisition (OIDC) and `authzid`

- **Status:** NOT BUILT
- **What:** The token is a user-supplied callable (`token:`), called on every (re-)authentication and never cached; the
  library fetches no tokens itself. `authzid` is rejected for OAUTHBEARER.
- **Evidence:** `security/sasl.rb:49,79-80,131`.
- **Origin:** PLAN milestone 8 notes.
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-34. TLS context reload, session resumption tuning, per-broker overrides, delegation tokens

- **Status:** NOT BUILT
- **What:** A running client cannot reload certificates (build a new `Security`/client); there are no per-broker TLS or
  SASL overrides and no delegation-token mechanism.
- **Evidence:** `docs/SECURITY.md` ("Not supported" paragraph after the re-authentication section); a search of
  `security/` finds none of them.
- **Origin:** PLAN milestone 8 notes.
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-35. The re-authentication late-timer fix was tested with a CPU spin only

- **Status:** UNVERIFIED
- **What:** `Connection#begin_reauth_if_due` closes the gate from the request path when the deadline has passed and the
  timer fiber is late. The tests make the timer fiber late by blocking the reactor in a CPU spin; a real GC pause or
  a busy reactor was not exercised.
- **Evidence:** `connection.rb:265,276,551-556`; `test/async/kafka/security_reauth.rb:475-512`.
- **Origin:** PR #31 / INVESTIGATIONS section 5.
- **Known / not known:** See the investigation. The one CI failure of a re-authentication test (B-47) was traced by PR #54
  to the fake's expiry timing, not to this code path. PR #54's harness (a thread that holds the GVL in 80 to 200 ms
  bursts) stalled the reactor like a busy runner would, which is a second way to make the timer fiber late besides the
  CPU spin; it is still not a real GC pause or a real broker.
- **Repro:** `test/async/kafka/security_reauth.rb` (part of the unit suite).

## Admin

### B-36. Admin: `describe_group` and `delete_group`

- **Status:** DONE
- **What:** `Admin#describe_group(group_id)` (a `GroupDescription` with `GroupMember`s and their decoded assignments),
  `Admin#delete_group(group_id)` and `Admin#list_groups(states:)` (a `GroupInfo` per group, merged over every broker)
  exist. The `DescribeGroups` (key 15), `ListGroups` (16) and `DeleteGroups` (42) messages are generated from the Kafka
  4.0.0 definitions; preferred versions are DescribeGroups 5, ListGroups 4, DeleteGroups 2 (`versions.rb`).
- **Evidence:** `admin.rb:152,172,190`, `protocol/codegen/apis.rb:9-30`, `versions.rb:11-20`,
  `test/async/kafka/admin.rb` (against the in-process fake broker only).
- **Origin:** RECOMMENDATIONS A-H2; PLAN milestone 10b.
- **Known / not known:** Group requests go to the coordinator found with `Consumer::Group::Coordinator` (FindCoordinator,
  looked up again on NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE or COORDINATOR_LOAD_IN_PROGRESS, 3 attempts until PR #68, which raised that to 8 with an exponential backoff, because the
  first FindCoordinator for a new group on Kafka 4.0 can be answered NOT_COORDINATOR for longer, see B-37). The
  coordinator is created for each call and its connections are dropped when the call ends (a coordinator cached per group
  kept one socket per inspected group until `close`), so every call pays a FindCoordinator; the cost was not measured. A group
  the coordinator reports as `Dead` raises `Errors::GroupIdNotFound`; `delete_group` of a group with members raises
  `Errors::NonEmptyGroup`. `list_groups` fails with the first broker's error instead of returning a partial list.
  `DescribeGroups` v6 (group-level error message), v5 `include_authorized_operations` and ListGroups v5 (`types_filter`,
  the KIP-848 group types) are not used. `describe_group`, `list_groups` and `delete_group` were still not run against a real broker
  (UNVERIFIED): the unit tests use the fake broker, which answers the way the Kafka 4.0 documentation says, and
  `delete_group` appears in `test/integration/admin.rb` only in the clean-up of the group-offsets test, with its errors
  ignored. The coordinator lookup they share was run by the group-offset calls (B-37).
- **Repro:** n/a.

### B-37. Admin: everything beyond create/list/delete topic

- **Status:** PARTIAL
- **What:** Built: `describe_configs(:topic | :broker, name, keys:)` (read-only, `ConfigEntry` per config, topics from
  any broker, a broker's configs from that broker), the group calls of B-36, and, unreleased:
  - PR #50: `create_partitions(topic, count, validate_only: false)` (CreatePartitions; `count` is the new total; the mapped
    per-topic error is raised, for example `InvalidPartitions` or `UnknownTopicOrPartition`; it goes through the
    controller and waits until the metadata shows the new count unless `validate_only`) and
    `alter_configs(:topic | :broker, name, set: {}, delete: [])` (IncrementalAlterConfigs SET and DELETE; a topic via the
    controller, a broker on that broker; `ConfigError` on bad input; the mapped error, for example `InvalidConfig`,
    is raised). Both messages are generated from the Kafka 4.0.0 schemas (preferred max versions 3 and 1).
  - PR #58: group offsets. `list_group_offsets(group_id, partitions: nil)` returns
    `{TopicPartition => CommittedOffset(offset, leader_epoch, metadata)}` (OffsetFetch; a partition without a committed
    offset is left out; works for a group with members). `alter_group_offsets(group_id, {tp => offset})` commits with
    generation -1 and no member id, so the group must be empty: for a group with members the broker's
    UNKNOWN_MEMBER_ID (or ILLEGAL_GENERATION) is raised with a message saying to stop the consumers; a group that does not
    exist is created. `delete_group_offsets(group_id, partitions)` uses the new OffsetDelete message (API 47, generated,
    preferred v0); a partition the group is subscribed to fails with `GroupSubscribedToTopic` after the others were
    applied, and the message names every partition that failed. `reset_group_offsets(group_id, topic, to: :earliest |
    :latest | Time)` looks the offsets up with ListOffsets (`Consumer::Offsets`) and then alters. All four go through
    `with_group_coordinator` (the coordinator is looked up again on NOT_COORDINATOR and the other coordinator errors,
    also when they come back per partition or per group), and check their arguments first (`ConfigError`).
  Still not built: APPEND and SUBTRACT operations of IncrementalAlterConfigs and the legacy `AlterConfigs`, partition
  reassignment, ACLs, describing a cluster or log dirs, consumer-group member removal, delegation tokens. The group
  offset calls have no leader-epoch or metadata arguments (offsets only), `reset_group_offsets` takes one topic per call
  and only `:earliest`, `:latest` or a Time (explicit offsets go through `alter_group_offsets`), and altering the offsets of
  a group that has members is refused by the broker, not supported.
- **Evidence:** `admin.rb` (`describe_configs`, `create_partitions`, `alter_configs`, `list_group_offsets`,
  `alter_group_offsets`, `delete_group_offsets`, `reset_group_offsets`, `with_group_coordinator`),
  `protocol/codegen/apis.rb`, `versions.rb` (`"OffsetDelete" => 0`),
  `protocol/messages/{create_partitions,incremental_alter_configs,offset_delete}_{request,response}.rb`; tests in
  `test/async/kafka/admin.rb` (against the fake broker, which handles keys 8, 9, 37, 44 and 47 with a per-group offset
  store) and `test/integration/admin.rb`; `docs/admin.md` ("Group offsets").
- **Origin:** PLAN milestone 10b.
- **Known / not known:** `describe_configs` does not request synonyms or documentation, and `:broker_logger`
  resources are not offered. The APPEND/SUBTRACT omission is read from the code (`set:` and `delete:` are the only
  parameters). Run against Kafka 4.0.0: the group-offset calls in one integration test (list on an unknown group, alter,
  list, reset to `:latest`, delete one partition, list; PR #58, 6 of 6 in that file), and, in PR #67 (CI run 46350100515),
  `create_partitions` (1 to 3, `validate_only` changes nothing, the same or a lower count raises `InvalidPartitions`, a
  missing topic `UnknownTopicOrPartition`, a producer then spreads over the 3, checked with `kafka-topics.sh`) and
  `alter_configs` (set then delete `retention.ms`, source `:dynamic_topic` then `:default`, an unrelated config
  untouched, cross-checked with `kafka-configs.sh` both ways, `InvalidConfig` and `UnknownTopicOrPartition` raised).
  The PR #58 text also says a manual run confirmed `UnknownMemberId` (alter) and `GroupSubscribedToTopic` (delete) for a
  group with a running consumer; there is no test of that in the repository. The integration job on Kafka 3.9.2 (B-43)
  passed with these tests on main at `610cdd0`.
  A real bug showed up there: `list_group_offsets` raised `NotCoordinator` on a fresh group on Kafka 4.0 (integration run
  46349915932). The group-level error of OffsetFetch v8 was already mapped and retried, but `with_group_coordinator` made
  3 attempts with about 0.3 s of backoff in total, and the first FindCoordinator for a new group creates
  `__consumer_offsets`, whose leader answers NOT_COORDINATOR or COORDINATOR_LOAD_IN_PROGRESS for longer. PR #68 (merged, `b1ea123`)
  sets `GROUP_ATTEMPTS = 8` with an exponential backoff (`retry_backoff` doubling up to
  `retry_backoff_max`, about 4.5 s with the defaults) for all group calls (list, alter, delete, reset, `describe_group`,
  `delete_group`), with fake-broker tests that fail without it (OffsetFetch v8 group-level NOT_COORDINATOR five times,
  OffsetCommit partition-level five times, OffsetDelete NOT_COORDINATOR and LOAD_IN_PROGRESS five times).
- **Repro:** `bundle exec sus test/async/kafka/admin.rb`; against a broker, `bundle exec rake test:integration` (the file
  `test/integration/admin.rb`).

### B-38. Admin is outside `ClientLifecycle`, `Options` and `KAFKA_BOOTSTRAP_SERVERS`

- **Status:** DONE
- **What:** `Admin` now includes `ClientLifecycle` and builds itself with `setup_cluster!`: reactor check, the
  `bootstrap_servers:`/`cluster:` rules, `ENV["KAFKA_BOOTSTRAP_SERVERS"]` as the default servers, an option schema
  (`Admin::OPTIONS`) with checked values and a "did you mean" hint, and Cluster options passed on. Its options are in
  the generated `docs/OPTIONS.md`. `Admin.open` is the shared `ClientLifecycle` one (same semantics). `Admin` has no
  owner watch (it keeps no background fibers) and no `close_once`.
- **Evidence:** `admin.rb:31,65-75,91-103`, `options_reference.rb:12-16`, `docs/OPTIONS.md` (section "Admin").
- **Origin:** RECOMMENDATIONS audit (observed, undocumented).
- **Known / not known:** The `ConfigError` texts for an invalid `request_timeout:` or `metadata_wait:` changed from the
  hand-written ones to the shared `Validate` messages. `metadata_wait` keeps the Admin default of 30 s (the shared
  default is 60).
- **Repro:** n/a.

### B-39. Java option-name accuracy notes in the option schemas

- **Status:** PARTIAL (rows 1 to 6 applied in PR #44; row 7 is left on purpose)
- **What:** All 41 Java option names claimed in `docs/OPTIONS.md` exist; none is wrong. Seven optional accuracy fixes
  were found. Edit the schema source and regenerate with `bundle exec rake docs:options` (the checked-in file is
  generated and checked by a test). Line numbers re-checked on this tree; Java defaults are from the Kafka 4.0
  producer and consumer configuration pages as summarised second-hand (see INVESTIGATIONS section 4).

Rows 1 to 6 are applied (the table keeps the original line numbers; the schemas now carry the new text). Row 7 (`linger`, ours
10 ms against Java 4.0's 5 ms) was deliberately not changed: the entry stays PARTIAL until someone decides whether the
default should follow Java. PR #44 did not re-fetch the Java defaults from kafka.apache.org.

| # | File:line | Old | New or change |
|---|---|---|---|
| 1 | `lib/async/kafka/consumer/config.rb:69-70` (`api_timeout`) | `doc: "how long beginning_offsets & co. keep retrying retriable errors"` | append "(Java's default is 60 s)"; ours is 30 s |
| 2 | `lib/async/kafka/consumer/config.rb:66-67` (`connections_max_idle`) | `java: "connections.max.idle.ms (here only for brokers that lead none of the assigned partitions)"` | add "; Java's default is 540 s" (ours 600 s) |
| 3 | `lib/async/kafka/consumer/config.rb:106-107` (`leave_on_close`) | `java: "internal.leave.group.on.close"` | `java: "internal.leave.group.on.close (internal, undocumented in Java)"` |
| 4 | `lib/async/kafka/cluster.rb:41-42` (`max_in_flight`) | `java: "max.in.flight.requests.per.connection"` | `java: "max.in.flight.requests.per.connection (producer only; the Java consumer has no such key)"` |
| 5 | `lib/async/kafka/producer/config.rb:58-59` (`partitioner`) | `java: "partitioner.class"` | `java: "partitioner.class (Java takes a class name, here a callable)"` |
| 6 | `lib/async/kafka/producer/config.rb:45-46` (`max_request_bytes`) | `java: "max.request.size"` | `java: "max.request.size (Java uses it for records too; see max_message_bytes)"` |
| 7 | `lib/async/kafka/producer/config.rb:35` (`linger`) | `java: "linger.ms"` (ours 0.01 s) | only if parity is intended: Java 4.0 defaults `linger.ms` to 5 ms |

- **Evidence:** the rows above.
- **Origin:** verification of 2026-11 (INVESTIGATIONS section 4).
- **Known / not known:** Not checked: the Java security configs page (`ssl.*`, `sasl.*`), the Java Admin client configs,
  and the Processor and Admin options.
- **Repro:** n/a.

## Tooling/Environment

### B-40. Examples, security suite and restart suite are not run by CI

- **Status:** DONE
- **What:** CI used to run `bundle exec sus` for every push and pull request and `rake test:integration` on pushes to
  `main` (Ruby 3.3 and 3.4), and nothing else: the security suite, the restart suite and the scripts in `examples/`
  (eight numbered scripts, `consume.rb`, `consume_standalone.rb`) were never run against a broker automatically.
- **Update:** since PR #37 `.github/workflows/test.yaml` has the jobs `examples` (`rake test:integration:examples`
  against the examples compose file, with `EXAMPLES_RUNNER=1`), `security` (`security/up.sh`,
  `rake test:integration:security`) and `restart` (`rake test:integration:restart`), on pushes to `main` and manual
  dispatch, one runner each. First runs on `main`: `security`, `restart` and both `integration` jobs were green at
  `7c96da5`; `examples` failed because `consume_standalone.rb` ended with an `Interrupt` backtrace and a SIGINT exit
  status when stopped with SIGTERM (it lacked the `rescue Interrupt` that `Async::Kafka.consume` has), fixed in PR #42,
  after which `examples` and `security` were green at `ef88fbb`. DONE means the suites now run in CI; a job can still
  fail for its own reasons (see B-47 for one flaky unit test).
- **Update (PR #66):** the `integration` job matrix also has a `kafka` dimension: 4.0.0 on Ruby 3.3 and 3.4, plus 3.9.2
  on Ruby 3.4 (job name `integration (ruby X, kafka Y)`, `KAFKA_VERSION` exported to Compose). See B-43.
- **Evidence:** `.github/workflows/test.yaml`; `Rakefile` (`test:integration:examples`, `:security`, `:restart`);
  `examples/README.md:23-34`; `examples/consume_standalone.rb`.
- **Origin:** the 2026-11 handoff (sections 5.2 and 5.6).
- **Known / not known:** Known: all eight numbered examples and `consume_standalone.rb` run against a 4.0.0 broker.
  Not known: results of the `integration` and `restart` jobs at `ef88fbb` (still running when this was written). The
  jobs run only on pushes to `main` and manual dispatch, not on pull requests, so a broken example is found after the
  merge (as happened with PR #37).
- **Repro:** `bundle exec rake test:integration:examples` against `docker compose -f examples/docker-compose.yml up -d`.

### B-41. async-runner 0.2.0 is GitHub-only; no `--commit` CLI flag

- **Status:** KNOWN LIMIT
- **What:** `gems.rb` takes `async-runner` from GitHub (or `ASYNC_RUNNER_PATH`) because 0.2.0 (with `job_id`) is not on
  RubyGems (0.1.x is). A `--commit` flag or a generic key/value passthrough would need a change in async-runner; the
  `ASYNC_KAFKA_COMMIT` variable covers it meanwhile.
- **Evidence:** `gems.rb:10-16`, `runner.rb:5,21-22` (LoadError text and version check), `runner.rb:56`.
- **Origin:** PLAN milestone 6c notes.
- **Known / not known:** Known as of the 2026-11 handoff; whether a newer async-runner has been published since was not
  checked.
- **Repro:** n/a.

### B-42. The examples broker is unsuitable for the group integration tests

- **Status:** PARTIAL
- **What:** A broker started from `examples/docker-compose.yml` lacks `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000`, so
  the dead-member test in `consumer_groups.rb` and the two crash tests in `processing.rb` (session timeouts of 3 to
  4 s) fail with `INVALID_SESSION_TIMEOUT`. The root `docker-compose.yml` is the one the tests need.
- **Update:** the file is fixed (a broker created from the old file still fails until recreated): `examples/docker-compose.yml` now sets `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS: 1000` (the examples use
  a 10 s session timeout, so it changes nothing for them); `docs/TESTING.md` and STATUS section 5 say so. A broker
  created from the old file must be recreated.
- **Evidence:** `docker-compose.yml:21-22`, `examples/docker-compose.yml` (no such setting before the fix),
  `test/integration/consumer_groups.rb:385`, `docs/TESTING.md:34-36`.
- **Origin:** investigation of 2026-11 (INVESTIGATIONS section 3).
- **Known / not known:** Known and verified with a temporary broker. Not known: the full pass totals on the misconfigured
  broker (output was truncated).
- **Repro:** see INVESTIGATIONS section 3.

## Compatibility

### B-43. Kafka 3.x was never exercised

- **Status:** PARTIAL (PR #66: Kafka 3.9.2 runs in the CI integration matrix; older 3.x brokers are still not exercised)
- **What:** The design targets Kafka 3.x and 4.x with per-broker version negotiation. Until PR #66 everything was
  exercised against 4.0.0 only. Now the `integration` job runs the integration suite on 4.0.0 (Ruby 3.3 and 3.4) and on
  `apache/kafka:3.9.2` (KRaft, Ruby 3.4); the root `docker-compose.yml` reads `image: apache/kafka:${KAFKA_VERSION:-4.0.0}`
  (the local default is unchanged; `KAFKA_VERSION=3.9.2 docker compose up -d`, `docs/TESTING.md`). The schema codegen
  (`KAFKA_TAG`) and the unit suite are unchanged: 4.0.0 definitions and the fake broker.
- **Evidence:** `.github/workflows/test.yaml` (the `integration` matrix), `docker-compose.yml:6`,
  `docs/TESTING.md` (`KAFKA_VERSION`), `test/integration/consumer_groups.rb` (the parsing change below),
  `protocol/codegen/apis.rb:41`, `tasks/kafka_schemas.rake:7`, `versions.rb:11-16`.
- **Origin:** PLAN section 1 (decisions); an audit of the earlier handoff.
- **Known / not known:** Known: the client needed no change for 3.9.2 (nothing in `lib/` changed). The only failures on
  3.9.2 were in how `consumer_groups.rb` parses the output of `kafka-consumer-groups.sh`: the coordinator column prints
  as `host:port  (id)` and runs into long group names, so columns were mis-assigned (this also made the 4.0.0 jobs
  depend on the group name length), and 3.x prints an `ASSIGNMENT` column like `(0,1,2)` without topic names where 4.0
  prints `CURRENT-ASSIGNMENT` as `topic:0,1`. The test now parses the tail of the row (strategy, state, member count) and,
  on 3.x, takes a member's partitions from the per-partition rows of the plain `--describe`. The 3.9.2 entry is not
  `continue-on-error`. CI: PR #66's final run had every job green; on main the 3.9.2 job passed at `610cdd0` (80 of 80
  tests, including the compression interop of B-44 and the tests of PR #67) and at the merge of #66; it failed once at
  the merge of #67 on `test/integration/consumer.rb:492` (the compacted-topic test; the same assertion failed on the 4.0.0
  job at the merge of #63; PR #68, merged, changed that test to wait for an interior hole). Not known: Kafka 3.0 to 3.8,
  Kafka 4.1 and later (B-04), any broker that is not the `apache/kafka` KRaft image.
- **Repro:** `KAFKA_VERSION=3.9.2 docker compose up -d`, then `KAFKA_VERSION=3.9.2 bundle exec rake test:integration`.

### B-44. Snappy Xerial framing and the lz4 gem choice

- **Status:** DONE (PR #62: verified against a real Kafka 4.0.0 broker and the Java tools, both directions, for what is listed below; no codec change)
- **What:** Kafka's Java client writes snappy with the Xerial `SnappyOutputStream` framing; `Compression::SnappyCodec`
  adds and strips it. The gem for lz4 is `extlz4` (decided with B-07).
- **Evidence:** `record_batch/compression/snappy_codec.rb`, `record_batch/compression/lz4_codec.rb`,
  `test/async/kafka/compression_codecs.rb` (describe "snappy Xerial framing" and "lz4 frames as the Java client writes
  them"), `test/integration/compression.rb`.
- **Origin:** PLAN section 7.
- **Known / not known:**
  - Checked against source (read, not run): Kafka 4.0.0 `compress/SnappyCompression.java` uses
    `org.xerial.snappy.SnappyOutputStream` / `SnappyInputStream`; snappy-java `SnappyCodec.java` (magic
    `0x82 "SNAPPY" 0x00`, version 1, minimum compatible version 1), `SnappyInputStream.java` (int32 big-endian chunk
    length then a raw snappy block; a header in the middle of the stream means concatenated streams; input without the
    magic is read as one raw snappy block). The codec follows that, writes blocks of at most 32 KiB
    (`SnappyOutputStream` default) and reads concatenated streams and header-less input.
  - Checked by test: a hand-built Xerial stream (header, two literal-only raw snappy blocks written by hand from the
    snappy format, so they do not depend on the gem) decodes to the expected bytes; the codec's own output has the
    Xerial header and length-prefixed blocks and round-trips.
  - Kafka 4.0.0 LZ4: `compress/Lz4BlockOutputStream.java` writes the standard frame (magic, FLG `0x60`, BD `0x40`, header
    checksum, size-prefixed independent blocks, end mark, no content checksum); `Lz4BlockInputStream.java` also accepts a
    content size and content checksum. The "broken" header checksum is used for message format v0 only, so record
    batches use the standard one. `extlz4` with `checksum: false` writes byte-for-byte the same header (`04 22 4d 18 60
    40 82`) and decodes a hand-built Java-style frame with a compressed and a stored block (tested). `extlz4` cannot
    decode a frame with no blocks; the codec special-cases that exact frame.
  - Checked against a real broker and the Java client (PR #62, `test/integration/compression.rb`, 12 tests, 4 per codec,
    Kafka 4.0.0; 12 passed with 51 assertions locally, and the integration, examples, security and restart jobs were
    green in the PR's CI dispatch): (1) our producer (`compression: codec`) writes 40 records of 1 KB, five of 64 KB, an
    empty and a 1-byte value, `kafka-console-consumer.sh` reads back identical values, `kafka-dump-log.sh` reports the
    codec for every batch and `RecordBatch.decode_all` on the segment gives the same values; (2) our producer writes one
    batch of about 600 KB with compressible and random values, which the Java console consumer reads back (dump-log shows
    a batch above 100 KB); (3) `kafka-console-producer.sh --compression-codec <codec>` (Java client, 700 records of 1 KB,
    one large batch) is read by our consumer with identical values and contiguous offsets, which covers snappy with Xerial
    framing, lz4 as the Java client frames it and zstd as zstd-jni writes it (frames with no declared content size);
    (4) `kafka-producer-perf-test.sh` with `compression.type=<codec>` (400 random 1000-byte records, large batches) is
    decoded by our decoder with the stored codec checked by dump-log. Nothing was incompatible, so no new fixture was
    added. On main the same file also ran in the Kafka 3.9.2 job and passed (B-43).
  - NOT verified: no payload captured from a real Kafka segment was added as a fixture for snappy, lz4 or zstd (the
    fixtures under `test/fixtures/` are `kafka-4.0.0-plain.log` and `kafka-4.0.0-gzip.log` only), so no byte-level
    regression test of a Java-written batch exists in the unit suite; the earlier hand-built blobs were still written by
    the same author as the codec. Peak memory on very large batches was not measured. A Kafka 3.x run exists only through
    the CI matrix (B-43).
- **Repro:** `bundle exec sus test/async/kafka/compression_codecs.rb`; against a broker,
  `KAFKA_CONTAINER=... bundle exec sus test/integration/compression.rb` (`docs/TESTING.md`).

### B-45. Default `group.version` for KIP-848 on 4.0 brokers

- **Status:** UNVERIFIED
- **What:** Not looked up; moot until B-18 is picked up. The broker settings observed on the examples broker include
  `group.coordinator.rebalance.protocols=classic,consumer` (INVESTIGATIONS section 3).
- **Evidence:** none in the tree.
- **Origin:** PLAN section 7.
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-46. Research sources not read in full

- **Status:** UNVERIFIED
- **What:** The design notes in `PLAN.md` draw on franz-go, kafkajs and platformatic/kafka. The kafkajs consumer and the
  transaction code of those clients were not read in full; the research findings are from public source and docs, not
  checkable from this repository.
- **Evidence:** `docs/dev/PLAN.md` section "Unverified".
- **Origin:** PLAN section 7.
- **Known / not known:** n/a.
- **Repro:** n/a.

### B-47. A SASL re-authentication ordering test failed once in CI

- **Status:** DONE (PR #54: test and fake timing, no client change)
- **What:** In the CI run of PR #40 (head `e6a8280`, Ruby 3.4) the test "keeps arrival order for requests that arrive
  while the replay is running" (`test/async/kafka/security_reauth.rb:189`) errored with
  `Async::Kafka::ConnectionClosedError: 127.0.0.1:<port> closed the connection before a response frame`
  (`connection.rb:394`, `read_frame`, from `read_loop`). The re-run passed, and the test passed 5 of 5 times locally on
  the same code. The PR changed nothing in `connection.rb` or the security code. The failure came while five PRs ran
  their suites at the same time; the cause (a slow runner in the fake SASL server or the test, or a real race in the
  replay path of B-35) was not found.
- **Evidence:** the CI log of that run only; `test/async/kafka/security_reauth.rb:189`, `connection.rb:394`.
- **Origin:** PR #40 CI, 2026-11-30.
- **Known / not known:** Known: one failure in CI, reproduced only with injected reactor stalls (see Resolution). The text above describes the state before PR #54.
  A second flaky test seen in the same hour, `test/async/kafka/group_basic.rb:49` (a fixed `sleep 0.2` before reading
  the recorded OffsetFetch request; failed on Ruby 3.3 for PR #38 and on 3.4 for PR #41), was fixed in PR #41 by waiting
  for the requests.
- **Repro:** none; `bundle exec sus test/async/kafka/security_reauth.rb` repeatedly, ideally under CPU load.
- **Resolution (PR #54):** the cause was in the test and the fake, not in the client. `FakeSasl` judges expiry when it
  *processes* a request, on the reactor it shares with the client, so a stalled reactor (loaded runner, GC, GVL
  contention) let a request the client wrote before the session ended be processed after `expires_at`: the fake
  disconnected and the client's read loop raised `ConnectionClosedError ... closed the connection before a response frame`
  (`connection.rb`, `read_frame`). The client gates requests correctly (`begin_reauth_if_due`, drain, replay). Two tests
  were fixed in `test/async/kafka/security_reauth.rb` (and `fake_sasl.rb`):
  - "keeps arrival order for requests that arrive while the replay is running" (was `:189`): its broker is now created
    with `enforce: false` (its purpose, arrival order over at least two re-authentications, is unchanged; enforcement
    stays covered elsewhere). Evidence: 60 runs under natural load, 0 failures (it did not reproduce without injected
    stalls); with a thread holding the GVL in 200 ms bursts 1 of 100 and 2 of 240 runs failed before, the fake having
    refused a Metadata request 3.8 and 4.4 ms past expiry, and 0 of 240 after.
  - "re-authenticates before the session the last authentication started expires" (was `:306`, now about `:309`): same
    signature under 80 ms stalls (11 of 72 runs failed before). Expiry stays enforced. Causes: four sequential 300 ms
    parked requests left only about 100 ms of margin, and the precondition `reauthenticating?` was polled in a window of
    about 50 ms. Now the broker holds the slow request on a condition until the 40 parked requests are in line, the parked
    requests are 40 x 50 ms, and `FakeSasl` has `expiry_grace_ms` (default 0, a scheduling tolerance; this test uses 200).
    Evidence: 0 of 72 failures at 80 ms and at 200 ms stalls after the change; the first attempt (grace alone, same shape)
    still failed 14 of 72, so the shape, not the grace, was the problem. A mutation check (replacing
    `@gate.replay {reauth_due?}` with `{false}` in `connection.rb`) makes the test fail, so it still catches a late
    re-authentication; with 20 parked requests the mutant was not caught, hence 40.
  of the same kind.
- **Update (PR #68, merged):** a third test with the same signature, "re-authenticates on the same
  connection before the lifetime ends, across several lifetimes" (`test/async/kafka/security_reauth.rb:42`), failed in
  the unit jobs of PR #62's CI dispatch (run 46348466704). `FakeSasl` judges expiry when it processes a request, on the
  reactor it shares with the client, and the test left a 37 ms margin (figure from the PR text). The PR gives
  `reauth_broker` an `expiry_grace_ms:` and this test 200 ms (the loop runs 1.1 s, so a client that never
  re-authenticates is still cut off). Measurement in the PR with a reactor-stall harness (`Fiber.blocking { sleep }`
  bursts): 80 ms stalls every 170 ms, 15 runs: 3 of 15 failed before, 0 of 15 after; with 200 ms stalls every 170 ms both
  fail 15 of 15 (beyond what the grace is meant to absorb). Test change only.

### B-48. A second Metadata round when the fetcher's "no leader yet" mark races the tracker's first round

- **Status:** DONE (unreleased, PR #65; was a KNOWN LIMIT found while fixing flaky tests in PR #53)
- **Update (PR #65):** `MetadataTracker#refreshing_topic?(topic)` is true while a round covering the topic is in flight;
  `Fetcher#ask_for_metadata` drops the topics such a round already covers and calls `stale!` only for the rest. The
  round's data is newer than the snapshot `route` just read; if it still shows no leader, the next `route` pass asks
  again after the backoff, so "leader unknown after a completed round, refresh again" is kept. The test "fetches each
  partition from its own leader" (`test/async/kafka/consumer_errors.rb`) is back to exactly one Metadata request (PR #53
  had relaxed it to at most two). Measurement: 0 of 40 failing runs of `consumer_errors.rb` on a heavily loaded machine
  (load average 60 to 70); the planned 300-iteration before and after loop was stopped because it saturated the
  machine, so there is no exact "before" count from that branch (PR #53 measured 14 of 300 with two requests under 8 busy
  processes). The text below is the state before the fix.
- **What:** When a `Consumer::Fetcher` starts watching a topic, the tracker starts its first Metadata round, and the
  fetcher's own "no leader yet" mark (`@tracker.stale!([topic])`, without `sent_at`, which always marks) can land while
  that round is in flight. The tracker then runs a second round for the same topic. Both requests name the topic, never
  single partitions, so the cost is one extra Metadata request per topic start, and only when the two race.
- **Evidence:** `consumer/fetcher.rb` (`@tracker.watch` in the watch bookkeeping, `@tracker.stale!` in the routing path),
  `cluster/metadata_tracker.rb`; the test that exposed it is "fetches each partition from its own leader" in
  `test/async/kafka/consumer_errors.rb` (near line 210), which asserted exactly one Metadata request. PR #53's
  measurement: 14 of 300 iterations under CPU load (8 busy processes) had 2 requests, always `["t"]`, never per
  partition. The test now asserts that every request names exactly `["t"]` and that there are at most 2.
- **Origin:** PR #53 body, 2026-11-30.
- **Known / not known:** Known: the mechanism as the PR describes it, and that the count never exceeded 2 in the
  measurement. Not known: whether the same race costs more on a consumer with many topics (not measured), and whether the
  mark could skip the second round (a fix was not tried; PR #65 did it). UNVERIFIED by this audit: read from the PR text, the code was
  not re-run.
- **Repro:** `bundle exec sus test/async/kafka/consumer_errors.rb` under CPU load (8 or more busy `ruby -e 'loop{}'`
  processes), before PR #53's assertion change (the merged test now tolerates the second request).

### B-49. Producer retries reach the old leader while a metadata round is in flight

- **Status:** DONE (unreleased, PR #60; was a KNOWN LIMIT found while fixing two flaky tests in PR #56)
- **Update (PR #60):** a batch that failed with a stale-leader code (`STALE_METADATA_CODES`) is no longer resent to the
  old leader after `retry_backoff` while the round it asked for is in flight. `Sender#retry_or_fail(refresh: true)` takes
  the epoch that `MetadataTracker#stale!` returns and holds the batch (`Accumulator#hold`, `Batch#await_epoch`);
  `Accumulator#sendable` returns nothing while a partition's head is held, so ordering, `max_in_flight` and idempotent
  sequences are unchanged. `Dispatcher#schedule` calls `release_held(completed_epoch)` right after routing, so a released
  batch goes to the new leader; a failed round releases its topics, which retry and spend `retries` as before.
  `delivery_timeout` still expires held batches. A connection failure refreshes but does not hold (`connection_failed`
  passes no `refresh: true`). The test "refreshes metadata exactly once for many concurrent NOT_LEADER failures..." is back
  on the default `retry_backoff` (0.01) with the Metadata response delayed 300 ms on both fake brokers: exactly 1 Metadata
  request and at most 3 stale Produce calls on the old leader (PR #56 measured 45). New tests: holding with `retries: 2`
  through a 300 ms round, release after a failed round. Not measured: a real broker after a leader change. Together with
  the leader hints of B-14 a hinted `NOT_LEADER_OR_FOLLOWER` needs no round at all. The text below is the state before
  the fix.
- **What:** After a `NOT_LEADER_OR_FOLLOWER`, the producer asks for a metadata round and retries the batch after
  `retry_backoff`. The retry does not wait for that round: when the backoff is shorter than the round, the batch goes to
  the old leader again, fails again, and spends another of its `retries`. A failure sent after the round began rightly
  asks for one more round (`MetadataTracker#stale!` with `sent_at`), so a slow round can also cost a second Metadata
  request. PR #56 saw 45 failed Produce calls during a Metadata round delayed to 300 ms on the fake brokers.
- **Evidence:** `producer/sender.rb` (`STALE_METADATA_CODES`, `handle_partition`, `retry_or_fail`),
  `cluster/metadata_tracker.rb` (`stale!`, `sent_at`); the test "refreshes metadata exactly once for many concurrent
  NOT_LEADER failures and then follows the new leaders" in `test/async/kafka/producer_delivery.rb`, which failed once in
  CI (main run 46334793983, Ruby 3.3: 2 Metadata requests instead of 1) and now uses `retry_backoff: 0.5` so the round
  finishes before the retries. PR #56 measurement with a delayed Metadata response: retry_backoff 0.01 gave 2 requests
  (50 ms and 300 ms rounds), 0.5 gave 1.
- **Origin:** PR #56 body, 2026-11-30.
- **Known / not known:** Known: the mechanism and the measurement above, on the fake brokers only. Not known: the cost
  against a real broker after a leader change (not measured); whether holding a partition's retries until its round
  finishes (as the Java client's metadata wait does in effect) would be better (done in PR #60, measured on the fake
  brokers only). The same PR also fixed the
  integration test "shares one Metadata request between concurrent refreshes" (`test/integration/broker.rb`), which
  failed intermittently on `integration (3.4)`: a forced refresh that arrives after the previous round finished
  legitimately starts a new one, and the reactor could finish round 1 between the test's own spawns; the test now holds
  the Metadata request until all ten callers have entered `refresh_metadata!`. That was a test race, not a client
  defect, so it has no entry of its own.
- **Repro:** delay the Metadata response of the fake brokers (for example by 300 ms) and run the producer_delivery test
  above with the default test `retry_backoff` (0.01 s).
