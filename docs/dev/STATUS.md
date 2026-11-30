# Status

The current state of `async-kafka`: what exists, what does not, where things live and how to run them. Facts only;
open work is in [`BACKLOG.md`](BACKLOG.md), detailed findings in [`INVESTIGATIONS.md`](INVESTIGATIONS.md), design in
[`PLAN.md`](PLAN.md). Code references are relative to the repository root; lines move, so the file and symbol names are the stable part.
As of version 0.3.0 (prepared, not published), `main` at `6e1b0d0` (the merge of PR #103; the robustness round is PRs #35 and #96 to #103, after round 4, PRs #82 to #91).

## 1. Release state

- `Async::Kafka::VERSION` is `0.3.0` (`lib/async/kafka/version.rb`). **0.3.0 is prepared, not published.** 0.0.1, 0.1.0 and
  0.2.0 were never published either, so 0.3.0 is meant to be the first release.
- `CHANGELOG.md` has the section "0.3.0 (release date to be set when published)" and, above it, an "Unreleased" section
  with the changes made after 0.3.0 was prepared (round 4: PRs #82 to #91; the robustness round: PRs #35 and #96 to
  #103), including a list of behaviour changes on upgrade. There is no git tag and RubyGems has no `async-kafka` (checked 2026-11-30): nothing was ever pushed.
- `async-kafka.gemspec`: Ruby `>= 3.3`, one runtime dependency (`async ~> 2.46`), development dependencies `rake` and
  `sus`, `rubygems_mfa_required`. The gem ships `lib/**`, `README.md`, `CHANGELOG.md`, `LICENSE`, `NOTICE` and
  `LICENSES/Apache-2.0.txt` (not `docs/`, `examples/` or `test/`).
- `async-runner` is an optional integration (`lib/async/kafka/runner.rb`). Version 0.2.0 of it (with `job_id`) is not
  on RubyGems: `gems.rb` takes it from `github: "webgago/async-runner"` or from a local path (see section 4).
- Size: 188 files under `lib/` (generated message classes included), 159 under `test/` (fixtures included), 14 guides
  under `docs/` (`find -type f` at `6e1b0d0`).

## 2. What is built

Paths are under `lib/async/kafka/` unless they start elsewhere.

| Area | What exists | Where |
|---|---|---|
| Protocol | Codecs generated from the Kafka 4.0.0 message JSON for 40 APIs (Produce, Fetch, ListOffsets, Metadata, OffsetCommit, OffsetFetch, FindCoordinator, JoinGroup, Heartbeat, LeaveGroup, SyncGroup, DescribeGroups, ListGroups, SaslHandshake, ApiVersions, CreateTopics, DeleteTopics, InitProducerId, OffsetsForLeaderEpoch (23, PR #63), DescribeConfigs, SaslAuthenticate, CreatePartitions, DeleteGroups, IncrementalAlterConfigs, OffsetDelete (47, PR #58), AddPartitionsToTxn (24), AddOffsetsToTxn (25), EndTxn (26), TxnOffsetCommit (28; PR #76), ConsumerGroupHeartbeat (68) and ConsumerGroupDescribe (69; PR #77), and since round 4 DescribeCluster (60), DescribeAcls, CreateAcls and DeleteAcls (29 to 31), DeleteRecords (21) and the four delegation-token APIs (38 to 41); LeaveGroup is negotiated up to v5 since PR #46, OffsetCommit and OffsetFetch up to v9 for every consumer since PR #77, Fetch up to v13 (topic ids, PR #83), Produce up to v12 (v12 only for transaction protocol v2), the transaction APIs up to 3/4/5/5 with the v1 limits applied when transaction protocol v1 runs, ConsumerGroupHeartbeat and ConsumerGroupDescribe up to v1) and the two consumer-protocol blobs; header quirks and golden-byte tests; per-broker version choice `min(client preferred max, broker max)` | `protocol/`, `protocol/codegen/apis.rb`, `versions.rb` (`PREFERRED_MAX`) |
| Record batches | RecordBatch v2 (build, decode, control batches), CRC-32C (pure Ruby slice-by-8, native `digest-crc` picked up when installed, `ASYNC_KAFKA_PURE_CRC32C` forces pure Ruby), gzip built in (every concatenated member is decoded and a corrupt trailing member raises `DecodeError`, PR #90), optional snappy / lz4 / zstd codecs (need the `snappy`, `extlz4` or `zstd-ruby` gem; checked against a real broker and the Java tools since PR #62; B-07, B-44), plug-in registry for other codecs, per-consumer registry through `Consumer.new(compression_registry:)` (B-08, unreleased) | `record_batch.rb`, `record_batch/crc32c.rb`, `record_batch/compression.rb` |
| Connection | Pipelined requests (`max_in_flight`), one reader fiber and writes serialised by a mutex, per-request deadlines, ApiVersions with the v0 fallback, pool keyed by node and purpose (`normal`, `fetch`, `produce`, `group`), TLS, SASL PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 / OAUTHBEARER (SCRAM optionally with SASLprep, `sasl: {saslprep: true}`, default off, B-32; OAUTHBEARER takes a `token:` callable or the built-in `Security::OAuth::ClientCredentials` provider, with `authzid:`, B-33, PR #74), in-place re-authentication (KIP-368) through `Connection::ReauthGate`; TLS certificate reload (`ssl: {reload_interval:}`, default 10 s, file mtime/size/inode checked before a new connection; a callable `ssl_context:`) and SCRAM with delegation tokens (`sasl: {tokenauth: true}`), B-34, PR #82; a close before the first response frame is a retriable `ConnectionClosedError` (Admin retries it too) and `SecurityProtocolMismatchError` (`retriable?` false) is raised only on evidence: a TLS record read by a plaintext client, a TLS handshake answered by a non-TLS peer, or a successful probe of the other protocol at the second early close in a row to one address (then at every tenth), tracked by `Connection::EarlyCloseTracker` (one per `Cluster`, reader `Cluster#early_closes`), PR #101; `Security::Sasl::Token` is masked in YAML and JSON (`encode_with`, `as_json`; Ruby 4.0's Psych dumps `Data` members), PR #35 | `connection.rb` (`EarlyCloseTracker`, `early_close`), `connection/reauth_gate.rb`, `connection_pool.rb`, `security.rb`, `security/` (`tls.rb`, `sasl.rb`) |
| Cluster | Metadata cache with per-topic freshness; `Cluster::MetadataTracker` (one coalescing refresher, epochs, backoff); a Metadata answer never takes the cache back to an older leader epoch (`ClusterMetadata#without_epoch_regressions`, B-17, PR #71); the one-flight primitive `SingleFlight` | `cluster.rb`, `cluster/metadata_tracker.rb`, `single_flight.rb` |
| Producer | Bounded accumulator with linger, Java-compatible Murmur2 partitioner plus sticky partitioning for keyless records, with adaptive partitioning on by default (`partitioner_adaptive_partitioning`, `partitioner_availability_timeout`, `partitioner_ignore_keys`; the queue is measured in batches, as in Java, B-14, PR #85), idempotence by default (producer id, per-partition sequences, reset on sequence errors; an OUT_OF_ORDER_SEQUENCE_NUMBER the batch cannot be explained by an earlier unacknowledged one bumps the producer epoch (KIP-360) with a fallback to a new id, B-10, PR #72), transactions (`transactional_id:`, `init_transactions`, `begin_transaction`, `commit_transaction`, `abort_transaction`, `transaction { }`, `send_offsets_to_transaction`; transaction protocol v1 and, when the broker's finalized `transaction.version` is 2 or more (Kafka 4.0's default), v2 (KIP-890 part 2), chosen once at `init_transactions`, B-12, PRs #76 and #86), `acks` 0/1/all, retries bounded by `delivery_timeout`, one sender fiber per leader (retired when the broker leads nothing and has nothing in flight), batch splitting on the client when a compressed batch exceeds the limit and after a broker's MESSAGE_TOO_LARGE (B-13, B-15 resolved), a batch that failed with a stale-leader code is held until the metadata round it asked for is done (B-49, PR #60) and a Produce v10+ `NOT_LEADER_OR_FOLLOWER` leader hint (KIP-951) updates the cached leader without a round (B-14), delivery handles, bounded callback queue, `produce_many`, serializers | `producer.rb`, `producer/` (`Config`, `RecordInput`, `Lifecycle`, `Dispatcher`, `Sender`, `Idempotence`, `Transaction`, `Accumulator`, `Batch`, `TimerHeap`, `delivery.rb`), `partitioner.rb`, `group_metadata.rb` |
| Consumer | Manual assignment and classic consumer groups: Range, RoundRobin, Sticky and CooperativeSticky assignors (`partition_assignors: [:sticky]` or `[:cooperative_sticky]`, B-19; a group whose assignors are all cooperative rebalances incrementally, KIP-429, PR #73; Range and Sticky are rack-aware, KIP-881 style, B-20), the opt-in next-generation group protocol (`group_protocol: :consumer`, `group_remote_assignor:`, KIP-848, experimental, with broker-side regex subscriptions for patterns that cannot match names starting with `_`, `consumer.rebalance` events and ConsumerGroupDescribe in `Admin`, B-18, PRs #77 and #87), pattern subscriptions (Regexp in `subscribe`, B-21), follower fetching (`client_rack`, B-03), KIP-320 log truncation detection (`last_fetched_epoch`, `diverging_epoch`, OffsetsForLeaderEpoch validation, `LogTruncationError`, B-02), incremental fetch sessions (KIP-227, `fetch_sessions`, default true; `consumer/fetch_session.rb`, B-01, PR #89), Fetch v13 topic ids with a fallback to names for brokers below v13 or metadata without ids (B-04, PR #83), the `current_leader` hints of Fetch answers (`leader_hinted?`, B-14, PR #85), a second Fetch connection per broker so a newly ready partition does not wait for a long poll (B-05; a consumer holds up to two `:fetch` connections per broker it fetches from), LeaveGroup reasons (`close(reason:)`, `unsubscribe(reason:)`, B-29), static membership, heartbeat fiber, auto and manual commits, `read_committed`, `offsets_for_times`, lag (`lag`, `total_lag`, `fetched_lag`, B-06), `group_metadata` for `send_offsets_to_transaction`, pause/resume, seek, per-partition state with tokens against late responses | `consumer.rb`, `consumer/` (`Fetcher`, `BrokerFetcher`, `FetchSession`, `Positions`, `PartitionBuffer`, `FetchParser`, `Offsets`, `Config`, `assignors.rb`), `consumer/group/` (`Coordinator`, `Committer`, `Heartbeat`, `Member`, `ConsumerProtocolMember`, `TopicWatch`, `CommitHandle`, `Settings`); stale-leader handling: UNKNOWN_LEADER_EPOCH is retried on the same leader, a newer epoch naming another leader unroutes a partition (B-17) |
| Processing | `Async::Kafka.consume` / `Processor`: handler per message, `commit:` `:batch` (default) or `:message`, `ordering:` `:partition` (default), `:key` or `:none`, backpressure, `on_error:`, graceful stop, stats | `processor.rb`, `processing/` |
| Signal teardown | Under Ruby's default SIGTERM, SIGHUP and SIGINT, with no `trap`, in a reactor that holds a client: `Producer.open`, `Producer.new` with `close` in an `ensure` and a producer never closed deliver every accepted record (bounded by `delivery_timeout`); a consumer commits and sends LeaveGroup (a never-closed plain `Consumer` too); `Async::Kafka.consume` drains, commits, leaves and re-raises the `SignalException` (a Ctrl-C of a `consume` that started its own reactor returns nil); `Admin` closes its connections. The `SignalException` is re-raised after the graceful phase (exit status unchanged), a second signal ends the process at once, a reactor without a client is untouched. Mechanism: the first client in a reactor extends that scheduler with a `scheduler_close` hook and a `cancel` override and starts one guard task; the hook is installed only after a once-per-class compatibility check of `Async::Scheduler` (a failed check logs one warning and disables it); `Connection#owner_task` parents reader fibers to a live task. Not covered: `exit`/`SystemExit`. PR #103; B-54, B-55 | `teardown.rb`, `connection.rb` (`owner_task`), `test/async/kafka/signal_teardown.rb`, `test/integration/process_kills.rb` |
| Robustness suites | Real-broker suites that disturb the clients and assert exact outcomes, none of which found a client bug apart from the two fixed by PRs #101 and #103: process kills and signals in child processes (PR #98: SIGKILL of an idempotent producer gives every acknowledged record exactly once, idempotence does not span process restarts; SIGKILL of a transactional producer mid-transaction or mid-commit is aborted by the next process within a second and `read_committed` sees only whole transactions; consume-transform-produce is exactly once; SIGTERM to group members hands the partitions over in under a second) and `docker kill` of the group coordinator during a rebalance and during commits (converges in about 10 s); chaos on the three-broker cluster (PR #99: `docker pause` of a leader for 25 s and 2 s, rolling restart, full outage for 20 s, a broker on a new IP with the client in a container on the compose network, for the classic and the KIP-848 consumer; measured stalls in `docs/TESTING.md`); network faults through Toxiproxy 2.13.0 (PR #100: latency, latency above the request timeout, stalls and slices as TCP shows loss, slow close, 64 KB/s, cuts mid-frame, RST storms, black hole, half-open, proxy down 15 s); a leak soak (PR #97: nightly, 30 minutes, heap, fds, connections and live tasks flat, see B-53). Gaps: B-56 | `test/integration/process_kills.rb`, `test/integration/cluster/` (`group_coordinator_kill.rb`, `chaos_*.rb`), `test/integration/network/`, `soak/` (`run.rb`, `analysis.rb`), `test/soak_analysis.rb` |
| Testing helpers | `require "async/kafka/testing"` (not loaded by `require "async/kafka"`, experimental): `Testing::Consumer`, an in-memory stand-in for what `Processor` calls on its consumer (push, rebalances, commits, pause), and `Testing::Producer`, which records produced records; `Processor.new(..., consumer:)` accepts such a double (B-24, PR #61). The in-process fake broker is not shipped | `testing.rb`, `testing/consumer.rb`, `testing/producer.rb`, `processor.rb` (`PROCESSOR_CONSUMER_API`) |
| Instrumentation | `instrumentation:` option of `Producer`, `Consumer`, `Processor`, `Admin` and `Cluster` (anything with `call(event, payload)` or `instrument(event, payload)`, default nil, nothing built without it), events named `<area>.<event>.async_kafka` for requests, connections, producer batches, deliveries and retries, consumer fetch, poll, commit, rebalance and lag, processor handler and queue; opt-in `Async::Kafka::Metrics` (counters, gauges, histograms, `#snapshot`). The KIP-848 member emits `consumer.rebalance` too since PR #87 (B-06, PR #75) | `instrumentation.rb`, `metrics.rb`, `runtime.rb`, `docs/metrics.md` |
| async-runner | `consume` helper in the runner DSL, `kafka_defaults`, `ASYNC_KAFKA_COMMIT` | `runner.rb` |
| Admin | `create_topic`, `topics`, `delete_topic`, `list_groups`, `describe_group`, `delete_group`, `describe_configs` (read-only), `create_partitions`, `alter_configs` (SET, DELETE, `append:`, `subtract:`), `list_group_offsets`, `alter_group_offsets`, `reset_group_offsets`, `delete_group_offsets` (OffsetFetch, OffsetCommit, OffsetDelete), `describe_cluster`, `describe_acls`, `create_acls`, `delete_acls`, `delete_records`, `remove_group_members` (PR #91) and `create_delegation_token`, `renew_delegation_token`, `expire_delegation_token`, `describe_delegation_tokens` (PR #82; B-37, B-34); `describe_group` also answers for consumer-protocol groups (ConsumerGroupDescribe); every call has a retry budget (`api_timeout`, default 60 s, per-call `timeout:`): retriable errors and connection failures are retried, an exhausted budget raises `Deadline::Exceeded` (a `ConnectionError`) with the last error as its `cause`, and `create_topic`, `delete_topic`, `create_partitions`, `delete_group`, `remove_group_members` and an appending `alter_configs` are not repeated after a request that may have been applied (B-51, PR #84); built on `ClientLifecycle#setup_cluster!` with its own `OPTIONS` schema (listed in `docs/OPTIONS.md`) and the `KAFKA_BOOTSTRAP_SERVERS` default; group calls go to the coordinator found with `Consumer::Group::Coordinator`, `list_groups` asks every broker. See B-37 for what is missing | `admin.rb` (`OPTIONS`, `retrying`, `with_controller`, `with_group_coordinator`, the methods above), `admin/acl.rb`, `admin/delegation_tokens.rb` |
| Shared infrastructure | `Runtime` (logger, clock, random), `ClientLifecycle` (setup, owner watch, close-once), `OwnerWatch`, `Options` and `Validate` (schemas, "did you mean"), `Retry` (`Backoff`, `until_deadline`), `Waiting`, `Wakeup`, `Deadline`, typed public API (`TopicPartition`, `ConsumerRecord`), one error hierarchy under `Async::Kafka::Error` with `transient?` | `runtime.rb`, `client_lifecycle.rb`, `owner_watch.rb`, `options.rb`, `validate.rb`, `retry.rb`, `error.rb`, `errors.rb` |

## 3. What is not built

Each line is a gap that is also a backlog entry; the ids point to `BACKLOG.md`.

| Not built | Evidence | Backlog |
|---|---|---|
| KIP-848 beyond what exists: client-side assignors with the new protocol (only the broker's `uniform` and `range`), upgrade or downgrade of a live group between protocols, mixed groups, the LeaveGroup reason (only logged); the default group protocol stays classic | `consumer/group/consumer_protocol_member.rb`, `consumer/config.rb` (`group_protocol`) | B-18 |
| Transaction protocol re-check per transaction (the protocol, v1 or v2, is chosen once at `init_transactions`; Java checks every transaction); the abort path of a transaction-coordinator failover on a real cluster was not seen | `producer/transaction.rb` (`protocol_v2?`), `test/integration/cluster/transaction_coordinator_failover.rb` | B-12 |
| GSSAPI/Kerberos (refused with a message); OAuth grants other than client credentials (the provider is `Security::OAuth::ClientCredentials`; a TLS token endpoint was not tested) | `security/sasl.rb`, `security/oauth/client_credentials.rb` | B-31, B-33 |
| Admin: no partition reassignment, log-dir description or legacy `AlterConfigs`; removing a static member by instance id on a KIP-848 group and the de-duplication of APPEND on brokers older than 4.0 are unverified; `describe_group`, `list_groups` and `delete_group` were not run against a real broker | `admin.rb`, `protocol/codegen/apis.rb` | B-37 |
| Produce topic ids (Produce v13, Kafka 4.1; Produce stays at v12 because the generated schemas end there); KIP-320 uses no committed leader epoch (a position restored from a commit is validated only after its first fetched batch); `node_endpoints` of a Fetch answer need Fetch v16+ (Fetch is capped at 13); no real broker was seen sending `current_leader` in a Produce or Fetch answer (Fetch sessions, Fetch v13 topic ids, follower fetching, KIP-320 detection, the second fetch connection and client instrumentation exist, B-01, B-04, B-03, B-02, B-05, B-06) | `versions.rb` (`PREFERRED_MAX`), `consumer/group/committer.rb` (`committed_leader_epoch: -1`), `consumer/fetcher.rb` | B-04, B-02, B-14 |
| Proof against a real broker that the leader hint (Produce or Fetch) is sent and spares a Metadata round; adaptive partitioning is built (default on) but was not measured on a skewed real cluster | `producer/sender.rb`, `consumer/fetcher.rb` (`leader_hinted?`), `partitioner.rb` | B-14 |
| A producer retry hold after a connection loss (only stale-leader codes hold, B-49; measured: `docker stop` gives 0 dials and 0 Produce requests to the dead leader, `docker kill` 10 to 12 refused dials over about 10 s and 0 Produce written, and holding would not help while the controller lists the dead leader, about 9 s) | `producer/sender.rb` (`connection_failed`) | B-50 |
| Per-broker TLS or SASL overrides, TLS session-resumption tuning; certificate reload and delegation tokens exist (PR #82) but rotation against a real broker and CA was not run | `docs/SECURITY.md` ("Not supported"), `security/` | B-34 |
| Kafka 3.0 to 3.8: the CI integration matrix runs 4.0.0, 3.9.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0 (the KIP-848 test skips itself on 3.9.2); the codegen and the unit suite use 4.0.0 only | `.github/workflows/test.yaml`, `docker-compose.yml`, `protocol/codegen/apis.rb` | B-43 |
| Three tests that failed in CI and passed on rerun, cause unknown: `runtime.rb:159` ("bounds Consumer#close: a clock that is past the deadline ...", failing at line 178; runs 46425732584 and 46489238775), `producer.rb:273` ("groups the batches of all partitions of one broker into one request"; run 46476277293, not the first time) and `group_commit.rb:190` (run 46432956366). The re-authentication clients flake was explained and fixed in the test by PR #102 | `test/async/kafka/runtime.rb`, `test/async/kafka/producer.rb`, `test/async/kafka/group_commit.rb` | B-52 |
| Nothing real-broker on Ruby 4.0 (the unit tests run on 4.0.10, the integration, security, restart, cluster, chaos, network and soak jobs on 3.3 or 3.4 only); real packet loss and reordering, TLS or SASL through the fault proxy, several brokers behind it, a transactional producer under network faults, KIP-848 under network faults, DNS failures | `.github/workflows/test.yaml`, `docs/TESTING.md` | B-56 |
| A soak longer than about 30 minutes: RSS steps at broker restarts (51.6 to 72.0 MB in a 10-minute run on `main`, inside the check's slack), plateau or slow growth not established | `soak/run.rb`, `.github/workflows/soak.yaml` | B-53 |
| A producer `close_timeout` (a close flushes until `delivery_timeout`, 120 s by default, which must stay below the pod's termination grace period); a hook that does not depend on `Async::Scheduler` internals (`async ~> 2.46`; on an incompatible async the graceful SIGTERM shutdown is off with one warning) | `producer/config.rb`, `teardown.rb` (`incompatibility`) | B-55, B-54 |

## 4. Repository and documentation layout

```text
lib/async/kafka/        the gem (protocol/messages/ and errors/codes.rb are generated)
test/async/kafka/       unit tests (sus), incl. the in-process fake broker, fake SASL server and fake group coordinator
test/integration/       tests against a real broker (inert unless KAFKA_BOOTSTRAP is set); security/ has the TLS/SASL broker scripts,
                        cluster/ the multi-broker and chaos tests, network/ the Toxiproxy fault tests
soak/                   the leak soak (run.rb, analysis.rb; not part of `sus`); .github/workflows/soak.yaml runs it
test/fixtures/          golden encodings and segments written by a real Kafka 4.0.0
tasks/                  rake tasks: docs.rake, kafka_errors.rake, kafka_schemas.rake
examples/               eight numbered scripts, consume.rb, consume_standalone.rb, support.rb, its own docker-compose.yml
docs/                   user guides (below)
docs/dev/               this knowledge base (README.md is the index)
config/sus.rb           sets CONSOLE_LEVEL=fatal unless given
docker-compose.yml      the integration-test broker (section 5)
```

- **Guides** in `docs/`: `getting-started.md`, `producer.md`, `consumer.md`, `consumer-groups.md`, `processing.md`,
  `admin.md`, `runner.md`, `errors.md`, `metrics.md`, `SECURITY.md`, `PERFORMANCE.md`, `INTERNALS.md`, `TESTING.md`, `OPTIONS.md`.
  `README.md` is a short entry point that links them.
- **`docs/OPTIONS.md` is generated** from the option schemas in the code (`Options::Schema` in `options.rb`, rendered by
  `options_reference.rb`): regenerate it with `bundle exec rake docs:options` (`tasks/docs.rake`). A test compares the
  checked-in file with the generator output (`test/async/kafka/options.rb`), so adding or changing an option
  without regenerating fails the unit tests. Edit the schema (the `doc:` and `java:` strings), never the file.
- **Code generators.** `rake kafka:schemas:fetch kafka:schemas:generate` downloads the message definitions of
  `KAFKA_TAG` (default 4.0.0) into `tmp/kafka-schemas/` and writes `lib/async/kafka/protocol/messages/`; the API list
  is `protocol/codegen/apis.rb`. `rake kafka:errors:fetch kafka:errors:generate` does the same for
  `lib/async/kafka/errors/codes.rb` from Kafka's `Errors.java`. Generated files say which Kafka file they come from.
- **Licensing.** The code is MIT (`LICENSE`). The generated codecs and the error table derive from Apache Kafka
  (Apache-2.0); every generated file states its source, `NOTICE` explains it and `LICENSES/Apache-2.0.txt` is shipped
  in the gem.

## 5. Running things

Dependencies are declared in `gems.rb` (there is no `Gemfile`), the tests use `sus` (not rspec or minitest), the
main Ruby is the one in `.ruby-version` (3.4.7); CI runs the unit tests on 3.3, 3.4 and 4.0.10 and the integration jobs on 3.3 and 3.4. `ruby -w -Ilib -e 'require "async/kafka"'`
prints nothing.

### Unit tests

```sh
bundle exec sus          # or: bundle exec rake test; no network, no Docker
```

They use an in-process fake broker, a TLS listener with certificates made at test time and a SASL server with its own
SCRAM implementation. `sus` loads `test/**/*.rb` by default, so `docs/dev/repro/` and `examples/` are never picked up.
Timing-sensitive tests exist (fake broker with delays); running a suite next to other CPU-heavy work can slow them.
`sus` needs a UTF-8 locale: without one it crashes while loading test files, so on a machine whose locale is not
UTF-8 run `LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8 bundle exec sus` (CI sets `LANG=C.UTF-8` for the integration job).

### The runner group

`gems.rb` defines an optional bundler group `runner` with `async-runner`: from a local path when
`ASYNC_RUNNER_PATH` is set, otherwise from GitHub. Without the group, `bundle exec` still has to resolve the
Gemfile: in an environment where the GitHub source is not checked out, point `ASYNC_RUNNER_PATH` at a local checkout
(`ASYNC_RUNNER_PATH=/path/to/async-runner bundle exec sus`), or run `bundle config set --local with runner` / set
`BUNDLE_WITH=runner` to install it. `test/async/kafka/runner_integration.rb` rescues the `LoadError` of
`async/runner/job`, so the runner tests do not run when the library cannot be loaded (the total then drops: compare
counts against a run with the group). CI's integration job sets `BUNDLE_WITH=runner`.

### Integration tests (real broker)

```sh
docker compose up -d                    # the root docker-compose.yml: apache/kafka:${KAFKA_VERSION:-4.0.0}, one KRaft node, localhost:9092
bundle exec rake test:integration       # sets KAFKA_BOOTSTRAP=localhost:9092 if unset
docker compose down -v
```

- The rake task runs `bundle exec sus test/integration` (`Rakefile`). The files are `broker.rb`, `consumer.rb`,
  `consumer_groups.rb`, `processing.rb`, `producer.rb`, `admin.rb`, `compression.rb`, `security.rb`, `transactions.rb`, `process_kills.rb` (child processes that are killed or signalled; PR #98) and the helper `support.rb`; `test/integration/cluster/` is its own suite (`rake test:integration:cluster:basic`: `producer_leader_change.rb`, `fetch_session_leader_change.rb`, `topic_id_recreate.rb`, `follower_fetching.rb`, `log_truncation.rb`, `transaction_coordinator_failover.rb`, `group_coordinator_kill.rb`; `:chaos`: `chaos_pause.rb`, `chaos_rolling_restart.rb`, `chaos_full_outage.rb`, `chaos_new_ip.rb`, about 7 minutes; `rake test:integration:cluster` runs both); `test/integration/network/faults.rb` is the network suite (`rake test:integration:network`, needs the broker and Toxiproxy from `test/integration/network/docker-compose.yml`); the soak is `rake soak` (`SOAK_DURATION` seconds). They
  create the 3-partition topic `async-kafka-it` (`KAFKA_TEST_TOPIC`) themselves and assume the broker advertises
  `localhost:9092`.
- Several tests run Kafka's own CLI tools with `docker exec` in the broker's container, so they need
  `KAFKA_CONTAINER` (`compression.rb` is inert without it and needs the `snappy`, `extlz4` and `zstd-ruby` gems). The rake tasks discover the local Compose container (`docker compose ps -q kafka`) only when
  `KAFKA_BOOTSTRAP` is `localhost:9092` (`Rakefile`); for any other broker the variable must be given, so a
  remote broker is never mixed up with the local container.
- `rake test:integration:restart` (`Rakefile`) runs `broker`, `consumer`, `consumer_groups` and `producer` (one
  file per process) with `KAFKA_RESTART_TEST=1`, which makes them restart the broker's container mid-test. It needs
  `KAFKA_CONTAINER` and interrupts everyone using that broker. `processing.rb` and `admin.rb` are not in the restart set.
- `rake test:integration:security` (`Rakefile`) runs `test/integration/security.rb` against the broker that
  `test/integration/security/up.sh DIR` starts (container `asynckafka-m8`, listeners 9092 to 9097 published on loopback;
  `down.sh` removes it) and needs `KAFKA_SECURITY_DIR=DIR`; `KAFKA_CONTAINER` defaults to `asynckafka-m8` there. It
  clashes with the main broker on port 9092: stop one before starting the other. `docs/TESTING.md` has the details.
- Some tests are slow on purpose: a handler longer than the session timeout waits 15 s, the processing tests take a few
  minutes, the transaction and compaction tests wait up to 40 to 45 s unless the broker is started with faster
  transaction and log-cleaner settings (`docs/TESTING.md`).

### The compose files

Besides the three below, `test/integration/network/docker-compose.yml` runs one Kafka broker behind Toxiproxy 2.13.0 (listeners: PROXIED advertised as the proxy's `localhost:29092`, DIRECT for the tests' own admin and read-back clients; the proxy is created by the tests through its API on `localhost:8474`).

The third file, `test/integration/cluster/docker-compose.yml`, is not in the table: a dedicated KRaft controller (node 100) and three Kafka 4.0.0 brokers (nodes 1 to 3, `broker.rack` r1 to r3, `RackAwareReplicaSelector`, RF 3, `min.insync.replicas=2`, `replica.lag.time.max.ms=5000`) on `localhost:19092`, `29092` and `39092` (containers `kafka-cluster-b1` to `b3`); it leaves port 9092 alone and is used only by the cluster suite (`rake test:integration:cluster`, `KAFKA_CLUSTER=1`, `docs/TESTING.md`).

| | root `docker-compose.yml` | `examples/docker-compose.yml` |
|---|---|---|
| For | the integration tests | the examples |
| Image | `apache/kafka:${KAFKA_VERSION:-4.0.0}` (PR #66) | `apache/kafka:4.0.0` |
| Project name | none (taken from the directory) | `name: async-kafka-examples` |
| Port | `9092:9092` | `127.0.0.1:${KAFKA_PORT:-9092}` |
| `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS` | `1000` | `1000` (B-42 fix) |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `0` | `0` |
| `KAFKA_GROUP_CONSUMER_MIN_HEARTBEAT_INTERVAL_MS`, `..._HEARTBEAT_INTERVAL_MS` (KIP-848 tests, B-45) | `500`, `1000` | not set |
| `KAFKA_NUM_PARTITIONS` | not set | `3` |
| Healthcheck | none | yes |
| Container for `docker exec` | `docker compose ps -q kafka` | `async-kafka-examples-kafka-1` (rake does not auto-discover it) |

The examples file now sets the minimum session timeout too (B-42), so the group and processing integration tests also
work against it (pass `KAFKA_CONTAINER=async-kafka-examples-kafka-1`). A broker started from an older copy of the file
rejects the dead-member test in `test/integration/consumer_groups.rb` and the two crash tests in
`test/integration/processing.rb` (session timeouts of 3 to 4 s) with `INVALID_SESSION_TIMEOUT` (code 26): recreate it. Details, the
verification and the fix in [`INVESTIGATIONS.md`](INVESTIGATIONS.md#2-shared-local-broker-configuration).

### CI

`.github/workflows/test.yaml`: the `test` job runs `bundle exec sus` on Ruby 3.3, 3.4 and 4.0.10 (since PR #35) for every push to `main`,
every pull request and manual dispatch. The `integration` job runs only on pushes to `main` and manual dispatch
(a matrix: Kafka 4.0.0 on Ruby 3.3 and 3.4, plus, on Ruby 3.4 only, Kafka 3.9.2 since PR #66 and 4.1.2, 4.2.2, 4.3.2 and 4.4.0 since PR #88; `BUNDLE_WITH=runner`,
`LANG=C.UTF-8`, `KAFKA_VERSION` from the matrix): it starts the root compose broker, waits up to 90 s for it and
runs `KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec rake test:integration`. The `examples`, `security` and `restart` jobs
(same triggers as `integration`; `security` and `restart` are matrices over Kafka 4.0.0 and 4.4.0, `examples` is one runner) run `rake test:integration:examples` against the examples compose
file, `test/integration/security/up.sh` plus `rake test:integration:security`, and `rake test:integration:restart`
(B-40; green on `main` since PR #42, see B-40 for the first runs). The `cluster` job (PR #78, same triggers, Ruby 3.4, one runner) starts
`test/integration/cluster/docker-compose.yml` and runs `rake test:integration:cluster`: `producer_leader_change.rb`,
`follower_fetching.rb`, `log_truncation.rb` and `transaction_coordinator_failover.rb`, which stop and start the broker
containers (B-14, B-03, B-02, B-12); it is a matrix over Kafka 4.0.0 and 4.4.0 since PR #88. Kafka 4.4's command-line tools
print "Option ... is deprecated" lines, which the test that parses their output filters out. PR #94 added
`fetch_session_leader_change.rb` (fetch sessions across a leader stop and kill) and `topic_id_recreate.rb` (a
topic deleted and created again under its name, with and without sessions, assigned and subscribed). The `cluster` job runs `cluster:basic` (it also runs `group_coordinator_kill.rb` since PR #98). The `cluster-chaos` job (PR #99, same triggers, Ruby 3.4, a matrix over Kafka 4.0.0 and 4.4.0, in parallel with `cluster`, about 6 minutes) runs `rake test:integration:cluster:chaos` (`chaos_pause.rb`, `chaos_rolling_restart.rb`, `chaos_full_outage.rb`, `chaos_new_ip.rb`; the last runs its client in a `ruby:3.4` container on the compose network with the gems at the versions of `gems.locked`). The `network` job (PR #100, same triggers, Ruby 3.4, a matrix over Kafka 4.0.0 and 4.4.0) starts `test/integration/network/docker-compose.yml` (Toxiproxy 2.13.0) and runs `rake test:integration:network`. `process_kills.rb` (PR #98) is part of the `integration` job's `sus test/integration`. The separate workflow `.github/workflows/soak.yaml` (PR #97) runs `soak/run.rb` against one Kafka 4.0.0 broker on Ruby 3.4: nightly (`17 3 * * *`, 30 minutes) and on `workflow_dispatch` (inputs `duration_minutes`, default 10, and `restart_every_minutes`, default 4), never on pull requests; the broker's container is restarted every 4 minutes; the samples are uploaded as an artifact. A 10-minute dispatch on `main` (run 46493399611) passed. Every integration-type job (`integration`, `examples`, `security`, `restart`, `cluster`, `cluster-chaos`, `network`, `soak`) runs Ruby 3.3 or 3.4 only: nothing real-broker runs on Ruby 4.0 (B-56). The results of CI runs are not visible from the repository.

### Environment variables

| Variable | Meaning | Read in |
|---|---|---|
| `KAFKA_BOOTSTRAP` | broker address for the integration tests; without it they are inert | `test/integration/*.rb` (`support.rb`), `Rakefile` (default `localhost:9092`) |
| `KAFKA_CONTAINER` | container of the broker, for the CLI-based checks and restarts | `Rakefile`, `test/integration/{compression,consumer,consumer_groups,processing,producer,security}.rb` |
| `KAFKA_CLUSTER` | `1` enables the files of `test/integration/cluster/` (set by `rake test:integration:cluster`; they are inert without it) | `Rakefile`, `test/integration/cluster/*.rb` |
| `KAFKA_RESTART_TEST` | `1` lets tests restart the broker's container | `Rakefile`, `test/integration/consumer.rb`, `consumer_groups.rb`, `producer.rb` |
| `KAFKA_SECURITY_DIR` | directory with the certificates written by `security/up.sh` | `Rakefile`, `test/integration/security.rb` |
| `KAFKA_SECURITY_HOST` | host name the security tests connect to (default `localhost`) | `test/integration/security.rb` |
| `KAFKA_TEST_TOPIC` | name of the shared test topic (default `async-kafka-it`) | `test/integration/support.rb` |
| `KAFKA_LOG_DIR` | where the broker keeps log segments in its container (default `/tmp/kafka-logs`) | `test/integration/producer.rb` |
| `KAFKA_BOOTSTRAP_SERVERS` | default `bootstrap_servers:` of `Producer`, `Consumer`, `Processor`, `consume` and the runner helper (`Admin` reads it too; `Cluster.new` does not) | `lib/async/kafka/client_lifecycle.rb`, `runner.rb`; examples (`examples/support.rb`) |
| `ASYNC_KAFKA_COMMIT` | `batch` or `message`; honoured by the runner helper only when the script passes no `commit:` | `runner.rb` |
| `ASYNC_KAFKA_PURE_CRC32C` | any value but empty or `0` keeps the pure-Ruby CRC-32C even if `digest-crc` is installed | `record_batch/crc32c.rb` |
| `ASYNC_RUNNER_PATH` | local checkout of async-runner for the `runner` bundler group | `gems.rb` |
| `BUNDLE_WITH` | `runner` enables that group (a bundler setting, used by CI) | `.github/workflows/test.yaml` |
| `KAFKA_VERSION` | `apache/kafka` image tag of the root compose file (default `4.0.0`; CI also uses `3.9.2`, `4.1.2`, `4.2.2`, `4.3.2` and `4.4.0`) | `docker-compose.yml`, `.github/workflows/test.yaml` (matrix), `docs/TESTING.md` |
| `KAFKA_TAG` | Kafka version the code generators download (default `4.0.0`) | `tasks/kafka_schemas.rake:7`, `tasks/kafka_errors.rake:7`, `test/async/kafka/protocol/codegen.rb` |
| `KAFKA_SCHEMA_CACHE`, `KAFKA_ERRORS_CACHE` | download directories of the generators (default `tmp/kafka-schemas`, `tmp/kafka-errors`) | `tasks/kafka_schemas.rake:8`, `tasks/kafka_errors.rake:8` |
| `KAFKA_PORT` | host port of the examples broker | `examples/docker-compose.yml`, `examples/support.rb` |
| `CONSOLE_LEVEL` | log level of the `console` gem; the tests default it to `fatal` | `config/sus.rb` |
| `GROUP`, `MAX_MESSAGES`, `COUNT`, `SIZE`, `COMPRESSION` | knobs of individual example scripts | `examples/04`-`07` |
| `IP_*`, `PT_*` | hand-offs from a test to the child process it starts (`processing.rb`, `runner_integration.rb`); not user-facing | `test/integration/processing.rb`, `test/async/kafka/runner_integration.rb` |

`KAFKA_STORAGE_ERROR` is not an environment variable: it is the name of Kafka error code 56 (`errors/codes.rb`).

## 6. Working conventions

- Work in git worktrees under `.worktrees/<branch>` (the directory is in `.gitignore`); `main` is the default branch.
  Pushing, force-pushing and deleting branches need the owner's go-ahead; secrets and `.env` files are never committed.
- History is kept with merge commits (not squash): `git log --merges` shows one merge per pull request. All pushes in
  the project's history were plain fast-forwards.
- **Stacked pull requests** (a PR whose base is another PR's branch). GitHub behaviour (not re-checked): GitHub treats them as a stack and refuses `gh pr merge` and the plain REST merge
  ("part of a stack"). The asynchronous endpoint worked, pinned to the head that was reviewed:
  `gh api -X PUT repos/OWNER/REPO/pulls/N/merge-async -f merge_method=merge -f sha=FULL_SHA`, then poll
  `GET .../merge-async/UUID`. It needs the real 40-character SHA. A PR based on `main` is not stacked and
  `gh pr merge N --merge --match-head-commit FULL_SHA` works.
- **When a base branch merges**, GitHub rewrote the next branch up (committer "GitHub", same tree, new commit ids) and
  retargeted its PR to `main`, which left the PR above it conflicting several times. The repair that was used, without
  a force-push: confirm both trees are identical (`git rev-parse A^{tree} B^{tree}`), merge the rewritten branch into
  the one above with `git merge -s ours`, check that the tree is unchanged, run the suite, push as a fast-forward. Never
  use `-X ours` as a blanket strategy for conflicts. Avoid "Update branch" with the rebase option on stacked PRs.
- Before pushing a fix to a lower branch of a stack, dry-run its effect on the next one:
  `git merge-tree --write-tree --name-only A B`.
- Shell traps seen: macOS `bash` 3.2 has no associative arrays; in `zsh`, `$b:lib` is a modifier and unquoted variables
  are not word-split (use `${b}` and quotes); do not rely on `cd` in scripts, use `git -C PATH` (a failed `cd` once ran
  a merge in the wrong checkout).
- On a shared development machine give Compose an explicit project name (`COMPOSE_PROJECT_NAME`), pass
  `KAFKA_CONTAINER`, and select anything you remove by exact name, never by age or look.
- Review history: every PR until #17 was reviewed by bots over many rounds and each real defect got a regression
  test that fails without its fix. Bot comments are leads to verify with a failing reproduction, not findings.

## 7. Known behaviour limits

Accepted limits, some re-checked against the code. They are accepted
behaviour, not open tasks; the entries that could become work are also in `BACKLOG.md` (B-30).

- A batch that holds a single record larger than `max_batch_bytes` is sent as a singleton batch; only a batch with more
  than one record is split (`producer/accumulator.rb`). Matches the Java client. Re-verified.
- With idempotence, a partition keeps at most `max_in_flight` (at most 5) batches in flight
  (`producer/config.rb`, `producer/accumulator.rb`). An earlier note added that more than five distinct
  batches can be in flight after an unacknowledged one ("no sliding window"): PR #90 checked it and the count never
  goes above 5, so that note was wrong.
- Gzip data followed by trailing bytes that do not start a gzip header is tolerated (confirmed in PR #90, a nit left as
  is). Before that PR, every concatenated gzip member after the first was silently dropped; now all are decoded, and
  trailing bytes that start with the gzip magic but are not a valid member raise `DecodeError`
  (`record_batch/compression.rb`).
- Replaying parked requests after a SASL re-authentication: an earlier note listed "replaying longer than the whole session
  lifetime" as a residual limit. `docs/SECURITY.md` now says a long backlog is released in chunks so a replay
  never runs past the session lifetime (`connection.rb` breaks the replay when `reauth_due?`); whether anything
  residual is left was not re-examined.
- A commit that is already on the wire is not recalled when a newer one is issued (confirmed in PR #90, client side
  only: the pool's waits are FIFO, so an overtaking commit could not be reproduced; what the broker does with two commits
  was not checked). A lookup that kept failing after the consumer closed used to redial until its own `api_timeout`;
  fixed in PR #90 (`Coordinator#ensure!(abandon:)`, called with the closed flag by the committer).
- Processing is at-least-once: records uncommitted at a SIGKILL are redelivered; the processing integration test's
  union assertion relies on that. Under SIGTERM, SIGHUP or SIGINT with Ruby's default handling, `Async::Kafka.consume`
  drains its handlers, commits and leaves the group (since PR #103), so nothing finished is repeated; `consume` then
  re-raises the `SignalException`. A client-side ASCII-only check for SCRAM user names was declined (other brokers may
  accept non-ASCII names).
- Graceful shutdown on a signal (PR #103, B-54, B-55) hooks the scheduler object of the reactor with internals of
  `async` (`scheduler_close`, `cancel`, `stop`, `run`, `children`), checked once per scheduler class by
  `Teardown.incompatibility`; the check compares method names and parameter shapes, not behaviour; on a mismatch it logs
  one warning and the old behaviour (buffered records lost on SIGTERM) returns. It was traced against async 2.46.0 and
  io-event 1.22.3. The producer has no `close_timeout`: the flush is bounded by `delivery_timeout`, which must stay
  below the pod's termination grace period. Not covered: `exit`/`SystemExit`. A plain `Consumer` that auto-commits and
  is cancelled mid-batch commits the position `poll` handed out. The test suite raises the signal from another thread of
  the same process (`test/async/kafka/signal_teardown.rb`) and the integration suite sends real signals to child
  processes; neither ran on Ruby 4.0 except the unit test (B-56).
- A close before the first response frame is a retriable `ConnectionClosedError`; `SecurityProtocolMismatchError`
  needs evidence (see "Connection" in section 2). Upgrade note: code that rescued `SecurityProtocolMismatchError` for
  every early close now sees `ConnectionClosedError` until the evidence appears (PR #101).
- The soak and the fault suites (PRs #97 to #100) found no leak and no client bug other than the two above: the heap
  grew 1.8 % in a 10-minute run; RSS stepped at broker restarts and no run was long enough to show a plateau (B-53);
  finished tasks stay referenced by closed `Connection` objects, bounded by the pool's slots. Not covered: B-56.
- `acks: 0` confirms only that bytes were written to the socket: see `INVESTIGATIONS.md` section 1 (B-11).
- A `cluster:` passed to a client together with cluster options ignores those options and logs one warning per client
  (`client_lifecycle.rb`, `warn_ignored_cluster_options`; B-23).
- Follower fetching, KIP-320 truncation detection and a producer riding out a leader change were run against a real
  three-broker cluster (PR #78; B-03, B-02, B-14); the producer's behaviour after `docker stop` and `docker kill` of a
  leader was counted in PR #90 (B-50). Rack-aware assignment, the Produce leader hints (the cluster test
  does not prove that the KIP-951 hint was used) and the two-lane fetch were tested against the fake broker only (B-20,
  B-14, B-05); the stale-leader fixes of PR #71 (B-17) and the OUT_OF_ORDER_SEQUENCE_NUMBER epoch bump (B-10) likewise;
  SASLprep is off by default and NFKC uses Ruby's Unicode version (B-32). Eager sticky assignment was run against a Java member in both join orders (B-19); cooperative-sticky and `group_protocol: :consumer` have integration tests with a Java console consumer (PRs #73, #77; the cooperative run was not looked up here). A
  consumer holds up to two `:fetch` connections per broker (B-05). A position restored from a committed offset is
  validated against the log only after its first fetched batch (B-02).
- Transactions (B-12) use protocol v2 on a broker whose finalized `transaction.version` is 2 or more (Kafka 4.0's
  default) and v1 otherwise (3.9.2 reports 0); the choice is made once at `init_transactions`; the integration test runs
  in the CI matrix, and the commit path of a coordinator failover was seen on a real cluster, the abort path was not.
  `group_protocol: :consumer` is opt-in and experimental, and mixing protocols in one group is not supported (B-18).
  OffsetCommit and OffsetFetch are negotiated up to v9 for every consumer since PR #77 (the classic path is otherwise
  unchanged).
- Fetch sessions (B-01, PR #89) have unit tests (fake broker); epoch wrap and the closing of a
  session for a busy lane were not tested end to end, and the cluster tests of PR #94 run sessions across a leader change. The encoded
  size of a Fetch for 1000 partitions is 33048 B full and 29 B incremental (encoding only, not a throughput
  measurement). Certificate reload and delegation tokens (B-34) were tested by unit tests and the security integration test,
  not by a rotation against a real broker with a real CA.
- Re-authentication late timer (B-35): also tested with a real GC pause since PR #90; a real broker under a busy reactor
  was not exercised. Two tests that failed once in CI and passed on rerun are recorded as B-52.
- A producer epoch bump after OUT_OF_ORDER_SEQUENCE_NUMBER can store a queued batch twice when its earlier attempt had an
  unknown outcome (the same rule as any producer id renewal; a batch an earlier attempt started to write is failed
  instead, B-10). `OAuth::Jwt` does not verify signatures (B-33). Instrumentation receivers run inline in the producing
  fiber (B-06).
