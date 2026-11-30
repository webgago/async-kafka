# Status

The current state of `async-kafka`: what exists, what does not, where things live and how to run them. Facts only;
open work is in [`BACKLOG.md`](BACKLOG.md), detailed findings in [`INVESTIGATIONS.md`](INVESTIGATIONS.md), design in
[`PLAN.md`](PLAN.md). Code references are `file:line` relative to the repository root and were checked against the tree
at version 0.2.0 (`07c3069`) and updated for the changes merged since (PRs #37 to #78, main at `388d28c`, the merge of #76) only where a row says so; lines move, the file and symbol names are the stable part.

## 1. Release state

- `Async::Kafka::VERSION` is `0.2.0` (`lib/async/kafka/version.rb:4`).
- `CHANGELOG.md` heads the section "0.2.0 (not yet released)" and says that 0.0.1 and 0.1.0 were never published, so
  0.2.0 is meant to be the first release. Its "Unreleased" section lists the changes of PRs #37 to #78 (PR #70, the
  release preparation that turns it into 0.3.0, was still open when this was updated). There is no git tag in the checkout this
  file was written from, and nothing in the repository shows that a gem was pushed to RubyGems: treat 0.2.0 as
  prepared, not published.
- `async-kafka.gemspec`: Ruby `>= 3.3`, one runtime dependency (`async ~> 2.46`), development dependencies `rake` and
  `sus`, `rubygems_mfa_required`. The gem ships `lib/**`, `README.md`, `CHANGELOG.md`, `LICENSE`, `NOTICE` and
  `LICENSES/Apache-2.0.txt` (not `docs/`, `examples/` or `test/`).
- `async-runner` is an optional integration (`lib/async/kafka/runner.rb`). Version 0.2.0 of it (with `job_id`) is not
  on RubyGems: `gems.rb` takes it from `github: "webgago/async-runner"` or from a local path (see section 4).
- Size: 145 files under `lib/` (generated message classes included), 115 under `test/`, 13 guides under `docs/`
  (`find -type f` at `610cdd0`, before #68, which added no file; 122 and 102 at 0.2.0).

## 2. What is built

Derived from the code at `07c3069`; the rows that changed with PRs #58 to #67 were re-read at `610cdd0` (#68 changed only `admin.rb` and tests) and the rows that PRs #71 to #78 changed were re-read at `388d28c`. Paths are under `lib/async/kafka/` unless they start elsewhere.

| Area | What exists | Where |
|---|---|---|
| Protocol | Codecs generated from the Kafka 4.0.0 message JSON for 31 APIs (Produce, Fetch, ListOffsets, Metadata, OffsetCommit, OffsetFetch, FindCoordinator, JoinGroup, Heartbeat, LeaveGroup, SyncGroup, DescribeGroups, ListGroups, SaslHandshake, ApiVersions, CreateTopics, DeleteTopics, InitProducerId, OffsetsForLeaderEpoch (23, PR #63), DescribeConfigs, SaslAuthenticate, CreatePartitions, DeleteGroups, IncrementalAlterConfigs, OffsetDelete (47, PR #58), AddPartitionsToTxn (24), AddOffsetsToTxn (25), EndTxn (26), TxnOffsetCommit (28; PR #76), ConsumerGroupHeartbeat (68) and ConsumerGroupDescribe (69; PR #77); LeaveGroup is negotiated up to v5 since PR #46, OffsetCommit and OffsetFetch up to v9 for every consumer since PR #77, the transaction APIs up to 3/4/4/4) and the two consumer-protocol blobs; header quirks and golden-byte tests; per-broker version choice `min(client preferred max, broker max)` | `protocol/`, `protocol/codegen/apis.rb`, `versions.rb` (`PREFERRED_MAX`) |
| Record batches | RecordBatch v2 (build, decode, control batches), CRC-32C (pure Ruby slice-by-8, native `digest-crc` picked up when installed, `ASYNC_KAFKA_PURE_CRC32C` forces pure Ruby), gzip built in, optional snappy / lz4 / zstd codecs (need the `snappy`, `extlz4` or `zstd-ruby` gem; checked against a real broker and the Java tools since PR #62; B-07, B-44), plug-in registry for other codecs, per-consumer registry through `Consumer.new(compression_registry:)` (B-08, unreleased) | `record_batch.rb`, `record_batch/crc32c.rb`, `record_batch/compression.rb:100-101` |
| Connection | Pipelined requests (`max_in_flight`), one reader fiber and writes serialised by a mutex, per-request deadlines, ApiVersions with the v0 fallback, pool keyed by node and purpose (`normal`, `fetch`, `produce`, `group`), TLS, SASL PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 / OAUTHBEARER (SCRAM optionally with SASLprep, `sasl: {saslprep: true}`, default off, B-32; OAUTHBEARER takes a `token:` callable or the built-in `Security::OAuth::ClientCredentials` provider, with `authzid:`, B-33, PR #74), in-place re-authentication (KIP-368) through `Connection::ReauthGate` | `connection.rb`, `connection/reauth_gate.rb`, `connection_pool.rb`, `security.rb`, `security/` |
| Cluster | Metadata cache with per-topic freshness; `Cluster::MetadataTracker` (one coalescing refresher, epochs, backoff); a Metadata answer never takes the cache back to an older leader epoch (`ClusterMetadata#without_epoch_regressions`, B-17, PR #71); the one-flight primitive `SingleFlight` | `cluster.rb`, `cluster/metadata_tracker.rb`, `single_flight.rb` |
| Producer | Bounded accumulator with linger, Java-compatible Murmur2 partitioner plus sticky partitioning for keyless records, idempotence by default (producer id, per-partition sequences, reset on sequence errors; an OUT_OF_ORDER_SEQUENCE_NUMBER the batch cannot be explained by an earlier unacknowledged one bumps the producer epoch (KIP-360) with a fallback to a new id, B-10, PR #72), transactions (`transactional_id:`, `init_transactions`, `begin_transaction`, `commit_transaction`, `abort_transaction`, `transaction { }`, `send_offsets_to_transaction`; transaction protocol v1 only, B-12, PR #76), `acks` 0/1/all, retries bounded by `delivery_timeout`, one sender fiber per leader (retired when the broker leads nothing and has nothing in flight), batch splitting on the client when a compressed batch exceeds the limit and after a broker's MESSAGE_TOO_LARGE (B-13, B-15 resolved), a batch that failed with a stale-leader code is held until the metadata round it asked for is done (B-49, PR #60) and a Produce v10+ `NOT_LEADER_OR_FOLLOWER` leader hint (KIP-951) updates the cached leader without a round (B-14), delivery handles, bounded callback queue, `produce_many`, serializers | `producer.rb`, `producer/` (`Config`, `RecordInput`, `Lifecycle`, `Dispatcher`, `Sender`, `Idempotence`, `Transaction`, `Accumulator`, `Batch`, `TimerHeap`, `delivery.rb`), `partitioner.rb`, `group_metadata.rb` |
| Consumer | Manual assignment and classic consumer groups: Range, RoundRobin, Sticky and CooperativeSticky assignors (`partition_assignors: [:sticky]` or `[:cooperative_sticky]`, B-19; a group whose assignors are all cooperative rebalances incrementally, KIP-429, PR #73; Range and Sticky are rack-aware, KIP-881 style, B-20), the opt-in next-generation group protocol (`group_protocol: :consumer`, `group_remote_assignor:`, KIP-848 phase 1, experimental, B-18, PR #77), pattern subscriptions (Regexp in `subscribe`, B-21), follower fetching (`client_rack`, B-03), KIP-320 log truncation detection (`last_fetched_epoch`, `diverging_epoch`, OffsetsForLeaderEpoch validation, `LogTruncationError`, B-02), a second Fetch connection per broker so a newly ready partition does not wait for a long poll (B-05; a consumer holds up to two `:fetch` connections per broker it fetches from), LeaveGroup reasons (`close(reason:)`, `unsubscribe(reason:)`, B-29), static membership, heartbeat fiber, auto and manual commits, `read_committed`, `offsets_for_times`, lag (`lag`, `total_lag`, `fetched_lag`, B-06), `group_metadata` for `send_offsets_to_transaction`, pause/resume, seek, per-partition state with tokens against late responses | `consumer.rb`, `consumer/` (`Fetcher`, `BrokerFetcher`, `Positions`, `PartitionBuffer`, `FetchParser`, `Offsets`, `Config`, `assignors.rb`), `consumer/group/` (`Coordinator`, `Committer`, `Heartbeat`, `Member`, `ConsumerProtocolMember`, `TopicWatch`, `CommitHandle`, `Settings`); stale-leader handling: UNKNOWN_LEADER_EPOCH is retried on the same leader, a newer epoch naming another leader unroutes a partition (B-17) |
| Processing | `Async::Kafka.consume` / `Processor`: handler per message, `commit:` `:batch` (default) or `:message`, `ordering:` `:partition` (default), `:key` or `:none`, backpressure, `on_error:`, graceful stop, stats | `processor.rb:110`, `processing/` |
| Testing helpers | `require "async/kafka/testing"` (not loaded by `require "async/kafka"`, experimental): `Testing::Consumer`, an in-memory stand-in for what `Processor` calls on its consumer (push, rebalances, commits, pause), and `Testing::Producer`, which records produced records; `Processor.new(..., consumer:)` accepts such a double (B-24, PR #61). The in-process fake broker is not shipped | `testing.rb`, `testing/consumer.rb`, `testing/producer.rb`, `processor.rb` (`PROCESSOR_CONSUMER_API`) |
| Instrumentation | `instrumentation:` option of `Producer`, `Consumer`, `Processor`, `Admin` and `Cluster` (anything with `call(event, payload)` or `instrument(event, payload)`, default nil, nothing built without it), events named `<area>.<event>.async_kafka` for requests, connections, producer batches, deliveries and retries, consumer fetch, poll, commit, rebalance and lag, processor handler and queue; opt-in `Async::Kafka::Metrics` (counters, gauges, histograms, `#snapshot`). The KIP-848 member emits no rebalance event yet (B-06, PR #75) | `instrumentation.rb`, `metrics.rb`, `runtime.rb`, `docs/metrics.md` |
| async-runner | `consume` helper in the runner DSL, `kafka_defaults`, `ASYNC_KAFKA_COMMIT` | `runner.rb:55` |
| Admin | `create_topic`, `topics`, `delete_topic`, `list_groups`, `describe_group`, `delete_group`, `describe_configs` (read-only), `create_partitions`, `alter_configs` (SET/DELETE), `list_group_offsets`, `alter_group_offsets`, `reset_group_offsets`, `delete_group_offsets` (OffsetFetch, OffsetCommit, OffsetDelete; B-37); built on `ClientLifecycle#setup_cluster!` with its own `OPTIONS` schema (listed in `docs/OPTIONS.md`) and the `KAFKA_BOOTSTRAP_SERVERS` default; group calls go to the coordinator found with `Consumer::Group::Coordinator`, `list_groups` asks every broker. See B-37 for what is missing | `admin.rb` (`OPTIONS`, `with_group_coordinator`, the methods above) |
| Shared infrastructure | `Runtime` (logger, clock, random), `ClientLifecycle` (setup, owner watch, close-once), `OwnerWatch`, `Options` and `Validate` (schemas, "did you mean"), `Retry` (`Backoff`, `until_deadline`), `Waiting`, `Wakeup`, `Deadline`, typed public API (`TopicPartition`, `ConsumerRecord`), one error hierarchy under `Async::Kafka::Error` with `transient?` | `runtime.rb`, `client_lifecycle.rb`, `owner_watch.rb`, `options.rb`, `validate.rb`, `retry.rb`, `error.rb`, `errors.rb` |

## 3. What is not built

Each line was re-checked with a search of `lib/` at `07c3069`; the lines that PRs #58 to #67 changed were checked again at `610cdd0` (#68 changed only `admin.rb` and tests). The ids point to `BACKLOG.md`.

| Not built | Evidence | Backlog |
|---|---|---|
| KIP-848 beyond phase 1: client-side assignors with the new protocol (only the broker's `uniform` and `range`), server-side regex subscriptions (patterns are resolved on the client), upgrade or downgrade of a live group between protocols, the LeaveGroup reason (only logged), `Admin` using ConsumerGroupDescribe, instrumentation events from the member; the default group protocol stays classic | `consumer/group/consumer_protocol_member.rb`, `consumer/config.rb` (`group_protocol`) | B-18, B-06 |
| Transaction protocol v2 (KIP-890 part 2: EndTxn v5, TxnOffsetCommit v5, an epoch bump per transaction, `transaction.version=2`); transactions on brokers older than 4.0 were not tested | `versions.rb` (`"EndTxn" => 4`, `"TxnOffsetCommit" => 4`), `producer/transaction.rb` | B-12 |
| GSSAPI/Kerberos (refused with a message); OAuth grants other than client credentials (the provider is `Security::OAuth::ClientCredentials`; a TLS token endpoint was not tested) | `security/sasl.rb:13,109`, `security/oauth/client_credentials.rb` | B-31, B-33 |
| Admin: no ACLs, partition reassignment, APPEND/SUBTRACT config operations, cluster or log-dir description, member removal or transactions (create/list/delete topic, group list/describe/delete, `describe_configs`, `create_partitions`, `alter_configs` and the four group-offset calls exist; `describe_group`, `list_groups` and `delete_group` were not run against a real broker) | `admin.rb`, `protocol/codegen/apis.rb` | B-37, B-36 |
| Fetch sessions, fetch v13+; KIP-320 uses no committed leader epoch (a position restored from a commit is validated only after its first fetched batch); the leader hints in Fetch responses (KIP-951) are not read (follower fetching, KIP-320 detection, the second fetch connection and client instrumentation exist, B-03, B-02, B-05, B-06) | `consumer/broker_fetcher.rb`, `consumer/group/committer.rb` (`committed_leader_epoch: -1`), `versions.rb:12` | B-01, B-02, B-04, B-14 |
| Adaptive partitioning of the producer (Java's load-aware sticky partitioner); the leader hint of a Produce answer is used, B-14 | `partitioner.rb` (sticky only) | B-14 |
| A producer retry hold after a connection loss (only stale-leader codes hold, B-49); a general retry budget for `Admin` (only NOT_CONTROLLER and coordinator lookups retry) | `producer/sender.rb` (`connection_failed`), `admin.rb` (`with_controller`) | B-50, B-51 |
| Kafka 3.x other than 3.9.2: the CI integration matrix runs 4.0.0 and 3.9.2 (the KIP-848 test skips itself on 3.9.2); the codegen and the unit suite use 4.0.0 only | `.github/workflows/test.yaml`, `docker-compose.yml:6`, `protocol/codegen/apis.rb:41` | B-43 |

## 4. Repository and documentation layout

```text
lib/async/kafka/        the gem (protocol/messages/ and errors/codes.rb are generated)
test/async/kafka/       unit tests (sus), incl. the in-process fake broker, fake SASL server and fake group coordinator
test/integration/       tests against a real broker (inert unless KAFKA_BOOTSTRAP is set); security/ has the TLS/SASL broker scripts
test/fixtures/          golden encodings and segments written by a real Kafka 4.0.0
tasks/                  rake tasks: docs.rake, kafka_errors.rake, kafka_schemas.rake
examples/               eight numbered scripts, consume.rb, consume_standalone.rb, support.rb, its own docker-compose.yml
docs/                   user guides (below)
docs/dev/               this knowledge base (README.md is the index)
config/sus.rb           sets CONSOLE_LEVEL=fatal unless given
docker-compose.yml      the integration-test broker (section 5)
```

- **Guides** in `docs/`: `getting-started.md`, `producer.md`, `consumer.md`, `consumer-groups.md`, `processing.md`,
  `admin.md`, `runner.md`, `errors.md`, `SECURITY.md`, `PERFORMANCE.md`, `INTERNALS.md`, `TESTING.md`, `OPTIONS.md`.
  `README.md` is a short entry point that links them.
- **`docs/OPTIONS.md` is generated** from the option schemas in the code (`Options::Schema` in `options.rb`, rendered by
  `options_reference.rb`): regenerate it with `bundle exec rake docs:options` (`tasks/docs.rake`). A test compares the
  checked-in file with the generator output (`test/async/kafka/options.rb:84-94`), so adding or changing an option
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
main Ruby is the one in `.ruby-version` (3.4.7) and CI runs 3.3 and 3.4. `ruby -w -Ilib -e 'require "async/kafka"'`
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

`gems.rb:10-16` defines an optional bundler group `runner` with `async-runner`: from a local path when
`ASYNC_RUNNER_PATH` is set, otherwise from GitHub. Without the group, `bundle exec` still has to resolve the
Gemfile: in an environment where the GitHub source is not checked out, point `ASYNC_RUNNER_PATH` at a local checkout
(`ASYNC_RUNNER_PATH=/path/to/async-runner bundle exec sus`), or run `bundle config set --local with runner` / set
`BUNDLE_WITH=runner` to install it. `test/async/kafka/runner_integration.rb:11-15` rescues the `LoadError` of
`async/runner/job`, so the runner tests do not run when the library cannot be loaded (the total then drops: compare
counts against a run with the group; the number of runner tests was reported as 17 in the 2026-11 handoff and not
re-counted here). CI's integration job sets `BUNDLE_WITH=runner`.

### Integration tests (real broker)

```sh
docker compose up -d                    # the root docker-compose.yml: apache/kafka:${KAFKA_VERSION:-4.0.0}, one KRaft node, localhost:9092
bundle exec rake test:integration       # sets KAFKA_BOOTSTRAP=localhost:9092 if unset
docker compose down -v
```

- The rake task runs `bundle exec sus test/integration` (`Rakefile:13-28`). The files are `broker.rb`, `consumer.rb`,
  `consumer_groups.rb`, `processing.rb`, `producer.rb`, `admin.rb`, `compression.rb`, `security.rb`, `transactions.rb` and the helper `support.rb`; `test/integration/cluster/` is its own suite (below). They
  create the 3-partition topic `async-kafka-it` (`KAFKA_TEST_TOPIC`) themselves and assume the broker advertises
  `localhost:9092`.
- Several tests run Kafka's own CLI tools with `docker exec` in the broker's container, so they need
  `KAFKA_CONTAINER` (`compression.rb` is inert without it and needs the `snappy`, `extlz4` and `zstd-ruby` gems). The rake tasks discover the local Compose container (`docker compose ps -q kafka`) only when
  `KAFKA_BOOTSTRAP` is `localhost:9092` (`Rakefile:19-25,44-51`); for any other broker the variable must be given, so a
  remote broker is never mixed up with the local container.
- `rake test:integration:restart` (`Rakefile:39`) runs `broker`, `consumer`, `consumer_groups` and `producer` (one
  file per process) with `KAFKA_RESTART_TEST=1`, which makes them restart the broker's container mid-test. It needs
  `KAFKA_CONTAINER` and interrupts everyone using that broker. `processing.rb` and `admin.rb` are not in the restart set.
- `rake test:integration:security` (`Rakefile:30-37`) runs `test/integration/security.rb` against the broker that
  `test/integration/security/up.sh DIR` starts (container `asynckafka-m8`, listeners 9092 to 9097 published on loopback;
  `down.sh` removes it) and needs `KAFKA_SECURITY_DIR=DIR`; `KAFKA_CONTAINER` defaults to `asynckafka-m8` there. It
  clashes with the main broker on port 9092: stop one before starting the other. `docs/TESTING.md` has the details.
- Some tests are slow on purpose: a handler longer than the session timeout waits 15 s, the processing tests take a few
  minutes, the transaction and compaction tests wait up to 40 to 45 s unless the broker is started with faster
  transaction and log-cleaner settings (`docs/TESTING.md`).

### The three compose files

The third file, `test/integration/cluster/docker-compose.yml`, is not in the table: a dedicated KRaft controller (node 100) and three Kafka 4.0.0 brokers (nodes 1 to 3, `broker.rack` r1 to r3, `RackAwareReplicaSelector`, RF 3, `min.insync.replicas=2`, `replica.lag.time.max.ms=5000`) on `localhost:19092`, `29092` and `39092` (containers `kafka-cluster-b1` to `b3`); it leaves port 9092 alone and is used only by the cluster suite (`rake test:integration:cluster`, `KAFKA_CLUSTER=1`, `docs/TESTING.md`).

| | root `docker-compose.yml` | `examples/docker-compose.yml` |
|---|---|---|
| For | the integration tests | the examples |
| Image | `apache/kafka:${KAFKA_VERSION:-4.0.0}` (PR #66) | `apache/kafka:4.0.0` |
| Project name | none (taken from the directory) | `name: async-kafka-examples` |
| Port | `9092:9092` | `127.0.0.1:${KAFKA_PORT:-9092}` |
| `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS` | `1000` (line 22) | `1000` (B-42 fix) |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `0` | `0` |
| `KAFKA_GROUP_CONSUMER_MIN_HEARTBEAT_INTERVAL_MS`, `..._HEARTBEAT_INTERVAL_MS` (KIP-848 tests, B-45) | `500`, `1000` | not set |
| `KAFKA_NUM_PARTITIONS` | not set | `3` |
| Healthcheck | none | yes |
| Container for `docker exec` | `docker compose ps -q kafka` | `async-kafka-examples-kafka-1` (rake does not auto-discover it) |

The examples file now sets the minimum session timeout too (B-42), so the group and processing integration tests also
work against it (pass `KAFKA_CONTAINER=async-kafka-examples-kafka-1`). A broker started from an older copy of the file
rejects the dead-member test in `test/integration/consumer_groups.rb` and the two crash tests in
`test/integration/processing.rb` (session timeouts of 3 to 4 s) with `INVALID_SESSION_TIMEOUT` (code 26): recreate it. Details, the
verification and the fix in [`INVESTIGATIONS.md`](INVESTIGATIONS.md#3-shared-local-broker-configuration).

### CI

`.github/workflows/test.yaml`: the `test` job runs `bundle exec sus` on Ruby 3.3 and 3.4 for every push to `main`,
every pull request and manual dispatch. The `integration` job runs only on pushes to `main` and manual dispatch
(a matrix: Kafka 4.0.0 on Ruby 3.3 and 3.4, plus Kafka 3.9.2 on Ruby 3.4, since PR #66; `BUNDLE_WITH=runner`,
`LANG=C.UTF-8`, `KAFKA_VERSION` from the matrix): it starts the root compose broker, waits up to 90 s for it and
runs `KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec rake test:integration`. The `examples`, `security` and `restart` jobs
(same triggers as `integration`, one runner each) run `rake test:integration:examples` against the examples compose
file, `test/integration/security/up.sh` plus `rake test:integration:security`, and `rake test:integration:restart`
(B-40; green on `main` since PR #42, see B-40 for the first runs). The `cluster` job (PR #78, same triggers, Ruby 3.4, one runner) starts
`test/integration/cluster/docker-compose.yml` and runs `rake test:integration:cluster`: `producer_leader_change.rb`,
`follower_fetching.rb` and `log_truncation.rb`, which stop and start the broker containers (B-14, B-03, B-02). It ran
green once, on the PR's dispatch run. The results of CI runs are not visible from the repository.

### Environment variables

| Variable | Meaning | Read in |
|---|---|---|
| `KAFKA_BOOTSTRAP` | broker address for the integration tests; without it they are inert | `test/integration/*.rb` (`support.rb:6-8`), `Rakefile` (default `localhost:9092`) |
| `KAFKA_CONTAINER` | container of the broker, for the CLI-based checks and restarts | `Rakefile:19-25,33,44-51`, `test/integration/{compression,consumer,consumer_groups,processing,producer,security}.rb` |
| `KAFKA_CLUSTER` | `1` enables the files of `test/integration/cluster/` (set by `rake test:integration:cluster`; they are inert without it) | `Rakefile:86`, `test/integration/cluster/*.rb` |
| `KAFKA_RESTART_TEST` | `1` lets tests restart the broker's container | `Rakefile:52`, `test/integration/consumer.rb:505`, `consumer_groups.rb:408`, `producer.rb:282` |
| `KAFKA_SECURITY_DIR` | directory with the certificates written by `security/up.sh` | `Rakefile:34-35`, `test/integration/security.rb:13-14` |
| `KAFKA_SECURITY_HOST` | host name the security tests connect to (default `localhost`) | `test/integration/security.rb:16` |
| `KAFKA_TEST_TOPIC` | name of the shared test topic (default `async-kafka-it`) | `test/integration/support.rb:9` |
| `KAFKA_LOG_DIR` | where the broker keeps log segments in its container (default `/tmp/kafka-logs`) | `test/integration/producer.rb:20` |
| `KAFKA_BOOTSTRAP_SERVERS` | default `bootstrap_servers:` of `Producer`, `Consumer`, `Processor`, `consume` and the runner helper (`Admin` reads it too; `Cluster.new` does not) | `lib/async/kafka/client_lifecycle.rb:21,83`, `runner.rb:57,90`; examples (`examples/support.rb:12`) |
| `ASYNC_KAFKA_COMMIT` | `batch` or `message`; honoured by the runner helper only when the script passes no `commit:` | `runner.rb:56,115-118` |
| `ASYNC_KAFKA_PURE_CRC32C` | any value but empty or `0` keeps the pure-Ruby CRC-32C even if `digest-crc` is installed | `record_batch/crc32c.rb:41,70` |
| `ASYNC_RUNNER_PATH` | local checkout of async-runner for the `runner` bundler group | `gems.rb:11-12` |
| `BUNDLE_WITH` | `runner` enables that group (a bundler setting, used by CI) | `.github/workflows/test.yaml:32` |
| `KAFKA_VERSION` | `apache/kafka` image tag of the root compose file (default `4.0.0`; CI also uses `3.9.2`) | `docker-compose.yml:6`, `.github/workflows/test.yaml` (matrix), `docs/TESTING.md` |
| `KAFKA_TAG` | Kafka version the code generators download (default `4.0.0`) | `tasks/kafka_schemas.rake:7`, `tasks/kafka_errors.rake:7`, `test/async/kafka/protocol/codegen.rb:290,312` |
| `KAFKA_SCHEMA_CACHE`, `KAFKA_ERRORS_CACHE` | download directories of the generators (default `tmp/kafka-schemas`, `tmp/kafka-errors`) | `tasks/kafka_schemas.rake:8`, `tasks/kafka_errors.rake:8` |
| `KAFKA_PORT` | host port of the examples broker | `examples/docker-compose.yml`, `examples/support.rb:12` |
| `CONSOLE_LEVEL` | log level of the `console` gem; the tests default it to `fatal` | `config/sus.rb:3` |
| `GROUP`, `MAX_MESSAGES`, `COUNT`, `SIZE`, `COMPRESSION` | knobs of individual example scripts | `examples/04`-`07` |
| `IP_*`, `PT_*` | hand-offs from a test to the child process it starts (`processing.rb`, `runner_integration.rb`); not user-facing | `test/integration/processing.rb:256-261,446-449`, `test/async/kafka/runner_integration.rb:342-350` |

`KAFKA_STORAGE_ERROR` is not an environment variable: it is the name of Kafka error code 56 (`errors/codes.rb:73`).

## 6. Working conventions

- Work in git worktrees under `.worktrees/<branch>` (the directory is in `.gitignore`); `main` is the default branch.
  Pushing, force-pushing and deleting branches need the owner's go-ahead; secrets and `.env` files are never committed.
- History is kept with merge commits (not squash): `git log --merges` shows one merge per pull request. All pushes in
  the project's history were plain fast-forwards.
- **Stacked pull requests** (a PR whose base is another PR's branch). From the 2026-11 handoff, GitHub behaviour that
  was not re-checked for this file: GitHub treats them as a stack and refuses `gh pr merge` and the plain REST merge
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
- Review history: until PR #17 every PR was reviewed by bots over many rounds and each real defect got a regression
  test that fails without its fix. Bot comments are leads to verify with a failing reproduction, not findings.
  PRs #20 to #34 are the seven stages of the 0.0.1 code review (see `RECOMMENDATIONS.md`), the idempotent first-batch
  sequence fix (#28), the SASL re-authentication guard (#31), the docs split and rewrite (#32, #33) and the
  changelog and version bump (#34).

### Pull request history

Merge commits, one per pull request (`git log --merges`). Numbers are GitHub pull request numbers; #11 was never used.

| PR | Content |
|---|---|
| #1 to #9 | The first stack: skeleton and plan; wire primitives and the code generator; RecordBatch v2, CRC-32C and compression; connection, version negotiation, cluster metadata, retries and error codes; producer; low-level consumer; consumer groups; processing and the async-runner integration; TLS, SASL and re-authentication |
| #10, #12 | CI `actions/checkout` v6; the first handoff document |
| #13 | Each Producer and consumer fetcher owns its Produce/Fetch connections on a shared Cluster |
| #14 | Secrets kept out of YAML, `as_json` and Marshal dumps |
| #15 | The public `batch_sealed` partitioner hook removed (the removal was completed in #20 to #34, see `CHANGELOG.md`) |
| #16, #17 | Release readiness (Apache-2.0 text in the gem, CHANGELOG); the runnable examples |
| #20 to #26 | Review stages: errors and primitives, first-run experience, metadata tracker, public types, producer split, `Member` state machine, client lifecycle and option schemas |
| #27 to #30 | Hot-path performance, the idempotent first-batch sequence fix (#28), encode/decode performance, cleanup |
| #31 | SASL re-authentication: park requests once the deadline has passed (INVESTIGATIONS section 5) |
| #32, #33 | Documentation split into `docs/*.md`, README shortened, guides rewritten |
| #34 | CHANGELOG for 0.2.0 and the version bump; later commits added the CI integration job |
| #44 to #56 | Option-name notes (B-39); a warning for ignored Cluster options (B-23); LeaveGroup reasons (B-29); pattern subscriptions (B-21); the coordinator lookup on `until_deadline` (B-26); the sticky assignor (B-19); Admin `create_partitions` and `alter_configs` (B-37); follower fetching (B-03); opt-in SASLprep (B-32). #53 fixed three flaky tests (shared-cluster teardown, coordinator lookup deadline, metadata count; test changes only, B-48); #54 fixed two flaky re-authentication tests (fake expiry timing, `FakeSasl#expiry_grace_ms`; test changes only, B-47); #55 synced docs/dev; #56 fixed two tests that expected one shared Metadata request (test changes only, B-49) |
| #57 to #68 | #57 synced docs/dev. #58 Admin group offsets: list, alter, reset, delete, with the new OffsetDelete API (B-37); #59 rack-aware Range and Sticky assignment (B-20); #60 the producer holds retries during a metadata round and uses Produce leader hints (B-49, B-14); #61 `async/kafka/testing` (B-24); #62 compression interop with a real broker and the Java tools, no codec change (B-07, B-44); #63 KIP-320 truncation detection with OffsetsForLeaderEpoch (B-02); #64 a second Fetch connection per broker (B-05); #65 one Metadata round when a watch starts (B-48); #66 Kafka 3.9.2 in the CI integration matrix (B-43); #67 real-broker integration tests for pattern subscriptions, the LeaveGroup reason, the sticky assignor (with a Java member), admin partitions and configs, and SASLprep (B-19, B-21, B-29, B-32, B-37; test changes only). #68 (merged as `b1ea123`): Admin group-coordinator retries raised from 3 to 8 attempts with an exponential backoff (a bug found against a fresh broker, B-37), and three flaky tests (compacted-topic interior hole, group_lifecycle heartbeat, `security_reauth.rb:42`; B-47) |

| #69 to #78 | #69 synced docs/dev. #72 OUT_OF_ORDER_SEQUENCE_NUMBER recovery with an epoch bump, KIP-360 (B-10); #71 stale-leader audit: older leader epochs ignored in the metadata cache, UNKNOWN_LEADER_EPOCH retried on the same leader, a deposed leader rerouted, KAFKA_STORAGE_ERROR refreshes, ListOffsets sends `current_leader_epoch`, admin NOT_CONTROLLER retries (B-17); #73 cooperative-sticky and incremental rebalancing, KIP-429 (B-19); #78 a three-broker cluster CI job (leader change, follower fetching, KIP-320 truncation by unclean election; B-02, B-03, B-14); #74 an OAuth client-credentials token provider, a JWT reader and OAUTHBEARER `authzid` (B-33); #77 `group_protocol: :consumer`, KIP-848 phase 1, and OffsetCommit/OffsetFetch v9 for everyone (B-18, B-45); #75 `instrumentation:` and `Metrics` (B-06); #76 producer transactions, phase 1 (B-12; merged as `388d28c`, the head of `main` when this was written). #70 (release prep for 0.3.0) was open |

PRs #18 and #19 have no merge commit in the history this table was built from (not looked up).

## 7. Known behaviour limits

Carried over from the 2026-11 handoff (section 5.4) and re-checked where the code allows. They are accepted
behaviour, not open tasks; the entries that could become work are also in `BACKLOG.md` (B-30).

- A batch that holds a single record larger than `max_batch_bytes` is sent as a singleton batch; only a batch with more
  than one record is split (`producer/accumulator.rb:532`). Matches the Java client. Re-verified.
- With idempotence, a partition keeps at most `max_in_flight` (at most 5) batches in flight
  (`producer/config.rb:118`, `producer/accumulator.rb:216`). The earlier handoff added that more than five distinct
  batches can be in flight after an unacknowledged one ("no sliding window"); not re-verified.
- Gzip data followed by trailing bytes is tolerated (a nit left as is). Not re-verified.
- Replaying parked requests after a SASL re-authentication: the handoff listed "replaying longer than the whole session
  lifetime" as a residual limit. `docs/SECURITY.md:114-120` now says a long backlog is released in chunks so a replay
  never runs past the session lifetime (`connection.rb:538` breaks the replay when `reauth_due?`); whether anything
  residual is left was not re-examined.
- A commit that is already on the wire is not recalled when a newer one is issued (the pool's waits are FIFO, so an
  overtaking commit could not be reproduced). A lookup (for example `end_offsets`) that keeps failing after the consumer
  closed still redials until its own `api_timeout`. Both not re-verified.
- Processing is at-least-once: records uncommitted at SIGTERM are redelivered; the processing integration test's
  union assertion relies on that. A client-side ASCII-only check for SCRAM user names was declined (other brokers may
  accept non-ASCII names).
- `acks: 0` confirms only that bytes were written to the socket: see `INVESTIGATIONS.md` section 2 (B-11).
- A `cluster:` passed to a client together with cluster options ignores those options and logs one warning per client
  (`client_lifecycle.rb`, `warn_ignored_cluster_options`; B-23).
- Follower fetching, KIP-320 truncation detection and a producer riding out a leader change were run against a real
  three-broker cluster (PR #78; B-03, B-02, B-14). Rack-aware assignment, the Produce leader hints (the cluster test
  does not prove that the KIP-951 hint was used) and the two-lane fetch were tested against the fake broker only (B-20,
  B-14, B-05); the stale-leader fixes of PR #71 (B-17) and the OUT_OF_ORDER_SEQUENCE_NUMBER epoch bump (B-10) likewise;
  SASLprep is off by default and NFKC uses Ruby's Unicode version (B-32). Eager sticky assignment was run against a Java member in both join orders (B-19); cooperative-sticky and `group_protocol: :consumer` have integration tests with a Java console consumer (PRs #73, #77; the cooperative run was not looked up here). A
  consumer holds up to two `:fetch` connections per broker (B-05). A position restored from a committed offset is
  validated against the log only after its first fetched batch (B-02).
- Transactions (B-12) use transaction protocol v1 only and were run against Kafka 4.0.0 only; `group_protocol: :consumer`
  is opt-in and experimental, and mixing protocols in one group is not supported (B-18). OffsetCommit and OffsetFetch
  are negotiated up to v9 for every consumer since PR #77 (the classic path is otherwise unchanged).
- A producer epoch bump after OUT_OF_ORDER_SEQUENCE_NUMBER can store a queued batch twice when its earlier attempt had an
  unknown outcome (the same rule as any producer id renewal; a batch an earlier attempt started to write is failed
  instead, B-10). `OAuth::Jwt` does not verify signatures (B-33). Instrumentation receivers run inline in the producing
  fiber (B-06).
