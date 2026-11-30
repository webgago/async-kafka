# Tests

```sh
bundle exec sus                    # unit tests: no network, no Docker (an in-process fake broker)
```

TLS and SASL are tested against the same fake broker (a TLS listener with certificates generated at test time, a
SASL server with its own RFC-formula SCRAM implementation) and live: `test/integration/security/up.sh DIR` starts one
container `asynckafka-m8` (apache/kafka `${KAFKA_VERSION:-4.0.0}`, ports published on 127.0.0.1 only: its anonymous PLAINTEXT listener is a superuser endpoint; `BIND_ADDRESS` overrides) with PLAINTEXT 9092, SSL 9093, SASL_PLAINTEXT 9094, SASL_SSL 9095, a
mutual-TLS listener 9096 and an SSL listener with a wrong-host certificate 9097 (`connections.max.reauth.ms=5000` on
the SASL listeners; keystores are made inside the container with `keytool`; the CA and client certificate are copied
into `DIR`), then `KAFKA_SECURITY_DIR=DIR bundle exec rake test:integration:security`; `down.sh` removes the container.

Integration tests need a real broker. They are inert unless `KAFKA_BOOTSTRAP` is set:

```sh
docker compose up -d               # the repo's single-node KRaft broker on localhost:9092
bundle exec rake test:integration  # sets KAFKA_BOOTSTRAP=localhost:9092 if unset
docker compose down -v
```

CI runs these integration tests automatically on pushes to `main` (not on pull requests), against the broker from
the repo's `docker-compose.yml`, with `KAFKA_CONTAINER` set and the `runner` bundler group enabled; see
`.github/workflows/test.yaml`. The same workflow has three more jobs with the same triggers, each on its own runner
(so the brokers do not clash on port 9092): `examples` (`rake test:integration:examples` against
`examples/docker-compose.yml`; locally `EXAMPLES_RUNNER=1` also runs `examples/consume.rb` with async-runner),
`security` (`security/up.sh` and `rake test:integration:security`), `restart` (`rake test:integration:restart`) and
`cluster` (`rake test:integration:cluster`, see "The cluster suite" below).

To run against another broker version, set `KAFKA_VERSION` (an `apache/kafka` image tag; default `4.0.0`), for
example `KAFKA_VERSION=3.9.2 docker compose up -d`, then run the tests as above with `KAFKA_VERSION` still exported
(tests that depend on the broker version read it). CI's `integration` job runs 4.0.0 on Ruby 3.3 and 3.4, and 3.9.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0 (the
newest 3.x release and the latest patch of each newer 4.x line) on Ruby 3.4, through the same variable. The `security`,
`restart` and `cluster` jobs run on 4.0.0 and 4.4.0 (`test/integration/security/up.sh` also reads `KAFKA_VERSION`).
The jobs run in parallel, so the extra versions add runners, not wall-clock time.

Any broker works (`KAFKA_BOOTSTRAP=host:port`); the tests create the 3-partition topic `async-kafka-it`
(`KAFKA_TEST_TOPIC` to rename) themselves and assume the broker advertises `localhost:9092`.

Tests that restart the broker's container run with `KAFKA_RESTART_TEST=1`; `rake test:integration:restart` runs each
integration file in its own process with the flag (a restarted broker is awaited until it answers before a test ends).

The consumer group tests (`test/integration/consumer_groups.rb`) compare the group's view with
`kafka-consumer-groups.sh --describe` and share groups with Kafka's own `kafka-console-consumer.sh`; they need
`KAFKA_CONTAINER` and a broker with `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000` and
`KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0` (both are set in `docker-compose.yml` and in
`examples/docker-compose.yml`; a broker started from an older copy of the examples file lacks the first one and
answers `INVALID_SESSION_TIMEOUT` (code 26) to the 3-4 s session timeouts, so recreate it); some of them wait 15 s
on purpose (a handler much longer than the session timeout). With the examples file the container is
`async-kafka-examples-kafka-1`, so pass `KAFKA_CONTAINER` explicitly.

One of the group tests runs two of our `group_protocol: :consumer` members (KIP-848) together with the Java console
consumer (`--consumer-property group.protocol=consumer`). Kafka 4.0 serves that protocol with no configuration, but its
heartbeat interval defaults to 5 s (minimum 5 s), so `docker-compose.yml` sets
`KAFKA_GROUP_CONSUMER_MIN_HEARTBEAT_INTERVAL_MS=500` and `KAFKA_GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS=1000` (classic
groups ignore them). The test skips itself on a broker that does not advertise ConsumerGroupHeartbeat (3.9).

The consumer integration tests (`test/integration/consumer.rb`) compare what the consumer returns with the broker's
`kafka-console-consumer.sh` and `kafka-get-offsets.sh`, generate transactions with `kafka-producer-perf-test.sh` (one
run is killed in the middle of a transaction so the broker aborts it), and read a compacted topic. They need the
same `KAFKA_CONTAINER`; start the broker with a faster transaction and log cleaner cadence for that
(`KAFKA_TRANSACTION_ABORT_TIMED_OUT_TRANSACTION_CLEANUP_INTERVAL_MS=1000`, `KAFKA_LOG_CLEANER_BACKOFF_MS=200`;
otherwise those two tests just wait longer, up to 40 s and 45 s, and report if compaction did not finish).
`KAFKA_RESTART_TEST=1` also restarts the broker in the middle of consuming.

The processing tests (`test/integration/processing.rb`, same `KAFKA_CONTAINER` needs, plus the runner group for the
last part) compare committed offsets with `kafka-consumer-groups.sh`, kill a consuming Ruby process with SIGKILL and
run the real `async-runner` executable (`--forked` and `--threaded`, SIGTERM, exit codes); they take a few minutes.

The process tests (`test/integration/process_kills.rb`, only `KAFKA_BOOTSTRAP` needed: topics and groups go through
the Admin API, the group tests use session timeouts of 6 s and more) run the clients in child Ruby processes
(`Process.spawn`), make each child log what it did after every step (one line per event) and compare that log
with the real contents of the topic and the group. Every child is killed in `ensure`. They cover SIGKILL of an
idempotent producer (acknowledged records present exactly once at the acknowledged offset, a gap-free prefix per partition,
duplicates only from the application's own resend), SIGKILL of a transactional producer (in the middle of a
transaction: aborted by the new owner of the id within about a second and invisible to `read_committed`; a still-living
old producer fenced with `ProducerFencedError`; around `commit_transaction`: all or nothing, acknowledged commits
visible), of a consume-transform-produce loop (before and after `send_offsets_to_transaction`, and at arbitrary moments,
twice in a row: every input in the output exactly once, group offsets equal the input end offsets), SIGTERM and SIGINT
of a producer application (with a trap and `close`: all records flushed; with Ruby's default handling: what is lost),
and SIGTERM of a group member (a plain `Consumer` and `Async::Kafka.consume`, with a 30 s session timeout and a second
member: LeaveGroup is sent, the other member owns all partitions in under 10 s, committed offsets equal the finished
records, none lost or repeated; without a handler the group waits for the session timeout). They take about 80 s.

The compression tests (`test/integration/compression.rb`, `KAFKA_CONTAINER` required, the snappy, extlz4 and zstd-ruby
gems installed) write snappy, lz4 and zstd batches with our producer and read them with `kafka-console-consumer.sh`,
write them with `kafka-console-producer.sh` and `kafka-producer-perf-test.sh` (Java client, batches of several hundred
KB) and read them with our consumer, and check the stored codec with `kafka-dump-log.sh`; they take a few minutes
(each Java tool starts a JVM).

The producer integration tests (`test/integration/producer.rb`) read records back with the broker's own
`kafka-console-consumer.sh` and `kafka-dump-log.sh`, which run inside its Docker container. Name the container
to enable those checks (without it only the client-side checks run):

```sh
docker compose up -d
KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec rake test:integration
# also restart the broker in the middle of a produce run (restarts that container!):
KAFKA_RESTART_TEST=1 KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec rake test:integration
```

`KAFKA_LOG_DIR` (default `/tmp/kafka-logs`, the apache/kafka image's) tells the tests where the segments live;
segments are copied into a temporary directory and removed afterwards.

## The cluster suite

The single-broker tests cannot show what a leader change, a rack-aware replica selector or an unclean election do to
the clients, so `test/integration/cluster/` runs against three brokers. `cluster/docker-compose.yml` starts a dedicated
KRaft controller (`kafka-cluster-controller`; a separate node, so stopping brokers never costs the metadata quorum)
and three Kafka brokers (`kafka-cluster-b1` to `b3`, node ids 1 to 3, `broker.rack` r1 to r3,
`replica.selector.class=RackAwareReplicaSelector`, replication factor 3, `min.insync.replicas=2`,
`replica.lag.time.max.ms=5000`), advertised on `localhost:19092`, `29092` and `39092`. It does not touch port 9092.

```sh
docker compose -f test/integration/cluster/docker-compose.yml up -d --wait
bundle exec rake test:integration:cluster   # sets KAFKA_CLUSTER=1, one process per file
docker compose -f test/integration/cluster/docker-compose.yml down -v
```

The tests stop and start the broker containers with `docker stop` / `docker start` and leave all three running (each
test restores them and waits for the full ISR in `ensure`). CI runs them in the `cluster` job, with the same triggers as
the other integration jobs. The files are inert unless `KAFKA_CLUSTER` is set.

* `producer_leader_change.rb`: an idempotent `acks: :all` producer writes about 900 records to a 3-partition,
  3-replica topic at roughly 200 records/s while the container of partition 0's leader is stopped. Every record
  must be acknowledged, read back exactly once (in offset order per partition) and the producer id must not be reset.
  The test prints the number of Metadata requests before and after the stop (the Produce NOT_LEADER_OR_FOLLOWER hint of
  KIP-951 spares the refresh when the old leader is still alive to answer; a stopped broker is noticed by the closed
  connection).
* `group_coordinator_kill.rb`: the broker that is the group coordinator is killed with `docker kill` (a hard death, no
  goodbye) first while a member is joining (the first member's `on_revoked` holds the rebalance open, so the group is in
  PreparingRebalance with a JoinGroup pending), then in the middle of a stream of synchronous commits. After the first
  kill both members must settle on a complete, disjoint assignment with the new coordinator describing a Stable group of
  two, read 600 new records exactly once and have their commits (600 in total) on the new coordinator. After the second
  one every commit acknowledged before or after the kill must be at least that high in the committed offsets, the consumer
  must have sent FindCoordinator again, and the group must be Stable.
* `follower_fetching.rb`: a consumer with `client_rack` set to the rack of a follower reads from that follower (the
  position's `preferred_replica` is the follower and, counted through the connections, the Fetch requests for new records
  go to the follower and none to the leader); after the follower is stopped it keeps reading, from the leader.
* `log_truncation.rb` (KIP-320): a topic with `min.insync.replicas=1` and `unclean.leader.election.enable=true`.
  The two followers are stopped and the ISR shrinks to the leader, 30 more records go to it only, two consumers read
  everything (position 50), then the leader is stopped and one stale follower (log end 20) is started and elected.
  The consumer with `auto_offset_reset: :none` gets `LogTruncationError` (offset 50, divergent offset 20), the one with
  `:earliest` logs the truncation warning and reads the new records from offset 20. The recipe is deterministic because
  the ISR is checked at each step (the test waits for the ISR to be exactly the leader before producing and for the
  election before reading).
