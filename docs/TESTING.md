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
`cluster` (`rake test:integration:cluster:basic`) and `cluster-chaos` (`rake test:integration:cluster:chaos`), see "The cluster suite" below.

To run against another broker version, set `KAFKA_VERSION` (an `apache/kafka` image tag; default `4.0.0`), for
example `KAFKA_VERSION=3.9.2 docker compose up -d`, then run the tests as above with `KAFKA_VERSION` still exported
(tests that depend on the broker version read it). CI's `integration` job runs 4.0.0 on Ruby 3.3 and 3.4, and 3.9.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0 (the
newest 3.x release and the latest patch of each newer 4.x line) on Ruby 3.4, through the same variable. The `security`,
`restart`, `cluster` and `cluster-chaos` jobs run on 4.0.0 and 4.4.0 (`test/integration/security/up.sh` also reads `KAFKA_VERSION`).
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
test restores them and waits for the full ISR in `ensure`). CI runs them in the `cluster` job (`rake test:integration:cluster:basic`)
and the chaos tests (below) in the `cluster-chaos` job (`:chaos`), with the same triggers as the other integration jobs;
`rake test:integration:cluster` runs both. The files are inert unless `KAFKA_CLUSTER` is set.

* `producer_leader_change.rb`: an idempotent `acks: :all` producer writes about 900 records to a 3-partition,
  3-replica topic at roughly 200 records/s while the container of partition 0's leader is stopped. Every record
  must be acknowledged, read back exactly once (in offset order per partition) and the producer id must not be reset.
  The test prints the number of Metadata requests before and after the stop (the Produce NOT_LEADER_OR_FOLLOWER hint of
  KIP-951 spares the refresh when the old leader is still alive to answer; a stopped broker is noticed by the closed
  connection).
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

### The chaos tests

`chaos_pause.rb`, `chaos_rolling_restart.rb`, `chaos_full_outage.rb` and `chaos_new_ip.rb` (`rake test:integration:cluster:chaos`,
about 7 minutes on a laptop and 5 to 6 in CI, where the job `cluster-chaos` runs them on Kafka 4.0.0 and 4.4.0 next to `cluster`) disturb the cluster while
clients are working, and check what the clients did. `chaos_workload.rb` is the traffic: an idempotent `acks: :all` producer
writing about 200 records/s, each to an explicit partition of a 3-partition, 3-replica topic (`min.insync.replicas=2`), and a
consumer group of two members (committing after every batch) reading them. The same producer and consumers stay in use for the
whole scenario: they are never recreated. In `finish` the workload compares the acknowledgements with what the consumers got
and `chaos_support.rb` asserts, for every scenario:

* every handle settled (none hangs) and, where the scenario is sized so, none failed (otherwise it fails with an `...Error`);
* every acknowledged record was read, at the partition (and, when the report has it, the offset) it was acknowledged at;
  no gap in the offsets the consumers saw, no value twice in the log (the producer's idempotence), no value that was never
  produced, values in produce order per partition;
* a record may reach the application again only after the group took or lost a partition (at most one uncommitted batch of 100
  per revoke or lost callback), and not at all without one;
* stalls are bounded: the longest time from `produce` to the acknowledgement, and the longest gap between two records new to
  the application, each stated per scenario;
* no growth: threads, live fibers and open sockets (after a GC) between the steady state before the disturbance and after the
  recovery (small slack, the clients reconnect), and, tightly (one socket, four fibers), between before the clients existed
  and after they were closed;
* nothing logged at `error` level. Every run prints the measured stalls, the slowest acknowledgements, the rebalances,
  warnings and resource samples.

Each scenario runs with both group protocols (`:classic` and `:consumer`, KIP-848; the compose file lowers the broker's
timings for the latter, `group.consumer.session.timeout.ms=6000`) except where noted.

* `chaos_pause.rb`: `docker pause` on the leader of partition 0 (every process frozen, sockets open, nothing answers: a long
  GC pause or a network black hole). A freeze of 25 s, longer than `request_timeout` (8) and the session timeout (6), must
  end with the zombie fenced and nothing lost (measured on a laptop: longest acknowledgement 18 s, longest gap for the
  consumers 11 to 15 s; bound: freeze + 30 s). A freeze of 2 s (classic protocol only) must cause no error at all: no
  rebalance, no consumer error, no warning, no failed record.
* `chaos_rolling_restart.rb`: `docker restart` of broker 1, 2 and 3 one by one, each after every partition has its full ISR
  again and 200 more records got through (about 20 s per broker). Measured: acknowledgements 1.2 to 1.5 s, consumer gap 2.4 to
  3 s; bound 20 s. It moves the leaders and the group coordinator at least once.
* `chaos_full_outage.rb`: all three brokers stopped (`docker stop -t 15`, in parallel), 20 s without a broker (the producer
  buffers about 3800 records meanwhile), then all started. Everything accepted must be delivered within `delivery_timeout`
  (120 s, a bound of about a minute is needed) and the group must resume from its committed positions. Measured: stall 40 to
  46 s; bound outage + 60 s. A few records are redelivered (the commits that failed while the coordinator was gone).
* `chaos_new_ip.rb`: a broker returns on a new IP, as a rescheduled Kubernetes pod does. The test process runs on the host,
  where the brokers are reached through mapped ports and an IP never changes, so the client runs in a `ruby:3.4` container
  on the compose network (`CHAOS_CLIENT_IMAGE` to change it; it installs the `async` gem at start, so it needs network
  access) with bootstrap `broker1:9094,broker2:9094,broker3:9094`, the INTERNAL listener whose advertised names are the
  service names. `chaos_client.rb` runs the same workload there and reports in JSON lines. The host stops the leader of
  partition 0, takes the container off the network (its name stops resolving), connects it again with
  `docker network connect --ip` to a different address, waits 10 s and starts it. The client's socket factory records every
  address each name was dialled at; the test asserts it reached both the old and the new address of that broker, plus the
  shared checks above. The library resolves the host name on every connect (`TCPSocket.new(host, port)` in
  `Connection::DEFAULT_SOCKET_FACTORY`); neither `Cluster` nor the metadata code keeps a resolved address.
