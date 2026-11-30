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
`security` (`security/up.sh` and `rake test:integration:security`), `restart` (`rake test:integration:restart`),
`cluster` (`rake test:integration:cluster:basic`), `cluster-chaos` (`rake test:integration:cluster:chaos`), see "The cluster suite" below,
and `network` (`rake test:integration:network`, see "The network suite" below).

To run against another broker version, set `KAFKA_VERSION` (an `apache/kafka` image tag; default `4.0.0`), for
example `KAFKA_VERSION=3.9.2 docker compose up -d`, then run the tests as above with `KAFKA_VERSION` still exported
(tests that depend on the broker version read it). CI's `integration` job runs 4.0.0 on Ruby 3.3 and 3.4, and 3.9.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0 (the
newest 3.x release and the latest patch of each newer 4.x line) on Ruby 3.4, through the same variable. The `security`,
`restart`, `cluster`, `cluster-chaos` and `network` jobs run on 4.0.0 and 4.4.0 (`test/integration/security/up.sh` also reads `KAFKA_VERSION`).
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
of a producer application (with a trap and `close`, and with Ruby's default handling: `Producer.open`, `close` in an
`ensure` and no close at all all flush every record; a second signal ends the process at once), and SIGTERM of a group
member (a plain `Consumer` and `Async::Kafka.consume`, with and without a trap, with a 30 s session timeout and a second
member: LeaveGroup is sent, the other member owns all partitions in under 10 s, `consume` commits exactly the finished
records, none lost or repeated). They take about 80 s.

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
  on the compose network (`CHAOS_CLIENT_IMAGE` to change it; it installs `async` and its dependencies at start, at the exact versions of `gems.locked`, so it needs network
  access) with bootstrap `broker1:9094,broker2:9094,broker3:9094`, the INTERNAL listener whose advertised names are the
  service names. `chaos_client.rb` runs the same workload there and reports in JSON lines. The host stops the leader of
  partition 0, takes the container off the network (its name stops resolving), connects it again with
  `docker network connect --ip` to a different address, waits 10 s and starts it. The client's socket factory records every
  address each name was dialled at; the test asserts it reached both the old and the new address of that broker, plus the
  shared checks above. The library resolves the host name on every connect (`TCPSocket.new(host, port)` in
  `Connection::DEFAULT_SOCKET_FACTORY`); neither `Cluster` nor the metadata code keeps a resolved address.

## The network suite

The in-process fake broker tests timeouts and disconnects, but not what a real broker and a real network do together,
so `test/integration/network/` puts a fault proxy between the clients and one Kafka broker.

**Toxiproxy, not `tc netem`.** [Toxiproxy](https://github.com/Shopify/toxiproxy) (`ghcr.io/shopify/toxiproxy`, pinned to
2.13.0) is a TCP proxy that is configured over an HTTP API, and the tests drive it from Ruby (`NfProxy` in
`support.rb`). That gives what these tests need: faults that start and stop in the middle of a run on connections that
are already open (latency with jitter, a bandwidth limit, a stall that holds the data until it is lifted, a connection
cut after N bytes, a TCP reset, a slow close, the whole proxy disabled), per direction, with no `NET_ADMIN` capability,
no root and no Linux-only tooling, so it runs the same on a CI runner and on a Mac with Docker Desktop. `tc netem`
would add real packet loss and reordering, but it needs a privileged container or host, shapes a whole interface (the
tests' own admin and read-back clients would be shaped too) and cannot reset or cut one connection mid-frame. Toxiproxy
works on the TCP stream, so it **cannot drop a packet**: TCP would retransmit one anyway, and what an application sees
of packet loss is a stall of a few hundred milliseconds to over a second plus jitter. The "lossy link" test injects
exactly that (random stall windows, about a fifth of the time, small slices and jitter).

**The proxied listener must advertise the proxy's address.** A client only uses the bootstrap address for its first
Metadata request; after that it connects to the address the broker advertises. `network/docker-compose.yml` therefore
gives the broker two client listeners: `DIRECT` (localhost:9094, advertised as itself; the tests' admin and read-back
clients use it and it is never faulted) and `PROXIED` (port 19092 inside the network, advertised as `localhost:29092`,
which is where Toxiproxy listens and forwards to `kafka:19092`). The clients under test bootstrap from
`localhost:29092`, so every connection of theirs, to the bootstrap address or to the advertised one, goes through the
proxy. The proxy itself ("kafka") is created and reset by the tests through the API on `localhost:8474`.

```sh
docker compose -f test/integration/network/docker-compose.yml up -d --wait
bundle exec rake test:integration:network   # sets KAFKA_NETWORK=1
docker compose -f test/integration/network/docker-compose.yml down -v
```

The container names are fixed (`kafka-network-broker`, `toxiproxy-network`) and the ports are 9094, 29092 and 8474 on
127.0.0.1, so the suite can run next to the other compose files (port 9092 is not used). `NETWORK_PROXIED`,
`NETWORK_DIRECT` and `TOXIPROXY_URL` override the addresses. CI runs it in the `network` job on Kafka 4.0.0 and 4.4.0
(about 5 minutes each).

Every test in `faults.rb` runs the same harness (`nf_run`): an idempotent `acks: :all` producer writes records of a
known content (their sequence number and filler) to explicit partitions of a 3-partition topic at a fixed rate, a
consumer group member reads them, and a fault is injected in the middle of the run and removed again. The clients get
`request_timeout: 3` and `request_timeout_overhead: 3` unless a test says otherwise (a request is given up after 6 s, a
Fetch after 3.5 s). A test passes only if

* every delivery handle was resolved without an error and the log (read back through the direct listener) holds every
  record exactly once, intact and in order per partition;
* the consumer saw every record intact, with no gap and in offset order, and no poll raised; redeliveries happen only
  after a rebalance that lost the partitions (the tests that cut the membership say so);
* the longest wait for an acknowledgement stays below the test's bound, and records produced 6 s after the fault ended
  are acknowledged within 3 s and consumed within 5 s by the same client objects (no recreation);
* after both clients are closed the process holds no more sockets and fibers than before it created them, and at the
  end of the run the producer holds at most 4 connections and the consumer at most 6;
* nothing hung: each run has a time limit and the clients are closed in `ensure` when a run fails.

The numbers of every run are printed per phase (acknowledgements per second, p50/p99/max wait for an acknowledgement,
p50/max time to the consumer), with the request errors, producer retries, connections made and lost, rebalances, and
sockets and fibers before and after.

Measured on Kafka 4.0.0 (100 records/s, 200 B, 3 partitions, one run; the CI logs have the numbers of 4.0.0 and 4.4.0):

| Test | Fault | Result |
|---|---|---|
| latency | +200 ms (jitter 50) each way for 8 s, then +1 s (jitter 300) for 12 s | no timeouts, no retries; max wait for an acknowledgement 0.8 s and 3.6 s (a round trip of 2 s gives about 2.4 s at p50), back to 10 ms as soon as it is removed |
| latency-over | +4 s each way (a round trip of 8 s, above the 6 s request deadline) for 16 s | requests time out (19 `RequestTimeoutError`s) and are retried, 0 acknowledgements during the fault, then 300 records/s of backlog and 10 ms waits; no duplicate, producer id not reset |
| lossy | random stalls of 0.2-1.2 s (about 20% of the time), slices of about 200 B, jitter | max wait 2 s; about 40 connections made and lost along the way; intact |
| slow-close | `slow_close` of 2 s and three proxy disabled/enabled flaps | max wait 1.3 s |
| bandwidth | 64 KB/s each way, 40 KB records at 3/s (max_batch_bytes 100 KB, fetch_max_bytes 150 KB, request timeout 10 s plus 5 s) | no frame corrupted, no timeout, max wait 6.1 s (the link is the bottleneck) |
| limit-data | every connection cut after 120 KB upstream or 80 KB downstream (mid-frame), 1 KB records at 150/s | about 60 reconnections, producer retries without duplicates, consumer resumes its position, max wait 0.13 s |
| reset-peer | six TCP resets that hit every connection at once | the producer gets `OutOfOrderSequenceNumber` for in-flight batches and resends them in order: no loss, no duplicate, no id reset, max wait 0.8 s |
| black-hole | both directions black-holed for 15 s, session timeout 6 s | requests time out after 6 s and the connections are replaced; the broker drops the member (generation 1 to 3), it rejoins and gets all 3 partitions back, 300 records are redelivered (nothing committed since the last auto commit); nothing lost |
| half-open | broker to client black-holed for 8 s, session timeout 30 s | requests (which the broker did execute) time out and are resent; the broker's idempotence deduplicates them; the member keeps its id and generation, no redelivery |
| proxy-down | proxy disabled for 15 s (nothing accepts, or accepts and closes), session timeout 10 s | 0 acknowledgements for 15 s, then recovery in about a second; the member is dropped and rejoins (generation 1 to 3) |

**Bandwidth and `request_timeout`.** A request has `request_timeout` plus `request_timeout_overhead` to be written and
fully answered, so on a slow link the bytes of one request or response must fit `rate x (timeout + overhead)`: 64 KB/s
and the defaults (30 s plus 10 s) allow about 2.5 MB. The Produce request is built from what has accumulated for the
broker (`max_request_bytes`, 8 MB by default) and a Fetch response can be up to `fetch_max_bytes` (50 MB by default;
1 MB per partition), so a link much slower than the data the client asks for makes those requests time out and be
retried forever. The test sizes the batches (100 KB), the Produce request (300 KB) and the Fetch response (150 KB) well
below the deadline and asserts no timeout. At 64 KB/s and the defaults, the same load (about 120 KB/s offered, batches
that stay below the deadline because a request carries what accumulated in a few seconds) also ran without a timeout
(manual run, 45 s), so that is not a guarantee: lower `max_request_bytes`, `max_batch_bytes`, `fetch_max_bytes` and
`max_partition_fetch_bytes` on a slow link, or raise `request_timeout_overhead`.

**Not covered**: real packet loss, reordering and duplication (needs `tc netem` or a lower layer), TLS or SASL
connections through the proxy, several brokers (the cluster suite covers leader changes), a proxy that corrupts bytes
(`TLS`/CRC would catch it, but nothing here injects it), DNS failures, the transactional producer under faults, and
the KIP-848 consumer protocol.

## The soak

The unit tests check that internal tables shrink and buffers stay bounded; `soak/run.rb` measures it against a real
broker over time. It is not part of `bundle exec sus` (it lives outside `test/`; only its trend arithmetic,
`soak/analysis.rb`, has a unit test, `test/soak_analysis.rb`).

```sh
docker compose up -d
SOAK_DURATION=300 bundle exec rake soak          # ~5 minutes; KAFKA_BOOTSTRAP defaults to localhost:9092
```

One reactor runs: an idempotent producer (`SOAK_RATE` records/s over 8 topics of 3 partitions, plus the newest churn
topic), topics created every `SOAK_CHURN_EVERY` seconds and deleted two generations later (the producer's per-topic
state and the pattern-subscribed processor's metadata must forget them; `metadata_max_idle` is 30 s), a `Processor`
with a topic pattern, a consumer group whose members join and leave (a rebalance each time), an `Admin` making
periodic calls (and opening a short-lived second one), and a connection storm every `SOAK_STORM_EVERY` seconds (a
`socket_factory` that remembers the sockets and shuts them all down). In CI the workflow also restarts the broker's
container every few minutes.

Every `SOAK_INTERVAL` seconds (10) after a full `GC.start` it samples RSS, `GC.stat` (live slots, old objects,
allocated and freed totals), open file descriptors, the number of live instances of `Connection`, `Async::Task`,
`Fiber`, `Thread`, `IO` (and, as `live_tasks`, only the unfinished tasks), producer `Batch`, consumer `PartitionBuffer`, `Producer` and `Consumer` (one
`ObjectSpace.each_object` pass), and the workload counters (produced, delivered, processed, errors, storms, ...). The
samples go to `SOAK_CSV` (`soak-samples.csv`).

Pass/fail looks only at the samples after the warm-up (`SOAK_WARMUP`, 20 % of the run, at most 3 minutes). For each
series it compares the median of the first quarter of those samples with the median of the last quarter (medians,
because members joining and leaving put a sawtooth on every count) and fails the run when the last exceeds the first by
more than the series' slack: memory-like series (`heap_live_slots`, `old_objects`: 10 %, `rss_kb`: 20 % plus 16 MB, because a broker outage leaves a malloc high-water mark of buffered batches behind, a step per restart and flat in between) by a
percentage, counts that must return to a baseline (`fds`, `connections`, `tasks`, `live_tasks`, `fibers`, `threads`, `ios`, `batches`,
`buffers`, `producers`, `consumers`) by a few units (the `LIMITS` table in `soak/run.rb`; `SOAK_SLACK_<COLUMN>` overrides
one). The report also prints the least-squares slope per minute and the fitted growth of every series, and the 15
largest object-count changes by class between the first and the last post-warm-up sample, which is where to start
looking when a series fails, together with the live tasks by annotation and the finished-but-still-referenced tasks (with the classes referencing a few of them) printed at the end (then add `ObjectSpace.trace_object_allocations` around the suspect class). A run in which
nothing was delivered or processed fails too. `SOAK_NO_FAIL=1` reports without failing.

CI: `.github/workflows/soak.yaml`, on `schedule` (nightly, 30 minutes) and `workflow_dispatch` (inputs
`duration_minutes`, default 10, and `restart_every_minutes`, default 4; 0 never restarts), never on pull requests, one
Kafka 4.0.0 broker from `docker-compose.yml`. The samples and the log are uploaded as the `soak-samples` artifact. A new
dispatch on the same ref cancels the running one.

Not covered: a multi-broker cluster (leader changes under load, see the cluster suite), TLS/SASL connections (and
re-authentication), transactions, the KIP-848 consumer protocol, compression codecs, and runs longer than the
nightly 30 minutes (a leak slower than the slack over that window would not show).
