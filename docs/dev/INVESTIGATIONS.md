# Investigations

Detailed records of the investigations done on 0.2.0 (`07c3069`), so the work can be picked up without redoing them.
Each section has the same parts: Summary, Established facts (with evidence), Not established, Reproduction, Related
backlog ids. Nothing here is a plan: the "ideas" are listed to record what was considered, not to rank them.
Reproduction scripts are in [`repro/`](repro/README.md). Code references are `file:line` on this tree.

Contents:

1. [OUT_OF_ORDER_SEQUENCE_NUMBER retry loop](#1-out_of_order_sequence_number-retry-loop)
2. [acks=0 record loss](#2-acks0-record-loss)
3. [Shared local broker configuration](#3-shared-local-broker-configuration)
4. [Java option names in the option schemas](#4-java-option-names-in-the-option-schemas)
5. [SASL re-authentication late-timer race](#5-sasl-re-authentication-late-timer-race)

---

## 1. OUT_OF_ORDER_SEQUENCE_NUMBER retry loop

### Answer (PR #72, B-10)

**Resolved in the code; the record below is the state at 0.2.0.** `Sender#out_of_order` now separates the two cases the
old code lumped together. When an earlier sequenced batch of the partition is still unacknowledged and the batch is not
the next expected one, the batch arrived too early and is retried unchanged. Otherwise the sequence state is lost: the
epoch is bumped (`Idempotence#bump_epoch!`, InitProducerId v3+ with the current producer id and epoch, KIP-360), every
partition restarts at sequence 0 and the queued batches are re-encoded and resent in order; a refused bump (47, 90, 59)
falls back to a new producer id, and a broker without InitProducerId v3 gets the id renewal. A batch that an earlier
attempt had started to write is failed with the broker's error instead of being resent (it may be stored already).
Re-run on `388d28c`: `docs/dev/repro/oosn_repro.rb` no longer stalls. All three cases settle after about 0.17 s with
`ProducerFatalError` after 5 resets (6 Produce requests, base sequences `[1]` then `[0]`, 6 InitProducerId requests,
because the scripted broker answers 45 forever); the script was rewritten to assert that, and the recovery with a
broker that does stop answering 45 is covered by `test/async/kafka/producer_epoch_bump.rb`. Still not established: that a
real broker sends 45 in the "behind" case, and any run of the fix against a real broker. The sections below are kept as
written at 0.2.0; where a line says "today" in the past tense of the old code it describes the code before PR #72.

### Summary

For an idempotent producer, when the broker answers a batch with `OUT_OF_ORDER_SEQUENCE_NUMBER` (error code 45) and the
batch's `base_sequence` is not equal to the partition queue's `acked_sequence` (the batch is "behind" what was already
acknowledged, or "ahead" of it with a gap), `Sender` retries the identical batch: same bytes, same producer id, same
`base_sequence`. Nothing changes between attempts, so the loop ends only when the delivery timeout fires; the producer
id is renewed only then. Later batches of the partition wait behind the stuck one. Only the equal case recovers by
resetting the producer id. A real broker producing 45 in the "behind" situation was not shown; the state was forced in
the in-process fake broker.

### Established facts

Code (this tree):

- `Sender#handle_partition` treats 45 for an idempotent producer at `lib/async/kafka/producer/sender.rb:239-246`: if
  `batch.base_sequence == queue.acked_sequence` it calls `reset_and_retry`, otherwise (behind or gap) `retry_or_fail`.
  The code comment says the "otherwise" case means an earlier batch is unacknowledged and ours "simply arrived too
  early".
- `DUPLICATE_SEQUENCE_NUMBER` (46) is treated as delivered, reported with offset -1 (`sender.rb:233`).
- `retry_or_fail` (`sender.rb:302-313`) increments `batch.attempts`, fails the batch only when `attempts > config.retries`
  (default `INT32_MAX`, `producer/config.rb:49`), otherwise sets `retry_at` from the backoff and requeues the batch
  (`Accumulator#requeue`, `producer/accumulator.rb:253-259`, reinserted by `serial`, so it precedes newer batches).
- A batch keeps its encoded bytes, producer id/epoch and base sequence for every retry; only an idempotence reset
  drops them (`producer/batch.rb:23-26`). So every retry carries the same `base_sequence`.
- `reset_and_retry` (`sender.rb:315-318`) calls `Idempotence#reset!` (`producer/idempotence.rb:111`), which requests a
  fresh producer id and renumbers every partition from 0 once nothing is in flight, then retries. Without further
  progress, `MAX_RESETS_WITHOUT_PROGRESS = 5` consecutive resets make the producer fail with `ProducerFatalError`
  (`idempotence.rb:30,111-117`).
- The delivery timeout ends the loop: `Dispatcher#expire_batches` (`producer/dispatcher.rb:134-139`) resets the
  producer id for a sequenced expired batch and settles it with `DeliveryTimeoutError` (message built at `:143-150`,
  includes the retry count and the last error). `Sender` has a second path for a request abandoned because a batch ran
  out of budget (`sender.rb:159-178`, `release_sequence` at `:292-300` also resets).
- `Sequence.later?` (`producer/batch.rb:18`) is used only in `delivered` (`sender.rb:273`) to move `acked_sequence`
  forward; the 45 path does not consult it.
- The equal case is covered by an existing test: `test/async/kafka/producer_delivery.rb:572-580` ("recovers from an
  out-of-order error for the batch that should have been next": second id, sequences `[0, 0]`).

Measurements (fake broker, one partition, `delivery_timeout: 2`, tiny batches, every Produce answered with 45; the hook
forces `queue.acked_sequence` on the first request seen; a first batch with sequence 0 was acknowledged beforehand so
`acked_sequence` is 1; the second batch has `base_sequence` 1). First recorded by an investigation run, re-run on this
tree for this document:

| Case | acked forced to | Settled after | Outcome | Produce requests | base_sequences seen | InitProducerId requests |
|---|---|---|---|---|---|---|
| BEHIND | 3 | 2.0 s | `DeliveryTimeoutError` | 40 (first run), 41 (re-run) | only `[1]` | 1 |
| GAP | 0 | 2.0 s | `DeliveryTimeoutError` | 41 (first run), 40 (re-run) | only `[1]` | 1 |
| CONTROL (equal) | 1 | 0.19 s | resets and renumbers (`[1]` then `[0]`), then `ProducerFatalError` after 5 resets because the scripted broker never stops answering 45 | 6 | `[1]`, `[0]` | 6 |

Retries come at 0.000, 0.013, 0.035, 0.083 ... 1.977 s (jittered exponential backoff); the request count therefore
varies by one or two between runs. The single `InitProducerId` is the producer's first acquisition; `resets_total=1` is
the reset caused by the expiry itself, not by the 45.

How it was provoked: the fake broker (`test/async/kafka/fake_broker.rb`) serves one connection serially, so the natural
race (a later batch acknowledged while an earlier batch's 45 is still on the wire) cannot occur; the hook of
`produce_hook` sets `queue.acked_sequence` the moment the broker sees the batch instead.

How a real broker could produce the state (reasoned from the protocol, not observed):

- A batch N was stored but its response was lost, batch N+1 was stored and acknowledged (so `acked_sequence` moved past
  N), then N is retried. The broker normally answers `DUPLICATE_SEQUENCE_NUMBER` (46) for a batch among the last five it
  remembers for that producer; if N is no longer among them, or the producer state expired or was lost (log truncation
  or retention, producer-state expiry), it answers 45.
- Partition leadership moves to a replica that lacks the producer's state.

What the Java client does (recollection of the Kafka source, not verified in this work): for an out-of-order sequence
error it bumps the producer id and resequences the in-flight batches, or fails the batch when it is certain the batch is
a duplicate. Treat as unverified.

### Not established

- That a real broker sends 45 for an already acknowledged sequence in practice (only reasoned scenarios above).
- Whether the behaviour matters for transactional producers (none existed at 0.2.0; since PR #76 a transactional producer
  bumps the epoch through `Transaction#sequence_error!` instead of `Sender#out_of_order`, B-12).
- The exact behaviour of the Java client (above).
- Whether the later batches queued behind the stuck batch are in fact blocked in every configuration: the investigation
  states it from the design (batches leave a partition queue from its head, PLAN milestone 5 notes); the measurements
  above used one batch.

### Reproduction

```sh
ASYNC_RUNNER_PATH=/path/to/async-runner bundle exec sus docs/dev/repro/oosn_repro.rb   # fake broker, under 2 s
```

(`ASYNC_RUNNER_PATH` is only needed when the bundle cannot resolve the optional runner group, see `STATUS.md`.) Since
PR #72 the script asserts the fixed behaviour, not the stall: 3 tests pass and the output lists, per case, the settle
time (about 0.17 s), the request count (6), the distinct base sequences (`[1]`, `[0]`) and the `InitProducerId` count
(6). Before PR #72 (at 0.2.0) the same script showed the 2.0 s `DeliveryTimeoutError` of the table above; to see that,
check out `755f13d^1` (main before the merge of #72). The script's header explains the forced state.

### Ideas (recorded at 0.2.0; the first, second and third were taken in PR #72, in a different form)

- On 45 where `Sequence.later?(queue.acked_sequence, batch.base_sequence)` holds (the batch is behind what was
  acknowledged), reset at once as in the equal case, or fail the batch with an ambiguous error when resending is not
  allowed.
- For the gap case keep the retry path while an earlier batch is genuinely pending; add a bound so a gap with no earlier
  pending batch also resets.
- A regression test along the lines of the repro, with a second real in-flight request if the fake broker can be made
  to serve one.

### Related backlog ids

B-10 (this behaviour, DONE), B-17 (stale-leader handling, the neighbouring retry classification, DONE), B-12 (transactions).

---

## 2. acks=0 record loss

### Summary

With `acks: 0` the producer reports a record as delivered (offset -1) once its bytes were written to the socket. When
the broker cannot serve the Produce request it cannot answer, so it drops the records of the failing partition and closes
the connection; the producer never learns. Observed on a real broker: a topic created milliseconds before the first
Produce. The loss is real broker-side loss, not a close/flush problem. The same shape (create a topic, produce with
acks 0 immediately) is the acks=0 scenario of `test/integration/producer.rb`.

### Established facts

Sender and connection (this tree):

- The acks 0 branch of `Sender#deliver` sends with `response: false` and then calls `acknowledge_unconfirmed`
  (`producer/sender.rb:112-116`).
- `acknowledge_unconfirmed` (`sender.rb:198-206`) marks the batches done and settles each with a `DeliveryReport` of
  offset -1 immediately after the write returned.
- `Connection#send_without_response` (`connection.rb:269-285`) calls `write_request(..., track: false)`
  (`connection.rb:344-358`), which only does `@io.write(prefix, head, body)` on a plain `TCPSocket`
  (`connection.rb:41`, `DEFAULT_SOCKET_FACTORY`). That returns once the kernel has the bytes; nothing is pending
  afterwards (`track: false`), so a later connection close does not fail the earlier, already settled batches.
- `Producer#flush` (`producer.rb:186`) waits until every handle is settled, which for acks 0 means "written to the
  socket"; `#close` (`producer.rb:198`) flushes and shuts down. Neither waits for a broker acknowledgement, because
  there is none.

Observations on a real broker (apache/kafka 4.0.0, KRaft, one node; a topic with 2 partitions; 3 rounds of 40 records
with `linger: 0.02`, `acks: 0`, `idempotent: false`, handles awaited and `flush` after each round, then `close`):

- Loss rate: 2 of 60 iterations of `acks0.rb` lost records (iteration 22 stored 64 of 120, iteration 56 stored 104
  of 120). Three more losses appeared in the instrumented runs (`acks0_trace.rb` 6th iteration 64 stored;
  `acks0_trace2.rb` 16th iteration 24 stored with per-partition `[0, 24]`, and a third run's 3rd iteration 96 stored
  with `[48, 48]`), which were stopped early, so no clean total exists for them.
- Whole batches are lost, never part of one: the missing counts (56, 16, 96, 24) are sums of the per-round batch sizes
  (24 records for partition 1 and 16 for partition 0 in every round).
- No visibility delay: polling the end offsets at 0, 0.5, 1.5, 3, 6 and 10 s after `close` gave constant values, for
  example `[64, 64, 64, 64, 64, 64]` and `[24, 24, 24, 24, 24, 24]`. The records never reach the log.
- Not a close or flush problem: every iteration, lossy ones included, logged `acked_at_close=120/120`, and the three
  Produce writes (2781 bytes each) all happened before "closing". In a lossy iteration an early batch was missing
  (partition 1 x 24) while partition 0 had all its batches. `Producer#close` itself behaves as documented.
- The broker side: the broker log of a lossy run showed `Topic and partition to exceptions: <topic>-0 -> null,
  <topic>-1 -> org.apache.kafka.common.errors.NotLeaderOrFollowerException (kafka.server.KafkaApis)`, and the log
  directory of partition 1 was created after the Produce (by about 20 to 40 ms). With acks 0 a failed request cannot be
  answered, so Kafka drops the records and closes the connection.
- The client side of the same event: `terminate localhost:9092 ... closed the connection before a response frame` about
  20 ms after the first Produce write (`acks0_trace2.rb` log, `Connection#terminate`).
- Controls: `acks: 1` on the same flow stored 120 of 120 in 60 of 60 iterations (the response carries NOT_LEADER, the
  batch is retried); `acks: 0` with a 2 s pause after creating the topic (`WARM=2`) stored 120 of 120 in 60 of 60.
- A deterministic reproduction with the in-process fake broker: `acks0_fake_repro.rb` makes `produce_hook` return
  `FakeBroker::Disconnect` on the first Produce. Result (re-run on this tree): 15 of 15 handles resolve with offset -1,
  the broker saw 3 Produce requests and stored 10 of 15; exit status 1. It failed 5 of 5 times in the original
  investigation.

Relation to the integration test: the acks 0 scenario of `test/integration/producer.rb` (`:156`, topic created at `:157`,
three rounds of 40 records at `:160-163`, read-back with a comment "give the broker a moment" at `:173`) has the same
shape; its reported fractions (24, 56 and 104 of 120) fit whole 24-record and 16-record batches missing.

### Not established

- The exact moment the broker closes the connection (the evidence is the broker log line, the client-side termination
  event and the controls, not a packet capture).
- That the integration test itself loses records for this reason: it was not run under instrumentation; the scripts
  reproduce its shape.
- The loss rate on other machines or with other broker versions: it depends on how far the broker's partition setup
  lags the first Produce.
- Whether other situations (a leader move, a throttled quota) make a real broker close an acks 0 connection the same
  way (reasoned from Kafka's acks 0 handling, not observed).

### Reproduction

Needs a broker you may add topics to and `docker exec` access to its container (the scripts read end offsets with
`kafka-get-offsets.sh` inside it). From the repository root, with the root compose broker running:

```sh
KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec ruby -Ilib docs/dev/repro/acks0.rb 60
KAFKA_CONTAINER=... bundle exec ruby -Ilib docs/dev/repro/acks0_trace.rb 30            # sender view + 10 s polling
KAFKA_CONTAINER=... ALL=1 bundle exec ruby -Ilib docs/dev/repro/acks0_trace2.rb 60     # event log of lossy iterations
KAFKA_CONTAINER=... WARM=2 bundle exec ruby -Ilib docs/dev/repro/acks0_trace2.rb 60    # control: no loss expected
KAFKA_CONTAINER=... ACKS=1 bundle exec ruby -Ilib docs/dev/repro/acks0_trace2.rb 60    # control: no loss expected
bundle exec ruby -Ilib docs/dev/repro/acks0_fake_repro.rb                                # deterministic, no Docker
```

Expected: about 2 to 3 of 60 iterations lossy without the controls; none with them. The scripts' headers list the
environment variables (`KAFKA_BOOTSTRAP`, `KAFKA_CONTAINER`, `DELAY`, `WARM`, `ACKS`, `ALL`).

### Options (recorded, not decided)

- In the integration test, wait until the topic is usable before producing in acks 0 mode (for example one acks 1
  produce or a metadata poll until the leaders are ready), then expect an exact count.
- Document the acks 0 limit: the handle confirms only the socket write; a broker rejection (just-created topic, leader
  move) loses the records silently.
- Optionally trigger a metadata refresh when the reader sees the broker close a connection shortly after an acks 0
  write: limits damage to later requests, does not recover the lost batch.
- Never retry acks 0 batches after such a close: a retry cannot tell whether the earlier write landed and would
  duplicate records.

### Related backlog ids

B-11. Controls and the instrumented numbers are summarised here instead of storing the raw run outputs.

---

## 3. Shared local broker configuration

### Summary

Three integration tests fail on a broker that was started from `examples/docker-compose.yml`: the dead-member test in
`test/integration/consumer_groups.rb` and the two crash tests in `test/integration/processing.rb`. They use session
timeouts of 3 to 4 s, below Kafka 4.0's default `group.min.session.timeout.ms` of 6000 ms, so JoinGroup is answered with
`INVALID_SESSION_TIMEOUT` and no member can join. The root `docker-compose.yml` sets
`KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000` and the tests pass against a broker configured that way.

### Established facts

- The tests: `consumer_groups.rb:381-402` ("hands a dead member's partitions to the others after the session timeout";
  two members with `session_timeout: 4, heartbeat_interval: 1`, line 385; asserts that both reach `:stable` with two
  partitions each, that the survivor owns all four within 30 s, a recovery time between 1 s and `4 + 6` s, and that the
  broker sees one member). `processing.rb:272` ("after a SIGKILL in the middle of processing ... loses nothing") with
  `session_timeout: 3, heartbeat_interval: 0.5` for the child (`:262`) and the survivor (`:299`) in both commit modes.
  Other group tests use a 6 s session timeout (`consumer_groups.rb:362`, `processing.rb:90`) and are not affected.
- 3 s and 4 s are below Kafka 4.0's default minimum of 6000 ms, and JoinGroup answers `INVALID_SESSION_TIMEOUT`
  (code 26, `errors/codes.rb:43,178`).
- The root `docker-compose.yml` sets `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS: 1000` and
  `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0` (`docker-compose.yml:20-22`, with a comment citing
  `INVALID_SESSION_TIMEOUT`); `docs/TESTING.md:33-36` and the header of `test/integration/consumer_groups.rb` say the tests
  need it. `examples/docker-compose.yml` sets the rebalance delay and `KAFKA_NUM_PARTITIONS=3` but not the minimum
  session timeout.
- Effective values on the examples broker (`kafka-configs --describe --all`, container `async-kafka-examples-kafka-1`,
  apache/kafka 4.0.0): `group.min.session.timeout.ms=6000` (default), `group.max.session.timeout.ms=1800000`,
  `group.initial.rebalance.delay.ms=0`, `group.consumer.min.session.timeout.ms=45000`,
  `group.consumer.session.timeout.ms=45000`, `group.consumer.max.session.timeout.ms=60000`,
  `group.consumer.min.heartbeat.interval.ms=5000`, `group.consumer.heartbeat.interval.ms=5000`,
  `group.consumer.max.heartbeat.interval.ms=15000`, `group.coordinator.rebalance.protocols=classic,consumer`. The
  `group.consumer.*` settings only matter for the new protocol (B-18); this client uses the classic protocol unless
  `group_protocol: :consumer` is given (PR #77; the same values were then read from the 4.0.0 container and are listed in
  B-45, and `docker-compose.yml` shortens the heartbeat interval for the KIP-848 tests).
- Causality check on a temporary broker (apache/kafka 4.0.0, one KRaft node, environment mirroring the root compose file
  with `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000`, an extra listener so the tests' in-container CLI calls to
  `localhost:9092` still worked while the client used another host port): `consumer_groups.rb` 8 of 8 passed (91
  assertions; "abrupt death recovered in 4.07s (session_timeout 4s)") and `processing.rb` 17 of 17 passed (132
  assertions). On the shared broker the same tests failed: for the dead-member test the survivor never took the
  partitions (recovery 30.03 s, not under 10 s; `ig_members` 0, not 1), for the crash tests the counts were 0 of 1200.
  The only variable changed was the minimum session timeout (plus the extra listener).
- Container names differ: with the root file, `docker compose ps -q kafka` finds the broker (the rake tasks use it,
  `Rakefile:21,46`); with the examples file the container is `async-kafka-examples-kafka-1` and the rake auto-discovery
  finds nothing, so `KAFKA_CONTAINER` must be given.

### Not established

- The full pass/fail totals on the misconfigured broker (the output was truncated during the investigation); the
  failures named above are the ones reported and seen in part.
- `test/integration/broker.rb` and `consumer.rb` were not run in this check.
- Whether a broker's data survives the recreation commands below (the compose files declare no volumes; the image may
  create an anonymous one).

### Reproduction

Against a broker from the examples file, with `KAFKA_CONTAINER` set explicitly:

```sh
docker compose -f examples/docker-compose.yml up -d --wait
KAFKA_BOOTSTRAP=localhost:9092 KAFKA_CONTAINER=async-kafka-examples-kafka-1 \
  bundle exec sus test/integration/consumer_groups.rb   # the dead-member test fails
```

### The fix, as documentation (not applied; it restarts the broker)

Either run the broker the tests need, from the repository root:

```sh
docker compose -f examples/docker-compose.yml down     # removes the container: stops everyone using it
docker compose up -d --wait                            # the root compose file; same port 9092, so stop the other first
```

or give the examples broker the missing setting, keeping its project and container names: add

```yaml
      KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS: 1000
```

to `environment:` in `examples/docker-compose.yml` and run `docker compose -f examples/docker-compose.yml up -d --wait`
(Compose recreates the container). Warning: restarting or recreating a broker that others share interrupts them (their
clients lose the connection and any group members rebalance); `down -v` additionally deletes its data.

### Related backlog ids

B-42; B-18 and B-45 (the `group.consumer.*` settings, used only with `group_protocol: :consumer`).

---

## 4. Java option names in the option schemas

### Summary

The option reference (`docs/OPTIONS.md`, generated from the schemas) names a Java configuration key for many options.
All 41 distinct Java keys claimed exist in the Kafka 4.0 producer or consumer configuration; none is wrong. Three
semantic differences and several default differences are worth a note; seven optional corrections are listed in
`BACKLOG.md` B-39 with file, line and old/new text. Rows 1 to 6 were applied in PR #44 (doc and `java:` strings only);
row 7 (the `linger` default) was not.

### Established facts

Method: the Kafka 4.0 producer and consumer configuration pages (`kafka.apache.org/40/configuration/producer-configs/`
and `.../consumer-configs/`) were fetched and compared with the `java:` strings of the schemas. The page
`kafka.apache.org/40/documentation.html#producerconfigs` returned only a redirect stub, so the two pages above were
used.

Verdicts (OK = name correct; "note" = name correct, a default or semantic difference exists):

| Group | Result |
|---|---|
| Producer | `acks`, `enable.idempotence`, `linger.ms` (note: Java 4.0 default 5 ms, ours 10 ms), `batch.size` (note: Java 16384, ours 1000000), `max.request.size`, `buffer.memory` (ours 64 MiB, Java 32 MiB), `delivery.timeout.ms` (120 s, matches), `retries` (INT32_MAX, matches), `compression.type`, `max.in.flight.requests.per.connection` (5, matches), `max.block.ms`, `metadata.max.idle.ms` (300 s, matches), `client.id`, `request.timeout.ms` (30 s), `retry.backoff.ms` (100 ms), `retry.backoff.max.ms` (1000 ms): all OK. Options with no Java claim: serializers, `max_buffered_records`, `retry_ambiguous`. |
| Consumer | `isolation.level`, `auto.offset.reset`, `fetch.min.bytes`, `fetch.max.wait.ms` (0.5 s), `fetch.max.bytes`, `max.partition.fetch.bytes`, `client.id`, `request.timeout.ms`, `retry.backoff*`, `group.id`, `group.instance.id`, `session.timeout.ms` (45 s, matches), `heartbeat.interval.ms` (3 s), `max.poll.interval.ms` (300 s), `enable.auto.commit`, `auto.commit.interval.ms` (5 s): all OK. Notes: `connections.max.idle.ms` (Java 540 s, ours 600 s, and ours applies only to brokers that lead none of the assigned partitions), `default.api.timeout.ms` (Java 60 s, ours 30 s, the doc does not say so), `partition.assignment.strategy` (Java default Range plus CooperativeSticky, ours `[:range, :roundrobin]`). `rebalance_timeout` is documented as `max.poll.interval.ms (for this purpose)`: there is no separate Java key, which the doc says. |
| Cluster | `client.id`, `socket.connection.setup.timeout.ms` (10 s; ours also covers TLS and SASL), `metadata.max.age.ms` (300 s), `security.protocol`: OK. |

Three semantic differences:

1. `partitioner`: Java's key takes a class name (default null); ours takes a callable object.
2. `max_request_bytes`: in Java `max.request.size` also bounds a single record; ours splits that into
   `max_request_bytes` (a Produce request) and `max_message_bytes` (a record), and both cite the same Java key.
3. Cluster `max_in_flight`: the Java key `max.in.flight.requests.per.connection` exists on the producer page only, not on
   the consumer page.

Names absent from the Java consumer page that are fine: `internal.leave.group.on.close` (a real but internal and
undocumented Java key, used for `leave_on_close`), `close(Duration)` (a method argument, claimed for `close_timeout`;
Java's default close timeout is 30 s, ours 10 s).

### Not established

- The summaries of the two pages came through a summarising fetch tool, so defaults and descriptions are second-hand;
  units for `fetch.max.wait.ms` and `retry.backoff.ms` were inferred from the key names.
- A few items rest on recollection of the Kafka source, not on the pages: that `internal.leave.group.on.close` exists,
  that the classic JoinGroup uses `max.poll.interval.ms` as the rebalance timeout, and Java's 30 s default for `close()`.
- Not checked: the Java security configuration page (`ssl.*`, `sasl.*`; no option claims a key from it), the Java Admin
  client configuration, the Processor options (no Java column) and the Admin options (documented in `docs/admin.md`).

### Reproduction

Compare `java:` strings (`git grep -n 'java:' lib/async/kafka`) with the two Kafka 4.0 configuration pages. To apply a
correction: edit the schema (the file and line are in B-39), then `bundle exec rake docs:options`, then check that the
unit test of `docs/OPTIONS.md` (`test/async/kafka/options.rb:84-94`) passes.

### Related backlog ids

B-39.

---

## 5. SASL re-authentication late-timer race

### Summary

A connection re-authenticates in place shortly before the broker's session lifetime ends (KIP-368). The re-authentication
deadline is a random point at 85 to 95 % of the lifetime and was acted on only when a timer fiber woke up and called
`begin_reauth`; a request sent after the deadline but before the timer fiber had run went out on the old session, which
the broker could already have expired. PR #31 makes the request path close the gate itself.

### Established facts

- Deadline: `REAUTH_FRACTION = (0.85..0.95)` (`connection.rb:55`); `reauth_delay` (`:520-523`) takes
  `lifetime * (0.85 + rand * 0.10)`; `schedule_reauthentication` (`:513-516`) sets `@reauth_deadline`. For the 300 ms
  lifetime used by the tests that leaves 15 to 45 ms between the deadline and the broker's expiry.
- Before the fix, requests were parked only once the timer fiber had run `reauthenticate` -> `@gate.begin_reauth`
  (`connection.rb:528-529`, loop at `:500-508`). A late timer fiber (GC pause, busy reactor) left a window in which
  `perform` and `send_without_response` sent on the old session.
- The fix (PR #31, commit `8e3a3a7`): `Connection#begin_reauth_if_due` (`connection.rb:551-552`) closes the gate when the
  connection is open, the gate is not active and `reauth_due?` (`:556`: a positive session lifetime and the monotonic
  clock past `@reauth_deadline`). It is called at the start of `perform` (`:265`) and `send_without_response` (`:276`),
  before `@gate.admit` checks the gate, with no yield in between. The timer fiber then finds the gate already closed:
  `ReauthGate#begin_reauth` is idempotent (`connection/reauth_gate.rb`, comment on `begin_reauth`). The CHANGELOG entry is
  under 0.2.0, "Fixed".
- Tests: `test/async/kafka/security_reauth.rb:475-512` ("a request sent after the re-authentication deadline, before the
  timer fiber ran"): parks the request instead of sending it on the old session (300 ms lifetime, PLAIN, the reactor is
  blocked by `spin_past_expiry` until the old session has expired at the fake broker; asserts at least one
  re-authentication and no `expired`/`rejected` events), leaves a request before the deadline alone (5000 ms lifetime),
  and fails a parked request with the closed error when the connection closes (with the timer fiber stopped, so only the
  deadline can close the gate). The fake SASL server (`test/async/kafka/fake_sasl.rb`) enforces expiry
  (`enforce_expiry`).
- The rest of the re-authentication logic (drain, park, ordered replay, chunked release) is `ReauthGate` and has its own
  tests (`security_reauth.rb`, `reauth_gate.rb`).

### Not established

- A real GC pause or a genuinely busy reactor was only simulated by a CPU spin that blocks the reactor
  (`spin_past_expiry`, `security_reauth.rb:477-480`); the fix was not exercised against a real broker with a short
  `connections.max.reauth.ms` under such a pause. The live security suite uses a 5 s lifetime
  (`docs/TESTING.md`, `connections.max.reauth.ms=5000`).
- How the race was first noticed is not recorded in the repository.

### Reproduction

`bundle exec sus test/async/kafka/security_reauth.rb` (unit test; fake broker). Part of the normal suite.

### Later: the ordering flake of B-47 (PR #54, merged)

A test of the same file, "keeps arrival order for requests that arrive while the replay is running"
(`security_reauth.rb:189`), failed once in CI with `ConnectionClosedError ... closed the connection before a response
frame`. PR #54 traced it to the fake's timing, not to a client race: `FakeSasl` judges the expiry when it processes a
request and shares the reactor with the client, so a stalled reactor lets a request written before the session ended be
processed after `expires_at`, and the fake disconnects. The test now uses a fake broker with `enforce: false`. The
client-side gating described above was not shown to be at fault. The test "re-authenticates before the session the last
authentication started expires" (now about `security_reauth.rb:309`) had the same signature under 80 ms stalls and was
fixed too: it keeps enforcement, holds the slow request on a condition, parks 40 requests of 50 ms, and `FakeSasl` got a
200 ms `expiry_grace_ms` tolerance; a mutation check shows it still catches a late re-authentication. The PR's GVL-stall
harness (80 to 200 ms bursts) stalled the reactor like a busy runner, a second simulation besides `spin_past_expiry`, still
not a real GC pause. Details and numbers: BACKLOG B-47.

PR #68 (merged) applied the same finding to a third test, "re-authenticates on the same connection
before the lifetime ends, across several lifetimes" (`security_reauth.rb:42`), which failed in the unit jobs of a CI run
of PR #62: `reauth_broker` takes `expiry_grace_ms:` and the test uses 200 ms, the loop running 1.1 s. A reactor stalled
for 80 ms every 170 ms made the old test fail 3 of 15 runs and the new one 0 of 15; stalls of 200 ms every 170 ms made
both fail 15 of 15, which is beyond what the grace is meant to absorb. Details: BACKLOG B-47.

### Related backlog ids

B-35, B-47.
