# Investigations

Detailed records of the investigations that are still open or that explain a backlog item, so the work can be picked
up without redoing them. Each section has the same parts: Summary, Established facts (with evidence), Not established,
Reproduction, Related backlog ids. Nothing here is a plan: the "options" are listed to record what was considered, not
to rank them. Reproduction scripts are in [`repro/`](repro/README.md). Code references name files and symbols, because lines move.
Finished investigations are removed: git history has them.

Contents:

1. [acks=0 record loss](#1-acks0-record-loss)
2. [Shared local broker configuration](#2-shared-local-broker-configuration)
3. [Java option names in the option schemas](#3-java-option-names-in-the-option-schemas)
4. [SASL re-authentication late-timer race](#4-sasl-re-authentication-late-timer-race)

---

## 1. acks=0 record loss

### Summary

With `acks: 0` the producer reports a record as delivered (offset -1) once its bytes were written to the socket. When
the broker cannot serve the Produce request it cannot answer, so it drops the records of the failing partition and closes
the connection; the producer never learns. Observed on a real broker: a topic created milliseconds before the first
Produce. The loss is real broker-side loss, not a close/flush problem. The same shape (create a topic, produce with
acks 0 immediately) is the acks=0 scenario of `test/integration/producer.rb`.

### Established facts

Sender and connection (this tree):

- The acks 0 branch of `Sender#deliver` sends with `response: false` and then calls `acknowledge_unconfirmed`
  (`producer/sender.rb`, `deliver`).
- `acknowledge_unconfirmed` (`sender.rb`) marks the batches done and settles each with a `DeliveryReport` of
  offset -1 immediately after the write returned.
- `Connection#send_without_response` (`connection.rb`) calls `write_request(..., track: false)`
  (`write_request`), which only does `@io.write(prefix, head, body)` on a plain `TCPSocket`
  (`DEFAULT_SOCKET_FACTORY` in `connection.rb`). That returns once the kernel has the bytes; nothing is pending
  afterwards (`track: false`), so a later connection close does not fail the earlier, already settled batches.
- `Producer#flush` (`producer.rb`) waits until every handle is settled, which for acks 0 means "written to the
  socket"; `#close` (`producer.rb`) flushes and shuts down. Neither waits for a broker acknowledgement, because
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

Relation to the integration test: the acks 0 scenario of `test/integration/producer.rb` (the `acks=0` scenario: a topic created right before, three rounds of 40 records, a read-back with a comment
"give the broker a moment") has the same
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

- In the integration test, wait until the topic is usable before producing in acks 0 mode (done: the scenario calls
  `it_wait_partitions_ready` in `test/integration/producer.rb`, so the test no longer loses records itself; the client
  limit is unchanged), then expect an exact count.
- Document the acks 0 limit: the handle confirms only the socket write; a broker rejection (just-created topic, leader
  move) loses the records silently.
- Optionally trigger a metadata refresh when the reader sees the broker close a connection shortly after an acks 0
  write: limits damage to later requests, does not recover the lost batch.
- Never retry acks 0 batches after such a close: a retry cannot tell whether the earlier write landed and would
  duplicate records.

### Related backlog ids

B-11. Controls and the instrumented numbers are summarised here instead of storing the raw run outputs.

---

## 2. Shared local broker configuration

### Summary

Three integration tests fail on a broker that was started from `examples/docker-compose.yml`: the dead-member test in
`test/integration/consumer_groups.rb` and the two crash tests in `test/integration/processing.rb`. They use session
timeouts of 3 to 4 s, below Kafka 4.0's default `group.min.session.timeout.ms` of 6000 ms, so JoinGroup is answered with
`INVALID_SESSION_TIMEOUT` and no member can join. The root `docker-compose.yml` sets
`KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000` and the tests pass against a broker configured that way.

### Established facts

- The tests: `consumer_groups.rb` ("hands a dead member's partitions to the others after the session timeout";
  two members with `session_timeout: 4, heartbeat_interval: 1`, asserts that both reach `:stable` with two
  partitions each, that the survivor owns all four within 30 s, a recovery time between 1 s and `4 + 6` s, and that the
  broker sees one member). `processing.rb` ("after a SIGKILL in the middle of processing ... loses nothing") with
  `session_timeout: 3, heartbeat_interval: 0.5` for the child and the survivor in both commit modes.
  Other group tests use a 6 s session timeout (`consumer_groups.rb`, `processing.rb`) and are not affected.
- 3 s and 4 s are below Kafka 4.0's default minimum of 6000 ms, and JoinGroup answers `INVALID_SESSION_TIMEOUT`
  (code 26, `errors/codes.rb`).
- The root `docker-compose.yml` sets `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS: 1000` and
  `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0` (`docker-compose.yml`, with a comment citing `INVALID_SESSION_TIMEOUT`); `docs/TESTING.md:33-36` and the header of `test/integration/consumer_groups.rb` say the tests
  need it. Before the fix of B-42, `examples/docker-compose.yml` set the rebalance delay and `KAFKA_NUM_PARTITIONS=3` but
  not the minimum session timeout; the effective values below were read from a broker built from that older file.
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
  `Rakefile`); with the examples file the container is `async-kafka-examples-kafka-1` and the rake auto-discovery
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

### The fix

`examples/docker-compose.yml` now sets `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS: 1000` (B-42). A broker created from the
older copy of the file keeps the default until it is recreated (`docker compose -f examples/docker-compose.yml up -d --wait`
recreates the container). Recreating a shared broker interrupts everyone using it, and `down -v` deletes its data.

### Related backlog ids

B-42; B-18 and B-45 (the `group.consumer.*` settings, used only with `group_protocol: :consumer`).

---

## 3. Java option names in the option schemas

### Summary

The option reference (`docs/OPTIONS.md`, generated from the schemas) names a Java configuration key for many options.
All 41 distinct Java keys claimed exist in the Kafka 4.0 producer or consumer configuration; none is wrong. The
accuracy notes found on the way were applied in PR #44 (doc and `java:` strings only), except one: the `linger` default.
Ours is 10 ms, Java 4.0's is 5 ms; it is left as is until someone decides whether the default should follow Java
(B-39).

### Not established

- Java's defaults come from the Kafka 4.0 producer and consumer configuration pages
  (`kafka.apache.org/40/configuration/producer-configs/` and `.../consumer-configs/`) as summarised by a fetch tool, so
  they are second-hand; they were not re-fetched after PR #44.
- A few items rest on recollection of the Kafka source, not on the pages: that `internal.leave.group.on.close` exists,
  that the classic JoinGroup uses `max.poll.interval.ms` as the rebalance timeout, and Java's 30 s default for `close()`.
- Not checked: the Java security configuration page (`ssl.*`, `sasl.*`; no option claims a key from it), the Java Admin
  client configuration, the Processor options (no Java column) and the Admin options.

### Reproduction

Compare `java:` strings (`git grep -n 'java:' lib/async/kafka`) with the two Kafka 4.0 configuration pages. To change
one: edit the schema, then `bundle exec rake docs:options`; the unit test of `docs/OPTIONS.md`
(`test/async/kafka/options.rb`) fails if the generated file is stale.

### Related backlog ids

B-39.

---

## 4. SASL re-authentication late-timer race

### Summary

A connection re-authenticates in place shortly before the broker's session lifetime ends (KIP-368). The re-authentication
deadline is a random point at 85 to 95 % of the lifetime and was acted on only when a timer fiber woke up and called
`begin_reauth`; a request sent after the deadline but before the timer fiber had run went out on the old session, which
the broker could already have expired. PR #31 makes the request path close the gate itself.

### Established facts

- Deadline: `REAUTH_FRACTION = (0.85..0.95)`; `reauth_delay` takes
  `lifetime * (0.85 + rand * 0.10)`; `schedule_reauthentication` sets `@reauth_deadline`. For the 300 ms
  lifetime used by the tests that leaves 15 to 45 ms between the deadline and the broker's expiry.
- Before the fix, requests were parked only once the timer fiber had run `reauthenticate` -> `@gate.begin_reauth`
  (`reauthenticate`, the timer loop). A late timer fiber (GC pause, busy reactor) left a window in which
  `perform` and `send_without_response` sent on the old session.
- The fix (PR #31, commit `8e3a3a7`): `Connection#begin_reauth_if_due`  closes the gate when the
  connection is open, the gate is not active and `reauth_due?` (a positive session lifetime and the monotonic
  clock past `@reauth_deadline`). It is called at the start of `perform` and `send_without_response`,
  before `@gate.admit` checks the gate, with no yield in between. The timer fiber then finds the gate already closed:
  `ReauthGate#begin_reauth` is idempotent (`connection/reauth_gate.rb`, comment on `begin_reauth`). The CHANGELOG entry is
  under 0.2.0, "Fixed".
- Tests: `test/async/kafka/security_reauth.rb` ("a request sent after the re-authentication deadline, before the
  timer fiber ran"): parks the request instead of sending it on the old session (300 ms lifetime, PLAIN, the reactor is
  blocked by `spin_past_expiry` until the old session has expired at the fake broker; asserts at least one
  re-authentication and no `expired`/`rejected` events), leaves a request before the deadline alone (5000 ms lifetime),
  and fails a parked request with the closed error when the connection closes (with the timer fiber stopped, so only the
  deadline can close the gate). The fake SASL server (`test/async/kafka/fake_sasl.rb`) enforces expiry
  (`enforce_expiry`).
- The rest of the re-authentication logic (drain, park, ordered replay, chunked release) is `ReauthGate` and has its own
  tests (`security_reauth.rb`, `reauth_gate.rb`).

### Not established

- A genuinely busy reactor was simulated by a CPU spin that blocks the reactor (`spin_past_expiry` in
  `security_reauth.rb`) and, since PR #90, the late timer is also tested with a real GC pause (the test forces
  collections and asserts that at least one ran); the fix was not exercised against a real broker with a short
  `connections.max.reauth.ms` under a busy reactor. The live security suite uses a 5 s lifetime
  (`docs/TESTING.md`, `connections.max.reauth.ms=5000`).
- How the race was first noticed is not recorded in the repository.

### Reproduction

`bundle exec sus test/async/kafka/security_reauth.rb` (unit test; fake broker). Part of the normal suite.

### Related backlog ids

B-35 (closed by PR #90; see the "Done" table in `BACKLOG.md`). A different failure of a re-authentication
test in CI (the clients test, `security_clients.rb`, an `:expired` event) was explained by PR #102: 300 ms lifetimes
leave 15 to 45 ms of margin and the fake broker, on the client's reactor, judged a punctual request late after a stalled
turn; the test now gives the fake a 200 ms expiry grace (not a client defect). The other flakes are B-52.
