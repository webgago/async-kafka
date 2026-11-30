# Tests

```sh
bundle exec sus                    # unit tests: no network, no Docker (an in-process fake broker)
```

TLS and SASL are tested against the same fake broker (a TLS listener with certificates generated at test time, a
SASL server with its own RFC-formula SCRAM implementation) and live: `test/integration/security/up.sh DIR` starts one
container `asynckafka-m8` (apache/kafka 4.0.0, ports published on 127.0.0.1 only: its anonymous PLAINTEXT listener is a superuser endpoint; `BIND_ADDRESS` overrides) with PLAINTEXT 9092, SSL 9093, SASL_PLAINTEXT 9094, SASL_SSL 9095, a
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
`security` (`security/up.sh` and `rake test:integration:security`) and `restart` (`rake test:integration:restart`).

To run against another broker version, set `KAFKA_VERSION` (an `apache/kafka` image tag; default `4.0.0`), for
example `KAFKA_VERSION=3.9.2 docker compose up -d`, then run the tests as above with `KAFKA_VERSION` still exported
(tests that depend on the broker version read it). CI's `integration` job runs 4.0.0 on Ruby 3.3 and 3.4 and 3.9.2 on
Ruby 3.4 through the same variable.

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
