# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). The version in `lib/async/kafka/version.rb` is still
`0.0.1` and nothing has been published yet, so everything below is under "Unreleased".

## Unreleased

### Added

- **Protocol.** Wire primitives and request/response codecs generated from the Apache Kafka 4.0.0 message
  definitions (`rake kafka:schemas:fetch` and `rake kafka:schemas:generate`), including flexible versions and tagged
  fields. The error-code table is generated from Kafka's `Errors.java` (`rake kafka:errors:generate`).
- **Record batches.** RecordBatch v2 with CRC-32C (pure-Ruby slice-by-8, replaceable), and a compression registry:
  gzip is built in; snappy, lz4 and zstd are plug-ins registered by the application.
- **Connections and cluster.** Pipelined connections with a reader fiber and per-request deadlines, ApiVersions
  negotiation, a connection pool keyed by node, purpose and owner, cluster metadata with single-flight refresh, and
  retries with jittered backoff bounded by a deadline.
- **Producer.** Batching, Java-compatible murmur2 and sticky partitioning, idempotence (Java 4.0 configuration
  semantics), `acks` 0, 1 and all, delivery timeout and producer-id recovery.
- **Consumer.** Manual assignment and a per-broker fetch loop with backpressure, `read_committed`, and the classic
  (eager) consumer-group protocol with range and round-robin assignment, static membership and commit modes.
- **Processing.** `Async::Kafka.consume` with commit policies, per-partition ordering by default, bounded
  outstanding records and backpressure, plus an optional `async/kafka/runner` integration with `async-runner`.
- **Security.** TLS (including mutual TLS), SASL PLAIN, SCRAM-SHA-256/512 and OAUTHBEARER, re-authentication
  (KIP-368), and configuration objects that mask secrets.

### Removed

- **Producer: the `batch_sealed(topic, partition)` partitioner hook.** A custom partitioner that defines it is no
  longer called, and nothing warns about it. The built-in partitioner keeps its sticky behaviour (keyless records
  stay on one partition until its batch is sealed, then move), now wired internally. An explicit `partition:` still
  bypasses the partitioner.

### Changed (stricter input than the first draft)

- `max_in_flight` must be an Integer of at least 1; bootstrap ports are parsed in base 10 (`host:010` is port 10).
- Consumer: `fetch_min_bytes`, `fetch_max_bytes`, `max_partition_fetch_bytes` and `fetch_max_wait` must be Integers
  that fit the protocol's int32; offsets given to `seek` and `assign` must be within `0..2**63-1`.
- Security: `verify:` must be exactly `true` or `false`; `security:` and `security_protocol:` treat only `nil` as
  "not given", so `false` raises; `authzid:` is rejected for OAUTHBEARER; an OAUTHBEARER extension with an empty or
  nil value is rejected; passwords, user names and authzids are converted to UTF-8, and text that is invalid in its
  own encoding is rejected instead of being sent as raw bytes.
- Producer: with `idempotent: false` and `retry_ambiguous: false`, broker errors that mean the batch may already be
  stored (`NOT_ENOUGH_REPLICAS_AFTER_APPEND`, `REQUEST_TIMED_OUT`) fail the batch instead of retrying it (the Java
  client retries them; this is a deliberate at-most-once mode). A batch that was already written fails as "outcome
  unknown" after a later connection-setup failure, which can cost an extra producer-id reset.
- `Consumer#close` shares one absolute deadline between settling asynchronous commits and the member's graceful
  shutdown, and reports `on_lost` (not `on_revoked`) when the membership was already lost.
- Consumer byte backpressure keeps a fetched chunk's whole byte charge until all of its records have been returned.
- `YAML.dump` of configuration, client and cluster objects shows `[FILTERED]` where a SASL secret was, and
  `Marshal.dump` of a `Sasl::Token` raises `TypeError`.
- Each `Producer`, and each consumer's fetcher, now opens its own Produce, Fetch and InitProducerId connection per
  broker, so a shared `Cluster` holds more sockets. `cluster.connection(node, purpose: :produce)` or `:fetch`
  called without `owner:` returns a different connection than the clients use.

### Fixed

- Closing one `Producer` or consumer on a `Cluster` shared with other clients no longer fails their in-flight
  Produce or Fetch requests (for a non-idempotent producer that also removes a duplicate write).
- Secrets no longer appear in YAML, `as_json` or Marshal dumps of configuration objects.
- A late successful commit response after a partition was reassigned can no longer put a stale offset back into the
  processor's or the committer's cache.
- A metadata request that waited for an in-flight slot no longer raises `ArgumentError` when an enclosing deadline
  expires; it raises the timeout error.
- Many smaller defects found in review of the protocol, record batch, connection, producer, consumer, group,
  processing and security code, each with a regression test.
