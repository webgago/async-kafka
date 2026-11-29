# async-kafka

A Kafka client for Ruby built on fibers (the [async](https://github.com/socketry/async) gem).

> Work in progress. See `docs/PLAN.md`.

## Try it

```sh
bundle install
docker compose -f examples/docker-compose.yml up -d --wait     # a local Kafka on localhost:9092
bundle exec ruby examples/01_setup_topics.rb                   # topics are not auto-created
bundle exec ruby examples/02_producer.rb
MAX_MESSAGES=20 bundle exec ruby examples/05_processor.rb
```

[`examples/README.md`](examples/README.md) walks through all of them: producer, manual and group consumers, the
processor, a consume-transform-produce pipeline and a small benchmark.

## Protocol codecs

The wire primitives live in `lib/async/kafka/protocol/{encoder,decoder}.rb`. Message codecs under
`lib/async/kafka/protocol/messages/` are **generated** from the official Kafka message definitions and are
committed; do not edit them by hand.

Regenerate (needs network only for the first step; the downloaded JSON is cached in the gitignored `tmp/`):

```sh
bundle exec rake kafka:schemas:fetch      # KAFKA_TAG=4.0.0 by default
bundle exec rake kafka:schemas:generate   # rewrites lib/async/kafka/protocol/messages/
```

The set of APIs is the `APIS` list in `lib/async/kafka/protocol/codegen/apis.rb`. Generated files are
derived from Apache-2.0 licensed definitions; see `NOTICE`.

## Record batches

`Async::Kafka::RecordBatch` encodes and decodes Kafka RecordBatch v2 (magic 2) with a pure-Ruby CRC-32C
(`Async::Kafka::CRC32C`, slice-by-8) and pluggable compression (`Async::Kafka::Compression`). Gzip is built in;
register snappy, lz4 or zstd yourself, for example zstd with the `zstd-ruby` gem:

```ruby
Async::Kafka::Compression.register(:zstd, id: 4) do |codec|
  codec.compress {|data| Zstd.compress(data)}
  codec.decompress {|data| Zstd.decompress(data)}
end

bytes = Async::Kafka::RecordBatch.build([Async::Kafka::Record.new(key: "k", value: "v")], compression: :gzip)
Async::Kafka::RecordBatch.decode_all(fetch_records_bytes) # => {batches: [...], partial: false}
```

Snappy needs care: Kafka's Java client frames snappy batches with the Xerial `SnappyOutputStream` format (a
`0x82 "SNAPPY" 0x00` header with two version words, then blocks that each carry a 4-byte big-endian length),
not with a bare snappy block. A snappy codec therefore has to write and strip that framing around the gem's
raw `deflate`/`inflate`; plain `Snappy.inflate` cannot read batches produced by the Java client. This library
ships no snappy helper and has not been verified against a real Xerial payload.

`decode_all` skips a trailing truncated batch (`partial: true`), raises `Protocol::CorruptBatchError` on a CRC
mismatch and enforces a decompressed-size limit (256 MiB by default).

## Connection, cluster and retries

Everything runs inside an Async task (`Sync { ... }`). The supported range is `async ~> 2.46` (the version the
test suite runs against; older 2.x releases wake `Async::Condition` waiters synchronously, which the metadata
refresh does not support).

```ruby
require "async/kafka"

Sync do
  cluster = Async::Kafka::Cluster.new(bootstrap_servers: "localhost:9092")  # or ["a:9092", "b:9092"]
  cluster.metadata                                  # cached; refreshed after metadata_max_age (5 min)
  cluster.refresh_metadata!(topics: ["orders"], force: true)  # single-flight; min age 5 s unless force
  leader = cluster.leader_for("orders", 0)          # => Async::Kafka::Broker
  conn = cluster.connection(leader.node_id, purpose: :fetch) # :normal, :fetch, :produce or :group
  conn.request(Async::Kafka::Protocol::Messages::MetadataRequest.new(topics: nil)) # version negotiated
  cluster.close
end

Async::Kafka::Retry.run(retries: 5, deadline: 30) {|attempt| cluster.refresh_metadata!(force: true)}
```

`Async::Kafka::Connection` is one TCP connection: pipelined requests (`max_in_flight`, default 5), one reader
fiber, per-request deadlines (the request's own wait + `request_timeout_overhead`, default 10 s; a timeout closes
the connection), ApiVersions negotiation with the v0 fallback, and a `socket_factory:` hook (TLS and SASL go through
`security:`, see Security below).
Broker error codes are `Async::Kafka::Errors` (generated from Kafka's `Errors.java`; `rake kafka:errors:fetch
kafka:errors:generate`); transport failures are `Async::Kafka::ConnectionError` subclasses.

## Security

All four Kafka security protocols work for `Cluster`, `Producer`, `Consumer`, `Async::Kafka.consume`/`Processor` and the
async-runner `consume`/`kafka_defaults` helpers: `:plaintext` (default), `:ssl`, `:sasl_plaintext` and `:sasl_ssl`,
with the SASL mechanisms PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER, including re-authentication
(KIP-368). **GSSAPI/Kerberos is not supported**, and neither are SASL delegation tokens.

The options are the same everywhere (they travel through `**cluster_options`), inline or as one prebuilt object (every option of every class, with its default, unit and Java equivalent, is listed in [docs/OPTIONS.md](docs/OPTIONS.md)):

```ruby
# TLS only (the broker's certificate must chain to a CA you trust)
Async::Kafka::Producer.new(bootstrap_servers: "broker:9093",
  security_protocol: :ssl, ssl: {ca_file: "/etc/kafka/ca.pem"})

# SASL_SSL with SCRAM; the password may be a callable, resolved on every (re)authentication
Async::Kafka::Consumer.new(bootstrap_servers: "broker:9095", group_id: "billing",
  security_protocol: :sasl_ssl,
  ssl: {ca_file: "/etc/kafka/ca.pem"},
  sasl: {mechanism: :scram_sha_512, username: "billing", password: -> {File.read("/run/secrets/kafka-pw").strip}})

# SASL_PLAINTEXT with PLAIN (credentials cross the network in clear: only on a trusted network)
sasl = {mechanism: :plain, username: "app", password: ENV.fetch("KAFKA_PASSWORD")}
Async::Kafka::Producer.new(bootstrap_servers: "broker:9094", security_protocol: :sasl_plaintext, sasl: sasl)

# OAUTHBEARER: the callable returns the JWT (a String, or Token.new(value:, extensions: {...}))
Async::Kafka.consume(["orders"], bootstrap_servers: "broker:9095", group_id: "billing", commit: :message,
  security_protocol: :sasl_ssl, ssl: {ca_file: "/etc/kafka/ca.pem"},
  sasl: {mechanism: :oauthbearer, token: -> {token_cache.fetch}, extensions: {"traceId" => "x"}}) {|m| handle(m)}

# Mutual TLS (the client certificate is the identity)
ssl = {ca_file: "ca.pem", cert_file: "client.crt", key_file: "client.key", key_password: -> {read_secret}}

# One prebuilt, immutable, validated object shared by a pool, a producer and consumers
security = Async::Kafka::Security.new(protocol: :sasl_ssl, ssl: ssl, sasl: sasl)
cluster  = Async::Kafka::Cluster.new(bootstrap_servers: "broker:9095", security: security)
producer = Async::Kafka::Producer.new(cluster: cluster)
```

With async-runner: `kafka_defaults bootstrap_servers: "...", security_protocol: :sasl_ssl, ssl: {...}, sasl: {...}`
(or the same keywords on `consume`).

**Options.** `security_protocol:` is `:plaintext`, `:ssl`, `:sasl_plaintext` or `:sasl_ssl`. `ssl:` (only with an SSL
protocol; `ssl: {}` means the system trust store, no client certificate) takes `ca_file`, `ca_path`, `cert_file` +
`key_file` (+ `key_password`, a String or callable), `verify` (default true; only `true` or `false` are accepted, `nil` or anything else raises `ConfigError` instead of turning verification off), `hostname_verification` (default true),
`min_version` (`:TLS1_2` default, or `:TLS1_3`), `ciphers`, and `ssl_context` (a ready `OpenSSL::SSL::SSLContext`
replaces all the others except `hostname_verification`, which also applies to it when it has `verify_hostname` set; it stays your
object, is not copied, frozen or changed, and its live `verify_mode` decides whether the broker is verified). `sasl:` (required with a SASL protocol) takes `mechanism`,
`username`/`password`/`authzid` (PLAIN, SCRAM; OAUTHBEARER rejects all three), `token`/`extensions` (OAUTHBEARER; the extensions of a returned `Token`
are validated like these, and the configuration keeps frozen copies), and `scram_min_iterations` (default 4096) and
`scram_max_iterations` (default 1_000_000, at most 2**31-1): a SCRAM server that asks for a count outside the range
is refused before the key derivation runs, which would otherwise block the process. Contradictory combinations raise `Async::Kafka::ConfigError` (SASL options with a non-SASL protocol,
SSL options with `:plaintext`, unknown mechanism or option, missing credentials). `verify: false` is allowed and logs
a warning when the configuration is built; so does `hostname_verification: false`.

**Truststore.** Point `ca_file:` at the PEM file with your CA (several certificates in one file are fine) or
`ca_path:` at an OpenSSL hashed directory. With neither, the system store (OpenSSL's default paths) is used. A Java
truststore (`truststore.jks`/`.p12`) is not read: export the CA with
`keytool -exportcert -rfc -alias ca -keystore truststore.p12 > ca.pem`.

**Host name verification** checks the certificate against the host name the client actually dials: the bootstrap
host for bootstrap connections, the advertised `host:port` from the metadata for every other broker. Names match
`DNS` SANs (wildcards included) and IP addresses match `IP` SANs; SNI is sent for names, not for IP literals.
Advertised listeners must therefore carry names your certificates cover. A failure raises `Async::Kafka::TlsError`
(not a `ConnectionError`, so producers and consumers surface it instead of retrying).

**Authentication errors.** A rejected login raises `Async::Kafka::AuthenticationError` (`mechanism`, `host`, `port`,
`code`, the broker's `server_message`; never the secret). It is not retriable: `produce`/`poll`/`commit` raise it, a
producer batch fails with it. A mechanism the broker did not enable lists the ones it did. SCRAM verifies the server
signature (a server that does not know the password is refused) and refuses fewer than `scram_min_iterations`.
Non-ASCII passwords and user names are sent as UTF-8 without SASLprep: a String in another encoding (say ISO-8859-1)
is transcoded, a binary String is taken to hold UTF-8 bytes, and text that is invalid in its encoding is refused. OAUTHBEARER never caches: `token:` is called on every
(re)authentication, which is how you refresh; getting the token (OIDC, client credentials) is the application's job.
Authorization failures (`TOPIC_/GROUP_/CLUSTER_/TRANSACTIONAL_ID_AUTHORIZATION_FAILED`) are non-retriable
`Async::Kafka::Errors::*` errors from `produce`, `poll`, `commit` and the Processor.

**Mismatches.** A TLS client against a plaintext listener, or a plaintext client against a TLS listener, fails fast
with `Async::Kafka::SecurityProtocolMismatchError` (a `ConnectionError`, because a restarting broker looks the same)
whose message names the likely misconfiguration. A TLS 1.3 broker that rejects the client certificate does so after
the handshake, with a certificate alert (`certificate required`, `bad certificate`, ...): while the connection is
being set up that is raised as a non-retriable `Async::Kafka::TlsError` naming the client certificate, for every caller
of that connection attempt and for later ones. Only an early EOF or reset right after the handshake (the listener may
simply not be TLS, or it dropped the connection without an alert) keeps the retriable
`SecurityProtocolMismatchError` hint that mentions mutual TLS.

**Re-authentication (KIP-368).** When the broker announces a session lifetime (`connections.max.reauth.ms`) the
connection re-authenticates in place at 85-95% of it: requests in flight finish first, new requests wait in arrival
order and are sent in that order afterwards (idempotent ordering and group requests stay in order), and
SaslHandshake/SaslAuthenticate bypass the queue. A failed re-authentication closes the connection; waiting requests
fail with a retriable `ConnectionClosedError`, and the next attempt dials and authenticates from scratch. A long
backlog is released in chunks: once the next re-authentication is due the release pauses, what was released finishes,
the connection authenticates again, and the rest follows, so a replay never runs past the session lifetime.

Never logged: passwords, tokens, key passwords. `inspect`/`to_s` of the configuration show `[FILTERED]`.
Not supported: GSSAPI, delegation tokens, SASL extensions other than OAUTHBEARER's, certificate or credential reload
for TLS contexts while running (build a new `Security`/client), CRL/OCSP checks beyond what OpenSSL does by default.

## Producer

A fiber-based producer with batching, Java-compatible partitioning, `acks`, retries and idempotence. It must be
created and used inside an Async reactor (`Sync { ... }`); outside one it raises `ReactorRequiredError`. Without
`bootstrap_servers:` and `cluster:` the producer (like the consumer and the processor) reads the servers from the
environment variable `KAFKA_BOOTSTRAP_SERVERS` (`host:port`, comma separated); `Cluster.new` does not.

```ruby
require "async/kafka"

Sync do
  producer = Async::Kafka::Producer.new(
    bootstrap_servers: "localhost:9092",
    acks: :all,           # :all (default), 1 or 0
    idempotent: true,     # the default; needs acks: :all, retries > 0, max_in_flight <= 5
    linger: 0.01,         # seconds a batch may wait for more records
    compression: :gzip    # :none (default), :gzip, or a codec you registered
  )

  handle = producer.produce("orders", "payload", key: "order-1", headers: {"trace" => "abc"})
  report = handle.wait             # => DeliveryReport(topic:, partition:, offset:, timestamp:) or raises
  producer.produce_sync("orders", "another", key: "order-2")   # produce + wait
  handles = producer.produce_many("orders", [{value: "a", key: "k1"}, {value: "b", headers: {"h" => "1"}}])
  reports = Async::Kafka::DeliveryHandle.wait_all(handles, timeout: 10)   # reports in order, or raises
  producer.flush                   # everything buffered so far is delivered or failed
  producer.close                   # flush, stop the fibers, close the connections (idempotent)
end
```

* The signature is `produce(topic, value, key: nil, ...)`: the value is positional and the key a keyword, unlike
  ruby-kafka, WaterDrop or the Java client (`produce("orders", "k", "v")` raises `ArgumentError` on the extra
  argument). `produce_many(topic, records)` takes Hashes with `value:` (required, may be nil), `key:`, `headers:`,
  `timestamp:`, `partition:` and returns the handles in order; everything that does not need the broker is
  validated before the first record is buffered (a bad record raises, naming its index, and nothing is
  buffered), then the records are buffered with the same backpressure as `produce`.
  `DeliveryHandle.wait_all(handles, timeout: nil)` waits for all handles within one shared timeout and returns the
  reports in order; it waits until every handle settled and then raises the error of the first failed one
  (`WaitTimeoutError` if time ran out first). `DeliveryHandle#wait` and `CommitHandle#wait` both take `timeout:` as a keyword.
* `produce` only appends to a bounded in-memory buffer; it waits (the calling fiber, never the reactor) while
  `max_buffered_records`/`max_buffered_bytes` are reached (`max_block:` turns that into `BufferFullError`).
  A record larger than `max_buffered_bytes` or `max_message_bytes` raises `MessageTooLargeError`; a timestamp
  outside 0..2**63-1 and a header key that cannot be converted to UTF-8 raise `ArgumentError`.
  Idempotence follows the Java client's rules: if `idempotent:` is not given, an explicit `acks:` other than `:all`
  or `retries: 0` switches it off (one info log line; check `producer.idempotent?`); with `idempotent: true`
  they raise `ConfigError`. `max_in_flight` above 5 raises `ConfigError` whenever idempotence is not
  explicitly `false`.
  A block given to `produce` is called with the handle when the record is delivered or failed (in its own
  fiber, so it may call `close`). Callbacks run one after another on one fiber, so keep them short: a record's
  buffer room stays reserved until its callback has been taken off the queue, so a slow callback makes `produce`
  wait (or raise `BufferFullError` with `max_block:`) instead of letting the queue grow without limit. A callback
  that itself calls `produce` should pass `max_block:`, otherwise it can wait for room that only the callback
  fiber can free.
* Partitioning: keyed records go to `murmur2(key) % partition_count` exactly like the Java client's default
  partitioner (`Partitioner::Murmur2`); keyless records stick to one partition per batch, then rotate over the
  partitions that have a leader. Also `Partitioner::RoundRobin`, `Partitioner::Manual`, any callable
  `(topic:, key:, value:, partition_count:, available_partitions:) -> Integer`, or an explicit `partition:`.
* One sender fiber per broker puts the batches of all its partitions into one Produce request. Without
  idempotence at most one request per partition is in flight; with it up to `max_in_flight` (5), and a retried
  batch is resent byte for byte (same producer id, epoch and sequence) before any later batch.
* Retriable errors refresh the metadata (once for many concurrent failures) and retry with jittered backoff
  until `delivery_timeout`, then the records fail with `DeliveryTimeoutError` (carrying `last_error`). The limit
  holds for a batch in flight too: its request is abandoned when the batch's budget is spent, which closes that
  connection like a request timeout does and leaves the batch's outcome unknown (an idempotent producer then
  renews its producer id).
  Non-retriable errors fail only the records of that batch, with the matching `Async::Kafka::Errors::*` class.
* A request whose outcome is unknown (the connection broke after it was sent): with idempotence it is resent
  and the broker's duplicate detection keeps exactly-once per partition; without it `retry_ambiguous: true`
  (default) retries, so a record can be stored twice (at least once), and `false` fails those records with the
  `ConnectionError` (at most once). The broker's answers that come after the batch may already have been
  appended, `NOT_ENOUGH_REPLICAS_AFTER_APPEND` (20) and `REQUEST_TIMED_OUT` (7), count as ambiguous too:
  with `retry_ambiguous: false` and no idempotence they fail the records instead of resending (Java retries
  them whenever `retries > 0`; this is a deliberately stricter at-most-once mode); errors rejected before the
  append (e.g. `NOT_ENOUGH_REPLICAS`, 19) are still retried. A `DUPLICATE_SEQUENCE_NUMBER` answer counts as success; its offset is -1
  when the broker does not say where the batch is. With `acks: 0` the broker sends no response, so records
  complete as soon as they are written, with offset -1.
* If the broker forgets the producer id (`UNKNOWN_PRODUCER_ID`, `INVALID_PRODUCER_EPOCH`, `PRODUCER_FENCED`, an
  unexplained `OUT_OF_ORDER_SEQUENCE_NUMBER`, or a batch that failed or timed out after it may have reached the
  broker) the producer stops sending, waits for the requests in flight, obtains a new producer id with
  `InitProducerId`, restarts every partition's sequence at 0 and resends the queued batches in their old order.
  Per-partition order is kept; a record the broker had already stored under the old id can be delivered a second
  time. After 5 resets in a row without an acknowledged batch the producer fails with `ProducerFatalError`.
* `close(flush: false)` (or a stopped reactor) fails what is pending with `ProducerClosedError`; a handle always
  settles. The producer's fibers are transient children of the task that created it.

**Serializers.** By default `value` and `key` must be Strings (or nil); anything else raises `ArgumentError` that
names the serializer option. `value_serializer:` and `key_serializer:` take a callable that turns your object into a
String before the check (nil is not serialized, so a tombstone stays nil; an error from the serializer is raised as
`ArgumentError`, with the original as `cause`):

```ruby
producer = Async::Kafka::Producer.new(bootstrap_servers: "localhost:9092",
  value_serializer: ->(value) {JSON.generate(value)}, key_serializer: :to_s.to_proc)
producer.produce_sync("orders", {id: 1, total: 9.5}, key: 1)
```

Topics are not auto-created: producing to an unknown topic waits up to `metadata_wait` seconds (default 60) for
it to appear (the metadata request itself counts against that time; the first attempt always runs), then raises
`Errors::UnknownTopicOrPartition`, or `RequestTimeoutError` if the brokers did not answer in time.

## Consumer

A fiber-based consumer: manual partition assignment, or consumer groups (see below). Like the producer it must be
created and used inside an Async reactor.

```ruby
require "async/kafka"

Sync do
  consumer = Async::Kafka::Consumer.new(
    bootstrap_servers: "localhost:9092",
    auto_offset_reset: :earliest,        # :earliest, :latest (default) or :none
    isolation_level: :read_committed     # :read_uncommitted (default)
  )
  tp = Async::Kafka::TopicPartition["orders", 0]                  # every partition is a TopicPartition
  consumer.assign([tp, Async::Kafka::TopicPartition["orders", 1]])  # replaces the assignment, any time
  consumer.assign([tp], offsets: {tp => 42})                      # with starting offsets

  records = consumer.poll(timeout: 1.0, max_records: 500)         # => Array<ConsumerRecord>, [] on timeout
  records.each {|r| puts "#{r.topic}-#{r.partition}@#{r.offset} #{r.key.inspect} => #{r.value.inspect} #{r.headers}"}

  consumer.seek(tp, 100)
  consumer.seek_to_beginning(tp)               # lazy, like seek_to_end: resolved by the next fetch / position
  consumer.seek_to_end                         # no arguments: every assigned partition
  consumer.position(tp)                        # offset of the next record poll will return
  consumer.pause(tp); consumer.resume(tp)
  consumer.assignment                          # => [TopicPartition["orders", 0], ...]
  consumer.beginning_offsets([tp])             # => {TopicPartition["orders", 0] => 0}
  consumer.end_offsets([tp])
  consumer.offsets_for_times({tp => 1_700_000_000_000})  # => {tp => OffsetAndTimestamp or nil}

  consumer.each_record {|record| consumer.close if record.value == "stop"}  # also each_batch; ends on close
  consumer.close                               # idempotent, from any fiber, also inside a loop
end
```

**Records.** `poll` returns `ConsumerRecord`s, also named `Async::Kafka::Message`: `topic`, `partition`, `offset`,
`key`, `value`, `headers` (`[[key, value], ...]` pairs), `timestamp` (ms), `timestamp_type`, `leader_epoch`, plus
helpers `record.headers_hash` (`{"trace" => "abc"}`, the last value of a repeated key wins), `record.topic_partition`
(a `TopicPartition`) and `record.time` (a `Time`; `nil` when the record has no timestamp). `offsets_for_times` takes a
`Time` or Integer milliseconds. `key_deserializer:` and `value_deserializer:` (callables taking the bytes of a non-nil
key or value) make `record.key` / `record.value` the deserialized objects; the bytes stay in `record.raw_key` /
`record.raw_value`. When a deserializer raises, `poll` returns the records before the failing one, then raises
`Async::Kafka::DeserializationError` (`topic`, `partition`, `offset`, `field`, `record`, the original error as `cause`)
without consuming the record: the partition is rewound to it, so the error repeats until you `seek` past it. The
Processor, which has no such loop, fails just that message through `on_error` (see Processing).

```ruby
consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092", value_deserializer: ->(bytes) {JSON.parse(bytes)})
```

**Partitions are `TopicPartition`s.** `Async::Kafka::TopicPartition["orders", 0]` (a `Data` with `topic` and
`partition`) is what every method that names a partition takes and returns: `seek(tp, offset)`, `position(tp)`,
`pause(*tps)`, `resume(*tps)`, `seek_to_beginning(*tps)`, `seek_to_end(*tps)`, `assign`, `assignment`, `positions`,
`committed`, the callbacks' arguments, the Hash keys of `commit(offsets)`, `committed`, `beginning_offsets`,
`end_offsets`, `offsets_for_times`, and `Processor#stats` / `committed_offsets` / `watermarks`. Input also accepts a
plain `["orders", 0]` pair (`TopicPartition.wrap`), but results are always `TopicPartition`s, and they are values:
`tp == TopicPartition["orders", 0]` and a Hash keyed by `TopicPartition` is found with one. A plain Array is **not**
equal to a `TopicPartition`, so `consumer.positions[["orders", 0]]` is `nil`: look results up with
`TopicPartition["orders", 0]`. A `TopicPartition` destructures like the pair (`topic, partition = tp`, `to_ary`,
pattern matching), prints as `orders-0` (`to_s`) and sorts by topic, then partition. Beware that `to_ary` makes
`Array#flatten` and `Array#join` treat it as a pair; use `map(&:to_s)` to print a list. The topic name must be 1-249
characters of `a-z A-Z 0-9 . _ -` and not `.` or `..`, the partition a non-negative Integer; anything else raises
`ArgumentError`. The old `seek(topic, partition, offset)` and `position(topic, partition)` forms are gone.

`ConsumerRecord(topic:, partition:, offset:, timestamp:, timestamp_type:, key:, value:, headers:, leader_epoch:)`:
keys and values are binary Strings or nil, headers `[[key, value], ...]`, timestamps milliseconds.

* One fetch fiber per broker (the leader of the assigned partitions it hosts), at most one Fetch outstanding per
  broker, on its own connection. Fetch v12 (negotiated; v4-v11 brokers work too), no fetch sessions yet
  (`session_id` 0: every request lists its partitions in full).
* Backpressure: fetched records wait in per-partition buffers and a broker is not asked for more while the buffers
  hold `max_buffered_bytes` (default 64 MiB, an estimate) or `max_buffered_records` (50 000), or while one
  partition alone holds `max_partition_fetch_bytes`. The bound is soft by one response: a Fetch always returns
  whole record batches. `poll` hands records out in per-partition order and rotates the starting partition so a
  busy partition cannot starve the others.
* `position` moves only for records `poll` returned, and past offsets that carry no record (transaction markers,
  aborted transactions, compacted-away records), so the same offset is never fetched twice. Seek, assign, pause,
  resume and revoke drop buffered data and make late responses harmless. `pause` drops the partition's buffered
  records (memory stays bounded); `resume` refetches from the position.
* `read_committed` skips the data of aborted transactions (the Java client's algorithm) and stops at the last
  stable offset; control records are never returned in either mode.
* Errors: OFFSET_OUT_OF_RANGE applies `auto_offset_reset` once what was already buffered has been delivered (`:none`
  raises `OffsetOutOfRangeError` from `poll` and the partition waits for a seek; a partition without position
  raises `NoOffsetError`). Leader changes (`NOT_LEADER_OR_FOLLOWER`, fenced/unknown epochs, broker connection
  errors, ...) unroute the partition, refresh the metadata once for all affected partitions and retry with jittered
  backoff, never in a hot loop. A topic that does not exist yet is waited for up to `metadata_wait`, then `poll`
  raises `Errors::UnknownTopicOrPartition` (and keeps waiting). Non-retriable broker errors are raised from `poll`
  for that partition only and retried after the backoff. Undecodable batches (corrupt, unregistered compression
  codec) raise `RecordDecodeError` after the records before them; a batch bigger than the largest fetch size raises
  `RecordTooLargeError` (the partition's fetch size doubles first, up to `max(fetch_max_bytes,
  max_partition_fetch_bytes)`); those partitions wait for a seek.
* `close` wakes blocked `poll` callers with `ConsumerClosedError`, stops every fiber and closes the connections
  the consumer opened. Fibers are children of the task that created the consumer.

### Consumer groups

With `group_id:` the consumer can `subscribe` instead of `assign`: the broker's group coordinator spreads the
partitions of the subscribed topics over the members (classic protocol, eager rebalancing; the `range` and
`roundrobin` assignors, byte-for-byte compatible with the Java client, so Java consumers can share a group).

```ruby
Sync do
  consumer = Async::Kafka::Consumer.new(
    bootstrap_servers: "localhost:9092",
    group_id: "billing",
    group_instance_id: "billing-1",      # optional: static membership (survives restarts, see below)
    session_timeout: 45, heartbeat_interval: 3, rebalance_timeout: 300,
    partition_assignors: [:range, :roundrobin],   # or objects with #name and #assign(members, partitions)
    enable_auto_commit: true, auto_commit_interval: 5,
    auto_offset_reset: :earliest         # applies to partitions without a committed offset
  )
  consumer.subscribe(["orders", "refunds"],
    on_assigned: ->(partitions) { puts "got #{partitions.map(&:to_s)}" },    # positions known, fetching not started
    on_revoked: ->(partitions) { flush(partitions) },                    # before the partitions go; commit follows
    on_lost: ->(partitions) { puts "lost #{partitions.map(&:to_s)}" })       # membership gone: nothing is committed

  consumer.each_record do |record|       # poll returns [] early whenever the assignment changes
    handle(record)
    consumer.commit(record)              # explicit: stores record.offset + 1 for the record's partition
  end
  consumer.generation; consumer.member_id; consumer.group_state   # introspection (:stable, :rebalancing, ...)
  consumer.committed([tp])               # => {TopicPartition["orders", 0] => 42 or nil}, via OffsetFetch
  consumer.commit([rec_a, rec_b])        # several records: the highest offset per partition wins
  consumer.commit_async(record).wait(timeout: 5)  # asynchronous commit: a CommitHandle, never raises into the caller
  consumer.unsubscribe                   # on_revoked, commit (auto-commit), LeaveGroup, drop the assignment; reusable
  consumer.close                         # on_revoked, commit (auto-commit), LeaveGroup; idempotent, any fiber
end
```

* **Fibers.** Membership runs in two fibers that `poll` never drives: a member fiber (join, sync, rebalances,
  auto-commit, poll-interval and topic-change checks) and a heartbeat fiber (one Heartbeat every
  `heartbeat_interval`, one request at a time). Callbacks run in the member fiber, one at a time, each bounded by
  `rebalance_timeout`; an exception is logged and does not stop the member.
* **A slow handler does not cause a rebalance.** Unlike the Java client (where the thread that processes records
  also sends the heartbeats, so `max.poll.interval.ms` guards both), the heartbeat here is independent: a handler
  that takes minutes, or an application that is not polling, keeps the session alive as long as the process is
  healthy and its reactor runs (a handler that blocks the whole thread, with CPU work or blocking IO that does not
  yield to the reactor, blocks the heartbeat too). `max_poll_interval` (default `rebalance_timeout`, `nil` turns it
  off) is the one guard: when `poll` was not called at all for that long the member runs its revoke path, sends
  LeaveGroup (not for static members) and rejoins with the next `poll`.
* **Rebalance sequence** (any trigger: Heartbeat answers REBALANCE_IN_PROGRESS, unknown member or generation,
  a subscribed topic gained partitions, a new subscription): stop fetching and hold the positions, `on_revoked`,
  synchronous commit of the delivered positions (only with `enable_auto_commit`, and skipped when nothing changed or
  the membership was lost: then it is `on_lost`), JoinGroup, SyncGroup (the leader runs the assignor over every
  member's subscription and the cluster metadata), OffsetFetch for the new partitions, `on_assigned`, fetching
  starts. The member id and generation are reset on UNKNOWN_MEMBER_ID; a coordinator that moves or is not ready
  (NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE, LOAD_IN_PROGRESS, dropped connections) is looked up again with jittered
  backoff, single-flight. No heartbeat answered for `session_timeout` counts as lost (a heartbeat request is bounded by what is left of the
  session, transport overhead included). A subscribed topic the consumer may not read (TOPIC_AUTHORIZATION_FAILED) or
  that is invalid is raised by `poll` (`Errors::TopicAuthorizationFailed`, ...) whenever the member notices it, like
  the Java client; the consumer keeps working on its other topics. Every consumer has a coordinator connection of its
  own, so closing one consumer never fails another's requests on a shared `cluster:`. FENCED_INSTANCE_ID,
  INCONSISTENT_GROUP_PROTOCOL and authorization errors are fatal: `poll` (or `close`, if `poll` never reported it)
  raises `ConsumerFatalError` naming the group.
* **Commits** store "the next offset to read". Automatic commits store the positions the application has been
  handed (polled records, or a seek), every `auto_commit_interval`, on every rebalance and on close, so a record
  returned by `poll` counts as consumed while it is still being processed; commit what is really done yourself
  with `commit(record)` or `commit(offsets)` (also from `on_revoked`, including the one that `close` runs: `commit` is the only call
  that still works while `close` is revoking). Unchanged offsets are never sent again. A commit from a member
  that is not in the current generation raises `CommitFailedError`: the partitions belong to someone else now, and
  records returned by earlier polls that were not committed are processed again there. Retriable coordinator
  errors are retried for `api_timeout` seconds, always under the member id and generation the commit was issued
  with (a rebalance meanwhile fails it with `CommitFailedError`), and a retry never overwrites a newer commit of the
  same partition. `api_timeout` is one deadline per `commit` and `committed` call (every request included). `close`
  waits up to `close_timeout` for asynchronous commits (`commit_async`) that are still running and cancels the rest
  (their handles fail with `ConsumerClosedError`). `commit` and `committed` also work with `assign` (no membership,
  generation -1, like Java), and `assign` and `subscribe` exclude each other (`StateError`).
* **Static membership** (`group_instance_id`): a member that restarts with the same id within `session_timeout`
  gets its partitions back without a rebalance (unless it is the group leader: the broker then rebalances once).
  Static members do not send LeaveGroup on close unless `leave_on_close: true`. A second consumer with the same
  id fences the first one (fatal for it). A broker without JoinGroup v5 (before Kafka 2.3) cannot do static
  membership: the consumer fails with `UnsupportedVersionError` instead of joining as a dynamic member.
* **`unsubscribe`** follows the rules of `close` (callbacks, commit with auto-commit, LeaveGroup except for static
  members without `leave_on_close`), clears the subscription and the assignment (also a manual one), and leaves the
  consumer ready for a new `subscribe` or `assign`; `poll` returns `[]` meanwhile. Idempotent; not from a callback.
* **Abrupt death.** async moves the transient children of a stopped task to its parent instead of stopping them, so
  `Consumer` and `Producer` watch their creating task (every `owner_check_interval` seconds, default 1): if it was
  stopped or ended without `close`, all fibers and sockets are shut down (a group member without LeaveGroup, so the
  broker evicts it after `session_timeout`; a producer fails what is pending with `ProducerClosedError`).
* Protocol versions: FindCoordinator v4, JoinGroup v7, SyncGroup v5, Heartbeat v4, LeaveGroup v4, OffsetCommit v8,
  OffsetFetch v8 (with `require_stable`), each negotiated down for older brokers. Subscriptions are written as
  consumer protocol v0; assignments of any version up to 3 are read.
* Not yet: cooperative and sticky assignors, rack awareness, the new group protocol (KIP-848), pattern subscriptions.
  The `commit:` modes and `ordering:` are the processing layer below.

## Processing

`Async::Kafka::Processor` (and `Async::Kafka.consume`, the same in one call) is the layer most applications want: it
joins the group, runs your block for every message under an ordering rule and a concurrency limit, tracks which
offsets are finished and commits them. It owns the consumer's commits (`enable_auto_commit: false`).

```ruby
Sync do
  Async::Kafka.consume(["orders"], bootstrap_servers: "localhost:9092", group_id: "billing",
    commit: :batch,          # or :message
    ordering: :partition,    # or :key, :none
    concurrency: 100) do |message|
    handle(message)          # a ConsumerRecord (alias Async::Kafka::Message)
  end
end
```

**Handler contract.** The handler is always called as `handler.call(message)` with exactly one argument, the
`ConsumerRecord`; there is no second "processor" argument (earlier versions guessed it from the block's parameters). A
handler that needs the processor (`stop`, `stats`, `commit_now`) owns it: create it with `Async::Kafka::Processor.new(topics, **options)`
and call `processor.run {|message| ... processor.stop ...}`. `Async::Kafka.consume(topics, **options) {|message| ...}` is
the same in one call for handlers that never need it: it runs until the surrounding task is stopped. With
async-runner, the running processor is `kafka_processor` on the job.

**Deserializers.** `value_deserializer:` and `key_deserializer:` work as on the Consumer (`message.value` is what the
callable returned, `message.raw_value` the bytes), but are applied in the handler's task right before the handler: a
failing deserializer fails only that message, with `DeserializationError` going to `on_error` (with the raw message), so
it can be skipped or dead-lettered like any handler error.

**Testing a handler.** Build the records yourself, no broker needed:

```ruby
record = Async::Kafka::ConsumerRecord.build(topic: "orders", value: '{"id":1}', key: "k", partition: 2, offset: 7,
  headers: {"trace" => "abc"}, timestamp: Time.now)   # timestamp: a Time or ms; headers: a Hash or pairs
handler.call(record)
```

`build` takes `topic:` and `value:` and defaults to `partition: 0, offset: 0, key: nil, headers: [], timestamp: Time.now`.

**Commit mode: one option, `commit:`.** The committed offset is always last finished message + 1.

| | `commit: :batch` (default) | `commit: :message` |
|---|---|---|
| When | every `commit_interval` (5 s) or `commit_threshold` (1000) finished messages, whichever is first; always on revoke, on shutdown and after a handler error | as soon as a message finished; one request in flight, messages that finish meanwhile are covered by the next one (latest watermark wins), never delayed by a timer |
| A crash repeats | what finished since the last commit, plus what was running | what was running (and at most one commit round trip of finished messages) |
| Cost | few requests, fast | a request per message under light load, coalesced under load |

With `ordering: :key` or `:none` a crash repeats more than the table says: the committed watermark stops at the
oldest unfinished message of a partition, so everything that finished after it is replayed too (at most
`max_outstanding_records` per partition).

**Ordering: `ordering:`.** `:partition` (default) runs one message at a time per partition, in order, partitions in
parallel. `:key` keeps messages with the same key (within a partition) in order and runs different keys in parallel;
messages without a key form one serial lane per partition. `:none` runs every message as its own task (unsafe for
order-sensitive work). Offsets are committed only up to the contiguous finished prefix of each partition, so a
message that is still running or failed is never skipped by a commit, and holes in the log (compaction, transaction
markers) never hold it back.

**Concurrency and backpressure.** At most `concurrency` handlers run (default 100); the dispatcher polls only while
fewer than `max_queued_records` (2 x concurrency) messages are queued or running, a partition whose queue reached
`max_lane_records` is paused until it drains (only while another partition has fetched records waiting for room: pausing drops the fetch buffer), and the consumer's fetch buffer is capped (`max_buffered_records`, 4 x
`max_queued_records`). With `ordering: :key` or `:none` a message that stays blocked holds its partition's watermark
while later ones finish, and the processor remembers each finished offset behind it; a partition with
`max_outstanding_records` such offsets (default 10 000, never below 2 x `max_queued_records`) is paused until the
watermark has caught up to half of that, so one stuck handler cannot grow memory without bound (the default
`:partition` ordering never gets near it). While nothing is polled the processor calls `Consumer#keepalive!`, so a busy handler never
exceeds `max_poll_interval` (the heartbeat is independent anyway). `spawn: ->(&block) {...}` replaces the internal
semaphore: run the block as a concurrent task and block the caller while your own limit is reached.

**Errors (`on_error:`).** `:raise` (default): the processor stops dispatching, finishes the running handlers
(`shutdown_timeout`, default 30 s, then cancels them), commits what finished below the failed message, leaves the
group, closes, and `consume` raises the original error (extended with `kafka_topic`/`kafka_partition`/`kafka_offset`).
`:skip` logs at error level and counts the message as finished. A callable `->(error, message) {}` handles the error
when it returns and fails the processor when it raises. A dead-letter queue is such a callable (here `dlq` is a started
`Async::Kafka::Producer`):

```ruby
on_error: ->(error, message) {
  dlq.produce_sync("orders.dlq", message.raw_value, key: message.raw_key,
    headers: {"error" => error.class.name, "source" => "#{message.topic}/#{message.partition}/#{message.offset}"})
}
```

(If producing to the dead-letter topic raises, the processor fails, so the message is not lost.) Cancellation (stopping the task, Interrupt, Terminate) is not
an error: it triggers the same graceful shutdown (drain, commit, LeaveGroup, close), then continues.

**Rebalances.** On revoke the queued messages of the revoked partitions are dropped, their running handlers awaited
(`revoke_timeout`, 80% of `rebalance_timeout`, then cancelled) and their watermarks committed synchronously before the
callback returns, so the rejoin waits for it: no loss, and nothing below the committed watermark is repeated. With
`ordering: :key` the queued messages of other lanes are dropped as well, so a message that already finished beyond a
dropped queued offset is delivered again to the next owner (at-least-once). On lost membership
nothing is committed and the handlers are cancelled (their results are discarded). `on_assigned:`, `on_revoked:`
and `on_lost:` of yours run after the processor's own work. `stats` (delivered, processed, failed, skipped, in_flight,
queued, commits, stale_commits, committed_offsets, watermarks, paused, assigned) is for tests and operators.

### With async-runner (optional)

`require "async/kafka/runner"` (the core gem does not depend on async-runner; it needs async-runner 0.2.0 or newer, which is not on RubyGems yet, so add it from GitHub, see below) adds
`consume` and `kafka_defaults` to the script DSL of [async-runner](https://github.com/webgago/async-runner).
The newest async-runner on RubyGems (0.1.2) does not have the `job_id` support that `consume` needs and fails when it
starts, so until 0.2.0 is released add the GitHub version to your `Gemfile`:

```ruby
gem "async-kafka"
gem "async-runner", github: "webgago/async-runner" # >= 0.2.0; the 0.1.x gems on RubyGems are too old
```

A script then looks like this:

```ruby
#!/usr/bin/env -S bundle exec async-runner run -f
require "async/kafka/runner"

kafka_defaults bootstrap_servers: ENV.fetch("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
rescue_from(JSON::ParserError) {|error| logger.warn(error.message)}

run do
  consume "orders", group: "billing", static: true, commit: :batch, ordering: :partition do |message|
    process(message)
  end
end
```

`consume` takes the group as `group:` (or `group_id:`, as in the core API). `kafka_defaults` checks its option names
when it is called (a misspelling raises `ConfigError` with a "did you mean" hint). Unlike the core, where `on_error:`
defaults to `:raise`, the runner's default is the job's `rescue_from` handlers (and an error none of them matches
stops the instance like `:raise` does); `on_error:` in `consume` or `kafka_defaults` overrides it.

Each instance builds its consumer inside `run`; `job_id` makes the client id `<group>-<job_id>` (and with `static:
true` the static instance id, so a restart keeps its partitions). `-j/--jobs` bounds the concurrent handlers per
instance (the dispatcher blocks while all slots are taken). A handler exception goes to the job's `rescue_from`:
when one matches the message counts as handled and its offset advances; otherwise the instance stops after
the graceful drain, `consume` raises, the runner exits with 1 and the message is redelivered by the next run.
SIGINT/SIGTERM cancel the `run` block; `consume` drains, commits and leaves the group in its `ensure`, and only then
do `rescue_from Interrupt` handlers see the signal. Works with `--forked`, `--threaded`, `--hybrid` and `--restart`.

Switching the commit mode: the `commit:` option, or `ASYNC_KAFKA_COMMIT=batch|message` in the environment, which is
honoured only when the script passes no `commit:` itself (`kafka_defaults commit:` counts as a default, the variable
wins over it). A `--commit` flag on the runner command line would need a change in async-runner. Bootstrap servers:
`bootstrap_servers:`, `kafka_defaults`, or `KAFKA_BOOTSTRAP_SERVERS`. Run it with `bundle exec async-runner run --count 2 --jobs 10 -f examples/consume.rb` (or `./examples/consume.rb`, whose shebang
(`env -S`: required on Linux, which passes the whole line as one argument without it) does the same, but `--count` then defaults to the number of CPUs: one instance per core, so pass the flags when
you want fewer). With `static: true` an instance that stops does not leave the group: its partitions wait for its
return, or for `session_timeout` (45 s by default), so changing `--count` between runs shows up as idle partitions for
that long. See `examples/consume.rb` (runner) and `examples/consume_standalone.rb` (core API; it turns SIGTERM
into the Interrupt that triggers the graceful shutdown). The runner gem is an optional bundler group for the tests:
`bundle config set --local with runner && bundle install` (`ASYNC_RUNNER_PATH=/path` uses a local checkout).

## Errors

Everything the library raises on its own descends from `Async::Kafka::Error`, the codec's `Protocol::Error`
tree included. Two questions cover most handlers: `transient?` (could waiting and trying again get past it?) and,
for `ConnectionError`, `safe_to_resend?` (did nothing of the request reach the broker?).

```text
Async::Kafka::Error
 |- ConfigError                    bad options, raised from constructors (not an ArgumentError)
 |- ClosedError                    ProducerClosedError, ConsumerClosedError
 |- ConnectionError                transient; ConnectFailedError, RequestTimeoutError, ConnectionClosedError, ...
 |- NoBrokerAvailableError         transient: no bootstrap or known broker could be reached
 |- AuthenticationError, TlsError  never transient: the same credentials or certificate will fail again
 |- KafkaError                     one Errors::* class per broker error code (retriable ones are transient)
 |   `- OffsetOutOfRangeError      (auto_offset_reset: :none)
 |- StateError                     NotAssignedError, an operation not allowed in the consumer's current mode
 |- FetchError                     RecordDecodeError, RecordTooLargeError: one partition's records are unusable
 |- CommitFailedError, NoOffsetError, ReactorRequiredError
 |- MessageTooLargeError, BufferFullError, ProducerFatalError, ConsumerFatalError
 |- WaitTimeoutError, DeliveryTimeoutError    (and RequestTimeoutError above)
 `- Protocol::Error                DecodeError, EncodeError, UnsupportedVersionError, ...
```

`Async::Kafka::TimeoutError` is a module included by `WaitTimeoutError`, `DeliveryTimeoutError` and
`RequestTimeoutError` (a module, because `RequestTimeoutError` has to stay a `ConnectionError`), so
`rescue Async::Kafka::TimeoutError` catches all three. Broker error codes also have names:
`Async::Kafka::Errors::Code::NOT_COORDINATOR` is 16.

```ruby
begin
  producer.produce_sync("orders", payload, timeout: 5)
rescue Async::Kafka::TimeoutError, Async::Kafka::ClosedError
  # give up or reconnect
rescue Async::Kafka::Error => error
  retry if error.transient?
  raise
rescue ArgumentError
  # a malformed topic, header or offset passed to a call (ConfigError is not an ArgumentError)
end
```

A protocol error (a record that cannot be encoded, a garbled response) fails only the batch or the partition it
belongs to; the producer and consumer keep running.

## Tests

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

Any broker works (`KAFKA_BOOTSTRAP=host:port`); the tests create the 3-partition topic `async-kafka-it`
(`KAFKA_TEST_TOPIC` to rename) themselves and assume the broker advertises `localhost:9092`.

Tests that restart the broker's container run with `KAFKA_RESTART_TEST=1`; `rake test:integration:restart` runs each
integration file in its own process with the flag (a restarted broker is awaited until it answers before a test ends).

The consumer group tests (`test/integration/consumer_groups.rb`) compare the group's view with
`kafka-consumer-groups.sh --describe` and share groups with Kafka's own `kafka-console-consumer.sh`; they need
`KAFKA_CONTAINER` and a broker with `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000` and
`KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0` (both are set in `docker-compose.yml`); some of them wait 15 s on
purpose (a handler much longer than the session timeout).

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
