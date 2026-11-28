# async-kafka

A Kafka client for Ruby built on fibers (the [async](https://github.com/socketry/async) gem).

> Work in progress. See `docs/PLAN.md`.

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
the connection), ApiVersions negotiation with the v0 fallback, and a `socket_factory:` hook for TLS later.
Broker error codes are `Async::Kafka::Errors` (generated from Kafka's `Errors.java`; `rake kafka:errors:fetch
kafka:errors:generate`); transport failures are `Async::Kafka::ConnectionError` subclasses.

## Tests

```sh
bundle exec sus                    # unit tests: no network, no Docker (an in-process fake broker)
```

Integration tests need a real broker. They are inert unless `KAFKA_BOOTSTRAP` is set:

```sh
docker compose up -d               # the repo's single-node KRaft broker on localhost:9092
bundle exec rake test:integration  # sets KAFKA_BOOTSTRAP=localhost:9092 if unset
docker compose down -v
```

Any broker works (`KAFKA_BOOTSTRAP=host:port`); the tests create the 3-partition topic `async-kafka-it`
(`KAFKA_TEST_TOPIC` to rename) themselves and assume the broker advertises `localhost:9092`.
