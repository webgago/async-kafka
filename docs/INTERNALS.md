# Internals

The layers below the public `Producer`, `Consumer` and `Processor`: protocol codecs, record batches, and the
connection and cluster classes. Most applications never touch these.

For the state of the project, how to run the tests and what is still open, see [`docs/dev/`](dev/README.md).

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
(`Async::Kafka::CRC32C`, slice-by-8) and pluggable compression (`Async::Kafka::Compression`). Gzip is built in; snappy, lz4 and zstd are registered on `Compression.default` and work when their gem is installed
(`snappy`, `extlz4`, `zstd-ruby`; none is a dependency of async-kafka, and a missing gem raises
`Protocol::UnsupportedCompressionError` naming it). You can still register your own implementation for any id, for
example zstd with another binding:

```ruby
Async::Kafka::Compression.register(:zstd, id: 4) do |codec|
  codec.compress {|data| Zstd.compress(data)}
  codec.decompress {|data| Zstd.decompress(data)}
end

bytes = Async::Kafka::RecordBatch.build([Async::Kafka::Record.new(key: "k", value: "v")], compression: :gzip)
Async::Kafka::RecordBatch.decode_all(fetch_records_bytes) # => {batches: [...], partial: false}
```

The snappy codec reads and writes the Xerial `SnappyOutputStream` framing that Kafka's Java client uses (a
`0x82 "SNAPPY" 0x00` header with two version words, then blocks that each carry a 4-byte big-endian length), not a bare
snappy block. It is checked against the documented format and the Kafka and snappy-java sources, not against a payload
captured from a broker (B-44). The lz4 codec reads and writes the standard LZ4 frame, as Kafka's `Lz4BlockOutputStream`
does.

`decode_all` skips a trailing truncated batch (`partial: true`), raises `Protocol::CorruptBatchError` on a CRC
mismatch and enforces a decompressed-size limit (256 MiB by default).

## Connection, cluster and retries

> **Advanced.** `Cluster#connection`, `Cluster#request` and `Retry` are building blocks for the client classes and for
> tools that speak the protocol directly: `Cluster#request(node_id, message)` takes generated protocol messages.
> Applications normally use `Producer`, `Consumer` and `Processor`, which use these underneath.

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
`security:`, see [SECURITY.md](SECURITY.md)).
Broker error codes are `Async::Kafka::Errors` (generated from Kafka's `Errors.java`; `rake kafka:errors:fetch
kafka:errors:generate`); transport failures are `Async::Kafka::ConnectionError` subclasses.

### Sharing a cluster between clients

`Producer` and `Consumer` accept an existing `cluster:` instead of `bootstrap_servers:` (not both). Clients built on
one `Cluster` share its metadata cache and connection pool; a client that was handed a `cluster:` does not close it,
so you close the cluster yourself after the clients. Every consumer still has a coordinator connection of its own, so
closing one consumer never fails another's requests.

```ruby
Sync do
  cluster = Async::Kafka::Cluster.new(bootstrap_servers: "localhost:9092")
  begin
    Async::Kafka::Producer.open(cluster: cluster) do |producer|
      Async::Kafka::Consumer.open(cluster: cluster, group_id: "billing") do |consumer|
        # ...
      end
    end
  ensure
    cluster.close
  end
end
```
