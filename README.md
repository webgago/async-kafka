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
register snappy, lz4 or zstd yourself:

```ruby
Async::Kafka::Compression.register(:snappy, id: 2) do |codec|
  codec.compress {|data| Snappy.deflate(data)}
  codec.decompress {|data| Snappy.inflate(data)}
end

bytes = Async::Kafka::RecordBatch.build([Async::Kafka::Record.new(key: "k", value: "v")], compression: :gzip)
Async::Kafka::RecordBatch.decode_all(fetch_records_bytes) # => {batches: [...], partial: false}
```

`decode_all` skips a trailing truncated batch (`partial: true`), raises `Protocol::CorruptBatchError` on a CRC
mismatch and enforces a decompressed-size limit (256 MiB by default).

## Tests

```sh
bundle exec sus
```
