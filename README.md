# async-kafka

[![Gem Version](https://badge.fury.io/rb/async-kafka.svg)](https://rubygems.org/gems/async-kafka)
[![Test](https://github.com/webgago/async-kafka/actions/workflows/test.yaml/badge.svg)](https://github.com/webgago/async-kafka/actions/workflows/test.yaml)

A Kafka client written in pure Ruby on top of [async](https://github.com/socketry/async). It speaks the Kafka wire
protocol itself and runs all I/O on fibers, so there is no librdkafka and no native extension.

## Features

- A producer with batching, compression, Java-compatible partitioning, idempotence and transactions (including
  `send_offsets_to_transaction`, so read-process-write loops can be exactly-once).
- A consumer with manual assignment or consumer groups, rebalance callbacks and static membership.
- A processor that runs your block for every message, with ordering, a concurrency limit and offset commits.
- TLS and SASL (PLAIN, SCRAM, OAUTHBEARER).
- A small admin client: topics, consumer groups and configs.

## Requirements

- Ruby 3.3 or newer and `async ~> 2.46`.
- Apache Kafka. The tests run against 4.0.0 (`apache/kafka:4.0.0`); other broker versions are not tested. The client
  negotiates API versions and also works with brokers that speak Fetch v4-v11. Static group membership needs Kafka 2.3+.

## Installation

```sh
bundle add async-kafka
```

## Quick start

Start a local broker:

```sh
docker compose -f examples/docker-compose.yml up -d --wait
```

Then create a topic, produce a message and consume it:

```ruby
require "async/kafka"

kafka = {bootstrap_servers: "localhost:9092"}

Sync do
  Async::Kafka::Admin.open(**kafka) {|admin| admin.create_topic("orders", partitions: 3, if_not_exists: true)}

  Async::Kafka::Producer.open(**kafka) do |producer|
    producer.produce_sync("orders", {id: 1}.to_json, key: "1")
  end

  Async::Kafka.consume(["orders"], group_id: "demo", auto_offset_reset: :earliest, **kafka) do |message|
    puts "#{message.partition}@#{message.offset}: #{message.value}"
  end
end
```

Every client must run inside `Sync` (a reactor), and Ctrl-C needs a small `rescue`; see
[Getting started](docs/getting-started.md). Topics are not auto-created, so create them first with the
[Admin](docs/admin.md) client.

## Guides

Using it:

- [Getting started](docs/getting-started.md): set up a broker and write your first producer and consumer.
- [Producer](docs/producer.md): send messages, wait for delivery, tune batching and partitioning.
- [Consumer](docs/consumer.md): poll records yourself and manage partitions and offsets by hand.
- [Consumer groups](docs/consumer-groups.md): share a topic between several consumers and commit offsets.
- [Processing](docs/processing.md): handle messages with a block, with ordering, concurrency and error handling.
- [Testing your handlers](docs/processing.md#testing-your-handlers): test a handler or a whole processor without a broker (`async/kafka/testing`, experimental).
- [Admin](docs/admin.md): create, list and delete topics, inspect and delete consumer groups, add partitions, read and change configs from Ruby.

Operating it:

- [Instrumentation and metrics](docs/metrics.md): events for requests, batches, fetches, commits, rebalances and handlers, and an in-memory `Metrics` to export.
- [Errors](docs/errors.md): which classes the library raises and which ones to retry.
- [Security](docs/SECURITY.md): connect with TLS and SASL.
- [Options](docs/OPTIONS.md): every option with its default, unit and Java equivalent.
- [async-runner](docs/runner.md): run consumers as a multi-instance service.
- [Performance](docs/PERFORMANCE.md): measurements behind the hot-path changes.

Reference:

- [Internals](docs/INTERNALS.md): codecs, record batches, connections and sharing a `cluster:` between clients.
- [Testing](docs/TESTING.md): run the unit and integration tests.

## Status

This is work in progress; the internal notes (current status, backlog, design plan) are indexed in
[`docs/dev/`](docs/dev/README.md). Not supported yet: GSSAPI/Kerberos. The new group protocol
(KIP-848) is an experiment (`group_protocol: :consumer`, see [Consumer groups](docs/consumer-groups.md)).

## Contributing

Run the tests as described in [`docs/TESTING.md`](docs/TESTING.md) before you open a pull request.

## License

[MIT](LICENSE).
