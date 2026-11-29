# Getting started

This guide takes you from an empty machine to a script that produces and consumes messages. It also explains the three
things that surprise newcomers: everything runs inside `Sync`, topics are not created for you, and Ctrl-C needs a
`rescue`.

## Start a broker

You need Ruby 3.3 or newer, Bundler and Docker. The repository ships a single-node Kafka that needs no ZooKeeper:

```sh
git clone https://github.com/webgago/async-kafka && cd async-kafka
bundle install
docker compose -f examples/docker-compose.yml up -d --wait
```

The broker listens on `localhost:9092`. If that port is taken, set `KAFKA_PORT` (for example `KAFKA_PORT=19092`) before
you start it. Shut it down with `docker compose -f examples/docker-compose.yml down -v`, which also deletes its data.

To use the gem in your own project, add it with `bundle add async-kafka`.

## Create a topic

Topics are not auto-created. Producing to a topic that does not exist waits for it to appear and then raises. Create the
topic first with [`Async::Kafka::Admin`](admin.md):

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Admin.open(bootstrap_servers: "localhost:9092") do |admin|
    admin.create_topic("orders", partitions: 3, if_not_exists: true)
  end
end
```

`if_not_exists: true` makes the call safe to repeat.

## Produce

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Producer.open(bootstrap_servers: "localhost:9092") do |producer|
    report = producer.produce_sync("orders", {id: 1, total: 9.5}.to_json, key: "1")
    puts "stored at partition #{report.partition}, offset #{report.offset}"
  end
end
```

`produce_sync` returns when the broker has acknowledged the record. The key decides the partition, so all records with
the same key arrive in order. The [Producer guide](producer.md) covers batching, delivery handles and retries.

`Producer.open` closes the producer when the block ends. It flushes whatever is still buffered first.

## Consume

```ruby
require "async/kafka"

Sync do
  Async::Kafka.consume(["orders"], bootstrap_servers: "localhost:9092", group_id: "demo",
    auto_offset_reset: :earliest) {|message| puts "#{message.partition}@#{message.offset}: #{message.value}"}
end
```

`Async::Kafka.consume` joins the consumer group `demo`, runs your block for each message and commits the offsets. It runs
until the surrounding task is stopped.

`auto_offset_reset: :earliest` makes a new group start at the beginning of the topic. The default is `:latest`, which
would skip the messages you already produced.

When you need more control, read the [Consumer](consumer.md), [Consumer groups](consumer-groups.md) and
[Processing](processing.md) guides.

## Why everything runs inside Sync

All clients do their I/O in an Async reactor. `Sync do ... end` starts one, or joins the one you are already in.

You must create and use every client inside a reactor. Outside one, the constructors raise `ReactorRequiredError`.

## The default broker list

You usually pass `bootstrap_servers:` as `"host:port"` or a comma-separated list. If you pass neither `bootstrap_servers:`
nor `cluster:`, the `Producer`, `Consumer`, `Processor` and `Async::Kafka.consume` read the environment variable
`KAFKA_BOOTSTRAP_SERVERS`, a comma-separated list of `host:port`.

`Cluster.new` and `Admin` do not read the environment. The examples in `examples/` read `KAFKA_BOOTSTRAP_SERVERS` too,
and fall back to `localhost:9092`.

## Stopping with Ctrl-C and SIGTERM

Ctrl-C raises `Interrupt` in the reactor's main loop, not inside your task. The clients still shut down gracefully: the
consumer commits, leaves the group and closes. A script has to rescue `Interrupt` outside `Sync` to avoid a backtrace:

```ruby
begin
  Sync do
    # ... clients ...
  end
rescue Interrupt
  puts "stopped"
end
```

Ruby's default SIGTERM handler ends the process without that shutdown, so the broker only drops a group member after its
session timeout. Turn SIGTERM into an `Interrupt` to get the same graceful stop as Ctrl-C:

```ruby
Signal.trap(:TERM) {Thread.main.raise(Interrupt)}
```

## Examples

The `examples/` directory has runnable programs for each step: a producer, manual and group consumers, the processor,
a consume-transform-produce pipeline and a small benchmark. See [`examples/README.md`](../examples/README.md).

[`examples/04_consumer_group.rb`](../examples/04_consumer_group.rb) shows the Ctrl-C handling, including SIGTERM.

## Next steps

- [Producer](producer.md) and [Consumer](consumer.md) for the details of each client.
- [Processing](processing.md) for the high-level consume loop with ordering, concurrency and commits.
- [Errors](errors.md) to learn what to rescue.
