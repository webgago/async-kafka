# Examples

Runnable scripts that walk through the gem against a local Kafka in Docker. You need Ruby 3.3+, Bundler and
Docker; nothing else (no Java, no librdkafka).

## 1. Start Kafka

```sh
git clone https://github.com/webgago/async-kafka && cd async-kafka
bundle install
docker compose -f examples/docker-compose.yml up -d --wait     # single-node KRaft broker on localhost:9092
```

Port 9092 taken (say by the test broker from the root `docker-compose.yml`)? Use another one; every example
reads the same variable:

```sh
export KAFKA_PORT=19092
docker compose -f examples/docker-compose.yml up -d --wait
```

(`KAFKA_BOOTSTRAP_SERVERS=host:port` points the examples at any other broker.)

## 2. Run the examples in order

| Script | What it shows |
|---|---|
| `01_setup_topics.rb` | Connect, read cluster metadata, create `orders` and `order-totals` (3 partitions each). Run this first: the client does not auto-create topics. |
| `02_producer.rb [N]` | Produce N JSON orders keyed by customer: delivery handles, a callback, `produce_sync`, headers, gzip. |
| `03_consumer_assign.rb` | Manual assignment: read every partition from the beginning up to its end offset, then `seek` and `offsets_for_times`. No group, no commits. |
| `04_consumer_group.rb` | A consumer group member with `subscribe`, rebalance callbacks and explicit commits. Start it in 2-3 terminals and stop one with Ctrl-C to watch partitions move. |
| `05_processor.rb` | `Async::Kafka.consume`: the high-level API. Concurrent handlers, `ordering: :key`, batched commits, `on_error`, graceful stop, stats. |
| `06_pipeline.rb` | Consume -> transform -> produce: running totals per customer published to `order-totals`, at-least-once. |
| `07_benchmark.rb` | Rough produce/consume throughput on your machine (`COUNT`, `SIZE`, `COMPRESSION`). |
| `08_codec_benchmark.rb` | Record batch build/decode, CRC-32C and framing micro-benchmark; no broker needed. |
| `consume_standalone.rb` | The processor in its smallest form, with SIGTERM handling. |
| `consume.rb` | The same as an [async-runner](https://github.com/webgago/async-runner) script (multi-process, needs the optional `runner` bundle group, see the main README). |

```sh
bundle exec ruby examples/01_setup_topics.rb
bundle exec ruby examples/02_producer.rb 100
bundle exec ruby examples/03_consumer_assign.rb
bundle exec ruby examples/04_consumer_group.rb                 # Ctrl-C to leave the group
MAX_MESSAGES=50 bundle exec ruby examples/05_processor.rb
MAX_MESSAGES=50 bundle exec ruby examples/06_pipeline.rb
bundle exec ruby examples/07_benchmark.rb
```

Groups remember what they committed, so a second run of 04-06 only sees new orders. Produce more with
`02_producer.rb`, or start over with another group: `GROUP=fresh bundle exec ruby examples/05_processor.rb`.

## 3. Look inside with Kafka's own tools

The broker image ships the standard CLI (use your `KAFKA_PORT` if you changed it):

```sh
alias kexec='docker compose -f examples/docker-compose.yml exec kafka'
kexec /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
kexec /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order-totals \
  --from-beginning --property print.key=true
kexec /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group examples-processor
```

## 4. Clean up

```sh
docker compose -f examples/docker-compose.yml down -v          # stops the broker and deletes its data
```

## Notes

* Everything runs inside an Async reactor (`Sync do ... end`); producers and consumers raise
  `ReactorRequiredError` outside one.
* `Producer.open` / `Consumer.open` close the client when the block ends, also on an exception.
* Ctrl-C raises `Interrupt` in the reactor: the consumer and the processor shut down gracefully (handlers finish,
  offsets are committed, the group is left) and the scripts rescue the `Interrupt` outside `Sync`. They also turn
  SIGTERM into an `Interrupt`, because Ruby's default SIGTERM exits without that shutdown.
* `support.rb` holds the bootstrap address and a `create_topics` helper built on the low-level
  `Cluster#request`; the gem has no admin API yet.
