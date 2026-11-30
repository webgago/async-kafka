# Instrumentation and metrics

Every client can report what it does to an object you give it: each request to a broker, each connection, each
batch the producer sends, each fetch, commit and rebalance of a consumer, each handler a processor runs. No
runtime dependency is added: you choose where the events go (a log line, StatsD, Prometheus, OpenTelemetry), or
use the small in-memory `Async::Kafka::Metrics` that ships with the gem and export its snapshot yourself.

Read this guide when you want to graph throughput, latency, consumer lag or rebalances, or to find out why a
client is slow.

## The `instrumentation:` option

`Producer`, `Consumer`, `Processor`, `Admin` and `Cluster` take `instrumentation:` (default `nil`: nothing is
reported and nothing is allocated). Pass anything that responds to

- `call(event_name, payload)`: a lambda, a method object, an `Async::Kafka::Metrics`; or
- `instrument(event_name, payload)`: `ActiveSupport::Notifications` works as it is.

An object that has both is called through `call`. Anything else raises `ConfigError` when the client is created.

```ruby
Sync do
  producer = Async::Kafka::Producer.new(bootstrap_servers: "localhost:9092",
    instrumentation: ->(event, payload) {puts "#{event} #{payload[:duration]}"})
  producer.produce_sync("orders", "hello")
  producer.close
end

# Rails, or anything that uses ActiveSupport::Notifications:
Async::Kafka::Producer.new(bootstrap_servers: "...", instrumentation: ActiveSupport::Notifications)
ActiveSupport::Notifications.subscribe(/async_kafka\z/) {|name, _start, _finish, _id, payload| ...}
```

Rules that hold for every event:

- `event_name` is a frozen String of the form `"<area>.<event>.async_kafka"` (see the constants in
  `Async::Kafka::Instrumentation::Events`). The names and the payload keys below are stable: a key is not renamed
  or removed without a major version; new keys may be added.
- `payload` is a new Hash per event, yours to keep or change. Durations are seconds (floats, measured with the
  monotonic clock), sizes are bytes, counts are Integers.
- The receiver runs inline, in the fiber that produced the event, so it must be quick and must not block (hand
  the data to a queue or add to a counter). An exception it raises (a `StandardError`) is logged as a warning on the
  client's `logger` and otherwise ignored: instrumentation never breaks the client.
- Events are produced once per request, batch, fetch or handler, not per record (except `processor.handler`,
  which is one per message). With `instrumentation: nil` every call site tests one reference and builds no payload.
  Measured on the development machine, the guard around a payload costs about 40 ns and allocates 0 objects; with a
  no-op receiver an event costs about 0.5 microseconds and 2 objects (the payload Hash and its call).
- A client given a shared `cluster:` reports the connection and request events (`request`, `connection.*`) to the
  `instrumentation:` the **cluster** was created with, and its own events (`producer.*`, `consumer.*`,
  `processor.*`) to its own. Create the cluster and the clients with the same receiver to see everything in one
  place. `Admin` has no events of its own: its option instruments the requests it sends.
- A `Processor` passes its `instrumentation:` to the `Consumer` it builds (a `consumer:` you pass in keeps its own).

## Events

### Requests and connections (every client, and `Cluster`)

**`request.async_kafka`**: one per request to a broker, answered or not (ApiVersions and SASL requests included;
the wait for an in-flight slot is not part of the duration).

| Key | Meaning |
|---|---|
| `api` | API name, e.g. `"Produce"`, `"Fetch"`, `"Metadata"` |
| `api_key` | Kafka API key (Integer) |
| `version` | request version used |
| `node_id`, `host`, `port` | the broker; `node_id` is nil for a bootstrap connection |
| `duration` | seconds from the first byte written to the answer (or the failure) |
| `bytes_out` | encoded request body |
| `bytes_in` | response frame (header and body); 0 when no answer came back or the request has none (Produce with acks=0) |
| `error_code` | the response's top-level Kafka error code, or the `code` of the failure; nil when none. Errors of single partitions inside a Produce or Fetch answer are not top-level: see `producer.delivery` |
| `error` | class name of the exception the request raised (timeout, closed connection, ...); nil on success |

**`connection.connect.async_kafka`**: a connection finished its setup (dial, ApiVersions, SASL) or failed to.
Keys: `node_id`, `host`, `port`, `duration`, `security_protocol` (nil when none was given), `error` (class name or nil).

**`connection.auth.async_kafka`**: a SASL authentication finished, the first one of a connection or a
re-authentication. Keys: `node_id`, `host`, `port`, `mechanism`, `duration`, `reauthentication` (true or false).

**`connection.disconnect.async_kafka`**: a connection that had become ready ended. Keys: `node_id`, `host`, `port`,
`duration` (how long it was ready), `client_closed` (true when the client closed it), `error` (class name of the
reason), `message`.

### Producer

**`producer.batch_sent.async_kafka`**: one per batch of a Produce request that was answered (with acks=0, written).

| Key | Meaning |
|---|---|
| `topic`, `partition`, `node_id` | where the batch went |
| `records` | records in the batch |
| `bytes` | the encoded (and compressed) batch |
| `uncompressed_bytes` | the producer's estimate of the records' size (an upper bound) |
| `compression_ratio` | `bytes / uncompressed_bytes`; slightly pessimistic because the estimate is an upper bound; at 1.0 or above compression did not help |
| `compression` | the codec (`:none`, `:gzip`, ...) |
| `attempt` | Produce requests that started writing this batch so far: 1 for the first try, 2 for the first retry, ... |
| `acks` | the wire value: -1 (all), 1 or 0 |
| `duration` | seconds the Produce request took |

**`producer.delivery.async_kafka`**: the records of a batch were settled, whatever the reason (acknowledged,
failed, expired by `delivery_timeout`, producer closed). Keys: `topic`, `partition`, `succeeded` and `failed` (record
counts, one of them 0), `error` (class name or nil), `error_code` (the broker's code when the error has one),
`attempts` (Produce requests that started writing the batch; 0 when it was settled before any was sent).

**`producer.retry.async_kafka`**: a batch is going to be sent again. Keys: `topic`, `partition`, `node_id`, `attempt`
(retries so far), `reason` (class name of the error that caused it), `error_code`, `backoff` (seconds until the
next try), `refresh` (true when the metadata is refreshed first).

**`producer.buffer_wait.async_kafka`**: `produce` had to wait for buffer room (`max_buffered_records` /
`max_buffered_bytes`). Keys: `wait` (seconds waited), `admitted` (true when it got room, false when it gave up),
`buffered_records`, `buffered_bytes` (what the buffer held when the wait ended), `error` (e.g.
`"Async::Kafka::BufferFullError"`, or nil).

### Consumer

**`consumer.fetch.async_kafka`**: a Fetch request was answered.

| Key | Meaning |
|---|---|
| `node_id` | the broker |
| `partitions` | partitions in the request |
| `partitions_with_records` | those that returned records |
| `records`, `bytes` | records accepted and record bytes received (wire size) |
| `latency` | seconds from sending the request to the answer; includes the broker's `fetch_max_wait` when there was little data |
| `throttle_time` | seconds the broker asked the client to back off |

**`consumer.lag.async_kafka`**: right after a fetch, the lag of the partitions it covered: the high watermark the
answer reported minus the position `poll` has reached, the same measure as `Consumer#fetched_lag` and so as old
as the last fetch of that partition. Keys: `node_id`, `lag` (`{TopicPartition => offsets behind}`), `total` (their
sum). Not sent when no covered partition has a position yet. A gauge of the latest `total` per client is not the
group's lag (each event covers one broker's partitions): sum `lag` over the latest event of every broker, or use
`Consumer#total_lag`.

**`consumer.poll.async_kafka`**: a `poll` returned (not when it raised). Keys: `duration`, `timeout`, `records`,
`empty`.

**`consumer.commit.async_kafka`**: an offset commit of a group member finished, from `commit`, `commit_async`, the
automatic commit, the commit before a rebalance and the final one (a commit with nothing changed sends no request
and no event). Keys: `group_id`, `duration`, `offsets` (`{TopicPartition => next offset}` stored, or asked for when
it failed), `partitions` (their number), `committed` (true when the broker stored something), `error` (class name
or nil), `error_code`.

**`consumer.rebalance.async_kafka`**: the end of each phase of a rebalance of the group member, two events per
rebalance.

| Key | Meaning |
|---|---|
| `group_id`, `member_id`, `leader` | the member |
| `cooperative` | true when the member runs the cooperative protocol (incremental rebalance) |
| `phase` | `:revoked` (the old partitions were given up, callback and commit done) or `:assigned` (joined and synced, the new assignment installed) |
| `reason` | `:initial`, `:rebalance` or `:lost` |
| `generation` | the generation of the member at that moment (the old one for `:revoked`, the new one for `:assigned`) |
| `revoked`, `assigned` | partitions given up (in `:revoked`), partitions received (in `:assigned`); the other is 0 |
| `duration` | seconds since the rebalance began (so `:assigned` includes the time of `:revoked`) |

A member on the consumer protocol (`group_protocol: :consumer`) sends the same event with a few differences, listed in [Consumer groups](consumer-groups.md#instrumentation-on-the-consumer-protocol).

A rebalance that fails midway sends `:revoked` only. With the cooperative protocol the partitions stay through the rebalance: `:revoked` is then sent with the count of partitions given up at the start (topics no longer subscribed, usually 0), another `:revoked` follows during the join when the new assignment takes partitions away, and `:assigned` reports the partitions now owned (`assigned`), not only the added ones.

### Processor

**`processor.handler.async_kafka`**: your block finished for a message. Keys: `topic`, `partition`, `offset`,
`duration`, `outcome` (`:ok`, or `:error` when the block raised; what `on_error:` then does is not part of it), `error`
(class name or nil). A handler that is cancelled (shutdown, revoked partition) sends nothing.

**`processor.queue.async_kafka`**: after every polled batch was queued. Keys: `queued` (waiting for a handler),
`in_flight` (running), `capacity` (`max_queued_records`), `concurrency`, `delivered`, `processed` (totals so far).

## `Async::Kafka::Metrics`

An opt-in receiver that keeps counters, gauges and histograms in memory and answers `#snapshot` with a plain Hash.
It has no dependency and does no I/O; the exporter is yours.

```ruby
metrics = Async::Kafka::Metrics.new

Sync do |task|
  # one receiver for the cluster (requests, connections) and for the client (its own events)
  cluster = Async::Kafka::Cluster.new(bootstrap_servers: "localhost:9092", instrumentation: metrics)
  consumer = Async::Kafka::Consumer.new(cluster: cluster, group_id: "billing", instrumentation: metrics)
  ...
  metrics.snapshot["consumer.fetch.async_kafka"]
  # => [{labels: {}, count: 42, errors: 0,
  #      counters: {records: 12_034, bytes: 3_201_223},
  #      gauges: {},
  #      histograms: {latency: {count: 42, sum: 2.1, min: 0.001, max: 0.5, mean: 0.05, p50: 0.01, p99: 0.5},
  #                   records: {...}}}]
end
```

`snapshot` returns `{event_name => [series, ...]}` with a series per label combination, each series being

| Key | Meaning |
|---|---|
| `labels` | `{api: "Fetch"}` and so on (`{}` for an event with no labels) |
| `count` | events seen |
| `errors` | those whose payload had a non-nil `:error` |
| `counters` | sums of numeric payload keys |
| `gauges` | the last value of numeric payload keys |
| `histograms` | per numeric payload key: `count`, `sum`, `min`, `max`, `mean` exactly, and `p50`, `p99` estimated from a random sample (reservoir) of 256 observations, so memory stays bounded |

Events that never happened are absent. The Hash is a copy: keep it, hand it to another thread, take the next one
later. `reset!` forgets everything.

What each event is aggregated by (the default spec; labels are chosen to stay low in cardinality, so there is no
label for a partition or a node):

| Event | Labels | Counters | Gauges | Histograms |
|---|---|---|---|---|
| `request` | `api` | `bytes_in`, `bytes_out` | | `duration` |
| `connection.connect` | | | | `duration` |
| `connection.auth` | `mechanism` | | | `duration` |
| `connection.disconnect` | | | | `duration` |
| `producer.batch_sent` | `topic` | `records`, `bytes`, `uncompressed_bytes` | | `duration`, `compression_ratio`, `records` |
| `producer.delivery` | `topic` | `succeeded`, `failed` | | |
| `producer.retry` | `reason` | | | `backoff` |
| `producer.buffer_wait` | | | `buffered_records`, `buffered_bytes` | `wait` |
| `consumer.fetch` | | `records`, `bytes` | | `latency`, `records` |
| `consumer.poll` | | `records` | | `duration` |
| `consumer.commit` | | `partitions` | | `duration` |
| `consumer.rebalance` | `phase` | `revoked`, `assigned` | `generation` | `duration` |
| `consumer.lag` | | | `total` | |
| `processor.handler` | `outcome` | | | `duration` |
| `processor.queue` | | | `queued`, `in_flight` | |

Change it with `spec:`; an event named there replaces its default entry, and an event with no entry (yours, or one
you removed) is only counted:

```ruby
Async::Kafka::Metrics.new(spec: {
  "producer.batch_sent.async_kafka" => {labels: [:topic, :partition], counters: [:records], histograms: [:duration]}
})
```

`Metrics.new(reservoir_size: 256, random: Random.new)` tunes the sample. `call` never yields to the reactor and holds a
Mutex while it updates, so one `Metrics` can serve many clients and fibers, and an exporter may take `snapshot` from
another thread.

### Exporting

An exporter is a few lines. This one renders the snapshot in the Prometheus text format (adapt the names and
add the HTTP endpoint yourself):

```ruby
def prometheus(snapshot)
  snapshot.flat_map do |event, series|
    base = event.delete_suffix(".async_kafka").tr(".", "_")
    series.flat_map do |s|
      labels = s[:labels].map {|k, v| %(#{k}="#{v}")}.join(",")
      tag = labels.empty? ? "" : "{#{labels}}"
      lines = ["async_kafka_#{base}_total#{tag} #{s[:count]}"]
      s[:counters].each {|k, v| lines << "async_kafka_#{base}_#{k}_total#{tag} #{v}"}
      s[:gauges].each {|k, v| lines << "async_kafka_#{base}_#{k}#{tag} #{v}"}
      s[:histograms].each do |k, h|
        lines << "async_kafka_#{base}_#{k}_sum#{tag} #{h[:sum]}" << "async_kafka_#{base}_#{k}_count#{tag} #{h[:count]}"
      end
      lines
    end
  end.join("\n")
end
```

For StatsD, call your client from a small receiver instead: `instrumentation: ->(event, payload) {statsd.timing(event, payload[:duration] * 1000) if payload[:duration]}`.
