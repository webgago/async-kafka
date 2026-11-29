# Admin

`Async::Kafka::Admin` creates, lists and deletes topics, so you do not need the Kafka command-line tools. Use it in
setup scripts and tests, because the client libraries never create topics for you.

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Admin.open(bootstrap_servers: "localhost:9092") do |admin|
    admin.create_topic("orders", partitions: 3, if_not_exists: true)
    admin.topics.each {|topic| puts "#{topic.name}: #{topic.partitions} partitions"}
    admin.delete_topic("orders")
  end
end
```

Like the other clients, `Admin` needs a reactor (see [Getting started](getting-started.md)). `Admin.open` closes it when
the block ends.

## Creating topics

```ruby
admin.create_topic("orders", partitions: 3, replication_factor: 1, config: {"retention.ms" => 86_400_000})
```

`create_topic` returns `nil` once the topic shows in the metadata. `partitions` and `replication_factor` default to 1, and
`config` is a Hash of topic configs.

If the topic exists, the call raises `Errors::TopicAlreadyExists`. Pass `if_not_exists: true` to ignore that.

Producing to a topic that does not exist waits `metadata_wait` (60 s) and then raises, so create your topics before you
produce.

## Listing and deleting

`topics` returns every topic of the cluster, internal ones included, sorted by name. Each entry is a `TopicInfo` with
`name`, `partitions` (the partition count) and `internal`.

`delete_topic(name)` returns `nil` once the topic is gone from the metadata. It raises `Errors::UnknownTopicOrPartition`
if the topic does not exist.

## Options

Pass either `bootstrap_servers:` (`"host:port,host:port"` or an Array) or an existing `cluster:`.
Passing neither, or both, raises `ConfigError`. `Admin` does not read `KAFKA_BOOTSTRAP_SERVERS`.

- `request_timeout:` is how many seconds the broker may take to carry out one request (default 30).
- `metadata_wait:` is how many seconds `create_topic` and `delete_topic` wait for the change to show in the metadata
  (default 30). The call then fails with the topic's own error.
- `client_id:` defaults to `"async-kafka-admin"`.

Other options, such as `security_protocol:`, go to the `Cluster` the admin creates. See [Security](SECURITY.md).

## Things to know

`Admin` closes the `Cluster` it created itself with `bootstrap_servers:`, but not one you gave it with `cluster:`.

Requests go to the controller of the cluster. When a broker answers NOT_CONTROLLER, the admin refreshes the metadata and
sends the request once more.
