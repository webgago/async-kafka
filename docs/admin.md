# Admin

`Async::Kafka::Admin` creates, lists and deletes topics, inspects and deletes consumer groups, adds partitions, and reads and changes topic and broker
configs, so you do not need the Kafka command-line tools for those. Use it in setup scripts and tests, because the client
libraries never create topics for you.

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

## Consumer groups

```ruby
admin.list_groups                      # => [#<data Async::Kafka::Admin::GroupInfo group_id="billing", protocol_type="consumer", state="Stable">, ...]
admin.list_groups(states: ["Empty"])   # only groups in those states

group = admin.describe_group("billing")
group.state      # => "Stable"
group.protocol   # => "range"
group.members.each do |member|
  puts "#{member.member_id} (#{member.client_id}): #{member.assignment.map {|tp| "#{tp.topic}/#{tp.partition}"}.join(", ")}"
end

admin.delete_group("billing")          # => nil
```

`list_groups` asks every broker and merges the answers, so a group shows once; the result is sorted by group id. If one
broker cannot answer (it is down, or still loading its groups) the call raises that broker's error instead of returning
a list that silently misses groups. `states:` needs brokers that speak ListGroups v4 or newer (Kafka 2.6 and later),
otherwise it raises `UnsupportedVersionError`.

`describe_group` returns a `GroupDescription` (`group_id`, `state`, `protocol_type`, `protocol`, `members`). Each
`GroupMember` has `member_id`, `group_instance_id` (nil for dynamic members), `client_id`, `client_host` and
`assignment`: an Array of `TopicPartition` for a consumer group (empty while the member has none), `nil` for another
protocol type. A group that does not exist raises `Errors::GroupIdNotFound` (the broker reports it as state `Dead`).

A group on the consumer protocol of KIP-848 (`group_protocol: :consumer`) is described with ConsumerGroupDescribe.
Kafka 4.0 reports such a group as `Dead` to DescribeGroups, so `describe_group` asks DescribeGroups first (a classic
group costs no extra request) and, for a group that is `Dead` there, ConsumerGroupDescribe; a group neither knows still
raises `Errors::GroupIdNotFound`, as does a broker without API 69. The result has the same shape; the fields below are
`nil` for a classic group (`group_protocol` is `:classic` there):

| On | Field | For a group on the new protocol |
|---|---|---|
| `GroupDescription` | `group_protocol` | `:consumer` (`:classic` for classic groups) |
| | `state` | the broker's state: `Empty`, `Assigning`, `Reconciling`, `Stable` or `Dead` |
| | `protocol` | the broker-side assignor (`"uniform"` or `"range"`) |
| | `group_epoch`, `assignment_epoch` | the group epoch, and the epoch of the target assignment (equal once every member has the latest target) |
| `GroupMember` | `assignment` | the partitions the member owns now (sorted `TopicPartition`s) |
| | `target_assignment` | the partitions the broker wants it to own; it differs from `assignment` while a rebalance is in progress |
| | `member_epoch`, `rack_id` | the member's epoch and rack |
| | `subscribed_topics` | the sorted topic names it subscribed to (a regex subscription lists only the explicit names) |
| | `subscribed_topic_regex` | the regex it sent (nil without one; see [regex subscriptions](consumer-groups.md#regex-subscriptions-on-the-consumer-protocol)) |
| | `classic_member` | true for a member that joined with the classic protocol (a converting group can have both kinds), false for the new protocol, nil when the broker does not say (ConsumerGroupDescribe v0) |

```ruby
group = admin.describe_group("billing")   # a :consumer group
group.group_protocol                      # => :consumer
group.members.map {|m| [m.member_id, m.member_epoch, m.assignment.size, m.target_assignment.size]}
```

`delete_group` raises `Errors::NonEmptyGroup` while the group still has members (stop the consumers first), and
`Errors::GroupIdNotFound` when the group does not exist.

`describe_group` and `delete_group` go to the coordinator of the group, which the admin finds with FindCoordinator. When
that broker answers NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE or COORDINATOR_LOAD_IN_PROGRESS the admin looks the
coordinator up again and retries (see [Retries](#retries-and-timeouts)), so a group that moves does not fail the call.

## Group offsets

```ruby
admin.list_group_offsets("billing")
# => {#<data TopicPartition topic="orders", partition=0> => #<data Async::Kafka::Admin::CommittedOffset offset=42, leader_epoch=3, metadata="">, ...}
admin.list_group_offsets("billing", partitions: [["orders", 0]])   # only these

admin.alter_group_offsets("billing", {["orders", 0] => 0, ["orders", 1] => 100})   # => nil
admin.reset_group_offsets("billing", "orders", to: :earliest)   # or :latest, or a Time; returns {TopicPartition => offset}
admin.delete_group_offsets("billing", [["orders", 2]])          # => nil
```

`list_group_offsets` returns the committed offsets sorted by topic and partition (the offset is the next one the group
reads). Without `partitions:` it lists every partition the group has an offset for; a partition without one is left
out. It works while the group is running.

`alter_group_offsets`, `reset_group_offsets` and `delete_group_offsets` change what the group reads next, so they
are for a group with no running consumers:

- `alter_group_offsets` (and `reset_group_offsets`, which is built on it) commits with generation -1 and no member id.
  The broker refuses that for a group that has members and the call raises `Errors::UnknownMemberId` (or
  `Errors::IllegalGeneration`) with a message saying to stop the consumers first. A group that does not exist is created.
  `reset_group_offsets` looks the offsets up with ListOffsets for every partition of the topic. For a `Time` it takes the
  first record at or after it, and the end of the partition when there is none.
- `delete_group_offsets` removes the committed offsets (the group then starts from its `auto_offset_reset`). Partitions
  of a topic that a running member of the group is subscribed to fail with `Errors::GroupSubscribedToTopic`; an unknown
  group raises `Errors::GroupIdNotFound`.

The broker answers per partition. When some partitions fail, the call raises the first error after the others were
applied, and its message names every partition that failed. Arguments are checked first: a non-empty group id,
partitions as `TopicPartition` or `["topic", n]`, offsets that are non-negative Integers (`ConfigError` otherwise).
`delete_group_offsets` needs a broker with OffsetDelete (Kafka 2.4 and later). Like the other group calls these go to
the group's coordinator and look it up again when it moves.

## Reading configs

```ruby
admin.describe_configs(:topic, "orders").each {|c| puts "#{c.name}=#{c.value} (#{c.source})"}
admin.describe_configs(:topic, "orders", keys: ["retention.ms"])
admin.describe_configs(:broker, 1)     # the broker with node id 1, asked directly
```

`describe_configs(resource_type, name, keys: nil)` returns a `ConfigEntry` per config, sorted by name: `name`, `value`,
`source` (`:dynamic_topic`, `:dynamic_broker`, `:dynamic_default_broker`, `:static_broker`, `:default`, ...),
`read_only` and `sensitive`; `default?` is true when the source is `:default`. The `value` of a sensitive config is
`nil`. `resource_type` is `:topic` or `:broker` (a broker is named by its node id); an unknown topic raises
`Errors::UnknownTopicOrPartition`.

## Changing configs

```ruby
admin.alter_configs(:topic, "orders", set: {"retention.ms" => 86_400_000}, delete: ["segment.ms"])
admin.alter_configs(:broker, 1, set: {"log.cleaner.threads" => 2})
```

`alter_configs(resource_type, name, set: {}, delete: [])` uses IncrementalAlterConfigs and returns `nil`. `set:` is a
Hash of config => value (values are sent as strings), `delete:` an Array of configs that go back to their default;
configs you do not name keep their value, and one call cannot both set and delete the same config. The broker applies
all the changes of the call or none of them: a config or value it refuses raises `Errors::InvalidConfig`, a missing
topic `Errors::UnknownTopicOrPartition`. A topic is changed through the controller, a broker (named by its node id) on
that broker. Bad arguments (an unknown `resource_type`, nothing to change, a malformed name) raise `ConfigError`
before anything is sent.

## Adding partitions

```ruby
admin.create_partitions("orders", 6)                      # 6 partitions in total
admin.create_partitions("orders", 12, validate_only: true) # ask the broker, change nothing
```

`create_partitions(topic, count, validate_only: false)` grows a topic to `count` partitions in total (a topic can only
grow, never shrink) and returns `nil` once the metadata shows the new count (`metadata_wait:` bounds that wait). A
`count` that is not above the current number raises `Errors::InvalidPartitions`, a missing topic
`Errors::UnknownTopicOrPartition`. Adding partitions changes which partition a key hashes to, so keyed producers see
their keys move. The new partitions get replicas chosen by the broker.

## Delegation tokens

```ruby
token = admin.create_delegation_token(renewers: ["User:app"], max_lifetime: 7 * 24 * 3600)
token.token_id; token.password          # the SCRAM user name and password, see below
admin.renew_delegation_token(token, 3600)   # => the new expiry Time
admin.expire_delegation_token(token)        # expire right away (a period in seconds expires it later)
admin.describe_delegation_tokens(owners: ["User:alice"])   # owners: nil = every token the principal may see
```

`create_delegation_token(renewers: [], max_lifetime: nil)` returns a `DelegationToken` (`token_id`, `hmac`, `owner`,
`requester`, `issue_time`, `expiry_time`, `max_time`, `renewers`). Principals are `"Type:name"` Strings or
`[type, name]` pairs; `max_lifetime` is in seconds (nil: the broker's `delegation.token.max.lifetime.ms`).
`renew_delegation_token(hmac, period = nil)` and `expire_delegation_token(hmac, period = nil)` take a `DelegationToken`
or its `hmac` bytes and a period in seconds (nil: the broker's default for renewing, right now for expiring) and return
the new expiry `Time`. `describe_delegation_tokens(owners: nil)` returns an Array of `DelegationToken`. The broker's
errors are raised as `Errors::DelegationTokenAuthDisabled` (no `delegation.token.secret.key`),
`Errors::DelegationTokenNotFound`, `Errors::DelegationTokenOwnerMismatch` and
`Errors::DelegationTokenRequestNotAllowed` (PLAINTEXT, one-way TLS, or a token-authenticated connection).

The `hmac` is a secret: `inspect` and `to_s` hide it. To sign in with the token, use SCRAM with `tokenauth: true`, see
[Security](SECURITY.md#delegation-tokens). The requests go to any broker and take `timeout:` like the other calls.
`create_delegation_token` and `expire_delegation_token` are not repeated when the request may already have been applied
(a repeated create would leave a second token); `describe_delegation_tokens` and `renew_delegation_token` are.

## Options

Pass either `bootstrap_servers:` (`"host:port,host:port"` or an Array) or an existing `cluster:`. With neither, the
servers come from the `KAFKA_BOOTSTRAP_SERVERS` environment variable (as for `Producer` and `Consumer`); if that is not
set either, or both arguments are given, the call raises `ConfigError`.

The options, with their defaults and units, are in the [options reference](OPTIONS.md#admin). The ones you may want:

- `request_timeout:` is how many seconds the broker may take to carry out one request (default 30).
- `metadata_wait:` is how many seconds `create_topic`, `delete_topic` and `create_partitions` wait for the change to show in the metadata
  (default 30). The call then fails with the topic's own error.
- `api_timeout:` is how many seconds one call keeps retrying (default 60, Java's `default.api.timeout.ms`); every call
  also takes `timeout:` to override it. See [Retries and timeouts](#retries-and-timeouts).
- `retry_backoff:` and `retry_backoff_max:` pace the retries (default 0.1 s, doubling up to 1 s, jittered).
- `client_id:` defaults to `"async-kafka-admin"`.

Other options, such as `security_protocol:`, go to the `Cluster` the admin creates (they are ignored with `cluster:`, which logs a warning naming them).
A misspelled option raises `ConfigError` with a "did you mean" hint. See [Security](SECURITY.md).

## Things to know

`Admin` closes the `Cluster` it created itself with `bootstrap_servers:`, but not one you gave it with `cluster:`.

Requests go to the controller of the cluster (topic calls) or to the coordinator of the group (group calls).

## Retries and timeouts

Like the Java `AdminClient`, every call retries what may go away on its own, until a deadline: `api_timeout` seconds (60
by default), or the `timeout:` you pass to the call.

```ruby
admin.create_topic("orders", timeout: 10)   # give up after 10 seconds, retries included
```

Retried, with `retry_backoff` growing to `retry_backoff_max` between the attempts:

- the broker's retriable errors (the `retriable` flag of the error table): NOT_CONTROLLER, NOT_COORDINATOR,
  COORDINATOR_NOT_AVAILABLE, COORDINATOR_LOAD_IN_PROGRESS, REQUEST_TIMED_OUT, LEADER_NOT_AVAILABLE and so on, except
  UNKNOWN_TOPIC_OR_PARTITION, which is an answer ("no such topic") and raised at once;
- a cluster or broker that cannot be reached, and a connection that failed.

Between attempts the admin refreshes the metadata (so a moved controller is found) or looks the group's coordinator up
again. A request that may already have been applied (it was sent and then the connection failed) is repeated only by
calls that are safe to repeat: the reads (`topics`, `list_groups`, `describe_group`, `describe_configs`,
`list_group_offsets`, `describe_delegation_tokens`) and `renew_delegation_token`, `alter_configs`, `alter_group_offsets`, `delete_group_offsets`, `reset_group_offsets`. For
`create_topic`, `delete_topic`, `create_partitions`, `delete_group`, `create_delegation_token` and `expire_delegation_token` such a failure raises `ConnectionError` (its
`maybe_delivered?` is true) instead, because a second attempt could fail with a misleading TOPIC_ALREADY_EXISTS or similar.

Any other error is raised at once: a non-retriable broker answer for the resource (TOPIC_ALREADY_EXISTS,
INVALID_CONFIG, GROUP_ID_NOT_FOUND, authorization errors, ...), `UnsupportedVersionError`, `ConfigError`.

The budget is a hard limit: an attempt that is still waiting for a broker when it ends is cut off, so a call never
runs much longer than `timeout:`. When the budget runs out the call raises `Deadline::Exceeded` (a `ConnectionError` and `TimeoutError`) whose message
names the call and whose `cause` is the last error, so `error.cause` tells you why it kept failing.

The requests that cover several partitions (`alter_group_offsets`, `delete_group_offsets`) are answered per partition.
If any failed partition's error is not retriable, the call raises that error at once (the other partitions were
applied, and the message names every partition that failed). If all of them are retriable, the whole request is sent
again, which is harmless because these requests can be repeated.
