# Admin

`Async::Kafka::Admin` creates, lists and deletes topics, inspects and deletes consumer groups (and removes their members),
adds partitions, deletes records, manages ACLs, describes the cluster, and reads and changes topic and broker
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

### Removing members

```ruby
admin.remove_group_members("billing", group_instance_ids: ["billing-worker-3"])   # a static member
admin.remove_group_members("billing", member_ids: ["worker-1-6f1c..."])           # a dynamic member
# => [#<data Async::Kafka::Admin::MemberRemoval member_id="worker-1-6f1c...", group_instance_id=nil, error=nil>]
```

`remove_group_members(group_id, member_ids: [], group_instance_ids: [])` kicks members out of a group (a stuck or
vanished consumer that holds partitions until its session times out, or a static member that will not come back), as
Java's `removeMembersFromConsumerGroup` does. It sends LeaveGroup v3 or newer (Kafka 2.4 and later; an older broker
raises `UnsupportedVersionError`), and the group rebalances. A static member is named by its `group.instance.id`, any
member by the `member_id` that `describe_group` shows; you may give both lists.

It returns one `MemberRemoval` per identifier (the `member_ids` first, then the `group_instance_ids`, each in the order
given). The broker answers per member, so a member that is not in the group does not stop the others: its `error` is
`Errors::UnknownMemberId` (`ok?` is false), which is also what every member of a group that does not exist gets (the broker
does not say `GroupIdNotFound` here). The call raises only when it gets no answer from the group's coordinator. A removed consumer finds out at its next heartbeat and rejoins the group as a new member,
unless you stop it first; to keep a consumer out, stop the process.

What the broker accepts was checked against Kafka 4.0.0: for a group of the classic protocol both a dynamic member id and a
static `group.instance.id` work (a static member that is named by its instance id is removed whatever its member id), and
for a group of the new consumer protocol (KIP-848, `group_protocol: :consumer`) a member id works too (the id is the
consumer's `member_id`). An unknown identifier is `UnknownMemberId` for both. Removing a static member of a KIP-848 group
by its instance id was not tried.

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

Append and subtract work on list configs (`cleanup.policy`, `listeners`, ...), like `kafka-configs.sh --add-config` and
`--delete-config` on a list value:

```ruby
admin.alter_configs(:topic, "orders", append: {"cleanup.policy" => "compact"})            # "delete" -> "delete,compact"
admin.alter_configs(:topic, "orders", subtract: {"cleanup.policy" => ["delete"]})         # "delete,compact" -> "compact"
```

`append:` and `subtract:` are Hashes of config => value, where a value is a String or an Array of values (joined with
commas). The broker refuses them for a config that is not a list (`Errors::InvalidConfig`, "its type is not LIST"). A config
can be named in only one of `set:`, `delete:`, `append:` and `subtract:`. Kafka 4.0.0 leaves a value alone that is already in
the list and subtracts one that is not there without an error; `append:` is still treated as unsafe to repeat (see
[Retries](#retries-and-timeouts)), because the client does not know that every broker does the same.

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

## Describing the cluster

```ruby
cluster = admin.describe_cluster
cluster.cluster_id      # => "5L6g3nShT-eMCtK--X86sw"
cluster.controller_id   # => 1 (nil when the cluster names none)
cluster.brokers         # => [#<data Async::Kafka::Broker node_id=1, host="localhost", port=9092, rack=nil>, ...]
admin.describe_cluster(include_authorized_operations: true).authorized_operations   # => [:create, :alter, :describe, ...]
```

`describe_cluster` returns a `ClusterDescription` (DescribeCluster, Kafka 2.8 and later; an older broker raises
`UnsupportedVersionError`): the cluster id, the controller's node id and the brokers sorted by node id (the same `Broker`
entries `Cluster#brokers` has). With `include_authorized_operations: true` it also lists the operations (ACL operation
names) your principal may do on the cluster (`authorized_operations` is `nil` when you did not ask). A broker without an
authorizer reports the operations that make sense for the cluster resource (Kafka 4.0.0 lists `:create`, `:alter`,
`:describe`, `:cluster_action`, `:describe_configs`, `:alter_configs` and `:idempotent_write`).

## Deleting records

```ruby
result = admin.delete_records({["orders", 0] => 5_000, ["orders", 1] => -1})
result[Async::Kafka::TopicPartition.new("orders", 0)].low_watermark   # => 5000
result.each {|tp, r| warn "#{tp}: #{r.error.message}" unless r.ok?}
```

`delete_records(offsets)` takes `{TopicPartition (or ["topic", n]) => offset}` and deletes the records below each offset;
the partition's first offset (its low watermark) becomes that offset. An offset of `-1` means the high watermark, which
empties the partition. The requests go to each partition's leader. An offset below the partition's start is not an error
(nothing is deleted and the current start is returned); an offset above the end is `Errors::OffsetOutOfRange`.

It returns `{TopicPartition => DeletedRecords}` sorted by partition. Each entry has `low_watermark` (nil on failure),
`error` (nil, or the exception, for example `Errors::OffsetOutOfRange`, `Errors::UnknownTopicOrPartition` or
`Errors::PolicyViolation` for a compacted topic, which the broker does not allow) and `ok?`. The call does not raise for
a partition, so check `ok?`. A partition whose leader moved is sent again (see [Retries](#retries-and-timeouts)); when the
budget ends after some partitions were answered, the others are reported with the last error instead of raising.
Offsets must be Integers of at least -1 (`ConfigError` otherwise).

## ACLs

```ruby
alice_reads = Async::Kafka::Admin::AclBinding.new(resource_type: :topic, resource_name: "orders",
  principal: "User:alice", operation: :read, permission: :allow)   # pattern_type: :literal, host: "*" by default
admin.create_acls([alice_reads]).each {|r| warn r.error.message unless r.ok?}
admin.describe_acls(resource_type: :topic, resource_name: "orders")   # => [#<data AclBinding ...>]
admin.describe_acls                                                    # every ACL
admin.delete_acls([alice_reads.to_filter, {principal: "User:bob"}])    # => [#<data AclDeletion filter=..., deleted=[...], error=nil>, ...]
```

The brokers need an authorizer (`authorizer.class.name`); without one every call answers `Errors::SecurityDisabled`.
`AclBinding` has `resource_type` (`:topic`, `:group`, `:cluster`, `:transactional_id`, `:delegation_token` or `:user`),
`resource_name` (a cluster is named `"kafka-cluster"`), `pattern_type` (`:literal`, or `:prefixed` for every resource whose
name starts with `resource_name`), `principal` (`"User:alice"`), `host` (`"*"` for any), `operation` (`:read`,
`:write`, `:create`, `:delete`, `:alter`, `:describe`, `:all`, ...) and `permission` (`:allow` or `:deny`).
`AclFilter` has the same fields, where `nil` or `:any` matches everything and `pattern_type: :match` matches the literal
and prefixed ACLs that apply to a resource name; hashes of the fields work wherever a binding or filter is expected, and
`describe_acls` takes the fields as keywords. Bindings are checked before anything is sent (`ConfigError`).

- `describe_acls(filter = nil)` returns the matching `AclBinding`s sorted by resource, principal and operation; an error for
  the whole request (`SecurityDisabled`, `ClusterAuthorizationFailed`) is raised.
- `create_acls(bindings)` returns an `AclResult` (`binding`, `error`, `ok?`) per binding, in order. Creating an ACL that
  exists is not an error.
- `delete_acls(filters)` returns an `AclDeletion` (`filter`, `deleted`, `error`, `ok?`) per filter, in order: `deleted`
  lists the ACLs the filter removed, and `error` is the filter's own error, or the first ACL it matched but could not
  remove. A filter that matches nothing is not an error.

The broker answers each binding and filter on its own, so these two calls report errors in the result and raise only when
no answer came at all. The same holds for `remove_group_members` and `delete_records`.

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

Requests go to the controller of the cluster (topic, config, ACL and cluster calls), to the coordinator of the group (group
calls) or, for `delete_records`, to the leader of each partition.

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
`list_group_offsets`, `describe_cluster`, `describe_acls`, `describe_delegation_tokens`) and `renew_delegation_token`, `alter_configs` (with `set:`, `delete:` and `subtract:`),
`alter_group_offsets`, `delete_group_offsets`, `reset_group_offsets`, `create_acls`, `delete_acls` and `delete_records`
(with offsets of 0 or more). For `create_topic`, `delete_topic`, `create_partitions`, `delete_group`, `remove_group_members`,
`create_delegation_token`, `expire_delegation_token`, `alter_configs` with `append:` and `delete_records` with an offset of -1
such a failure raises `ConnectionError` (its `maybe_delivered?` is true) instead, because a second attempt could fail with a
misleading TOPIC_ALREADY_EXISTS or UNKNOWN_MEMBER_ID, append a value twice, or delete the records that arrived since (-1 is the
high watermark at the time). `delete_acls` repeated after a lost answer may report fewer deleted ACLs than the first attempt removed.

Any other error is raised at once: a non-retriable broker answer for the resource (TOPIC_ALREADY_EXISTS,
INVALID_CONFIG, GROUP_ID_NOT_FOUND, authorization errors, ...), `UnsupportedVersionError`, `ConfigError`.

The budget is a hard limit: an attempt that is still waiting for a broker when it ends is cut off, so a call never
runs much longer than `timeout:`. When the budget runs out the call raises `Deadline::Exceeded` (a `ConnectionError` and `TimeoutError`) whose message
names the call and whose `cause` is the last error, so `error.cause` tells you why it kept failing.

`delete_records` sends only the partitions that are still open: a partition that answers a retriable error (a leader that
moved, NOT_LEADER_OR_FOLLOWER, LEADER_NOT_AVAILABLE) is looked up again and sent to its new leader until the budget
ends, and the partitions that were answered are not sent again. `create_acls` and `delete_acls` send the whole request
again when any binding or filter gets a retriable error; their other errors are reported in the result.

The requests that cover several partitions (`alter_group_offsets`, `delete_group_offsets`) are answered per partition.
If any failed partition's error is not retriable, the call raises that error at once (the other partitions were
applied, and the message names every partition that failed). If all of them are retriable, the whole request is sent
again, which is harmless because these requests can be repeated.
