# Consumer groups

With a `group_id:` the consumer can `subscribe` to topics instead of `assign`ing partitions. The broker's group
coordinator then spreads the partitions of the subscribed topics over all members of the group. Read this guide when
you run several consumers that share the work, or when you commit offsets yourself.

If you do not want to write the poll loop, use [Processing](processing.md), which builds on everything described here.
For the basics of `poll` and records, see [Consumer](consumer.md).

## Joining a group

```ruby
require "async/kafka"

Sync do
  Async::Kafka::Consumer.open(bootstrap_servers: "localhost:9092", group_id: "billing",
    auto_offset_reset: :earliest) do |consumer|
    consumer.subscribe(["orders", "refunds"],
      on_assigned: ->(partitions) {puts "got #{partitions.map(&:to_s)}"},
      on_revoked: ->(partitions) {puts "giving up #{partitions.map(&:to_s)}"},
      on_lost: ->(partitions) {puts "lost #{partitions.map(&:to_s)}"})

    consumer.each_record do |record|
      puts "#{record.topic}-#{record.partition}@#{record.offset}: #{record.value}"
      consumer.commit(record)   # stores record.offset + 1 for the record's partition
    end
  end
end
```

The group uses the classic protocol. Rebalancing is eager (every member gives up all of its partitions) unless every
assignor in `partition_assignors:` is cooperative, as with `:cooperative_sticky`; see
[Cooperative rebalancing](#cooperative-rebalancing-kip-429). The `range` and `roundrobin` assignors are byte-for-byte
compatible with the Java client, so Java consumers can share a group with this one.

`auto_offset_reset:` applies to partitions that have no committed offset.

## Callbacks

- `on_assigned` runs when the partitions are assigned. The positions are known, and fetching has not started.
- `on_revoked` runs before the partitions are taken away. The commit follows it.
- `on_lost` runs when the membership is gone. Nothing is committed.

With an eager protocol the callbacks always get the whole assignment: `on_revoked` every partition the member held,
`on_assigned` the complete new assignment. With cooperative rebalancing they get only the difference (see below):
`on_revoked` the partitions that leave this member, `on_assigned` the partitions that are new to it. A partition that
stays gets no callback and keeps being fetched.

Callbacks run in the member fiber, one at a time, and each is bounded by `rebalance_timeout`. An exception in a callback
is logged and does not stop the member.

`poll` returns `[]` early whenever the assignment changes.

## Group options

```ruby
Async::Kafka::Consumer.open(
  bootstrap_servers: "localhost:9092",
  group_id: "billing",
  group_instance_id: "billing-1",                # optional: static membership
  session_timeout: 45, heartbeat_interval: 3, rebalance_timeout: 300,
  partition_assignors: [:range, :roundrobin],    # also :sticky, :cooperative_sticky, or objects with #name and #assign(members, partitions)
  enable_auto_commit: true, auto_commit_interval: 5
) do |consumer|
  # ...
end
```

[OPTIONS.md](OPTIONS.md#groups) has the full table with defaults and Java equivalents.

### Assignors

`partition_assignors:` lists assignors in order of preference; the group uses the first one every member supports.
Each entry is `:range`, `:roundrobin`, `:sticky`, `:cooperative_sticky`, or an object with `#name` and
`#assign(members, partitions)`.

- `range` and `roundrobin` split partitions by a fixed rule and ignore what a member held before.
- `sticky` (protocol name `sticky`, as in Java's `StickyAssignor`) keeps each member's previous partitions when they
  are still valid (the member still subscribes to the topic and the partition exists), then evens out the counts so
  that they differ by at most one wherever the subscriptions allow it, moving as few partitions as possible. Unowned
  partitions go to the least loaded eligible member. If two members claim the same partition, the claim with the
  highest generation wins (equal generations: the smaller member id). The result is deterministic.

#### Rack-aware assignment (KIP-881)

With `client_rack:` set, a member sends its rack in the group subscription. When the leader sees at least one member
with a rack and the cached metadata knows the racks of the brokers holding each partition's replicas, `range` and
`sticky` prefer a member whose rack holds a replica of the partition (so a consumer can fetch from a nearby replica,
see [consumer.md](consumer.md)). Balance always comes first:

- `range` gives every member the same number of partitions of a topic as without racks, but picks which ones by rack
  (the ranges are then no longer consecutive).
- `sticky` still keeps previous partitions and keeps counts within one; the rack only decides among equally good
  choices (which least loaded member takes an unowned partition, which partition moves to even out counts).
- `roundrobin` ignores racks (as in Java).

Members without a rack, and partitions with no replica in any member's rack, are assigned as usual. When no member has
a rack, or no replica rack is known, the result is identical to the one without rack awareness.

A custom assignor receives the racks as an optional keyword: define `#assign(members, partitions, partition_racks: nil)`
and `partition_racks` is `{TopicPartition => [rack, ...]}`. It is passed only when racks are in play; an assignor with
the two-argument form keeps working and never sees it. `Assignors::Member#rack_id` is the member's rack.

With `sticky` the member advertises the partitions it held and the generation in its subscription (consumer protocol v2,
plus the Java user data, so Java members using `StickyAssignor` can share the group).

The `sticky` rebalance is still eager: every member gives up all of its partitions before it joins, so `sticky` only
makes the new assignment mostly equal to the old one (partitions are revoked and assigned again, with the same
position). `cooperative_sticky` removes that pause.

### Cooperative rebalancing (KIP-429)

`partition_assignors: [:cooperative_sticky]` (protocol name `cooperative-sticky`, the same as Java's
`CooperativeStickyAssignor`) turns on incremental rebalancing. The assignment is the one `sticky` computes, with one
extra rule, the two-phase rule of KIP-429: a partition never changes owner in the rebalance that takes it from the old
owner. When the sticky result would give a partition to a member while another member still owns it (the owned
partitions every member sends in its subscription say who owns what), that partition is left unassigned for now.

A rebalance then goes like this, for example when a third member joins two:

1. Every member rejoins and **keeps** its partitions: nothing is revoked up front, and the kept partitions are fetched
   and delivered by `poll` all the time. The new member is assigned nothing (or only partitions nobody owned).
2. The owners get an assignment that is missing some of their partitions. They compute `revoked = owned - assigned`,
   run `on_revoked` with only those, commit only their offsets (with `enable_auto_commit`) and drop them. They run
   `on_assigned` with only the partitions that are new to them (`assigned - owned`, empty here).
3. Because something was revoked, they rejoin at once, and the follow-up rebalance gives the freed partitions to their
   new owner. Members that revoked nothing and were given nothing start no extra rebalance.

A member that leaves, or crashes, frees its partitions without anyone having to revoke them, so a single rebalance
hands them over and the others only see an `on_assigned` for the new partitions. Partitions whose owner is gone, or
that nobody claims (an eager member sends no owned partitions), are assigned directly.

`on_lost` is unchanged: when the membership is gone (the heartbeat or JoinGroup says the member id is unknown, or the
session expired) the member reports every partition it held as lost, commits nothing, and joins as a new member. If the
subscription drops a topic, the partitions of that topic are revoked before the rejoin and the others are kept.

`poll` returns `[]` once when the assignment changes, but nothing is dropped for the partitions that stay: their
positions and buffered records are untouched. The `Processor` (see [processing.md](processing.md)) only drains and
commits the revoked partitions' handlers and goes on processing the others. While a cooperative member rejoins it can
still commit (under the generation it held), so the processing layer's commits keep flowing during the rebalance.

#### Eager and cooperative members in one group (upgrades)

Like Java, a member runs the cooperative protocol only when **every** assignor in its `partition_assignors:` is
cooperative. The built-in cooperative assignor is `:cooperative_sticky`; a custom assignor opts in by answering
`#cooperative?` with `true` (and must follow the two-phase rule itself). A member whose list also has an eager assignor
(`[:range, :cooperative_sticky]`, `[:cooperative_sticky, :sticky]`) stays eager: it revokes everything before it
rejoins and sends no owned partitions to the cooperative assignor.

The broker picks the protocol, not the members: the first assignor in preference order that every member supports (the
most voted when several qualify). That gives Java's rolling upgrade (KIP-429):

1. All members run `[:range, :cooperative_sticky]` (or `[:sticky, :cooperative_sticky]`). Everybody supports both, and
   everybody prefers the first, so the group keeps working eagerly with `range` (or `sticky`).
2. Roll the members to `[:cooperative_sticky]`. As soon as one cooperative-only member joins, the only protocol all
   support is `cooperative-sticky`. The members that are still on the two-assignor list rejoin eagerly (they give up
   everything first, so nothing is owned twice), and the cooperative ones rebalance incrementally.
3. When every member is cooperative-only, every rebalance is incremental.

If the cooperative-only members leave while the remaining ones still list an eager assignor first, the group goes back
to that eager protocol; as long as one cooperative-only member is in the group, an eager assignor cannot be chosen.

## Committing offsets

```ruby
consumer.commit(record)                          # one record: stores record.offset + 1
consumer.commit([rec_a, rec_b])                  # several records: the highest offset per partition wins
consumer.commit_async(record).wait(timeout: 5)   # a CommitHandle; it never raises into the caller
consumer.committed([tp])                         # {TopicPartition["orders", 0] => 42 or nil}, via OffsetFetch
```

A commit stores "the next offset to read".

Automatic commits (`enable_auto_commit: true`, the default) store the positions the application has been handed: polled
records, or a seek. They run every `auto_commit_interval`, on every rebalance and on close. A record returned by `poll`
therefore counts as consumed while you are still processing it. Commit what is really done yourself with `commit(record)`
or `commit(offsets)`.

You can call `commit` from `on_revoked`, including the callback that `close` runs. `commit` is the only call that still
works while `close` is revoking. Unchanged offsets are never sent again.

`commit` and `committed` also work with `assign`: there is no membership, and the generation is -1, as in Java.
`assign` and `subscribe` exclude each other and raise `StateError`.

### When a commit fails

A commit from a member that is not in the current generation raises `CommitFailedError`. The partitions belong to
someone else now, and records returned by earlier polls that were not committed are processed again there.

Retriable coordinator errors are retried for `api_timeout` seconds. The retry always uses the member id and generation
the commit was issued with, so a rebalance meanwhile fails it with `CommitFailedError`. A retry never overwrites a newer
commit of the same partition.

`api_timeout` is one deadline per `commit` or `committed` call, every request included.

`close` waits up to `close_timeout` for asynchronous commits that are still running, and cancels the rest. Their handles
fail with `ConsumerClosedError`.

## Inspecting the group

```ruby
consumer.generation
consumer.member_id
consumer.group_state   # :stable, :rebalancing, ...
consumer.group_metadata # group id, generation, member id and group instance id, as one value
```

`group_metadata` is what `Producer#send_offsets_to_transaction` takes to commit consumed offsets inside a transaction (see
[Transactions](producer.md#read-process-write)).

## Leaving the group

`consumer.unsubscribe` runs `on_revoked`, commits (with auto-commit), sends LeaveGroup and drops the assignment. The
consumer stays usable for a new `subscribe` or `assign`, and `poll` returns `[]` in the meantime.

`unsubscribe` follows the rules of `close`: callbacks, a commit with auto-commit, and LeaveGroup except for static
members without `leave_on_close`. It also clears a manual assignment. It is idempotent. Do not call it from a callback.

`close` does the same: `on_revoked`, a commit with auto-commit and LeaveGroup. It is idempotent and works from any fiber.

### Stopping on SIGTERM

SIGTERM (what Kubernetes sends) and Ctrl-C need no trap. With Ruby's default signal handling a consumer that is closed
by your own `ensure` (`Consumer.open`, or `close` in an `ensure`) runs `on_revoked`, commits (with auto-commit) and sends
LeaveGroup, and a consumer your code never closes is closed by the library when the signal ends the reactor: the same
commit and the same LeaveGroup, bounded by `close_timeout`, and the process still ends with the signal's own status. The
other members get the partitions at once and do not wait for `session_timeout`.

```ruby
Sync do
  Async::Kafka::Consumer.open(bootstrap_servers: "localhost:9092", group_id: "billing") do |consumer|
    consumer.subscribe(["orders"])
    loop {consumer.poll(timeout: 1).each {|record| handle(record)}} # SIGTERM: close in the ensure, then the signal goes on
  end
end
```

Tested with a 30 s session timeout and a second member: the process exits in a fraction of a second after the signal and
the other member owns every partition well under a second later. A signal does not wait for the batch you hold: the
task is cancelled where it is, and with auto-commit the final commit is the position of what `poll` handed out (the
usual at-most-once edge of auto-commit). For no loss at all, commit yourself, or use `Async::Kafka.consume`, whose
shutdown commits exactly the finished messages ([processing.md](processing.md#stopping-the-process)). To finish your
batch first, trap the signal instead, set a flag and call `close` from your own loop (a trap handler may only set a flag):

```ruby
stop = false
trap("TERM") { stop = true }
Sync do
  consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092", group_id: "billing")
  consumer.subscribe(["orders"])
  until stop
    consumer.poll(timeout: 0.2).each {|record| handle(record)} # finish the batch you hold
  end
  consumer.close # on_revoked, commit (with auto-commit), LeaveGroup
end
```

With that the offsets committed on the way out are exactly the records it finished, so nothing is lost and no record is
processed twice. An application that already traps SIGTERM keeps its behaviour: the library adds nothing to a trap.
A second signal during the shutdown ends the process at once, without LeaveGroup.

### The LeaveGroup reason

LeaveGroup carries a reason that brokers write to their logs, so an operator can tell why a member left. The client
fills it in:

| Way out | Reason |
|---|---|
| `close` | `the consumer is closing` |
| `unsubscribe` | `the consumer unsubscribed` |
| no `poll` for `max_poll_interval` | `poll interval exceeded: no poll call for <n>s (max_poll_interval); ...` |

`close` and `unsubscribe` take an optional `reason:` String that replaces the default text:

```ruby
consumer.unsubscribe(reason: "switching to the replay topic")
consumer.close(reason: "deploy 42 draining")
```

The reason is cut to 255 characters; a value that is not a String (or nil) raises `ArgumentError`. Only LeaveGroup v5
and newer (Kafka 3.2+ brokers) has a reason field: against an older broker the request is sent without one and
`reason:` has no effect. A member that fails with a fatal error, is abandoned, or loses its owner task sends no
LeaveGroup at all, so it has no reason; the broker evicts it after `session_timeout`.

## Static membership

Set `group_instance_id` to give a member a stable identity. A member that restarts with the same id within
`session_timeout` gets its partitions back without a rebalance. The exception is the group leader: the broker then
rebalances once.

Static members do not send LeaveGroup on close unless you pass `leave_on_close: true`. A second consumer with the same
id fences the first one, which is fatal for it.

Static membership needs JoinGroup v5, which is Kafka 2.3 and newer. On an older broker the consumer fails with
`UnsupportedVersionError` instead of joining as a dynamic member.

## The consumer group protocol (KIP-848, experimental)

Kafka 4.0 brought a second group protocol. Pass `group_protocol: :consumer` (Java's `group.protocol=consumer`) and the
consumer joins with ConsumerGroupHeartbeat instead of JoinGroup/SyncGroup:

```ruby
consumer = Async::Kafka::Consumer.new(bootstrap_servers: "localhost:9092", group_id: "billing",
  group_protocol: :consumer, group_remote_assignor: "uniform") # the assignor is optional
consumer.subscribe(["orders"], on_assigned: ->(parts) {...}, on_revoked: ->(parts) {...}, on_lost: ->(parts) {...})
consumer.each_record {|record| handle(record)}
```

The default stays `:classic`; everything else on this page (callbacks, commits, `poll`, `close`, static membership,
the Processor) works with both, and the member class behind it is a separate one (`Consumer::Group::ConsumerProtocolMember`).

What changes:

- **The broker assigns.** There is no leader and no client-side assignor: the broker computes the target assignment
  (`group_remote_assignor: "uniform"` or `"range"`; `nil` is the broker's default, uniform) and sends it with the
  heartbeat response. `partition_assignors` must not be set with `:consumer` (ConfigError), and `group_remote_assignor`
  needs `:consumer`. `group_leader?` is always false.
- **Rebalancing is incremental.** A member keeps fetching the partitions that stay. `on_revoked` gets only the
  partitions that leave, then `on_assigned` only the ones that arrive, and the member tells the broker what it owns
  with its next heartbeat; only then does the broker hand the revoked partitions to their new owners. No callback runs
  for a rebalance that does not change this member's partitions. (The Processor handles this unchanged: its callbacks
  already work per partition.)
- **The member epoch replaces the generation.** `consumer.generation` is the member epoch; OffsetCommit and
  OffsetFetch (v9) carry it, so a commit from a member whose partitions moved on fails with `CommitFailedError`.
- **The broker sets the pace.** The heartbeat interval comes from the broker's response (Kafka 4.0: 5 s by default,
  `group.consumer.heartbeat.interval.ms`) and the session timeout is the broker's `group.consumer.session.timeout.ms`
  (45 s). `heartbeat_interval` only paces the first heartbeat and `session_timeout` only bounds how long the client
  waits for any answer before it gives the membership up as lost. `rebalance_timeout` is sent when joining (how long a
  revoke callback may take before the broker fences the member).
- **Fencing.** FENCED_MEMBER_EPOCH or UNKNOWN_MEMBER_ID (and a heartbeat that gets no answer for `session_timeout`)
  mean the membership is lost: the partitions stop at once, `on_lost` runs (nothing is committed), and the member joins
  again with epoch 0. A heartbeat that is answered with a loading or moved coordinator is retried with backoff.
- **Leaving.** `close` and `unsubscribe` send a heartbeat with epoch -1 (honouring `leave_on_close`). A static member
  (`group_instance_id`) sends -2 on close instead: the broker keeps its place until the session expires, so a restart
  with the same instance id gets the same partitions without any rebalance. A second live member with the same
  instance id fails with UNRELEASED_INSTANCE_ID (fatal for it).
- **No broker support** (an older broker, or one without `consumer` in `group.coordinator.rebalance.protocols`): the
  consumer fails with a ConfigError (the `cause` of the ConsumerFatalError that `poll` raises) that suggests
  `group_protocol: :classic`.

Broker requirements: Kafka 4.0 serves the protocol out of the box (`group.version` finalized at level 1 and
`group.coordinator.rebalance.protocols=classic,consumer` are the defaults of 4.0.0, checked against the `apache/kafka:4.0.0`
image). Kafka 3.9 has it only as an early access feature behind `group.coordinator.rebalance.protocols=classic,consumer`.
A group runs one protocol at a time: give all members of a group the same `group_protocol`. (Kafka 4.0 can convert a
group between the protocols, `group.consumer.migration.policy` defaults to `bidirectional`, but this client neither
supports nor tests mixing the two in one live group.)

Limits of phase 1 (no plan to hide them):

- Client-side assignors (sticky, roundrobin, custom objects) do not apply; only the broker's `uniform` and `range`.
- Pattern subscriptions are resolved by the broker when the pattern can be translated to its regex syntax, and by the
  member otherwise; see [Regex subscriptions on the consumer protocol](#regex-subscriptions-on-the-consumer-protocol).
- The `LeaveGroup` reason is not sent (the heartbeat has no such field; it is only logged).
- Upgrading or downgrading a live group between the protocols is not supported.
- Rack-aware assignment follows the broker's assignor; `client_rack` is sent as the member's rack.
- `Admin#describe_group` uses ConsumerGroupDescribe for these groups (Kafka 4.0 reports them Dead to DescribeGroups);
  see [Admin](admin.md#consumer-groups).
- The member sends `consumer.rebalance` (and, through the shared committer, `consumer.commit`) events like the classic
  member; see [Instrumentation](#instrumentation-on-the-consumer-protocol).

### Regex subscriptions on the consumer protocol

With `group_protocol: :consumer` a Regexp in `subscribe` is sent to the broker in ConsumerGroupHeartbeat v1
(`SubscribedTopicRegex`; Kafka 4.0.0 advertises v1) instead of being matched against the cluster's topics by the
member. The broker compiles it with RE2/J, matches it against the whole topic name, and recomputes the group's
assignment itself when matching topics appear or disappear. The member then sends no topic names for the pattern and
does not poll metadata for it (`metadata_max_age` has no effect on the pattern).

```ruby
consumer.subscribe([/orders-.*/])          # one regex sent: ^(?:(?:orders-.*))$
consumer.subscribe(["audit", /a\d/, /b.*/]) # names plus one regex, the patterns joined with |
```

The Ruby pattern is translated, never passed through. The translation accepts the subset whose meaning is the same in
Ruby and RE2: literals, `.`, `^`, `$`, `|`, `( )` and `(?: )`, character classes (ranges, negation, `\d \w \s`,
`[:alpha:]` style classes), the greedy and lazy quantifiers `* + ? {n} {n,} {n,m}` (up to 1000), escaped punctuation, and
the option `i` (sent as `(?i:...)`). Several patterns are joined into one alternation. Everything else makes the member
**resolve the pattern itself, as it does with the classic protocol**, and logs the reason once (a warning, naming the
pattern): a pattern that could match internal topics (see below), the options `m` and `x`, lookahead and lookbehind, atomic and named groups, inline flags (which
`/#{other_regexp}/` produces), backreferences, possessive quantifiers, escapes such as `\A \z \b \h \p{..}`, a `{` that is
not a quantifier, non-ASCII characters. If one pattern of a subscription cannot be translated, none of them is sent as a
regex. The member also resolves on the client when the coordinator does not speak ConsumerGroupHeartbeat v1 (an info
line), and when the broker answers INVALID_REGULAR_EXPRESSION for a translated regex (a warning; it then resolves for
the rest of that subscription).

How the two ways differ:

- Internal topics: the client never matches `__consumer_offsets` and the like, but the broker's regex is matched against
  every topic it knows (on Kafka 4.0.0 `/.*/` was assigned `__consumer_offsets` and `__transaction_state` partitions in
  a check run by hand). So a pattern is sent to the broker only when it cannot match a name starting with `_`: every
  top-level alternative must begin, after an optional `^`, with a literal character that is not optional
  (`/orders\..*/`, `/^payments-/`, `/a|b/`); a pattern that starts with `_` itself asks for such topics and is sent.
  A leading `.`, `.*`, a character class, a group, `\w`, or an optional first character (`/.*-events/`, `/[a-z]+/`,
  `/a?b/`) is resolved on the client instead (warning in the log), so the same code never starts consuming internal
  topics because `group_protocol` changed. With several patterns, every one must qualify.
- Timing: new and deleted topics are noticed on the broker's schedule, not every `metadata_max_age`; the integration
  test (`test/integration/consumer_groups.rb`) allows a minute and a half and needed tens of seconds against 4.0.0.
- Explicit names next to a pattern work as before (the broker subscribes to their union); a name stays subscribed even
  when the topic does not exist yet.
- Regex syntax: RE2/J instead of Ruby's. Only what the list above accepts is sent, so for those patterns the meaning is
  the same on topic names (which are limited to ASCII letters, digits, `.`, `_` and `-`).
- A pattern that matches nothing joins with no partitions and receives some when a topic that matches appears.

### Instrumentation on the consumer protocol

The member emits `consumer.rebalance.async_kafka` with the keys of the classic member (`group_id`, `phase`, `reason`,
`generation`, `member_id`, `leader`, `cooperative`, `revoked`, `assigned`, `duration`; see [metrics](metrics.md)), plus
the commit events of the shared committer. The values differ where the protocol does:

- `generation` is the member epoch; `leader` is always false (the broker assigns); `cooperative` is always true.
- A rebalance is one reconciliation of a new target assignment: `:revoked` (`revoked` = partitions given up, 0 if none,
  after `on_revoked` and the commit), then `:assigned` (`assigned` = partitions owned afterwards, as with the classic
  cooperative protocol). A target that changes nothing sends nothing.
- `reason` is `:initial` for the first assignment after joining (and after an idle spell or `unsubscribe`), `:lost` for
  the membership lost to fencing or UNKNOWN_MEMBER_ID (`:revoked` with the old epoch and the count `on_lost` got, then
  `:assigned` once the member is back), and `:rebalance` otherwise.
- `duration` runs from the first heartbeat of a join, from the loss, or from the start of the reconciliation.

Heartbeat errors are logged and acted on (retry, lose the membership, fail the consumer) but are not events, as with the
classic member.

## Things to know

### Fibers

Membership runs in two fibers that `poll` never drives. The member fiber handles join, sync, rebalances, auto-commit,
poll-interval checks and topic-change checks. The heartbeat fiber sends one Heartbeat every `heartbeat_interval`, one
request at a time.

### A slow handler does not cause a rebalance

The heartbeat is independent of `poll`. A handler that takes minutes, or an application that is not polling, keeps the
session alive as long as the process is healthy and its reactor runs. In the Java client the thread that processes records
also sends the heartbeats, so `max.poll.interval.ms` guards both.

The exception is a handler that blocks the whole thread, with CPU work or blocking IO that does not yield to the reactor.
That blocks the heartbeat too.

The one guard is `max_poll_interval` (default `rebalance_timeout`; `nil` turns it off). When `poll` was not called at all
for that long, the member runs its revoke path, sends LeaveGroup (not for static members) and rejoins with the next
`poll`.

### The rebalance sequence

This is the eager sequence; the cooperative one is described under [Cooperative rebalancing](#cooperative-rebalancing-kip-429).
Any of these triggers a rebalance: a Heartbeat answer of REBALANCE_IN_PROGRESS, an unknown member or generation, a
subscribed topic that gained partitions, or a new subscription. The member then:

1. Stops fetching and holds the positions.
2. Calls `on_revoked`.
3. Commits the delivered positions synchronously. This happens only with `enable_auto_commit`, and is skipped when
   nothing changed or the membership was lost. In the latter case `on_lost` runs instead.
4. Sends JoinGroup.
5. Sends SyncGroup. The leader runs the assignor over every member's subscription and the cluster metadata.
6. Fetches the committed offsets of the new partitions with OffsetFetch.
7. Calls `on_assigned` and starts fetching.

### Coordinator and session problems

The member id and generation are reset on UNKNOWN_MEMBER_ID. A coordinator that moves or is not ready
(NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE, LOAD_IN_PROGRESS, dropped connections) is looked up again with jittered
backoff, single-flight.

If no heartbeat is answered for `session_timeout`, the membership counts as lost. A heartbeat request is bounded by what
is left of the session, transport overhead included.

Every consumer has a coordinator connection of its own, so closing one consumer never fails another's requests on a
shared `cluster:`.

### Topic and fatal errors

A subscribed topic that the consumer may not read (TOPIC_AUTHORIZATION_FAILED), or that is invalid, is raised by `poll`
whenever the member notices it. The error is `Errors::TopicAuthorizationFailed` or a sibling. The consumer keeps working
on its other topics, as the Java client does.

FENCED_INSTANCE_ID, INCONSISTENT_GROUP_PROTOCOL and authorization errors are fatal. `poll` raises `ConsumerFatalError`
naming the group. If `poll` never reported it, `close` does.

### Abrupt death

async moves the transient children of a stopped task to its parent instead of stopping them. So `Consumer` and
`Producer` watch the task that created them, every `owner_check_interval` seconds (default 1).

If that task was stopped, or ended without `close`, all fibers and sockets are shut down. A group member does this
without LeaveGroup, so the broker evicts it after `session_timeout`. A producer fails what is pending with
`ProducerClosedError`.

### Pattern subscriptions

`subscribe` accepts Regexps, alone or mixed with topic names:

```ruby
consumer.subscribe([/orders-.*/])                      # every topic starting with "orders-"
consumer.subscribe(["audit", /orders-.*/, /.*-events/]) # explicit names and patterns together
Async::Kafka.consume([/orders-.*/], group_id: "g") {|message| ...}  # Processor and consume pass them through
```

- A pattern must match the whole topic name, like Java's `Pattern.matcher(topic).matches()`: `/orders/` matches only
  the topic `orders`, not `orders-dlq`; use `/orders.*/` for a prefix. (The consumer anchors a copy of the pattern
  with `\A(?:...)\z`, keeping its options.)
- Internal topics (`__consumer_offsets`, `__transaction_state`, anything the broker flags as internal) and topics whose
  metadata has an error never match.
- The JoinGroup subscription lists the concrete topic names: the matches plus the explicit names, sorted. Explicit
  names stay in the subscription even when the topic does not exist yet; only patterns are resolved.
- The patterns are resolved again on every join and every `metadata_max_age` (the same check that notices new
  partitions). When the set of matching topics changed (a topic was created or deleted), the member rejoins and the
  assignment is recomputed. Topics that do not match, or new internal topics, cause no rebalance.
- A pattern without any match joins with an empty subscription, holds no partitions (`poll` returns `[]`) and picks up
  the first matching topic at a later check. All members of a group should use the same patterns, as with Java.
- Topic creation is noticed at most `metadata_max_age` (default 300 s) later; lower it for faster discovery.

### Protocol versions

The consumer uses FindCoordinator v4, JoinGroup v7, SyncGroup v5, Heartbeat v4, LeaveGroup v4, OffsetCommit v9 and
OffsetFetch v9 (with `require_stable`). Each is negotiated down for older brokers.

Subscriptions are written as consumer protocol v0 (v2 with the `sticky` and `cooperative-sticky` assignors), and assignments of any version up to 3 are read.

### Not yet supported

The new group protocol (KIP-848) is available as an experiment, see
[below](#the-consumer-group-protocol-kip-848-experimental).

The `commit:` modes and `ordering:` belong to the [processing layer](processing.md), not to the consumer.
