# Consumer groups

With `group_id:` the consumer can `subscribe` instead of `assign`: the broker's group coordinator spreads the
partitions of the subscribed topics over the members (classic protocol, eager rebalancing; the `range` and
`roundrobin` assignors, byte-for-byte compatible with the Java client, so Java consumers can share a group).

```ruby
Sync do
  Async::Kafka::Consumer.open(
    bootstrap_servers: "localhost:9092",
    group_id: "billing",
    group_instance_id: "billing-1",      # optional: static membership (survives restarts, see below)
    session_timeout: 45, heartbeat_interval: 3, rebalance_timeout: 300,
    partition_assignors: [:range, :roundrobin],   # or objects with #name and #assign(members, partitions)
    enable_auto_commit: true, auto_commit_interval: 5,
    auto_offset_reset: :earliest         # applies to partitions without a committed offset
  ) do |consumer|
    tp = Async::Kafka::TopicPartition["orders", 0]
    consumer.subscribe(["orders", "refunds"],
      on_assigned: ->(partitions) { puts "got #{partitions.map(&:to_s)}" },    # positions known, fetching not started
      on_revoked: ->(partitions) { flush(partitions) },                    # before the partitions go; commit follows
      on_lost: ->(partitions) { puts "lost #{partitions.map(&:to_s)}" })       # membership gone: nothing is committed

    consumer.each_record do |record|       # poll returns [] early whenever the assignment changes
      handle(record)
      consumer.commit(record)              # explicit: stores record.offset + 1 for the record's partition
    end
    consumer.generation; consumer.member_id; consumer.group_state   # introspection (:stable, :rebalancing, ...)
    consumer.committed([tp])               # => {TopicPartition["orders", 0] => 42 or nil}, via OffsetFetch
    consumer.commit([rec_a, rec_b])        # several records: the highest offset per partition wins
    consumer.commit_async(record).wait(timeout: 5)  # asynchronous commit: a CommitHandle, never raises into the caller
    consumer.unsubscribe                   # on_revoked, commit (auto-commit), LeaveGroup, drop the assignment; reusable
  end                                    # close: on_revoked, commit (auto-commit), LeaveGroup; idempotent, any fiber
end
```

* **Fibers.** Membership runs in two fibers that `poll` never drives: a member fiber (join, sync, rebalances,
  auto-commit, poll-interval and topic-change checks) and a heartbeat fiber (one Heartbeat every
  `heartbeat_interval`, one request at a time). Callbacks run in the member fiber, one at a time, each bounded by
  `rebalance_timeout`; an exception is logged and does not stop the member.
* **A slow handler does not cause a rebalance.** Unlike the Java client (where the thread that processes records
  also sends the heartbeats, so `max.poll.interval.ms` guards both), the heartbeat here is independent: a handler
  that takes minutes, or an application that is not polling, keeps the session alive as long as the process is
  healthy and its reactor runs (a handler that blocks the whole thread, with CPU work or blocking IO that does not
  yield to the reactor, blocks the heartbeat too). `max_poll_interval` (default `rebalance_timeout`, `nil` turns it
  off) is the one guard: when `poll` was not called at all for that long the member runs its revoke path, sends
  LeaveGroup (not for static members) and rejoins with the next `poll`.
* **Rebalance sequence** (any trigger: Heartbeat answers REBALANCE_IN_PROGRESS, unknown member or generation,
  a subscribed topic gained partitions, a new subscription): stop fetching and hold the positions, `on_revoked`,
  synchronous commit of the delivered positions (only with `enable_auto_commit`, and skipped when nothing changed or
  the membership was lost: then it is `on_lost`), JoinGroup, SyncGroup (the leader runs the assignor over every
  member's subscription and the cluster metadata), OffsetFetch for the new partitions, `on_assigned`, fetching
  starts. The member id and generation are reset on UNKNOWN_MEMBER_ID; a coordinator that moves or is not ready
  (NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE, LOAD_IN_PROGRESS, dropped connections) is looked up again with jittered
  backoff, single-flight. No heartbeat answered for `session_timeout` counts as lost (a heartbeat request is bounded by what is left of the
  session, transport overhead included). A subscribed topic the consumer may not read (TOPIC_AUTHORIZATION_FAILED) or
  that is invalid is raised by `poll` (`Errors::TopicAuthorizationFailed`, ...) whenever the member notices it, like
  the Java client; the consumer keeps working on its other topics. Every consumer has a coordinator connection of its
  own, so closing one consumer never fails another's requests on a shared `cluster:`. FENCED_INSTANCE_ID,
  INCONSISTENT_GROUP_PROTOCOL and authorization errors are fatal: `poll` (or `close`, if `poll` never reported it)
  raises `ConsumerFatalError` naming the group.
* **Commits** store "the next offset to read". Automatic commits store the positions the application has been
  handed (polled records, or a seek), every `auto_commit_interval`, on every rebalance and on close, so a record
  returned by `poll` counts as consumed while it is still being processed; commit what is really done yourself
  with `commit(record)` or `commit(offsets)` (also from `on_revoked`, including the one that `close` runs: `commit` is the only call
  that still works while `close` is revoking). Unchanged offsets are never sent again. A commit from a member
  that is not in the current generation raises `CommitFailedError`: the partitions belong to someone else now, and
  records returned by earlier polls that were not committed are processed again there. Retriable coordinator
  errors are retried for `api_timeout` seconds, always under the member id and generation the commit was issued
  with (a rebalance meanwhile fails it with `CommitFailedError`), and a retry never overwrites a newer commit of the
  same partition. `api_timeout` is one deadline per `commit` and `committed` call (every request included). `close`
  waits up to `close_timeout` for asynchronous commits (`commit_async`) that are still running and cancels the rest
  (their handles fail with `ConsumerClosedError`). `commit` and `committed` also work with `assign` (no membership,
  generation -1, like Java), and `assign` and `subscribe` exclude each other (`StateError`).
* **Static membership** (`group_instance_id`): a member that restarts with the same id within `session_timeout`
  gets its partitions back without a rebalance (unless it is the group leader: the broker then rebalances once).
  Static members do not send LeaveGroup on close unless `leave_on_close: true`. A second consumer with the same
  id fences the first one (fatal for it). A broker without JoinGroup v5 (before Kafka 2.3) cannot do static
  membership: the consumer fails with `UnsupportedVersionError` instead of joining as a dynamic member.
* **`unsubscribe`** follows the rules of `close` (callbacks, commit with auto-commit, LeaveGroup except for static
  members without `leave_on_close`), clears the subscription and the assignment (also a manual one), and leaves the
  consumer ready for a new `subscribe` or `assign`; `poll` returns `[]` meanwhile. Idempotent; not from a callback.
* **Abrupt death.** async moves the transient children of a stopped task to its parent instead of stopping them, so
  `Consumer` and `Producer` watch their creating task (every `owner_check_interval` seconds, default 1): if it was
  stopped or ended without `close`, all fibers and sockets are shut down (a group member without LeaveGroup, so the
  broker evicts it after `session_timeout`; a producer fails what is pending with `ProducerClosedError`).
* Protocol versions: FindCoordinator v4, JoinGroup v7, SyncGroup v5, Heartbeat v4, LeaveGroup v4, OffsetCommit v8,
  OffsetFetch v8 (with `require_stable`), each negotiated down for older brokers. Subscriptions are written as
  consumer protocol v0; assignments of any version up to 3 are read.
* Not yet: cooperative and sticky assignors, rack awareness, the new group protocol (KIP-848), pattern subscriptions.
  The `commit:` modes and `ordering:` are the processing layer below.
