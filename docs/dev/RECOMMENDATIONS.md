# Review recommendations

A code review of async-kafka at `bd93529` (2026-11-28), version 0.0.1: 33 findings on the internal design (`I-*`) and
the public API (`A-*`), graded High, Medium and Low (`H`, `M`, `L`). The review was carried out by the pull requests
#20 to #34 and later work; its original text, which described the code of 0.0.1, is removed (git history keeps it).
What is left is this table of ids, which are referenced from `docs/PERFORMANCE.md`, from code comments and from tests
and are never renumbered. DONE means implemented; PARTIAL means that part is implemented and the remainder is a backlog
item (ids `B-nn` in [`BACKLOG.md`](BACKLOG.md)). The Backlog column lists the backlog items that carry a remainder or
a deliberate decision from the finding. The current state is in [`STATUS.md`](STATUS.md).

| Id | Title | Status | Backlog |
|---|---|---|---|
| I-H1 | One metadata refresh mechanism; the 300 s stall | DONE | B-09 |
| I-H2 | Error hierarchy | DONE | B-25, B-27 |
| I-H3 | `Group::Member` state flags and shutdown paths | DONE | B-28 |
| I-H4 | `Producer` god object | DONE |  |
| I-M1 | Shared client set-up and close | DONE |  |
| I-M2 | Option checking and defaults | DONE |  |
| I-M3 | Retry and backoff copy-paste | DONE (PR #48) | B-26 |
| I-M4 | Timed waits and single-flight | DONE | B-28 |
| I-M5 | Unbounded callback queue | DONE |  |
| I-M6 | Hot-path rescans, tables that never shrink | DONE |  |
| I-M7 | Each produced byte copied 5-6 times | DONE |  |
| I-M8 | Pure-Ruby CRC, two objects per record | DONE |  |
| I-L1 | Half-removed `batch_sealed` hook | DONE | B-16 |
| I-L2 | Hard-coded error codes | DONE |  |
| I-L3 | Injected logger and clock | DONE |  |
| I-L4 | `ArgumentError` as control flow in the processor | DONE |  |
| I-L5 | Re-authentication inside `Connection` | DONE |  |
| A-H1 | README without a quick start | DONE |  |
| A-H2 | No admin API | PARTIAL | B-36, B-37, B-38 |
| A-H3 | `TopicPartition` | DONE |  |
| A-H4 | What to rescue | DONE | B-25 |
| A-H5 | Handler arity guessing | DONE |  |
| A-M1 | Serialization helpers | DONE |  |
| A-M2 | Committing by hand | DONE |  |
| A-M3 | Produce and handle API inconsistencies | DONE |  |
| A-M4 | Option lists huge and flat | DONE |  |
| A-M5 | Reactor requirement, `ensure` in the README | PARTIAL | B-22 |
| A-M6 | Handlers are hard to test | DONE (PR #61) | B-24 |
| A-M7 | `on_error` documentation | DONE |  |
| A-L1 | Seconds and milliseconds | DONE |  |
| A-L2 | Runner DSL | DONE | B-38 |
| A-L3 | Small naming points | DONE |  |
| A-L4 | Mark `Cluster`/`Retry` advanced, document `cluster:` | DONE | B-23 |
