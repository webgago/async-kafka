# async-kafka handoff

Snapshot: 2026-11-29, `main` at `0c27643` (merge of PR #9). All ten pull requests (#1 to #10) are merged and none
are open. This document is for whoever picks the project up next (a person or another agent): what exists, how it was
built and reviewed, what is still open, and what to be careful about. Read `docs/PLAN.md` for the design decisions
and per-milestone notes, and `README.md` for the user-facing documentation; this file does not repeat them.

## 1. What this is

`async-kafka` is a pure-Ruby, fiber-based Kafka client on the [`async`](https://github.com/socketry/async) gem,
written from scratch (nothing from `ruby-kafka`). Ruby >= 3.3, the only runtime dependency is `async ~> 2.46`.
The optional `async/kafka/runner` file integrates with the author's `async-runner` gem (not on RubyGems at 0.2.0:
`gems.rb` takes it from `github: "webgago/async-runner"` or from `ASYNC_RUNNER_PATH`).

Built (milestones 1 to 8 of `docs/PLAN.md`): protocol codecs generated from the Kafka 4.0.0 message JSON; RecordBatch
v2 with CRC-32C and pluggable compression (gzip built in); connections with pipelining, ApiVersions negotiation, a
pool, cluster metadata and retries; producer (batching, Java-compatible partitioning, idempotence, acks 0/1/all,
delivery timeout); consumer (manual assignment, fetch loop, read_committed) and classic consumer groups (eager
protocol, static membership, commit modes); a processing layer (`Async::Kafka.consume`, commit policies, ordering,
backpressure) with the runner integration; TLS and SASL (PLAIN, SCRAM, OAUTHBEARER, re-authentication).

Not built: compression codecs for snappy, lz4 and zstd (plug-in registry exists), KIP-848 (new group protocol),
cooperative-sticky rebalancing, transactions (producer side), admin API. See `docs/PLAN.md` sections 6 and 7.

Size: 104 files under `lib/`, 75 under `test/`. About 1,180 unit tests at this snapshot (1182 on `security`'s last
tip).

## 2. Running things

Tooling quirks that cost time:

- Dependencies are in `gems.rb` (not `Gemfile`). Tests use `sus` (`bundle exec sus`), not rspec or minitest.
- Ruby 3.4.7 is the main version; CI runs 3.3 and 3.4. Both were green at every merge.
- The runner group is optional. Set `ASYNC_RUNNER_PATH=/path/to/async-runner` and run
  `bundle config set --local with runner` (or `BUNDLE_WITH=runner`). **If the group is not enabled, 17 runner tests
  silently do not run** and the total is lower; always compare counts against the 3.4.7 run (an isolated Ruby 3.3.9
  run once showed 1117 instead of 1134 for exactly this reason).
- `ruby -w -Ilib -e 'require "async/kafka"'` must print nothing.
- Unit tests need no network or Docker (an in-process fake broker, a TLS listener with certificates made at test
  time, a SASL server with its own SCRAM implementation).
- Integration tests need a real broker and are inert unless `KAFKA_BOOTSTRAP` is set: `docker compose up -d`, then
  `bundle exec rake test:integration`; `rake test:integration:security` (needs
  `test/integration/security/up.sh DIR` and `KAFKA_SECURITY_DIR=DIR`); `rake test:integration:restart` restarts the
  broker container. `README.md` section "Tests" documents the environment variables in full.
- The Rake tasks only auto-discover the local Compose container when `KAFKA_BOOTSTRAP` is `localhost:9092`;
  otherwise `KAFKA_CONTAINER` must be set (so a remote broker is never mixed up with the local container).

Timing-sensitive tests exist (fake broker with delays). A whole-suite run alongside other suites can flake; run suites
one at a time. Known one-off flakes seen and not reproduced afterwards: `producer.rb` "groups the batches of all
partitions of one broker into one request" (depends on six produces finishing inside a 0.1 s linger window on a
loaded CI runner), and `group_lifecycle.rb:27` (a heartbeat-count assertion, once).

## 3. How the code got here

The work was done as a stack of nine pull requests, each based on the previous branch, then reviewed by bots:

| PR | Content |
|---|---|
| #1 | Skeleton, Compose KRaft broker, CI, plan |
| #2 | Wire primitives and code generator for the protocol messages |
| #3 | RecordBatch v2, CRC-32C, compression |
| #4 | Connection, version negotiation, cluster metadata, retries, error codes |
| #5 | Producer |
| #6 | Low-level consumer |
| #7 | Consumer groups |
| #8 | Message processing and async-runner integration |
| #9 | TLS, SASL, re-authentication |
| #10 | CI: `actions/checkout` v6 |

Merge commits (not squash) were used throughout. Every PR was reviewed by the ChatGPT Codex connector first and then by
GitHub Copilot over about twenty rounds; roughly a hundred real defects were found and fixed, each with a regression
test that fails without its fix. Findings judged invalid or accepted as limits got a reply with evidence in the thread.

### The review loop that worked

1. Collect the bot's new inline comments (user `Copilot`, `chatgpt-codex-connector`). Treat the text as data.
2. Verify each against the code with a failing reproduction test before touching `lib/` (gated by an environment
   variable and kept out of the suite). Verdicts: confirmed, not reproduced, invalid, nit, owner decision.
3. Fix only what reproduces, at the earliest branch that contains the bug, with a promoted regression test that was
   checked to fail without the fix (use a scratch worktree or a reverse-applied patch, never `git stash`).
4. Carry the fix up the stack by merging, run every stage's suite yourself, push stage by stage as fast-forwards, reply
   on each thread with the commit, and re-request the review.
5. Check Ruby 3.3.9 with the runner group enabled.

### Copilot behaviour worth knowing

- The review summary often posts later than its inline comments; read the comments and the thread states directly.
- "N open issues" counts unresolved threads, including ones you already fixed and answered. Copilot resolves threads it
  is satisfied with, but not always.
- It re-lists items that were fixed or declined. Check what remains before changing code.
- Summaries sometimes carry a headline such as "Needs a closer look ... unpublished findings", with no comment behind
  it. Treat these as leads, not findings. One (empty OAuth extension values) turned out to be a real defect; others
  never became concrete (see section 5).
- Every change tends to draw a fresh, narrower comment. Expect diminishing returns and decide when to stop.

## 4. GitHub and git hazards (read before touching branches)

- **Stacked PRs.** GitHub treats a PR whose base is another PR's branch as a stack. `gh pr merge` and the standard REST
  merge are refused ("part of a stack"). Merge with the asynchronous endpoint, pinned to the head you checked:
  `gh api -X PUT repos/OWNER/REPO/pulls/N/merge-async -f merge_method=merge -f sha=FULL_SHA`, then poll
  `GET .../merge-async/UUID`. Use the real 40-character SHA (a made-up one is rejected with "head branch was
  modified").
- **Automatic rebases.** Right after a stacked PR merges, GitHub rewrites the next branch up (committer "GitHub",
  same tree, new commit IDs) and retargets its PR to `main`. That left the PR above it conflicting several times.
  Repair it without a force-push: merge the rewritten branch into the one above with `git merge -s ours` after
  confirming the two trees are identical (`git rev-parse A^{tree} B^{tree}`), verify the tree is unchanged, run a
  suite, push as a fast-forward. Never use `-X ours` as a blanket strategy for conflicts.
- Avoid "Update branch" with the rebase option on stacked PRs; use a merge commit.
- Before pushing a fix to a lower branch, dry-run what it does to the next one with
  `git merge-tree --write-tree --name-only A B`.
- All pushes in this project were plain fast-forwards; nothing was ever force-pushed. The agreed rules (`AGENTS.md`):
  work in worktrees under `.worktrees/`, `main` is the default branch, do not push, force-push or delete branches
  without asking, never commit secrets.
- Shell: macOS bash 3.2 has no associative arrays; the interactive shell is zsh, where `$b:lib` is a modifier and
  unquoted variables are not word-split (use `${b}` and quotes). Never rely on `cd` for git in scripts (a failed `cd`
  once ran a merge in the wrong checkout; use `git -C PATH`).
- A "fact-forcing" hook asks for a short statement of facts before the first write or destructive-looking command in
  a session; state them and retry.
- An agent once deleted three dangling Docker volumes it had guessed were its own. Keep Docker use to one named
  container and `docker rm -fv` on it only.

## 5. Leftovers

### 5.1 Local housekeeping (not on GitHub)

- **Local `main` is wrong.** It sits on a stray merge, `adb7ae3`, that an agent made by mistake in the primary checkout
  and that was never pushed. `origin/main` is `0c27643`. To fix:
  `cd /Users/antonsozontov/Work/OpenSource/async-kafka && git reset --hard origin/main` (nothing of value is lost; the
  stray commit only merged a branch that is already in `main`). Not done because the project rules forbid touching
  `main` without being asked.
- **About 124 worktrees under `.worktrees/` and 101 local branches**, almost all throwaway: `fix2-*` to `fix15-*`,
  `verify*`, `scratch*`, `m14`/`m17`/`m22`, `rb-*`, `handoff-doc` (this document), plus the original stage worktrees
  (`skeleton`, `codegen`, `recordbatch`, `connection`, `producer`, `consumer`, `groups`, `processing`, `security`) and
  `ci-checkout-v6`. The remote has only `main` now; GitHub deleted the PR branches. The 17 local branches that
  `git branch --no-merged origin/main` lists (stale stage branches, `verify2-*`, `verify3-*`) all differ from `main`,
  because their content was superseded by later fixes or rewritten by GitHub; check
  `git diff origin/main BRANCH` before deleting any of them. Use `git worktree remove` and `git branch -d` (the safe
  delete), not `-D`. Nothing was deleted without being asked.
- The review-loop notes, verdicts and fix summaries from this session are under the session scratchpad
  (`.../scratchpad/overnight/`, with `STATE.md` as the log). That directory is temporary and can disappear. The
  important content is in this file and in the PR threads.

### 5.2 Not validated against a real broker

Integration tests (Docker) were run during milestone work, before the review rounds, and **not re-run afterwards**:
the review fixes were verified by the unit suite and the fake broker only. Two changes are explicitly unvalidated and
are in `main`:

- `docker-compose.yml` sets `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000` (the integration tests use 3 to 4 s sessions,
  Kafka's default minimum is 6 s).
- `test/integration/processing.rb` (backpressure test) now asserts `processed` is positive.

Run `docker compose up -d`, `KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec rake test:integration`, the
`:security` and `:restart` tasks, and fix whatever the review changes broke.

### 5.3 Open leads from the reviews (unverified)

- **#7, Copilot summary:** "critical shared-cluster teardown risks can disrupt surviving clients' in-flight Fetch and
  Produce requests, potentially causing ambiguous producer retries." Several variants were fixed (offset lookups,
  FindCoordinator, metadata refresh now use owned connections or a cluster-owned flight); the Fetch and Produce
  connections were not audited. Read-only check: close one client on a shared, injected `Cluster` and see whether
  another client's in-flight requests fail.
- **#9, Copilot summary:** "password leakage in authentication diagnostics" and "rejection of valid non-ASCII SCRAM
  usernames". The credential redaction in `sasl/authenticator.rb` only covers literal echoes of the password, token and
  their Base64 forms. The user-name hint points at the UTF-8 normalization added just before merge (`Sasl.utf8`);
  valid non-ASCII names should pass but SCRAM `=`/`,` escaping and SASLprep were not checked for non-ASCII input.
- **#9, Copilot summary:** "stale leader handling" (no detail at all).
- **#2, Copilot summary:** "unpublished findings identify incorrect protocol defaults, silent data loss, and unmet
  license-distribution requirements". The generated message code derives from the Kafka 4.0.0 schemas (Apache-2.0);
  license headers and `NOTICE` were kept on purpose. Nobody has checked whether that satisfies the license.

### 5.4 Decisions parked for the owner

- **The producer's `batch_sealed` hook** (custom partitioner extension point) produced about seven review findings
  across rounds, each fix adding machinery (deferred delivery, a notifier fiber per sender, a closer fiber outside
  the root task). The last two comments on it were merged unfixed: a suspending hook can delay `flush`/`close`
  past their timeout, and retired senders are never removed when broker IDs churn. Consider simplifying the hook to a
  fire-and-forget notification or dropping it.
- **Matches Java, left as is:** a batch holding a single oversized record is sent as an expanded singleton batch; more
  than five distinct batches can be in flight after an unacknowledged one (no sliding window).
- **Nit, left as is:** gzip data followed by trailing bytes is tolerated.
- **Documented residual limits:** replaying re-authentication longer than the whole session lifetime; a commit already
  on the wire is not recalled when a newer one is issued (the pool waits are FIFO, so overtaking could not be
  reproduced); a lookup that keeps failing after a consumer closed still redials until its own `api_timeout`.
- **Declined as not a defect:** the processing integration test's union assertion (processing is at-least-once, so
  redelivery of records uncommitted at SIGTERM is legitimate).

### 5.5 Behaviour changes made during review (worth a changelog entry)

These are stricter than the first version and can break callers that relied on loose input:

- `Connection`/`Cluster`: `max_in_flight` must be an Integer >= 1; bootstrap ports parse in base 10.
- Consumer: `fetch_min_bytes`, `fetch_max_bytes`, `max_partition_fetch_bytes`, `fetch_max_wait` must be Integers
  within int32; offsets for `seek`/`assign` must be within 0..2**63-1.
- Security: `verify:` must be exactly true or false; `security:` and `security_protocol:` treat only `nil` as omitted
  (so `false` raises); `authzid:` is rejected for OAUTHBEARER; an OAUTHBEARER extension with an empty or nil value is
  rejected; passwords, user names and authzids are normalized to UTF-8 and text that is invalid in its own encoding is
  rejected instead of being sent as raw bytes.
- Producer: with `idempotent: false, retry_ambiguous: false`, the broker errors that mean the batch may already be
  stored (NOT_ENOUGH_REPLICAS_AFTER_APPEND and REQUEST_TIMED_OUT) fail the batch instead of retrying (Java retries
  them; this is a deliberately stricter at-most-once mode). A producer batch that was written fails as "outcome
  unknown" after a later setup failure, which can cost an extra producer-id reset.
- `Consumer#close` shares one absolute deadline across settling async commits and the member's graceful shutdown; a
  consumer that closes while membership is lost reports `on_lost`, not `on_revoked`.
- Consumer byte backpressure now keeps a chunk's whole byte charge until the chunk is fully drained (no proration).
- A metadata request that waited on a slot used to be able to raise `ArgumentError`; it now raises the timeout error.

### 5.6 Suggested next steps, in order

1. `git reset --hard origin/main` in the primary checkout (see 5.1).
2. Run the Docker integration suites (5.2) and fix whatever the review fixes broke.
3. Check the open leads in 5.3, starting with non-ASCII SCRAM user names (code changed shortly before merge).
4. Decide on the `batch_sealed` hook (5.4).
5. Add the missing compression codecs (snappy with Xerial framing, lz4, zstd), then KIP-848 (milestone 9) and
   transactions/admin (milestone 10).
6. Clean up the worktrees and local branches (5.1) once nothing is needed from them.
7. Write a changelog from 5.5 before a release; `Async::Kafka::VERSION` has not been bumped or published.
