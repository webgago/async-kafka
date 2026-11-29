# async-kafka handoff

Snapshot: 2026-11-29, `main` at `7f8df84` (merge of PR #17) plus the pull request that brought this version of the
file. Pull requests #1 to #10 and #12 to #17 are merged (#11 was never used) and none are open. This document is for
whoever picks the project up next (a person or another agent): what exists, how it was built and reviewed, what is
still open, and what to be careful about. Read `docs/dev/PLAN.md` for the design decisions and per-milestone notes,
`README.md` for the user-facing documentation, and `CHANGELOG.md` for the behaviour changes; this file does not repeat
them.

## 1. What this is

`async-kafka` is a pure-Ruby, fiber-based Kafka client on the [`async`](https://github.com/socketry/async) gem,
written from scratch (nothing from `ruby-kafka`). Ruby >= 3.3, the only runtime dependency is `async ~> 2.46`.
The optional `async/kafka/runner` file integrates with the author's `async-runner` gem (not on RubyGems at 0.2.0:
`gems.rb` takes it from `github: "webgago/async-runner"` or from `ASYNC_RUNNER_PATH`).

Built (milestones 1 to 8 of `docs/dev/PLAN.md`): protocol codecs generated from the Kafka 4.0.0 message JSON; RecordBatch
v2 with CRC-32C and pluggable compression (gzip built in); connections with pipelining, ApiVersions negotiation, a
pool, cluster metadata and retries; producer (batching, Java-compatible partitioning, idempotence, acks 0/1/all,
delivery timeout); consumer (manual assignment, fetch loop, read_committed) and classic consumer groups (eager
protocol, static membership, commit modes); a processing layer (`Async::Kafka.consume`, commit policies, ordering,
backpressure) with the runner integration; TLS and SASL (PLAIN, SCRAM, OAUTHBEARER, re-authentication).

Not built: compression codecs for snappy, lz4 and zstd (the plug-in registry exists), KIP-848 (new group protocol),
cooperative-sticky rebalancing, transactions (producer side), admin API. See `docs/dev/PLAN.md` sections 6 and 7.

Size: about 100 files under `lib/` and about 75 under `test/`; 1,222 unit tests at `7f8df84` (the last change to
`lib/` or `test/` was #15; #16 and #17 changed docs, packaging and examples only). The version in
`lib/async/kafka/version.rb` is still `0.0.1` and nothing has been published.

Licensing: the code is MIT (`LICENSE`). The generated message codecs and the error-code table derive from Apache
Kafka's Apache-2.0 sources; every generated file states its source, `NOTICE` explains it, and the Apache-2.0 text is in
`LICENSES/Apache-2.0.txt` (shipped in the gem).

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
  broker container. `docs/TESTING.md` documents the environment variables in full.
- The Rake tasks only auto-discover the local Compose container when `KAFKA_BOOTSTRAP` is `localhost:9092`;
  otherwise `KAFKA_CONTAINER` must be set (so a remote broker is never mixed up with the local container).
- On a shared development machine: give Compose an explicit project name (`COMPOSE_PROJECT_NAME=asynckafka-it`) and
  pass `KAFKA_CONTAINER`, and select anything you remove by that name, never by age or appearance (the machine this
  was built on also ran unrelated Compose stacks and about twenty anonymous volumes belonging to them). The security
  broker (`up.sh`) publishes ports 9092 to 9097 on loopback, so it clashes with the main broker on 9092: stop one
  before starting the other. `down.sh` removes only the container `asynckafka-m8`.

Timing-sensitive tests exist (fake broker with delays). A whole-suite run alongside other suites can flake; run suites
one at a time. Known one-off flakes seen and not reproduced afterwards: `producer.rb` "groups the batches of all
partitions of one broker into one request" (depends on six produces finishing inside a 0.1 s linger window on a
loaded CI runner), and `group_lifecycle.rb:27` (a heartbeat-count assertion, once).

## 3. How the code got here

The work was done as a stack of nine pull requests, each based on the previous branch, then reviewed by bots, followed
by smaller pull requests on top of `main`:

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
| #12 | This handoff document (first version) |
| #13 | Each Producer and consumer fetcher owns its Produce/Fetch connections on a shared Cluster |
| #14 | Secrets kept out of YAML, `as_json` and Marshal dumps; more credential-leak coverage |
| #15 | The public `batch_sealed` partitioner hook removed; sticky partitioning kept internally |
| #16 | Release readiness: Apache-2.0 text shipped in the gem, `CHANGELOG.md`, handoff refreshed |
| #17 | Runnable examples against a dockerized Kafka (`examples/`: seven numbered scripts, a README and its own `docker-compose.yml`); the owner's own work, not part of the review loop |

Merge commits (not squash) were used throughout. Every PR was reviewed by the ChatGPT Codex connector first and then by
GitHub Copilot over about twenty rounds; over a hundred real defects were found and fixed, each with a regression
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
  it. Treat these as leads, not findings, and check them: the empty OAuth extension value hint and the shared-cluster
  teardown hint were real defects; the non-ASCII SCRAM user name hint was not (Kafka itself only allows ASCII SCRAM
  user names); the password-leak hint found one real leak (serialisation); "stale leader handling" never became
  concrete.
- Every change tends to draw a fresh, narrower comment. Expect diminishing returns and decide when to stop.

## 4. GitHub and git hazards (read before touching branches)

- **Stacked PRs.** GitHub treats a PR whose base is another PR's branch as a stack. `gh pr merge` and the standard REST
  merge are refused ("part of a stack"). Merge with the asynchronous endpoint, pinned to the head you checked:
  `gh api -X PUT repos/OWNER/REPO/pulls/N/merge-async -f merge_method=merge -f sha=FULL_SHA`, then poll
  `GET .../merge-async/UUID`. Use the real 40-character SHA (a made-up one is rejected with "head branch was
  modified"). A PR based on `main` is not stacked: `gh pr merge N --merge --match-head-commit FULL_SHA` works.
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
  a session; state them and retry. It can keep refusing a command such as `git reset --hard` even with the facts
  stated; do not work around it, ask the owner to run the command.
- An agent once deleted three dangling Docker volumes it had guessed were its own. Keep Docker use to one named
  container and remove only what you can name exactly.

## 5. Leftovers

### 5.1 Housekeeping

- **Local `main`** equalled `origin/main` after the cleanup of 2026-11-29; after later merges it may be behind, and
  bringing it up to date is a fast-forward.
- **Branches.** Everything merged is still on GitHub as a branch: `handoff-doc`, `s2-security`, `s3-teardown`,
  `remove-batch-sealed`, `release-prep`, `examples` and the branch of the pull request that brought this file. They can
  be deleted on GitHub (deleting a remote branch needs the owner's say-so). The worktrees and local branches left over
  from the review work were removed with `git worktree remove` and `git branch -d`; the only worktree besides the
  primary checkout at this snapshot is `.worktrees/examples`, which belongs to the owner's own work (#17).
- **Archive.** The original gated reproduction tests from the review loop (53 files) and a git bundle of the branches
  `verify2-a..d` and `verify3-a..d` are in `/Users/antonsozontov/Work/OpenSource/async-kafka-review-archive/`
  (outside the repository, with a README). Everything of value from them is in the normal test suite.
- **Docker.** No containers, volumes or networks from this project are left; the other Compose stacks on that machine
  are not ours. The examples (#17) have their own broker definition, `examples/docker-compose.yml`, which also binds
  loopback port 9092 by default (set `KAFKA_PORT` to avoid a clash with the test broker).
- The review-loop notes and verdicts from the build session are in a temporary session scratchpad that can
  disappear; the important content is in this file, `CHANGELOG.md` and the pull-request threads.

### 5.2 Validation against a real broker

Run twice on 2026-11-29 against `apache/kafka:4.0.0`, one container at a time. First at `main` `41357d0`, then again at
`bd93529` after #13 (per-client Produce/Fetch connections), #14 and #15 (hook removal) had changed producer and consumer
internals. Both runs gave the same result: the main integration suite 56 of 56 (835 assertions), the restart suite
(broker restarted mid-test) 10/10, 12/12, 9/9 and 11/11, and the TLS/SASL suite 20 of 20 (3,105 assertions in the second
run), all exiting cleanly. That also validated the Compose `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=1000` setting and the
`processed > 0` assertion in `test/integration/processing.rb`. The examples added in #17 are not part of any suite and
were not run against a broker as part of this work. Re-run the suites after any later change to producer, consumer or
connection code.

### 5.3 Open leads from the reviews

Closed: the shared-cluster teardown hint (a real defect, #13), the non-ASCII SCRAM user name hint (not a defect),
the password-leakage hint (one real leak, #14) and the "unpublished findings" license note on the first PR (the
Apache-2.0 text was missing from the repository, now added). Still open:

- **"Stale leader handling"** (a Copilot summary on #9, no detail at all). Never investigated; probably look at how
  the producer reacts to NOT_LEADER responses and metadata that names a stale leader.
- **Retired senders are never removed** when broker IDs churn (a Copilot comment on #5 that was merged unfixed): each
  sender keeps a fiber, so a long-running producer on a cluster that keeps replacing broker IDs slowly grows its task
  count. Removing empty leader buckets in the accumulator and stopping senders with no partitions and no in-flight
  requests would close it.

### 5.4 Decisions made and limits accepted

- **The producer's `batch_sealed` hook was removed** (#15) after it caused about seven review findings; a custom
  partitioner that defines it is ignored, the built-in sticky partitioner is wired internally.
- **Matches Java, left as is:** a batch holding a single oversized record is sent as an expanded singleton batch; more
  than five distinct batches can be in flight after an unacknowledged one (no sliding window).
- **Nit, left as is:** gzip data followed by trailing bytes is tolerated.
- **Documented residual limits:** replaying re-authentication longer than the whole session lifetime; a commit already
  on the wire is not recalled when a newer one is issued (the pool waits are FIFO, so overtaking could not be
  reproduced); a lookup that keeps failing after a consumer closed still redials until its own `api_timeout`.
- **Declined as not a defect:** the processing integration test's union assertion (processing is at-least-once, so
  redelivery of records uncommitted at SIGTERM is legitimate); a client-side ASCII-only check for SCRAM user names
  (other brokers may accept them).

### 5.5 Behaviour changes

Everything that became stricter during review, and the removal of the `batch_sealed` hook, is listed in
`CHANGELOG.md` under "Unreleased".

### 5.6 Suggested next steps, in order

1. Merge the pull request that brought this file, then delete the throwaway local branch and (with the owner's
   say-so) the merged remote branches.
2. Run the examples in `examples/` end to end against a real broker once (see `examples/README.md`); they are covered
   by neither CI nor the integration suites, and `CHANGELOG.md` does not mention them yet.
3. Close the two open leads in 5.3 if they matter for your use.
4. Decide the version (`0.0.1` today, `0.1.0` is the natural first release), then prepare publishing.
5. Add the missing compression codecs (snappy with Xerial framing, lz4, zstd), then KIP-848 (milestone 9) and
   transactions/admin (milestone 10).
