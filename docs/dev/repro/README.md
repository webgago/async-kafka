# Reproduction scripts

Scripts that reproduce the behaviours recorded in [`../INVESTIGATIONS.md`](../INVESTIGATIONS.md). They are not part of
the test suite: `bundle exec sus` only loads `test/**/*.rb` (the default pattern of sus, `config/sus.rb` does not
change it), so nothing here runs by accident. All paths are relative to the repository root and every script is run
from there. Each file starts with a header comment that repeats its purpose, requirements and expected output.

For `bundle exec` to resolve the optional `runner` group from `gems.rb`, see "The runner group" in
[`../STATUS.md`](../STATUS.md) (`ASYNC_RUNNER_PATH` or an installed bundle).

| Script | Needs | Proves | Run |
|---|---|---|---|
| `oosn_repro.rb` | fake broker (in-process), a sus test file | No longer reproduces the stall (fixed by PR #72, B-10): an idempotent batch answered with OUT_OF_ORDER_SEQUENCE_NUMBER (45) for a sequence that is not `queue.acked_sequence` used to be resent verbatim until the delivery timeout. Now it asserts the recovery attempt: an epoch bump, sequences `[1]` then `[0]`, `ProducerFatalError` after 5 resets against a broker that answers 45 forever | `bundle exec sus docs/dev/repro/oosn_repro.rb` |
| `acks0_fake_repro.rb` | fake broker (in-process) | With acks 0, a broker that drops one Produce and closes the connection loses records while every handle resolves and `flush`/`close` return normally (B-11) | `bundle exec ruby -Ilib docs/dev/repro/acks0_fake_repro.rb` (exit status 1 = loss shown) |
| `acks0.rb` | real broker plus `docker exec` into its container | The loss on a real broker: a topic created milliseconds before the first Produce loses whole batches in about 2 to 3 of 60 iterations (B-11) | `KAFKA_CONTAINER=$(docker compose ps -q kafka) bundle exec ruby -Ilib docs/dev/repro/acks0.rb 60` |
| `acks0_trace.rb` | real broker plus `docker exec` | Same flow with the sender's view at close (always 120 of 120) and the broker's end offsets polled for 10 s afterwards: lost records never appear later | `KAFKA_CONTAINER=... bundle exec ruby -Ilib docs/dev/repro/acks0_trace.rb 30` |
| `acks0_trace2.rb` | real broker plus `docker exec` | Event log (connection terminations, Produce writes, batches the sender settled) of a lossy iteration; `WARM=2` and `ACKS=1` are the two controls | `KAFKA_CONTAINER=... bundle exec ruby -Ilib docs/dev/repro/acks0_trace2.rb 60` |

Notes:

- The real-broker scripts create topics (`acks0-<pid>-<n>`, `acks0t-...`, `acks0v-...`) and leave them behind. They
  read `KAFKA_BOOTSTRAP` (default `localhost:9092`) and need `KAFKA_CONTAINER`, because the end offsets are read with
  `kafka-get-offsets.sh` inside the broker's container (which must listen on `localhost:9092` internally, as both
  compose files of this repository do). Use a broker you own: a shared one is not interrupted by these scripts, but
  they do add topics.
- The loss on a real broker is intermittent (about 2 to 3 of 60 iterations in the recorded runs, depending on how far
  the broker's partition setup lags the first Produce on the machine), so run 60 or more iterations before concluding
  anything. `acks0_trace.rb` and `acks0_trace2.rb` stop at or report the first loss.
- `oosn_repro.rb` and `acks0_fake_repro.rb` need no network and no Docker. The first one takes under 2 s (each
  case ends after about 0.2 s); the second about 1 s. `oosn_repro.rb` forces the state it studies through a hook
  (see the header), it does not show that a real broker sends error 45 in that situation.
- `acks0_fake_repro.rb` and `oosn_repro.rb` load the helpers in `test/async/kafka/producer_support.rb`
  (`FakeBroker`, `pt_run`, `pt_options`, ...); if those helpers change, the scripts have to follow.
