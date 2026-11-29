# Performance notes

Measurements behind the hot-path changes of I-M6 (docs/RECOMMENDATIONS.md). Machine: one Mac, Ruby 3.4.7, one local
Kafka 4.0.0 broker in Docker (so nothing here measures a multi-broker cluster), quiet machine, nothing else running.
Rule used: a change was kept only when a macro or micro measurement showed a gain.

## How to reproduce

- Macro: `COUNT=200000 SIZE=100 bundle exec ruby examples/07_benchmark.rb` (3 partitions, one run = one produce and
  one consume number; the table below uses the median of 5 runs).
- Many partitions: the same script with a 500-partition topic and keyed records (so they spread), 3 runs each.
- Micro: Accumulator with 100 and 1000 queues, `Fetcher#fetchable` / `#idle_timeout` over 500 and 2000 partitions
  led by 1 or 3 brokers, and `Processor#pause_if_full`'s `buffered_partitions` check once per partition (half of
  the partitions buffered). No broker involved; each number is the mean of thousands of calls.

## Results

| Item | Measure | Before | After |
| --- | --- | --- | --- |
| Macro, 3 partitions (median of 5) | produce rec/s | 76135 | 78532 (run-to-run spread about 3000) |
| | consume rec/s | 108247 | 107056 |
| Macro, 500 partitions (median of 3) | produce rec/s | 66832 | 66763 |
| | consume rec/s | 97062 | 97315 |
| Macro, 500 partitions, trickle (yield every 200 records, linger 5 ms, not idempotent; median of 3) | produce rec/s | 36163 | 36685 (spread 35k to 43k: noise) |
| | `Dispatcher#schedule`, mean per wakeup | 207 us | 44 us |
| Accumulator, 1000 queues | `leaderless_topics` | 43 us | 0.25 us |
| | `expire(now)` | 99 us | 0.18 us |
| | `next_deadline(now)` | 163 us | 0.36 us |
| | all three (one wakeup) | 298 us | 0.59 us |
| Processor, saturated loop, 500 partitions | `buffered_partitions` once per partition | 13.5-16.3 ms | 0.047 ms |
| Processor, saturated loop, 2000 partitions | same | 218-253 ms | 0.18 ms |
| Fetcher, 500 partitions on 3 brokers | `fetchable` per broker wake | 41 us | 27 us |
| | scan cost of one poll that drained one partition (one broker woken instead of three) | 253 us (3 x fetchable + idle_timeout) | about 55 us |
| Fetcher, 2000 partitions on 3 brokers | B x (`fetchable` + `idle_timeout`) | 1017 us | 649 us (one broker: about 220 us) |
| Fetcher, 500 partitions on 1 broker | `fetchable` | 88.5 us | 88.0 us (no gain: one broker leads all) |

Reading the table:

- The macro numbers do not move: with one broker and few wakeups the scans were never a large share (profiled:
  `Dispatcher#schedule` ran 6 times in the 200k-record produce run, 470 times in the trickle run, about 3.5% of the
  wall time there). The gains are in the per-wakeup cost, which grows with the number of partitions and the wakeup
  rate, and matter for clusters with thousands of partitions or a high request rate.
- The Processor change is the big one: the dispatch loop scanned all partitions once per partition while saturated.
- Consumer scans only gain when more than one broker leads partitions; the single-broker case is unchanged.

## Decisions

| Item | Decision |
| --- | --- |
| Set of partitions with buffered data (Processor#pause_if_full) | kept: 275x at 500 partitions |
| Accumulator deadline heaps and leaderless set | kept: 500x per wakeup; macro flat |
| Partition states indexed by leader in `Positions` | kept: 35% per scan with 3 brokers; none with 1 |
| Wake only the brokers whose partitions a poll drained | kept: up to 5x fewer scans per poll with 3 brokers; the buffer limits still wake all |
| TTL eviction (producer queues, known topics, partition cache, consumer broker fibers) | kept regardless of speed (memory safety); see below |

## Eviction settings

- `Producer` `metadata_max_idle:` (default 300 seconds, Java `metadata.max.idle.ms`): a topic nothing was produced
  to for that long loses its metadata watch (the tracker stops renewing it), its cached partition list and its
  idle queues. Producing to it again works as for a new topic. The sequence numbers of an idempotent producer are
  kept for evicted partitions (two integers each) because the broker still expects the next one; they are forgotten
  when the producer id is reset.
- `Consumer` `connections_max_idle:` (default 600 seconds, Java `connections.max.idle.ms`): the fetch fiber and the
  Fetch connection of a broker that led none of the assigned partitions for that long are released; they are
  created again when the broker leads a partition.

## Not changed

- `Partitioner::Default` keeps a sticky partition and a cursor (two small values) per topic it ever saw.
- `Accumulator#drain` still walks all queues of the broker it drains.
