# Performance notes

Measurements behind the hot-path changes of I-M6, I-M7 and I-M8 (docs/dev/RECOMMENDATIONS.md). The I-M6 numbers come
first, the encode and decode numbers (I-M7, I-M8) start at "Encode and decode". Machine: one Mac, Ruby 3.4.7, one local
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

## Encode and decode (I-M7, I-M8)

Same machine and rule as above, run on a quiet machine (nothing else running, the unit suite not running).
"Before" is the commit this work started from; "after" is the last commit of the branch. A micro number is the
median of 7 rounds of many calls; a macro number is the median of 5 runs of `COUNT=200000 SIZE=n
bundle exec ruby examples/07_benchmark.rb` (3 partitions, idempotent producer, no compression).

How to reproduce the micro numbers (no broker needed): `bundle exec ruby examples/08_codec_benchmark.rb`, and with
`ASYNC_KAFKA_PURE_CRC32C=1` to compare the pure-Ruby CRC with a native one. The native numbers below were taken
with `digest-crc` 0.7.0 installed into a throw-away `GEM_HOME` (it is not a dependency of this gem and not in the
Gemfile); the extension is a plain table loop in C.

**The first finding: the CRC-32C is most of the cost.** The pure-Ruby CRC takes 2.07 ms of the 3.35 ms it takes to
build a batch of 500 records of 100 bytes, and 17.9 ms of the 19.2 ms for 500 records of 1 KB (62% and 93%). The
copies listed in I-M7 together cost about 1.3 ms per batch of 500, whatever the record size. That is why the macro
numbers only move a lot with a native CRC.

| Item | Measure | Before | After (pure CRC) | After (native CRC) |
| --- | --- | --- | --- | --- |
| Macro, 100 B records (median of 5) | produce rec/s | 74906 | 86006 (+15%) | 119728 (+60%) |
| | consume rec/s | 105263 | 111810 (+6%) | 186358 (+77%) |
| Macro, 1000 B records (median of 5) | produce rec/s | 21413 | 22414 (+5%) | 93946 (4.4x) |
| | consume rec/s | 21575 | 22055 (+2%) | 91117 (4.2x) |
| `RecordBatch.build`, 500 x 100 B | per batch | 3353 us | 2940 us | 894 us |
| `RecordBatch.build`, 500 x 1 KB | per batch | 19237 us | 18658 us | 2087 us |
| same without the CRC (CRC stubbed out), 500 x 100 B | per batch | 1385 us | 750 us (-46%) | |
| same without the CRC, 500 x 1 KB | per batch | 1544 us | 785 us (-49%) | |
| `RecordBatch.build` from Hashes, 500 x 100 B | per batch | 3746 us | 3187 us | 1216 us |
| `RecordBatch.decode`, 500 x 100 B | per batch | 3622 us | 3632 us | 1647 us |
| `RecordBatch.decode`, 500 x 1 KB | per batch | 19336 us | 19714 us | 2886 us |
| CRC-32C of 508 KB | per call | 17910 us | 17967 us | 1248 us (14x) |
| `FetchParser.parse`, 4 x 500 x 100 B, CRC stubbed out | per record | 5.0-5.5 us | 4.4-4.6 us (-12%) | |
| `FetchParser.parse`, 4 x 500 x 1 KB, with CRC | per record | 42.5 us | 41.2 us | 7.2 us |

The macro runs are on one local broker, so the consume side includes the broker and the loopback; the 1 KB runs are
limited by the pure-Ruby CRC on both sides, which is why they jump with a native CRC.

### Decisions per sub-item

| Item | Measurement | Decision |
| --- | --- | --- |
| `Encoder` fixed-width ints with `pack(..., buffer:)` | 1000 x (int8, int16, int32, int64): 588 us before, 565-601 us after | reverted: no gain (the time is the method call and the range check, not the String) |
| `write_varint` without a String per byte | 1000 small varints 186 -> 158 us (-15%); 1000 mixed varint and varlong 795 -> 560 us (-30%) | kept (the one-byte case is the same loop: the `Integer#<<` is what removed the cost) |
| `Encoder#raw` without the `ascii_only?` check (`String#append_as_bytes`, Ruby 3.4+; older Rubies keep the check) | 1000 x 100 B: binary 94 -> 67 us, UTF-8 non-ASCII 123 -> 62 us, fresh ASCII 184 -> 139 us | kept |
| `RecordBatch.build` in one buffer, length and CRC patched afterwards, records not re-wrapped | CRC stubbed out, 500 x 100 B: 1385 -> 1230 us (-11%) with the Encoder-per-record kept | kept, but only worth it together with the next row |
| record length from the field sizes, bytes written straight into the batch buffer (no Encoder and `to_s` per record) | 1230 -> 750 us (-46% overall) | kept |
| `io.write(prefix, header, body)` instead of `frame(header + body)` | write of a 1 MB request to a socket 925 -> 800 us (-13%); 100 KB 111 -> 90 us; 1 KB unchanged | kept (the socket copy dominates) |
| `Framing.frame` without the `.b` | 1 MB: 14.8 us before, 15.3 us after | reverted: `.b` of a binary String shares its buffer (copy on write), so the claim "always copies" in I-M7 is wrong; the real copies are the `<<` and the `header + body` concatenation, now avoided by the row above |
| Native CRC-32C detection | 508 KB: 17.9 ms -> 1.25 ms | kept (optional, see below) |
| `decode_records` with a record factory (`FetchParser` builds `ConsumerRecord` directly) | 5.0-5.5 -> 4.4-4.6 us per record with the CRC stubbed out (-12%) | kept |
| `Decoder#uvarint` / `#varint` one-byte fast path | decode 500 x 100 B with one header per record 3.9 -> 3.3 us per record (-15%); without headers 2.9 vs 3.0 us (no difference) | kept (the header case is real, the rest is within noise) |
| Copy the last header value of a batch | see "Retained slices" | kept (no cost, fixes a real retention) |

### Native CRC-32C

`CRC32C` now tries `require "digest/crc32c"` (the `digest-crc` gem) once when it loads, inside a rescue of
`LoadError`. It is used only when it answers the check value of "123456789" correctly and its C extension did load
(without the extension `digest-crc` runs a Ruby loop that is slower than the built-in one). There is no gemspec
dependency; an application opts in with `gem "digest-crc"` in its own Gemfile. `ASYNC_KAFKA_PURE_CRC32C=1` keeps pure
Ruby, and `CRC32C.implementation=` still accepts any callable. `CRC32C.implementation_name` returns `:native`,
`:custom` or `:pure`. The `crc32c` gem that the recommendation hints at could not be found on rubygems.org when this
was written, so only `digest-crc` is probed. An incremental call with a non-zero starting `crc` goes through the pure
code (the hot path, a whole batch, never passes one).

### Retained slices

The recommendation worried that a small value an application keeps would pin a whole fetch response, because a
slice of a big String shares its parent. Measured on Ruby 3.4.7: that is true only for a slice that runs to the
*end* of its parent. 200 slices of 100 bytes from the middle of 1 MB Strings, kept after the Strings were dropped,
hold 31 KB (they are copied); the same slices taken from the tail hold 195 MB. In the decoder only one value can be a
tail slice: the last header value of the last record of a batch (a value or key is always followed by at least the
header count byte). Keeping that one value from each of 50 fetch responses of 264 KB held 13.2 MB before and holds
14 KB now: `decode_records` copies exactly that value (`String.new(v, capacity:)`, a plain `dup` stays shared). The
cost is one copy of one small String per batch. Nothing else is copied.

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

- Record decoding itself (about 3 us per record without headers) is still bound by Ruby object creation: a `Record`
  or `ConsumerRecord` costs 0.6-1.1 us and each varint read 0.1 us.
- `Partitioner::Default` keeps a sticky partition and a cursor (two small values) per topic it ever saw.
- `Accumulator#drain` still walks all queues of the broker it drains.
