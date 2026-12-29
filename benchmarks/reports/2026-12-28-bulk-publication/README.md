# Bulk closure verification and durable publication

For 400 directories over 400 distinct published files, snapshot lookups took
92% of verification time in the original local implementation. A spillable
proof set already avoided rechecking shared subtrees. Each walk still requested
witnesses, child presence and file size independently. Sharing bounded pages
of records and witness flags reduced snapshot calls from 2,000 to 14. Both
runs checked 400 formats, read 25,890 payload bytes and submitted 400 witnesses.

These are historical release measurements from 27 and 28 December 2026 on a
shared Linux host. The investigation used a working tree based on `44cfd5c5`
with existing changes, before porting the implementation to `a2cf5160`.
Use the current [benchmark commands](../../README.md#bulk-closure-publication)
to compare variants in one build. The numbers below describe individual
steps in the investigation. The gains do not add together.

## Closure verification

Median of three alternating pairs with Turso and local payloads on tmpfs.
Times are milliseconds. Timers overlap. Lock hold covers acquisition through
the final commit result. CPU is process time during publication. Peak RSS
includes setup, audit and flush. Metadata counts refer to snapshot calls,
which can execute multiple SQL statements. Bytes count logical payload reads.

| 400 envelopes | Per root | Shared pages |
| --- | ---: | ---: |
| Publication wall | 607.05 | 108.77 |
| Process CPU | 195.27 | 57.26 |
| Lock held | 599.67 | 101.39 |
| Closure verification | 548.31 | 69.91 |
| Snapshot lookups | 503.53 | 19.89 |
| Validation calls / keys | 800 / 800 | 7 / 400 |
| Record batches / keys | 800 / 800 | 7 / 400 |
| File size point lookups | 400 | 0 |
| Queue / visited set | 4.51 / 1.93 | 3.79 / 1.77 |
| Proof lookup / update | 2.13 / 2.42 | 1.58 / 1.71 |
| Payload preparation | 4.28 | 2.43 |
| State commit | 26.03 | 19.81 |
| Peak RSS in MiB | 32.96 | 33.02 |

### Reproducing the lookup counts

The current `--compare-per-root` control turns off shared read-ahead while
retaining subsequent improvements to both paths. Both skip a separate
witness lookup when every record in a frontier proves its own completeness.
Turso still checks each stored witness flag in the record batch query.
The control therefore makes 1,600 calls for this fixture, down from the
original 2,000. The shared path still makes 14.

```sh
benchmark run bulk-closure --backend local --case cold-distinct-verified \
  --roots 400 --compare-per-root --repetitions 3 --output /tmp/closure-400.json
```

A debug run after the port confirmed 800 record batches, 400 point reads
and 400 witness lookups for the control. The shared path made seven record
batches and seven witness lookups. Each variant submitted 400 witnesses,
checked 400 formats and read 25,890 bytes. The release timings in this
report predate that check.

### Other workloads

On the host filesystem, median publication fell from 689.8 to 306.3 ms.
Payload preparation then took 116.0 ms and state commit took 46.1 ms.
In memory, publication fell from 59.2 to 45.0 ms. With four concurrent
writers publishing 128 envelopes each alongside a reader and GC, local wall
time fell from 989 to 179 ms and total lock wait from 1,655 to 290 ms.
The memory backend took 101 and 110 ms respectively.

The synthetic build graph has 409 input trees, 409 envelopes, 202 manifests
and 202 named bindings. With groups of 16, local wall time fell from 4,099
to 3,299 ms and snapshot calls from 3,236 to 270. With up to 512 envelopes
per publication, the corresponding changes were 3,539 to 2,962 ms and 3,236
to 234 calls. The 202 name expectations were still checked individually.

Pages hold at most 256 records across four levels and start with at most
64 roots. Smaller spill budgets shrink the pages. A singleton uses the
original path. Each walk retains its own visit order, limits and failure
reporting. Prefetch can encounter a backend error earlier. Only verified
walks establish proofs. An already verified child cannot prove its parent's
size declaration. The internal filesystem construction proof does not cover
arbitrary staged envelopes or linked manifests. There is no new trust flag.

Moving verification outside the lock failed a correctness check once.
One writer reported a missing staged payload and only three writers committed.
The cause was not established. In 24 more pairs the failure did not recur,
but wall time was almost unchanged at 173.0 versus 173.3 ms and summed
verification time rose from 89 to 268 ms. Keep verification under the lock.

## Wide directories

Two parents and 254 children fill one page. At 255 shared files, individual
size lookups took 41.0 ms of 56.4 ms verification. Reading consecutive file
records in batches, reusing partial pages and skipping redundant witness
reads reduced verification to 7.6 ms. Both parents were still checked and
the verifier read 29,376 bytes. A queue shortcut lost most of its apparent
CPU advantage with per-step timers disabled. The original queues remain.

## Durable publication

On Btrfs, reusing a successful marker write under the same pins and preparing
the hidden catalog root concurrently reduced marker writes in a 16-commit
session from 16 to one. The local helper performed 17 file and 65 directory
syncs, down from 32 and 80. All 16 root and state commits completed. In 20
alternating pairs median paired wall time fell 9.0%.

At 16,385 bytes, the first Bao outboard adds a pack and an index. Overlapping
independent local writes reduced median paired publication time by 30.0% on
cold repositories and 27.0% on populated repositories. The catalog root
becomes visible only after its dependencies are durable.

## Bao index updates

* At 129 entries a full split produces 17 nodes. Sharing ancestor syncs
  improved cold index flush time by 16.4% across 14 pairs. Publication
  improved only 1.8%.
* Replacing 128 of 129 files now reads 17 authenticated nodes instead of
  273 and writes the same 17. Across 14 Btrfs pairs median paired CPU fell
  29.7%, wall time 9.2% and lock hold 10.5%.
* At 4,096 entries with 64 half-empty packs, bounded inventory and combining
  survivors reduced replacement writes from 64 to one. In ten pairs,
  wall time fell 57.5% and CPU fell 39.4%. Reading sibling nodes together
  also cut planning time at 129 entries by 52.1%, with a 1.0% wall gain.
* Grouping directory syncs for large batches reduced index directory syncs
  from 265 to 161 for the 64-pack case. Wall time fell 12.6% and CPU rose
  7.2%. Peak RSS rose from 15.25 to 15.51 MiB.

## Concurrent writers

Large Btrfs batches with at least 128 files can issue 32 file writes each
while retaining 16 directory workers. Unrestricted expansion exhausted file
descriptors under contention. With a shared file budget, all 45 constrained
runs passed, including soft limits 63, 64 and 65. At a limit of 96, four
128-file batches peaked at 73 sampled descriptors. Other activity can still
exhaust the process limit. Blocking writes keep their permits on cancellation.

Against 16 workers per batch, median paired compaction wall time fell 15.4%
for one writer and 10.3% for four writers across six pairs each. The two
four-writer wall medians were almost equal at 2.08 seconds. Observed p95
rose from 2.70 to 3.45 seconds. Repeat on dedicated storage before drawing
a tail latency conclusion.
