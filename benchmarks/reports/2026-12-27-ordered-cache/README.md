# Ordering independent cache writes

Use ordered batches for large cache fills when the caller can keep the
same key grouping on full replacements. Across two runs with 100,000
records, ordering all three passes reduced median bulk writes by 82%
and process CPU by 48%. Peak RSS rose by 23 MiB. Ordering only the
initial fill wrote 2.7 times as much data as input order overall.

## Results on a shared host

Each row shows medians across fresh processes. Bulk totals include
planning, insertion, an identical replacement and a changed replacement.
The last column reports the subsequent 1% edit separately. The smallest
fixture uses 1.72 MiB of mixed values. Larger fixtures use
256-byte values. All strategies used the same commit sizes, with up to
1,536 records per commit.

| Records | Order | Bulk writes MiB | CPU ms | Wall ms | Peak RSS MiB | Edit writes MiB |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 2,150 | Input | 8.75 | 156 | 430 | 38.9 | 0.23 |
| 2,150 | Fill only | 10.36 | 171 | 494 | 40.1 | 0.24 |
| 2,150 | All bulk passes | 8.63 | 156 | 619 | 40.2 | 0.23 |
| 10,000 | Input | 38.88 | 717 | 1,456 | 41.5 | 0.80 |
| 10,000 | Fill only | 82.68 | 1,477 | 3,409 | 69.4 | 0.80 |
| 10,000 | All bulk passes | 26.00 | 614 | 1,210 | 47.9 | 0.80 |
| 100,000 | Input | 1,972.15 | 19,462 | 87,646 | 91.6 | 35.14 |
| 100,000 | Fill only | 5,328.94 | 42,131 | 108,844 | 191.5 | 36.53 |
| 100,000 | All bulk passes | 349.25 | 10,060 | 35,023 | 114.2 | 24.12 |

There are ten runs per strategy at 2,150 records and two per strategy
at each larger size. The mixed workload showed little difference in CPU
or writes with consistent ordering. All samples are included, even a
365.5 ms CPU outlier on an unchanged commit in the first reverse run.
Planning that pass used 1.2 ms of CPU. The mixed workload needed only
two commits per pass (1,536 and 614 records).

For 100,000 records, grouping only the initial fill cut insert writes
from 1,810 MiB to 158 MiB. The following two passes in input order then
wrote 5,171 MiB combined. Even the pass with identical values updates
eviction ages. Consistent grouping lets each transaction revisit a
smaller range of the index. The test measures the resulting writes,
without attributing them to individual B-tree pages.

Wall time was sensitive to contention. At 100,000 records, the first
comparison took 28.5 s in input order and 44.2 s with all passes ordered.
The reverse comparison took 146.8 s and 25.9 s respectively. The input
order runs recorded 1.4 s and 36.6 s of aggregate runnable wait across
threads. Explicit flushes across the six large runs took 8 ms to 1.48 s.
Runnable wait can overlap across threads. Neither that count nor wall
time minus CPU isolates storage latency.

The standard suite also checks both sides of two batching limits. With
one root removal per record, 2,047 and 2,048 pairs fit in one commit,
while 2,049 require two. With 32-byte keys and 4 KiB values, 1,015 and
1,016 fit in 4 MiB, while 1,017 require two commits. Both planner modes
passed all twelve cases.

## Using the helper

Enable the `native` and `experimental` features. For independent records
whose publication order is flexible, the caller can submit each batch
through the existing cache API.

```rust
use casita::experimental::cache_population_batches;

for changes in cache_population_batches(entries, 1536, 4 * 1024 * 1024)? {
    repository.commit_cache(Vec::new(), changes).await?;
}
```

The example assumes unconditional replacement is acceptable. Each input
pairs a `MetadataRecord` with an optional old `RootName`. Each removal
stays with its set. Use a root check if a concurrent replacement should
block deletion, and handle conflicts before continuing. The planner
takes no snapshot. Keep changes requiring a common revision in one checked
commit. Each successful commit is independently visible and determines
eviction age. Failure cannot roll back earlier commits.

The helper validates the whole input, rejects duplicate keys or root
names, sorts by namespace and binary key, then yields one change vector
at a time. It keeps all entries in memory but moves the payloads. Reduce
the population size if the peak memory cost is too high. Sorting only
within an existing transaction has limited scope to help because Casita
already orders keys within each mutation.

## Method

The shared 16-thread Ryzen 7 7840S host used encrypted Btrfs with zstd.
One-minute load averages at the start of the comparison runs ranged
from 22 to 56. This is a contention measurement. The samples identify
the base commit `3cd9831a` with the changes in this PR applied.

One Rust 1.96.0 release executable uses fresh repositories and
deterministic binary keys. Each record has a potential old root to remove.
The first pass uses `cache`, `planned`, then `planned-all`. The next pass
reverses that sequence. These cases keep input order, order the initial
fill only, or order all three bulk phases. A separate edit changes every
hundredth record in input order. Each fixture checks snapshots, generation
advances, restart reads, full readback after edits, checkpoint and trim.
Planned batches also check strict key order across commits and that every
set has a root removal.

Bulk totals include validation and sorting plus the insert, identical
replacement and changed replacement commits. Timers exclude generating
the deterministic records, assembling individual change vectors, readback
and explicit flush. Peak RSS covers the whole process. Linux `write_bytes`
counts filesystem writes charged to the process during timed calls,
including automatic checkpoints. All runs keep the repository WAL, sync
and commit settings unchanged.

The 4 MiB planner budget counts stored key and value bytes. For the mixed
fixture it is divided by three to allow for simulated application
compression. The fixture volume was above 80% usage. Both sides simulated
recent maintenance using the private fixture cooldown so that eviction
could not invalidate readback. The comparison does not measure maintenance
under disk pressure.

## Reproduction

Use Linux with Python 3.12 and a scratch volume with several GiB free.
The [archived samples](raw.json.gz) include the per-process environment,
binary hash and raw timings, with the host name omitted. The same
summarizer accepts a new output directory. Set `TMPDIR` to select the
filesystem.

```bash
report=benchmarks/reports/2026-12-27-ordered-cache
test -e Cargo.lock || gzip -dc benchmarks/reports/2026-12-27-local-cache/Cargo.lock.gz > Cargo.lock
cargo build --release --locked --no-default-features --features native,experimental --example local_cache
export CASITA_BENCH_LOCAL_CACHE_RECENT_TRIM=1
work=$(mktemp -d)
bash "$report/run.sh" target/release/examples/local_cache "$work"
python3 "$report/summarize.py" "$work"
python3 "$report/summarize.py"
```
