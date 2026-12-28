# Loading ordered cache values on demand

The experimental loader is useful when callers know the stored lengths
and can produce the values cheaply in key order. For 100,000 records,
median peak RSS fell by **24 MiB with 256-byte values** and **102 MiB
with 1 KiB values**. It saved less than 1 MiB on the small mixed workload.

## Results

The baseline is the eager ordered planner (`planned-all`). The loader
(`lazy`) uses the same planner with a row number in place of each value.
Both versions produced identical commit boundaries in each comparison.

| Records | Value size | Loading | Initial RSS growth MiB | Peak RSS MiB | Peak heap MiB | CPU ms | Wall ms | Writes MiB |
| ---: | ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2,150 | Mixed | Eager | 2.30 | 38.66 | 5.98 | 109 | 184 | 8.86 |
| 2,150 | Mixed | On demand | 0.52 | 37.85 | 5.47 | 106 | 173 | 8.82 |
| 10,000 | 4 KiB | Eager | 41.93 | 94.67 | 58.82 | 1,662 | 2,747 | 213.81 |
| 10,000 | 4 KiB | On demand | 2.57 | 61.56 | 24.59 | 1,733 | 2,485 | 214.94 |
| 100,000 | 256 B | Eager | 53.47 | 104.99 | 58.63 | 5,568 | 7,219 | 311.31 |
| 100,000 | 256 B | On demand | 25.94 | 80.57 | 35.02 | 5,879 | 8,121 | 306.88 |
| 100,000 | 1 KiB | Eager | 126.65 | 185.77 | 136.53 | 8,583 | 11,558 | 754.22 |
| 100,000 | 1 KiB | On demand | 26.09 | 83.93 | 38.85 | 8,798 | 12,260 | 752.11 |

Except for heap, these are medians of six runs per strategy for the mixed
and 256-byte workloads and two for each other workload. One-minute load
averages ranged from 11 to 22 on the shared host. For 100,000 small
records, median CPU rose 5.6% and wall time rose 12.5%. CPU was higher
in three of six paired runs. These timings include generating the values.
A source requiring random disk reads could cost considerably more.

In a separate comparison against ordinary input order, median commit
writes for 100,000 records of 256 bytes fell from 2,287 MiB to 314 MiB
with on-demand ordered batches. This comparison used two runs per method
in opposite order and counts writes during the three bulk commit phases.

## Where the memory goes

The original planner peaked at 58.6 MiB of heap for 100,000 small records.
A control that sorted row numbers once and bypassed whole-input validation
peaked at 20.2 MiB. The loader retains duplicate checks and exact sizing.
It still needs all keys, root names and source handles. These accounted
for roughly 26 MiB of initial RSS growth at both 100,000-record sizes.

With 1 KiB values, the loader kept at most 1,536 values (1.5 MiB) in a
batch, compared with 97.7 MiB of values for the whole population. Both
paths made about 13.6 million malloc calls over the full fixture. The
savings come from shortening the time values stay live. The batch limit
excludes source storage, allocator overhead and database memory.

## Using the experimental loader

Enable `native` and `experimental`. Supply small handles such as row numbers
and the exact stored lengths of the values. In this example `rows` contains
the metadata for independent records and `read_value` reads one row from a
stable source. The loader runs synchronously on the calling thread.

```rust
use casita::experimental::{
    CachePopulationSource, MetadataError, cache_population_batches_with,
};

let sources = rows.into_iter().map(|row| CachePopulationSource {
    key: row.key,
    value_len: row.stored_length,
    old_root: row.old_root,
    source: row.index,
}).collect();
let batches = cache_population_batches_with(
    sources, 1536, 4 * 1024 * 1024,
    |_, index| -> Result<_, MetadataError> { read_value(index) },
)?;
for batch in batches {
    repository.commit_cache(Vec::new(), batch?).await?;
}
```

This example assumes unconditional replacement is appropriate. Add checks
and handle conflicts when another writer could repoint a root or change a
record. Each set and any associated root removal share a commit. Batches
remain independently visible and receive separate revisions and eviction
ages. The planner validates keys, root names and declared sizes before it
calls the loader. A failed load or wrong length ends iteration with an
error, discarding the incomplete batch. Prior commits remain visible.

Use the eager planner for already resident values. Holding a complete
payload map behind the loader can erase the savings. Keep the same key
grouping on subsequent full replacements, as shown in the
[ordered population comparison](../2026-12-27-ordered-cache/README.md).

## Method

The same release executable ran on Linux with 16 logical cores and encrypted
Btrfs with zstd. The source was `6ac4ce2e` with this change applied. The
two strategies used the same deterministic values, keys, root removals,
commit sizes, durability settings and repository API. Each trial used a
fresh process and repository. We alternated order across pairs. The
fixture volume exceeded 80% usage, so both sides used the private fixture
cooldown to isolate publication from disk-pressure maintenance.

The eager fixture builds all values before sorting. The on-demand fixture
sorts descriptors containing row numbers and generates the same bytes
during iteration. Both perform insertion, an identical replacement and a
changed replacement. The 1% edit uses the original order in both cases.
The fixtures check strict ordering, generation changes, snapshots, restart,
readback, flush and trim. The on-demand fixture also checks the loader call
count before iteration and after every batch. Additional runs cover
2,047 to 2,049 records with root removals and 1,015 to 1,017 records of
4 KiB around the change and byte limits.

Process CPU, wall time and Linux `write_bytes` cover the three bulk passes,
including input generation, planning, batch construction, verification of
order and commits. They exclude reads, the incremental edit and explicit
flush. Peak RSS covers the whole process. The initial RSS change measures
growth between starting the first input and obtaining the iterator. Each
peak heap value comes from a separate glibc `libmemusage` run. Those
instrumented runs are excluded from the timing comparisons.

## Reproduction

Use Linux with glibc, Python 3.12 and Rust 1.96.0. Select a scratch volume
with several GiB free using `TMPDIR`. The [raw archive](raw.json.gz)
omits host names. Run the summarizer without an argument to inspect it.

```bash
report=benchmarks/reports/2026-12-28-lazy-cache
test -e Cargo.lock || gzip -dc benchmarks/reports/2026-12-27-local-cache/Cargo.lock.gz > Cargo.lock
cargo build --release --locked --no-default-features --features native,experimental --example local_cache
export CASITA_BENCH_LOCAL_CACHE_RECENT_TRIM=1
work=$(mktemp -d)
bash "$report/run.sh" target/release/examples/local_cache "$work"
python3 "$report/summarize.py" "$work"
python3 "$report/summarize.py"
```

The archive also contains four preliminary allocation runs under
`original`. Run the following in a checkout of `6ac4ce2e` using the same
release build command and cooldown. This compares the original eager
planner with the benchmark's sorted row numbers, which skip validation
of the complete population. The latter is a diagnostic control.

```bash
python3 -m benchmarks.cli run local-cache --probe-binary target/release/examples/local_cache \
  --recent-trim --allocations --repetitions 1 \
  --case planned-all,10000,256,1536 --case sorted,10000,256,1536 \
  --case planned-all,100000,256,1536 --case sorted,100000,256,1536 \
  --output "$work/original.json"
```
