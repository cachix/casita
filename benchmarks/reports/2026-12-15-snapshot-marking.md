# Snapshot pin marking

Measurements refreshed on 2026-12-16 on top of `729209c9`.

## Scope

Collection scans records through the latest pinned generation. Every
later lookup batch in that pin pass skips all scanned keys, including
dependencies reached via closure pins, object resources or newer
descendants. Named-root marking, the scan itself and the later inventory
are separate passes. See the [named-root report](2026-12-16-collection-mark/README.md)
for the first commit’s measurements and the cost of small spill buffers.

With a snapshot pin, `MembershipCheck::BeforeLookup` checks every frontier.
An exclusive borrow of the set keeps membership results valid through
insertion. Only a successful lookup can add a key. Unpublished inputs stay
unmarked and consume no object budget. Adjacent repeats collapse before
the check. The write buffer handles other duplicates until it flushes.
If a batch could cross a flush, it keeps first occurrences in queue order
using at most one frontier of extra keys. Nonadjacent copies of a newer
key can still occur in a lookup batch that fits in the buffer.

Closure-only pins use `MembershipCheck::OnInsert`. Both traversals reject
a backend response with a different length from the request.

## Comparison with upstream

The `legacy` strategy runs the upstream traversal in the same optimized
executable as the candidate. Each process reopens its own Turso fixture
and measures a first traversal followed by warm iterations. Paired
processes run consecutively, in reverse order on even repetitions.
Times are the medians of process warm means, in milliseconds. Change
is the median of the paired percentage changes. Negative values mean
less time. Setup, audits and returned mark-set cleanup are excluded.

These snapshot fixtures have 8,192 parents with **distinct leaves**.
The scan column counts streamed records. The reads columns count the
keys requested after the scan. Only the last row uses a 256-key spill
buffer and one warm iteration. The others use 250,000 keys and three
warm iterations.

| Snapshot | Scan | Legacy reads | Current reads | Legacy ms | Current ms | Change | Faster pairs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Full | 16,384 | 8,192 | 0 | 50.70 | 30.84 | −39.1% | 8/8 |
| Partial | 8,192 | 16,384 | 8,192 | 63.45 | 43.99 | −30.8% | 8/8 |
| Mixed | 15,872 | 8,192 | 512 | 49.36 | 31.41 | −36.3% | 8/8 |
| Sparse | 2 | 16,384 | 16,382 | 52.85 | 52.95 | +0.5% | 4/8 |
| Forward | 8,192 | 8,192 | 8,192 | 37.84 | 38.22 | +0.8% | 0/8 |
| Mixed, spilled | 15,872 | 8,192 | 512 | 592.97 | 459.70 | −21.9% | 4/4 |

The mixed graph has 512 newer leaves followed by 7,680 scanned leaves.
Pin marking asked for two batches instead of 32. In the forward case all
leaves are new. Every lookup is still necessary and all eight pairs were
slightly slower. Filtering saves the most work when many keys are known.

### Other traversals on the same executable

The named-root and closure-only cases also use 8,192 parents. Shared
named roots use two warm iterations per process. Closure-only pins
use three. The `legacy` pin strategy runs the original unfiltered loop.

| Traversal | Memory keys | Legacy reads | Current reads | Legacy ms | Current ms | Change | Faster pairs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Named, shared | 250,000 | 16,384 | 8,193 | 49.10 | 33.78 | −31.2% | 6/6 |
| Named, shared | 256 | 16,384 | 8,193 | 363.69 | 344.74 | −4.8% | 6/6 |
| Pins, shared | 250,000 | 16,384 | 16,384 | 40.50 | 40.65 | +0.3% | 1/4 |
| Pins, distinct | 250,000 | 16,384 | 16,384 | 50.64 | 51.14 | +1.0% | 0/4 |
| Pins, chain | 250,000 | 8,193 | 8,193 | 134.17 | 135.75 | +1.8% | 1/4 |

Closure-only pins kept their read counts. All three medians were slightly
higher in this four-pair sample. For the control below, both labels run
the current pin traversal.

We also repeated the first commit’s 256-parent distinct-leaf test with
the final executable. With eight memory keys, preserving error order took
66 calls for 512 keys versus two for the upstream traversal. It took 8.6%
longer and lost all eight pairs. With 255, 256 and 257 memory keys, the
current traversal made four, four and two calls respectively. The paired
changes were −0.8%, −1.5% and −0.5%. Small limits can increase latency
on backends with high per-call costs.

## Experimental comparisons

The following strategies exist only in the benchmark and test module.
They help isolate which dependencies must be checked. Only `legacy`
represents the upstream algorithm.

- `adaptive` checks the initial queue of scan dependencies until two
  consecutive batches find no marked keys.
- `prefix` checks that entire initial queue. It misses subsequent closure
  roots, resources and descendants that lead back into the scan.
- `recheck` checks every frontier and repeats the membership check on
  insertion. It also leaves adjacent duplicates in the request.

### The two-batch fallback

In the mixed fixture, parents with newer leaves are committed first so
Turso queues their dependencies before the scanned leaves. At 513 parents,
the first scanned leaf follows 512 consecutive misses. The adaptive
strategy reads it again. The same pattern at 8,192 parents would cause
7,680 unnecessary lookups. At both memory limits, the smoke-sized runs
gave these exact counts.

| Parents | New leaves | Adaptive reads | Current reads |
|---:|---:|---:|---:|
| 511 | 510 | 510 | 510 |
| 512 | 511 | 511 | 511 |
| 513 | 512 | 513 | 512 |

### Why keep filtering after the scan queue

The following comparisons use 8,192 parents, 250,000 memory keys and
three warm iterations. The first two rows have distinct leaves. The
other four share a leaf.

| Baseline | Mode | Baseline reads | Current reads | Baseline ms | Current ms | Change | Faster pairs |
|---|---|---:|---:|---:|---:|---:|---:|
| Adaptive | Forward | 8,192 | 8,192 | 37.85 | 38.02 | +0.2% | 5/12 |
| Identical code | Pins | 16,384 | 16,384 | 51.01 | 51.03 | +0.1% | 5/12 |
| Prefix | Partial | 12,288 | 4,096 | 40.68 | 23.15 | −43.0% | 4/4 |
| Prefix | Forward | 256 | 1 | 15.71 | 14.99 | −4.6% | 4/4 |
| Recheck | Partial | 4,096 | 4,096 | 24.11 | 23.23 | −3.2% | 4/4 |
| Recheck | Forward | 256 | 1 | 15.73 | 15.01 | −4.6% | 4/4 |

On the partial graph, filtering later closure work removes 8,192 reads
relative to the prefix strategy. With a shared newer leaf, collapsing
adjacent duplicates requests it once. With all distinct newer leaves
there are no reads to save.

### Spill offsets

A prototype repeated individual membership checks after a mid-batch
flush. With 8,191 parents and 256 memory keys, the first new leaf
filled the buffer. At 8,192 parents it started empty. The current code
keeps first occurrences in a bounded batch when a flush could happen.
Here are the distinct forward cases with one warm iteration per process.
Both strategies requested exactly one record per parent.

| Parents | Adaptive ms | Current ms | Change | Faster pairs |
|---:|---:|---:|---:|---:|
| 8,064 | 451.23 | 362.42 | −19.9% | 4/4 |
| 8,191 | 464.18 | 367.95 | −20.9% | 4/4 |
| 8,192 | 465.16 | 370.09 | −20.4% | 4/4 |
| 8,193 | 468.97 | 372.12 | −20.6% | 4/4 |

## Reproduction

All measurements here use the code after the `MembershipCheck` refactor,
the shared batch-length guard, the differential coverage enum and batch
call instrumentation. They supersede the earlier pre-rebase timings.
The [paired samples](2026-12-16-collection-mark/snapshot.csv) include process
order, key and batch counts, and warm totals for each side. Divide the
totals by the recorded iteration count for the process means.

We ran each group in sequence on CPU 24 of a shared AMD EPYC 9454P host
with Linux 6.18.42, ZFS, rustc 1.96.0 and Turso 0.9.0-pre.9. Other work
on the host can affect small differences. Revision metadata was supplied
separately for the exported source. The aggregate SHA-256 below identifies
the input files independently of commit descriptions and report edits.

| Input | SHA-256 |
|---|---|
| [Cargo.lock](2026-12-16-collection-mark/Cargo.lock.gz), decompressed | `f502c5beac0845e47084920e219c86823cf385e57df59ca531647a9244327bda` |
| Manifests, traversal, probe and harness | `50a5bbe4289be601eeb76cfa0f2308ed27ef6e605a5c0bc8073c5b5a2ab8b892` |
| Release test executable | `1ec480ec1f466059f0e4b2cfa62b4828c91d674ca71724d078b14c752484f5ec` |

Run from the snapshot commit in a fresh checkout. The smoke suite
completed 614 processes and captured 1,228 first and warm samples.
All 1,216 samples shared with the reviewed revision had identical scan
and read counts. The other 12 cover the added named-root memory limits.
The exhaustive differential test passed on both revisions.

```sh
gzip -dc benchmarks/reports/2026-12-16-collection-mark/Cargo.lock.gz > Cargo.lock
sha256sum Cargo.toml Cargo.lock crates/casita/Cargo.toml \
  crates/casita/src/spill.rs crates/casita/src/repository/collection.rs \
  crates/casita/src/repository/collection_mark_tests.rs \
  benchmarks/manifest.json benchmarks/all.py benchmarks/suites/collection_mark.py | sha256sum
cargo test --locked --release --features cli --lib --no-run --message-format=json
cargo test --locked --release --features cli --lib \
  repository::collection_mark_tests::mark_traversals_match_the_previous_traversals_exhaustively \
  -- --exact --ignored
benchmark all --suites collection-mark --profile smoke --repetitions 1 --output /tmp/mark-smoke
taskset -c 24 benchmark run collection-mark --mode named --shape shared \
  --parents 8192 --memory-limits 256,250000 --iterations 2 --repetitions 6 \
  --output /tmp/shared.json
taskset -c 24 benchmark run collection-mark --shape distinct --parents 8192 \
  --memory-limits 250000 --mode snapshot-full --mode snapshot-partial \
  --mode snapshot-mixed --mode snapshot-forward --mode snapshot-sparse \
  --repetitions 8 --output /tmp/upstream.json
taskset -c 24 benchmark run collection-mark --shape distinct --parents 8192 \
  --memory-limits 256 --mode snapshot-mixed --iterations 1 --repetitions 4 \
  --output /tmp/mixedspill.json
taskset -c 24 benchmark run collection-mark --mode pins --parents 8192 \
  --memory-limits 250000 --repetitions 4 --output /tmp/pins.json
taskset -c 24 benchmark run collection-mark --baseline adaptive \
  --shape distinct --parents 8192 --memory-limits 250000 --mode snapshot-forward \
  --mode pins --repetitions 12 --output /tmp/adaptive.json
taskset -c 24 benchmark run collection-mark --baseline adaptive \
  --shape distinct --parents 8064,8191,8192,8193 --memory-limits 256 \
  --iterations 1 --mode snapshot-forward --repetitions 4 --output /tmp/offsets.json
taskset -c 24 benchmark run collection-mark --baseline adaptive \
  --shape distinct --parents 511,512,513 --mode snapshot-mixed \
  --profile smoke --repetitions 1 --output /tmp/edge.json
taskset -c 24 benchmark run collection-mark --baseline prefix --shape shared \
  --parents 8192 --memory-limits 250000 --mode snapshot-partial \
  --mode snapshot-forward --repetitions 4 --output /tmp/prefix.json
taskset -c 24 benchmark run collection-mark --baseline recheck \
  --shape shared --parents 8192 --memory-limits 250000 --mode snapshot-partial \
  --mode snapshot-forward --repetitions 4 --output /tmp/recheck.json
taskset -c 24 benchmark run collection-mark --mode named --shape distinct \
  --parents 256 --memory-limits 8,255,256,257 --iterations 2 --repetitions 8 \
  --output /tmp/buffers.json
```
