# Small cache refreshes and checkpoint stalls

Use the existing batched SQL for small cache sets. Keep Turso's default
checkpoint limit of 1,000 frames. A larger limit helped under added I/O
pressure but increased the WAL footprint and moved work to flush. The
longest traced stall was a **6.02 s WAL sync** in a commit with no
database checkpoint.

## Small writes

Each cell gives baseline / candidate medians in milliseconds per pass of
2,150 mixed records, with up to 22 records per commit. The first ten
alternating pairs ran at one-minute load 46.5 to 52.5, the next ten at
25.1 to 26.9. Ten more ran at 8.5 to 9.5. Four pairs with an additional
sync writer ran at 44.0 to 49.4. All groups shared the filesystem.

| Run | Values | Process CPU | Wall | Commit p95 | Commit p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| Initial | Same | 261 / 242 | 1595 / 1455 | 27.2 / 26.5 | 50.5 / 47.9 |
| Initial | Changed | 430 / 395 | 2024 / 1708 | 34.3 / 36.7 | 86.8 / 79.1 |
| Repeat | Same | 248 / 219 | 954 / 1008 | 18.2 / 17.2 | 30.4 / 41.0 |
| Repeat | Changed | 403 / 375 | 1344 / 1118 | 23.3 / 21.7 | 56.8 / 62.5 |
| Lower CPU load | Same | 170 / 160 | 546 / 533 | 8.0 / 10.7 | 15.0 / 16.3 |
| Lower CPU load | Changed | 274 / 262 | 638 / 630 | 11.5 / 11.9 | 26.1 / 26.4 |
| Added pressure | Same | 279 / 236 | 1535 / 1636 | 29.3 / 28.8 | 45.4 / 50.3 |
| Added pressure | Changed | 405 / 381 | 2051 / 1777 | 34.7 / 38.0 | 91.7 / 81.9 |

The two passes including their final flushes took 3,560 / 3,294 ms
initially, 2,373 / 2,248 ms in the repeat and 1,209 / 1,186 ms at lower
CPU load. Each lower-load pass used less CPU in nine pairs and less
wall time in seven. The p95 and p99 rose for both passes in that group.
Two instrumented pairs counted 706,647 / 374,045
allocation calls and 223 / 153 MB allocated across the entire process.
Median peak RSS in the initial uninstrumented group was 34.7 / 34.5 MiB.
The WAL peaks and sync counts matched in the two traced pairs. A
5,253 ms baseline commit spent 5,233 ms in a single WAL sync. Two
candidate commits also took over 2.8 seconds in a single WAL sync.

For the evaluator fixture only the final 22-record edit changes paths.
Median edit CPU was 4.32 / 3.94 ms in six pairs and 4.13 / 4.18 ms in
ten more. At lower CPU load it was 2.67 / 2.60 ms. The initial 1,536
and 614-record commits still took two WAL
syncs. Bulk costs varied even on the unchanged code path. In the repeat,
CPU for initial publication was 47.6 / 48.5 ms, identical replacements
33.4 / 41.2 ms and changed replacements 45.8 / 48.3 ms. No end-to-end
evaluator speedup is established. Two pairs per boundary width are
diagnostic only. With two processes, every conditional race had one
winner. Across 128 disjoint commits per build, p50 / p95 / p99 went
from 12.6 / 29.6 / 112.2 ms to 11.5 / 29.3 / 72.2 ms.

## Checkpoint experiment

The `checkpoint*` groups compare the same small-write optimization at
1,000 and 2,000 frames. The higher limit was used only in an experimental
build. Six pairs ran at load 24.6 to 27.5. In two separate traced pairs,
the number of automatic checkpoints during unchanged refreshes fell from
one to zero and during changed refreshes from three to one. The changed
pass went from 105 WAL syncs and three database syncs to 101 and one.
The peak sampled WAL grew from 4.07 to 7.93 MiB. The longest commit
in those traces took 6,028 ms including 6,024 ms in one WAL sync. Another
took 4,053 ms during a checkpoint, with 67 ms in a database sync and
3,790 ms in a sync the trace classified as other. These times include
descheduling.

| Workload at 1,000 / 2,000 frames | Replacement and flush wall ms | Written MiB | Final flush ms |
| --- | ---: | ---: | ---: |
| Small refreshes | 2383 / 2460 | 45.66 / 41.12 | 31.7 / 35.5 |
| Small refreshes under added pressure | 4096 / 3296 | 45.95 / 41.10 | 43.5 / 79.7 |
| Evaluator fixture | 244 / 262 | 8.02 / 6.03 | 29.5 / 52.7 |

The totals include both replacement passes, any edit and their explicit
flushes. The last column isolates the last flush. The four added-pressure
pairs show why a larger limit is tempting. Changed commit p99 dropped
from 126 to 71 ms. But the longer flush, larger WAL and mixed overall
times argue against a global default change. In two pairs with a reader
held through 10,000 inserts, both limits allowed the WAL to grow to
38.93 MiB. The checkpoint threshold cannot bound space while a reader
pins old state.

## Dirty page spill

The direct SQL control found a separate jump before commit. At 1,901
database pages the transaction wrote 1,901 WAL frames. At 1,902 it
spilled 1,024 frames before commit and wrote 2,926 frames total. That
crosses a 2,000-frame checkpoint limit early. At 1,999 pages, reserving
4,096 cache pages in the private control reduced the frame count from
3,023 to 1,999. With that spill isolated, automatic checkpoints started
at 2,001 frames. The default limit triggered at 1,001 frames. The
repository keeps the engine's existing page cache size. The fixture
stores one 3,000-byte value per leaf page.

## What changed

For a cache batch containing only sets and optional root removals,
Casita already grouped rows into statements of up to 32. It previously
sent batches below 32 through the general mutation path. A 22-record
refresh with empty root indexes issued 93 statements, including the
transaction and state operations. The existing grouped path uses 12.
It checks both root indexes in the write transaction, then binds the
sorted policies and values in groups of 16, 4 and 2. That works out to
9,090 versus 1,172 SQL executions across 97 batches of 22 and a final 16,
derived from the code. Nonempty root indexes still use point deletes.
The writer checks conditions and advances the revision and generation
as before. Each cache set refreshes eviction age, including equal values.

The old SQL also avoided physical rewrites of identical payloads.
Turso 0.9.0-pre.9 checks for equal record bytes in its UPDATE instruction
(`OpInsertSubState::NoopCheck`). The single-record WAL and eviction test
passed on both builds. The savings come from doing less work to submit
the mutation. The grouped path avoids expanding a second set of policy
entries into the mutation map and executing individual SQL for every row.

## Method and reproduction

The synthetic refresh fixture seeds a fresh repository in two commits of
1,536 and 614 records. It uses 32-byte binary keys and 1,800,832 bytes of
mixed values. Both replacement passes touch every key. Each pass starts
with a truncated WAL and ends with a separate timed flush. The evaluator
fixture uses just one 22-record edit, after restart and bulk replacements.
Inputs, full readback and generation checks are outside the write timers.

Runs used release builds on a shared 16-thread Ryzen 7 7840S with
encrypted Btrfs and zstd compression. Both writers use multiprocess WAL,
FULL synchronous commits and the same dependency lock. The private
fixture models a recent cache trim because disk usage exceeded 80%.
Each repetition alternates which build runs first. Reported totals are
medians across processes. Commit percentiles pool individual calls by
case and variant. Queue delay sums runnable time across threads and can
overlap a syscall. Kernel write accounting includes other activity
charged to the process. WAL sizes are sampled file lengths, which can
include reused space. Tracing and glibc allocation instrumentation run
separately. The added pressure case syncs a private 1 MiB file in a loop.

[Raw samples](raw.json.gz) include 234 runs with artifact hashes, load,
operation times and sync traces for the instrumented groups. The host
name is omitted. The harness records the
Rust version on its PATH, which was 1.97.1 during the initial runs. The
release binaries were built with Rust 1.96.0. The SQL spill cases were
added after the paired builds and run separately. Use Python 3.12, glibc,
Linux strace and a TMPDIR on the filesystem of interest. From this checkout,
prepare three disposable builds with matching benchmark sources. Only
the third build changes the automatic checkpoint limit.

```bash
set -euo pipefail
report=benchmarks/reports/2026-12-29-cache-refresh
base=4d2af27ed0ad9c1de26e87152e060ff964976f45
work=$(mktemp -d)
for variant in base current double; do
  tree="$work/$variant"
  mkdir "$tree"
  git archive "$base" Cargo.toml crates README.md docs/src/content | tar -xf - -C "$tree"
  cp -R crates/casita/examples/local_cache "$tree/crates/casita/examples/"
  if [[ "$variant" != base ]]; then
    cp crates/casita/src/metadata/sqlite/batches.rs "$tree/crates/casita/src/metadata/sqlite/"
  fi
  if [[ "$variant" == double ]]; then
    sed -i 's/PRAGMA synchronous = FULL;/PRAGMA synchronous = FULL; PRAGMA wal_autocheckpoint = 2000;/g' \
        "$tree/crates/casita/src/sqlite.rs"
  fi
  gzip -dc benchmarks/reports/2026-12-27-local-cache/Cargo.lock.gz >"$tree/Cargo.lock"
  (cd "$tree" && cargo build --locked --release --no-default-features \
      --features native,experimental --example local_cache --target-dir "$tree/target")
done
bin=target/release/examples/local_cache
bash "$report/run.sh" "$work/base/$bin" "$work/current/$bin" "$work/results" "$work/double/$bin"
python3 "$report/summarize.py" "$work/results"
CASITA_BENCH_LOCAL_CACHE_RECENT_TRIM=1 python3 -m benchmarks.cli all \
    --suites local-cache --bin-dir "$work/current/target/release/examples" \
    --profile smoke --repetitions 1 --output "$work/smoke"
```
