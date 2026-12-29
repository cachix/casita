# Reducing CPU for local Turso reads

On 2,150 mixed records, requests for 64 keys at a time used **14% to
30% less process CPU for misses in a populated repository** across three
sets of alternating runs without added sync pressure. Half hits saved
6% to 15%. Populated misses saved 0.47 to 2.16 ms per 2,150-key pass.
The effect on warm hits varied with load. The change requires no
migration or tuning.

## Repository measurements

Each cell gives baseline / candidate medians for the whole 2,150-key
pass, with 34 calls per pass. The last column counts pairs in which the
candidate used less CPU. The 16-thread host had other work running.
One-minute load ranged from 18.4 to 20.9 during the initial ten pairs
and 13.6 to 15.8 during the follow-up twenty. A third set of ten pairs
ran when load dropped to 4.0 to 4.1. Low CPU load still allows
filesystem contention.

| Group | Read pattern | CPU ms | Wall ms | Lower CPU |
| --- | --- | ---: | ---: | ---: |
| Initial | Empty store | 4.09 / 2.74 | 4.04 / 2.66 | 8/10 |
| Initial | Populated misses | 6.88 / 5.76 | 6.79 / 5.83 | 7/10 |
| Initial | Half hits | 9.66 / 8.89 | 9.90 / 8.75 | 8/10 |
| Initial | Warm hits | 12.13 / 11.47 | 11.99 / 11.32 | 6/10 |
| Follow-up | Empty store | 4.19 / 3.18 | 4.16 / 3.18 | 19/20 |
| Follow-up | Populated misses | 7.29 / 5.13 | 7.29 / 5.09 | 20/20 |
| Follow-up | Half hits | 9.80 / 8.31 | 10.18 / 8.23 | 18/20 |
| Follow-up | Warm hits | 12.15 / 10.67 | 12.29 / 10.78 | 17/20 |
| Follow-up | Retained snapshot hits | 10.26 / 9.72 | 10.52 / 9.62 | 12/20 |
| Low CPU load | Empty store | 2.72 / 2.18 | 2.72 / 2.17 | 10/10 |
| Low CPU load | Populated misses | 3.26 / 2.80 | 3.22 / 2.79 | 8/10 |
| Low CPU load | Half hits | 4.24 / 3.99 | 4.25 / 3.99 | 7/10 |
| Low CPU load | Warm hits | 5.87 / 5.49 | 5.80 / 5.36 | 5/10 |
| Added sync pressure | Empty store | 4.08 / 3.11 | 4.09 / 3.05 | 4/4 |
| Added sync pressure | Populated misses | 5.66 / 5.43 | 5.64 / 5.35 | 2/4 |
| Added sync pressure | Half hits | 8.26 / 7.91 | 8.18 / 7.81 | 2/4 |
| Added sync pressure | Warm hits | 10.36 / 10.99 | 10.27 / 10.93 | 1/4 |

In the follow-up, the median per-run p50 / p95 for a populated miss
went from 210 / 282 µs to 144 / 201 µs. Half hits went from 283 / 351 µs
to 240 / 296 µs. Each run has too few calls at this width for a p99.
The 15-key control uses single-key SQL. The 16, 17, 31, 32 and 33-key
runs cover the lookup cutoff and chunk boundary. All groups include
256 and 1,024-key requests.

Warm hits at 256 and 1,024 keys used 3% and 5% more CPU initially and
9% and 10% less in the follow-up. At 64 keys, retained snapshot hits
used 3% more CPU initially. Under low CPU load, the first hit pass after
reopen used 4% more CPU and the warm pass split evenly by pair.
With added sync pressure, one-minute load ranged from 16.5 to 17.0
and warm hits used 6% more CPU. Expect the most
consistent savings on miss-heavy workloads. No Nix+ timing is inferred.

## What accounts for the difference

The production SQL width is 32. For 2,048 keys in one transaction
the old join returned 2,048 rows regardless of hit rate. The new one
returned 0, 1,024 or 2,048. Both use the same composite index. The
benchmark checks the plan and an additional test checks the actual
production query.

| At width 32, median CPU ms | Left join | Cross join with equality | UNION ALL |
| --- | ---: | ---: | ---: |
| Miss | 2.64 | 1.81 | 3.53 |
| Half hits | 3.75 | 3.31 | 6.24 |
| Hit | 4.71 | 4.88 | 6.99 |

Across ten repetitions the cross join won all miss and mixed comparisons.
All hits had a 3.6% higher median even though seven individual pairs
favored the cross join. In the separate transaction control a one-row
read fell from 12.01 to 8.55 µs of CPU with cached transaction statements,
winning all ten pairs. A retained snapshot pays this cost only once.

Two instrumented pairs across the entire fixture showed 1.37 million /
1.24 million allocation calls and 296.8 / 271.7 MiB allocated. Follow-up
peak RSS was 37.4 / 35.9 MiB. Bulk writes used 131.0 / 130.1 ms of CPU
and wrote 9.03 / 9.02 MiB. Median explicit flush time was 26 / 22 ms.
Each traced process made 43 sync calls, including 19 for the WAL. One
candidate WAL sync took 868 ms during an unchanged replacement. The
two traced pairs had median cumulative sync time of 307 / 735 ms.
These observations give no evidence of a fix for write stalls.

A separate user-space profile of the full fixture found 704 of 1,269
baseline samples and 369 of 681 candidate samples in symbols containing
`turso`. Index seeks and page-cache access remained prominent. These two
profiles ran under different host loads. Use the paired measurements
above for timing comparisons.

## Method

The baseline is Casita `6ac4ce2e` and the candidate is `af1d2bfc`.
Both release binaries use the same local-cache example, Rust 1.96.0,
Turso 0.9.0-pre.9, multiprocess WAL and FULL sync. The environment field
records the shell toolchain, which was Rust 1.97.1 during the initial
runs. The compiler used for both binaries was pinned separately.

The candidate changes two read paths. For 16 or more keys in one
namespace, the query uses the requested keys as the outer loop and seeks
the index on both columns. Returning only hits leaves missing ordinals at
their initial `None` and avoids returning rows for padding. Query-only
connections reuse the compiled programs for `BEGIN DEFERRED` and `ROLLBACK`.
The transaction and its WAL snapshot still end on each return to the
pool. Writers, eviction policy, schema and public API are unchanged.

Each direct comparison uses 2,048 deterministic binary keys and 768-byte
values. One prepared statement processes each width in a retained read
transaction. Execution time includes binding, stepping and checking the
returned bytes. The separate transaction comparison repeats one prepared
one-row query in 2,048 fresh read transactions, checking autocommit on both
sides of rollback. The fixture reverses the order on alternate runs.

The repository comparison uses the 2,150-record mixed fixture, including
two transactions for each bulk phase, a restart and a 22-record edit.
Each repetition uses a fresh process and repository for each binary.
Baseline runs first on odd repetitions and second on even repetitions.
Both fixtures simulate a recent trim to remove variation from automatic
disk-pressure maintenance. Explicit trim, generation, publication, readback
and flush checks still run. The separate pressure group adds a writer
syncing a private 1 MiB file. Allocation and sync tracing run separately
from timing. Process CPU includes Casita's worker threads. Elapsed time also
includes scheduling and storage delays.

## Reproduce

Run from the repository root with a fresh output directory. The Linux
instrumented runs require glibc libmemusage and strace. Use the same
filesystem for the private fixtures in both builds. To reproduce the
different load levels, run the last two groups in `run.sh` separately
when background load drops. The script runs them consecutively by default.

```sh
report=benchmarks/reports/2026-12-28-turso-cpu
work=$(mktemp -d)
mkdir "$work/base"
git archive 6ac4ce2e | tar -xf - -C "$work/base"
gzip -dc benchmarks/reports/2026-12-27-local-cache/Cargo.lock.gz > "$work/base/Cargo.lock"
git archive af1d2bfc crates/casita/examples/local_cache | tar -xf - -C "$work/base"
export CARGO_TARGET_DIR="$work/target" CARGO_BUILD_BUILD_DIR="$work/target"
build_probe() {
    (cd "$work/base" && cargo build --locked --release --no-default-features --features native,experimental --example local_cache)
}
build_probe
cp "$work/target/release/examples/local_cache" "$work/baseline"
for file in sqlite.rs metadata/sqlite/batches.rs; do
    git show "af1d2bfc:crates/casita/src/$file" > "$work/base/crates/casita/src/$file"
done
build_probe
bash "$report/run.sh" "$work/baseline" "$work/target/release/examples/local_cache" "$work/results"
python3 "$report/summarize.py" "$work/results"
python3 "$report/summarize.py"
```

The last command reads the archived raw samples. The archive omits the
hostname and retains binary hashes, load, operation timings, query plans,
sync measurements and correctness results. For the separate profiles,
the archive includes symbol counts and the checked fixture output.
Reproduce these with Linux perf after building the probes above.

```sh
for variant in baseline candidate; do
    binary="$work/baseline"
    if test "$variant" = candidate; then
        binary="$work/target/release/examples/local_cache"
    fi
    mkdir "$work/$variant-repo"
    touch "$work/$variant-repo/.casita-cache-trim"
    perf record -q -o "$work/$variant.perf" -e cpu-clock:u -F 1499 -- \
        "$binary" "$work/$variant-repo" cache 2150 0 1536 > "$work/$variant.json"
    python3 -c 'from benchmarks.suites.local_cache import check; import json,sys; check("cache",2150,json.load(open(sys.argv[1])))' "$work/$variant.json"
    perf report --stdio --no-children --sort symbol -n -i "$work/$variant.perf"
done
```
