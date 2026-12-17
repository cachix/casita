# Spill database costs, 16 December 2026

**A full set now stays in memory until a new distinct key needs space.**
This removed three temporary databases per collection when the set
matched the memory limit. With 259 live records, repeated calls took
79.2% less time in the paired median. With 2,050 records the reduction
was 83.8%. Every exact-fit pair improved. A duplicate at capacity uses
no extra slot, including when it arrives in the middle of a batch.

## Repeated collection time

These medians use unprofiled calls on an open handle. The limit applies
to each traversal structure independently. N is the number of records,
including both directories.

| N | Limit | Before, ms | After, ms | Paired change | Spill files before / after |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 259 | 258 | 41.04 | 41.95 | +0.3% | 3 / 3 |
| 259 | 259 | 41.26 | 8.45 | -79.2% | 3 / 0 |
| 259 | 260 | 8.70 | 8.41 | -2.5% | 0 / 0 |
| 2,050 | 2,049 | 209.50 | 218.25 | +2.9% | 3 / 3 |
| 2,050 | 2,050 | 210.41 | 34.30 | -83.8% | 3 / 0 |
| 2,050 | 2,051 | 35.02 | 33.42 | -7.4% | 0 / 0 |

The change moves the spill boundary by one key without raising the
memory limit. At N minus one the set must still spill. At N plus one
it already fit. A wide queue can still spill independently, particularly
when many links point to the same objects.

## Where the time went

The table shows median database times per repeated call from separate
profiled runs. At exact fit, all three times fell to zero in the candidate.

| Build | Records | Limit | Open, ms | Read, ms | Write, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 259 | 259 | 10.66 | 15.70 | 3.84 |
| Baseline | 2,050 | 2,050 | 11.52 | 140.97 | 37.04 |
| Candidate | 259 | 32 | 13.93 | 38.19 | 12.46 |
| Candidate | 2,050 | 32 | 16.64 | 326.26 | 100.04 |

Reads took the most time during sustained spill. The next measurement
should separate membership queries from ordered scans and queue refills
to identify which reads account for the difference.

## Controls

In the first unprofiled run, repeated calls that still spilled were
0.25% to 2.88% slower in the paired median. I repeated those cases and
the default limit on fresh fixtures in reverse size order. The
[2,048-link control](control-2048.json.gz) used eight pairs per limit.
The [257-link control](control-257.json.gz) used 12. These appear
separately as `control` in the summary.

| Records | Limit | First run | Repeat |
| ---: | ---: | ---: | ---: |
| 259 | 32 | +2.14% | +0.25% |
| 259 | 258 | +0.25% | +0.91% |
| 259 | 250,000 | -3.35% | +5.84% |
| 2,050 | 32 | +1.38% | -1.86% |
| 2,050 | 2,049 | +2.88% | -2.72% |
| 2,050 | 250,000 | +3.43% | -1.94% |

The larger spill cases and both default-limit controls reversed direction.
The smaller spill cases stayed slightly slower on the repeat. The evidence
supports a speedup at exact fit. It gives little confidence about smaller
differences elsewhere.

## Method

The [earlier measurements](../2026-12-16-collection-reuse/README.md)
showed three temporary databases opening when the final distinct key filled
a set. Both release builds in this comparison include the same optional
timers. The baseline uses the original insertion rule. The candidate waits
until inserting another distinct key would require space. Once a database
exists, full write buffers still flush. Queue behavior is unchanged.

Each fixture contained a single root, one directory and one unique file
per link. Each probe opened a local repository, read its root and revision
and measured four successive `Repository::collect()` calls. The first call
is separate. The [summary](summary.csv) uses the median of the next three
calls per handle for repeated timings. Each pair used the same repository,
alternating which build ran first. Memory limits were shuffled each round.
Percentages and time differences are medians of individual paired changes,
computed before rounding. Positive values mean slower execution.

The [257-link](collection-reuse-257.json.gz) and [2,048-link](collection-reuse-2048.json.gz)
unprofiled runs used 12 and six pairs per limit respectively. The
[257-link](spill-phases-257.json.gz) and [2,048-link](spill-phases-2048.json.gz)
profiled runs used eight and four. Phase times measure database calls
including blocking pool and connection waits. Open includes file reservation,
connection setup and schema creation. Reads cover membership queries and
ordered scans. Writes include inserts, commits and queue deletions. The
timers exclude key encoding, file size checks and teardown. Each phase has
its own median, so the columns need not sum to elapsed time.

Every pass had to remove nothing, leave the revision unchanged, and
report the expected spill activity. Profiled passes also had to match
the database open count, fit all intervals inside the measured call,
and report zero database time for in-memory controls. All 1,680 measured
calls passed. Each fixture passed
fsck and checkout comparison before and after the runs. The runner checked
for leftover spill files after each process. The raw files omit host names
and mount details. This is a shared Linux workstation with Btrfs storage
and a Ryzen 7 7840S. The workload covers live graphs without deletions.

## Reproduction

Run from the repository root in the development shell. The
[reverse patch](restore.patch.gz) restores the baseline insertion rule
while keeping the timing code. Use the same
[lockfile](../2026-12-16-graph-traversal/Cargo.lock.gz) for both builds.

For a checkout with separate spill modules, the commands use the
[adapted reverse patch](restore-split.patch.gz) and the checkout's lockfile.
The original patch and measured lockfile remain available for the original
source layout.

```sh
set -eu
work=$(mktemp -d)
mkdir -p "$work/after/docs"
cp -R Cargo.toml README.md crates "$work/after/"
cp -R docs/src "$work/after/docs/"
report=benchmarks/reports/2026-12-16-spill-phases
if test -f "$work/after/crates/casita/src/spill/set.rs"
then
    cp Cargo.lock "$work/after/"
    patch_file="$report/restore-split.patch.gz"
else
    gzip -dc benchmarks/reports/2026-12-16-graph-traversal/Cargo.lock.gz > "$work/after/Cargo.lock"
    patch_file="$report/restore.patch.gz"
fi
cp -R "$work/after" "$work/before"
gzip -dc "$patch_file" | (cd "$work/before" && git apply -)
for version in before after
do
    touch "$work/$version/crates/casita/src/spill.rs"
    (cd "$work/$version" && cargo build --release --locked -p casita \
        --example collection_reuse --target-dir "$work/target" -j 6)
    cp "$work/target/release/examples/collection_reuse" "$work/$version-probe"
done
run_spill() {
    python3 -m benchmarks.cli run "$1" --profile standard --iterations 3 \
        --probe-binary "$work/after-probe" --baseline-binary "$work/before-probe" \
        --baseline-spills-at-limit --links "$2" --repetitions "$3" \
        --output "$work/$1-$2.json"
}
run_spill collection-reuse 257 12
run_spill spill-phases 257 8
run_spill spill-phases 2048 4
run_spill collection-reuse 2048 6
run_overflow() {
    python3 -m benchmarks.cli run collection-reuse --profile standard --iterations 3 \
        --probe-binary "$work/after-probe" --baseline-binary "$work/before-probe" \
        --baseline-spills-at-limit --links "$1" --repetitions "$2" \
        --memory-objects "32,$(($1 + 1)),250000" --output "$work/control-$1.json"
}
run_overflow 2048 8
run_overflow 257 12
```
