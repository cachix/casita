# Collection on an open repository, 16 December 2026

**Keep the 256-link page size.** The 3.1% slowdown in the earlier CLI
comparison did not repeat on open handles. Across 255 to 257 links,
the refactor reduced the median paired time for repeated in-memory calls
by 0.059 ms (0.47%). It took longer in 34 of 72 pairs. The forward
sweep measured +0.57% and the reverse sweep measured -0.71%. At 257 links
alone the paired change was +0.90%, with 13 of 24 pairs slower.

Reusing a handle mattered more. For the refactored build, the median of
the next ten calls was lower than the first call on 70 of 72 small
in-memory handles. The median reduction within each handle was 26.3%.
The first call already excluded repository open and process startup.

## Paired changes

All 2,928 timed collections passed. Each row compares the two builds
on matched handles. The last two columns summarize calls after the first.

| Links | Memory limit | Pairs | First call | Repeated calls | Repeated change, ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 255 | 250,000 | 24 | -2.36% | -0.47% | -0.062 |
| 256 | 250,000 | 24 | -1.84% | -0.81% | -0.102 |
| 257 | 250,000 | 24 | -1.73% | +0.90% | +0.075 |
| 2,048 | 250,000 | 24 | +0.64% | -2.98% | -1.068 |
| 255 | 32 | 12 | +2.34% | -0.03% | +0.056 |
| 256 | 32 | 12 | +1.46% | +0.60% | +0.664 |
| 257 | 32 | 12 | +1.03% | +0.43% | +0.634 |
| 2,048 | 32 | 12 | +1.99% | -0.58% | -2.806 |

With a 32-object limit, the refactor took longer on the first call in
31 of 48 pairs, a median increase of 2.04%. All four sizes showed the
same direction on that first call. The repeated changes were within
0.6% at every size. I would next measure how much time goes into opening
spill databases, writing entries and reading them back.

The runs used a shared Linux workstation with a Ryzen 7 7840S and Btrfs.
Absolute times varied substantially. For example, the candidate's median
repeated time at 257 links in memory was 9.27 ms in the forward run and
14.46 ms in the reverse run. Small paired changes deserve caution.
The comparison cannot identify the cause of the earlier CLI difference.

## Why one extra slot mattered

The 257-link directory, its parent and its files made 259 live records.
Both builds paid for three temporary databases when the limit equaled
the record count. Raising the limit by one eliminated all three. The
candidate's median repeated call then took about one fifth as long.

| Limit per structure | Before, ms | After, ms | Files per call | Peak spill bytes |
| ---: | ---: | ---: | ---: | ---: |
| 258 | 39.61 | 37.82 | 3 | 193,664 |
| 259 | 38.32 | 37.44 | 3 | 177,184 |
| 260 | 7.14 | 7.31 | 0 | 0 |

File counts and peak bytes were identical across builds. The
[spill set](../../../crates/casita/src/spill.rs) flushes on reaching
capacity, even if the last insertion filled the set. A limit equal to
the number of records can therefore trigger disk I/O. These limits
were chosen to expose the transition. The default is 250,000 objects
per structure.

## Method

The [earlier CLI comparison](../2026-12-16-collection-phases/README.md)
included process startup, repository open and teardown. Here each probe
used a current-thread Tokio runtime, opened a local repository, read the
root and revision, and timed each `Repository::collect()` call with
`Instant`. The first call had an open handle and warm filesystem caches.
It was recorded separately. Subsequent calls had no intervening reopen,
flush or metadata query. The timer included the collector's own coordination
and maintenance. The final flush and snapshot checks ran outside the timer.

Each directory had one parent and one unique file per link. The probe
required zero removals and no new revision on every call. The runner
checked every spill counter, verified cleanup after each batch, and checked
the root, revision, exact fsck inventory and checkout contents before and
after each fixture. All data was live. These results cover marking and
sweeping a retained graph and say nothing about deletion throughput.

Each pair used the same fixture and alternate rounds reversed which build
ran first. The [in-memory](memory.json.gz) and [reverse in-memory](memory-reverse.json.gz)
runs each paired 12 handles per size with 10 subsequent calls per handle.
The [spill](spill.json.gz) and [reverse spill](spill-reverse.json.gz)
runs each paired six handles per size with three subsequent calls per
handle. Reverse runs recreated the fixtures in descending size order.
The [threshold run](threshold.json.gz) used 12 pairs per limit and five
subsequent calls per handle, shuffling limits each round. The files retain
individual timings and binary hashes and omit host names and mount details.

The [summary](summary.csv) gives each handle one observation per operation.
For `collect-first` this is the first call. For `collect-reused` it is the
median of all subsequent calls. Build times are medians of these observations.
Changes are medians of within-pair differences and percentages, computed
before rounding. Positive values mean slower execution. The 255-257 rows
pool the small fixtures. The threshold run has no reverse sweep.

## Reproduction

Run from the repository root in the development shell. The builds use the
[lockfile](../2026-12-16-graph-traversal/Cargo.lock.gz) and
[reverse patch](../2026-12-16-graph-traversal/restore.patch.gz) from the
traversal comparison. Both compile the same probe with default features.
The patch restores the earlier traversal implementation in the baseline.

On checkouts with separate spill modules, the commands redirect the
queue change to its new file and use the checkout's lockfile. These runs
compare the two implementations with the current dependencies.

```sh
set -eu
report=benchmarks/reports/2026-12-16-graph-traversal
work=$(mktemp -d)
mkdir -p "$work/after/docs"
cp -R Cargo.toml README.md crates "$work/after/"
cp -R docs/src "$work/after/docs/"
if test -f "$work/after/crates/casita/src/spill/queue.rs"
then
    cp Cargo.lock "$work/after/"
    spill_path=spill/queue.rs
else
    gzip -dc "$report/Cargo.lock.gz" > "$work/after/Cargo.lock"
    spill_path=spill.rs
fi
cp -R "$work/after" "$work/before"
gzip -dc "$report/restore.patch.gz" | sed "s@crates/casita/src/spill\.rs@crates/casita/src/$spill_path@g" | \
    (cd "$work/before" && git apply -)
for version in after before
do
    touch "$work/$version/crates/casita/src/repository/closure.rs"
    (cd "$work/$version" && cargo build --release --locked -p casita \
        --example collection_reuse --target-dir "$work/target" -j 6)
    cp "$work/target/release/examples/collection_reuse" "$work/$version-probe"
done
run_reuse() {
    python3 -m benchmarks.cli run collection-reuse --profile standard \
        --probe-binary "$work/after-probe" --baseline-binary "$work/before-probe" "$@"
}
run_reuse --memory-objects 250000 --iterations 10 --repetitions 12 --output "$work/memory.json"
run_reuse --links 257 --memory-objects 258,259,260 --iterations 5 --repetitions 12 --output "$work/threshold.json"
run_reuse --memory-objects 32 --iterations 3 --repetitions 6 --output "$work/spill.json"
run_reuse --links 2048,257,256,255 --memory-objects 32 --iterations 3 --repetitions 6 --output "$work/spill-reverse.json"
run_reuse --links 2048,257,256,255 --memory-objects 250000 --iterations 10 --repetitions 12 --output "$work/memory-reverse.json"
```
