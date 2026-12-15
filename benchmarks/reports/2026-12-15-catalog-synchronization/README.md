# Catalog synchronization and publication on 2026-12-15

The baseline is PR #55 merged with main at `2b08e249`, including both conflict
resolutions (`c34cd105`). The [test-only patch](baseline-tests.patch.gz)
adds the five review reproductions. All five failed on that baseline.
The candidate is `9c197058`, with those scenarios covered by four tests.
Both builds used the same benchmark code and [Cargo.lock](Cargo.lock.gz).

## Reading the results

Each batch warmed up each binary once, then alternated baseline-first and
candidate-first pairs in fresh processes. Pair zero is the warmup. Tables show
baseline → candidate medians, the median percentage change computed **within**
each pair and the number of pairs where the candidate took longer or used
more memory. The two medians can move in a different direction from the paired
change. The first batch used eight pairs per suite. The second repeated eight
catalog pairs and extended publication to 24 pairs because the first batch
showed a slowdown with one local writer. A [low-load follow-up](#low-load-publication-follow-up)
used 100 publication pairs to check the earlier results.

These are optimized native library test binaries on a shared Ryzen 7 7840S
running Linux 7.3.7 and Rust 1.97.1. Both used 256 release codegen units and
optimization level 1 for `turso_core` to limit compiler memory. Casita used
level 3. Other work on the host affected timings. No sample was removed.
The [samples](samples.json.gz) include the first two batches, warmups, all probe
metrics, process timings and peak RSS.

## Catalog synchronization

The registered `catalog-synchronization` suite ran 100 iterations on CPU 2
with an in-memory object store. Each row gives microseconds per operation,
averaged within each process across 0, 1 and 64 pending changes. Materialization
includes listing the full manifest set. Every membership and publication/reopen
check passed. All 24 cases had identical index request and byte counts in every
pair. The suite measures normal catalog selection. The regression tests force
the rare overlap with a delayed commit callback, whose cost is not isolated here.

| Catalog | Entries | Operation | Initial µs | Change | Slower | Repeat µs | Change | Slower |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Materialized | 16 | changed | 23.774 → 23.291 | -2.9% | 2/8 | 21.785 → 21.639 | -1.0% | 2/8 |
| Materialized | 16 | unchanged | 3.125 → 2.592 | -15.3% | 1/8 | 2.788 → 2.535 | -10.0% | 1/8 |
| Sharded | 16 | changed | 23.548 → 24.999 | -3.5% | 3/8 | 22.818 → 22.254 | -2.6% | 1/8 |
| Sharded | 16 | unchanged | 2.266 → 1.910 | -16.1% | 1/8 | 2.149 → 1.854 | -13.5% | 0/8 |
| Legacy run | 16 | changed | 26.491 → 25.933 | -4.7% | 2/8 | 24.472 → 24.081 | -1.9% | 1/8 |
| Legacy run | 16 | unchanged | 2.541 → 2.113 | -18.7% | 0/8 | 2.428 → 1.900 | -22.4% | 0/8 |
| Legacy run | 16 | materialize | 29.491 → 28.456 | -5.2% | 3/8 | 27.809 → 27.607 | -1.3% | 3/8 |
| Queryable run | 16 | changed | 28.796 → 26.487 | -2.8% | 2/8 | 24.912 → 24.431 | -1.3% | 3/8 |
| Queryable run | 16 | unchanged | 2.830 → 2.038 | -21.0% | 0/8 | 2.539 → 1.981 | -21.7% | 0/8 |
| Queryable run | 16 | materialize | 30.629 → 29.119 | -1.8% | 3/8 | 27.878 → 28.005 | +1.2% | 5/8 |
| Materialized | 65,536 | changed | 3,177.189 → 3,243.692 | -3.8% | 4/8 | 2,645.881 → 2,590.583 | -2.4% | 3/8 |
| Materialized | 65,536 | unchanged | 843.973 → 507.686 | -44.7% | 0/8 | 675.846 → 410.536 | -39.9% | 0/8 |
| Sharded | 65,536 | changed | 30.078 → 29.974 | -5.3% | 3/8 | 24.215 → 24.280 | +0.2% | 5/8 |
| Sharded | 65,536 | unchanged | 2.620 → 2.163 | -18.5% | 1/8 | 2.191 → 1.826 | -16.6% | 1/8 |
| Legacy run | 65,536 | changed | 80.365 → 75.279 | +7.8% | 5/8 | 50.023 → 44.829 | -8.5% | 3/8 |
| Legacy run | 65,536 | unchanged | 7.231 → 3.651 | -46.7% | 0/8 | 4.727 → 2.606 | -45.7% | 0/8 |
| Legacy run | 65,536 | materialize | 17,055.899 → 16,728.741 | +2.2% | 4/8 | 13,483.636 → 13,557.983 | +0.6% | 5/8 |
| Queryable run | 65,536 | changed | 79.472 → 71.616 | -7.0% | 4/8 | 48.782 → 45.284 | -7.6% | 2/8 |
| Queryable run | 65,536 | unchanged | 7.797 → 3.435 | -54.1% | 0/8 | 5.034 → 2.553 | -49.8% | 0/8 |
| Queryable run | 65,536 | materialize | 16,841.402 → 14,622.878 | -9.3% | 4/8 | 13,581.356 → 13,545.940 | -0.4% | 3/8 |

Unchanged roots were consistently faster in both batches. Comparing the stored
digest avoids encoding the current root again. In the repeat, 65,536-entry
unchanged-root operations took 16.6% to 49.8% less time. Changed-root results
were mixed. In particular, the initial +7.8% for large legacy runs became
-8.5% in the repeat. Large deferred listings changed by less than 1% in
the repeat. Overall catalog wall time fell in all eight repeat pairs, with
a median paired change of -1.6%.

## Concurrent publication

The registered `concurrent-publication` suite ran on CPUs 2 to 5 with depth
8 and four files per level. Each process opened fresh repositories. The
timed interval covers publication after staging. Each writer's 40-object
closure passed verification after timing. Values are milliseconds.

| Backend | Writers | Initial ms | Change | Slower | Repeat ms | Change | Slower |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| memory | 1 | 0.696 → 0.701 | +8.0% | 5/8 | 0.808 → 0.796 | -1.5% | 10/24 |
| memory | 4 | 20.551 → 17.276 | -16.2% | 3/8 | 17.117 → 20.375 | +8.7% | 15/24 |
| memory | 16 | 46.824 → 44.627 | -26.1% | 3/8 | 28.544 → 41.717 | +17.4% | 15/24 |
| local | 1 | 31.437 → 39.300 | +15.9% | 7/8 | 34.462 → 37.209 | +1.3% | 14/24 |
| local | 4 | 51.348 → 50.653 | -0.8% | 4/8 | 52.853 → 55.775 | +2.0% | 14/24 |
| local | 16 | 117.934 → 113.607 | +0.8% | 4/8 | 121.149 → 126.186 | +0.6% | 13/24 |

The initial +15.9% local single-writer result did not repeat. In the larger
batch, local changes were +1.3%, +2.0% and +0.6% for 1, 4 and 16 writers.
Approximate 95% bootstrap intervals were [-3.1%, +4.5%], [-1.3%, +6.0%]
and [-1.6%, +3.4%]. In-memory results with 4 and 16 writers reversed
direction between batches. The repeat intervals were wide at [-3.4%, +24.6%]
and [-25.0%, +71.3%]. These runs cannot rule out a publication regression.

Intervals use 10,000 resamples of the paired percentage changes, sampling
with replacement via Python's `random.Random(1741).choices`, restarting the
generator per row. The bounds are the 250th and 9,750th ordered medians.
They describe sampling variability on this host.

## Low-load publication follow-up

The same binaries ran 100 more pairs on CPUs 2 to 5, with the same depth,
file count and alternating order. The 10 seconds before warmup averaged
3.8% CPU use across the machine and 0.9% across the four benchmark CPUs.
During the run the other 12 logical CPUs averaged 4.8% use. The machine was
shared. These percentages count idle and I/O wait as inactive in Linux
`/proc/stat`. The [follow-up data](low-load.json.gz) include all 202 processes
and CPU use sampled every two seconds. All closure checks passed.

| Backend | Writers | Baseline ms | Candidate ms | Paired change | 95% bootstrap interval | Slower |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| local | 1 | 32.721 | 33.005 | +0.4% | [-0.4%, +1.7%] | 54/100 |
| local | 4 | 51.073 | 51.667 | +1.4% | [+0.02%, +3.20%] | 60/100 |
| local | 16 | 117.958 | 119.152 | +0.8% | [-0.2%, +2.5%] | 59/100 |
| memory | 1 | 0.795 | 0.800 | +1.0% | [-1.2%, +2.5%] | 54/100 |
| memory | 4 | 17.561 | 17.546 | -1.4% | [-12.6%, +7.1%] | 48/100 |
| memory | 16 | 40.391 | 36.168 | -6.2% | [-19.8%, +2.4%] | 43/100 |

The large single-writer and in-memory slowdowns did not repeat. The clearest
remaining cost was four local writers, with a paired median of +1.44%.
The candidate was slower by 0.92% when it ran second and 1.72% when it ran
first. The lower interval bound is close to zero. The other five intervals
include zero, and the wide in-memory intervals leave substantial uncertainty.
Intervals use the same resampling method as above, without adjustment for
multiple comparisons. Whole-process time changed by +0.1% and peak RSS by +0.4%.

## Process totals

| Suite | Metric | Initial | Change | Higher | Repeat | Change | Higher |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Catalog | Wall (s) | 13.556 → 12.691 | -4.3% | 4/8 | 10.789 → 10.732 | -1.6% | 0/8 |
| Catalog | Peak RSS (MiB) | 48.152 → 48.768 | +1.4% | 8/8 | 48.547 → 48.666 | 0.0% | 3/8 |
| Publication | Wall (s) | 0.955 → 1.092 | +6.1% | 6/8 | 1.062 → 1.098 | +2.9% | 16/24 |
| Publication | Peak RSS (MiB) | 50.092 → 50.629 | +1.6% | 6/8 | 49.996 → 50.381 | +0.9% | 16/24 |

## Reproduction

Run from the repository root in the development environment with both commits
available. The [script](reproduce.sh) exports each revision to a temporary
directory, restores the lockfile and baseline tests, builds the two binaries
and runs the two registered suites with the settings above. It prints the
directory containing the raw JSON results.

```sh
bash benchmarks/reports/2026-12-15-catalog-synchronization/reproduce.sh
```

For the publication follow-up alone, the script waits for a 10-second
window with at most 8% CPU use on the host and across the benchmark CPUs
before starting the warmup and 100 measured pairs.

```sh
bash benchmarks/reports/2026-12-15-catalog-synchronization/reproduce.sh --low-load
```
