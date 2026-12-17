# Small collection timings, 16 December 2026

**Keep the 256-link page size.** The [earlier comparison](../2026-12-16-graph-traversal/README.md)
found a 7.0% slowdown for in-memory collections at 257 links. With 40 new
pairs at that size, the median paired difference was **+1.10 ms (+3.7%)**.
The candidate took longer in 25 of the 40 pairs. The phase measurements
showed no corresponding jump in graph marking.

## Where the difference showed up

Each size used a one-link root over one directory of unique files. The
repository contained only live data, so collection marked the graph and
ran its sweep without deleting anything. These measurements do not cover
deletion throughput. The table shows median candidate minus baseline
milliseconds per matched pair. The first column uses ordinary CLI commands
with tracing disabled. The other columns use separate traced commands.

| Links | GC command | Repository open | Both marks | Payload sweep | CLI teardown | Process exit |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 255 | +0.724 | +0.127 | -0.090 | +0.001 | -0.009 | +0.444 |
| 256 | +0.654 | +0.268 | +0.082 | +0.002 | +0.005 | +0.417 |
| 257 | +1.096 | +0.194 | +0.052 | +0.001 | +0.017 | +0.516 |
| 2,048 | -0.160 | +0.206 | +0.601 | +0.003 | -0.003 | +0.499 |

Pooling the 120 in-memory pairs at 255 to 257 links, the untraced command
took 0.895 ms longer (+3.1%). The traced command took 1.056 ms longer.
Within the traced commands, time outside the collection span rose by
0.933 ms and time inside rose by 0.222 ms. The combined marks changed
by +0.004 ms, with 60 pairs slower and 60 faster. The exit interval was
longer in 110 of 120 pairs. Medians of differences need not add up.

The untraced 257-link difference depended on run order. With the baseline
first it was -0.21 ms and with the candidate first it was +1.74 ms.
The two orders had equal weight. With a 32-object memory limit, the
257-link untraced difference was -1.43 ms (-1.1%). The [full results](summary.csv)
include the in-memory and forced-spill runs for every size.

## Controls

A second experiment included `root ls`, which opens the repository and
reads one name without marking or sweeping. Each row pools 120 pairs per
operation across 255, 256 and 257 links in memory. All executable hashes
match the earlier comparison. Times are median paired differences in ms.

| Executables | GC, tracing off | Root listing, tracing off | Traced GC marks | Traced GC exit |
| --- | ---: | ---: | ---: | ---: |
| [Original paths](control.json.gz) | +0.512 | +0.717 | -0.042 | +0.467 |
| [Fresh copies](copied.json.gz) | -0.062 | +0.217 | +0.034 | +0.072 |
| [Original paths again](recheck.json.gz) | +0.982 | +0.552 | -0.191 | +0.480 |

The CLI gap also appears without a graph walk. The exit difference
shrinks on fresh copies and returns on the original paths. These runs
changed path, file identity, cache state and time of execution together.
They cannot isolate which of those factors matters. The exit measurement
also includes waiting for the child process and timer. I would next time
repeated collections on an already-open repository to isolate library work
from CLI startup and exit.

## Method and checks

The [forward](forward.json.gz) and [reverse](reverse.json.gz) sweeps ran
20 rounds each with reversed fixture order, independently created fixtures,
and limits of 32 and 250,000 objects per structure. Each additional control
ran 40 rounds with the larger limit. The benchmark alternates the first
binary each round, shuffles operation and memory-limit order reproducibly,
and runs each command in a fresh process against the same warm fixture.
All 3,440 timed commands passed. Checks included exact root and inventory,
unchanged revision and checkout, zero removals, expected spill counters,
and no leftover spill files. The results omit host names and mount details.

The JSON trace supplies UTC span timestamps and disjoint monotonic durations
for admission, logical mark, physical mark and payload sweep. Logical mark
includes snapshot and inventory work. Physical mark includes metadata and
payload planning. Collection time left after these four intervals includes
coordination, finalization and tracing. CLI teardown runs from collection
close through output, repository drop and lease flushing to the CLI success
event. Exit runs from that event until the benchmark timer returns. Startup
is the remaining wall time before repository open, including timer launch.

The CSV reports build medians and the median of per-pair differences and
percentages. Positive changes mean slower execution. The `gc`, `marks` and
`outside_gc` rows summarize overlapping groups of the detailed intervals.
Rows labeled `255-257` pool all pairs at those sizes. The control runs use
separate rows and are excluded from the two main sweeps.

## Reproduction

Use the [previous release build instructions](../2026-12-16-graph-traversal/README.md#reproduction)
through the build loop, retaining the same `work` variable. Run from the
repository root in the development shell. Results can vary on a shared host.

```sh
run_phases() {
    python3 -m benchmarks.cli run collection-phases \
        --baseline-casita "$work/casita-before" --casita "$work/casita-after" "$@"
}
run_phases --profile standard --no-root-control --repetitions 20 \
    --output "$work/forward.json"
run_phases --profile standard --no-root-control --links 2048,257,256,255 \
    --repetitions 20 --output "$work/reverse.json"
run_phases --profile smoke --memory-objects 250000 --repetitions 40 \
    --output "$work/control.json"
mkdir "$work/a" "$work/b"
cp --reflink=never "$work/casita-before" "$work/a/casita"
cp --reflink=never "$work/casita-after" "$work/b/casita"
python3 -m benchmarks.cli run collection-phases --profile smoke \
    --baseline-casita "$work/a/casita" --casita "$work/b/casita" \
    --memory-objects 250000 --repetitions 40 --output "$work/copied.json"
run_phases --profile smoke --memory-objects 250000 --repetitions 40 \
    --output "$work/recheck.json"
```
