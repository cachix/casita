# Repository graph traversal, 16 December 2026

**Peak memory fell across all 26 configurations. Latency was mixed.**
Median peak process RSS fell by 1.27 to 2.12 MiB across the two executables.
Process RSS includes code layout, startup, metadata and payload caches, so
these results cannot attribute the difference to the traversal buffers alone.

During sustained spill, `fsck` used **9.5% to 22.3% less peak temporary
space**. Graph discovery now releases the queue before the physical inventory
starts. Collection used the same peak spill bytes as before. All 832 timed
samples passed the correctness checks.

## Where the time went

The table shows medians for the 2,048-file fixtures. Closure and collection
use CLI wall time. Integrity uses the internal logical check timer.
Each change compares 16 matched pairs. Limits are objects per structure.

| Operation | Limit | Before, ms | After, ms | Paired change | Before, peak spill MiB | After, peak spill MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Verify closure | 32 | 415.44 | 403.54 | -1.8% | unreported | unreported |
| Verify closure | 250,000 | 268.38 | 287.05 | +3.1% | unreported | unreported |
| Collect | 32 | 489.86 | 507.80 | +0.1% | 4.74 | 4.74 |
| Collect | 250,000 | 69.15 | 66.74 | -0.7% | 0 | 0 |
| Integrity | 32 | 519.26 | 515.27 | -2.8% | 11.58 | 10.48 |
| Integrity | 128 | 458.72 | 472.98 | +3.7% | 3.98 | 3.50 |
| Integrity | 2,112 | 355.30 | 359.55 | +1.1% | 0.77 | 0.77 |
| Integrity | 2,113 | 258.07 | 260.48 | -1.4% | 0.74 | 0.74 |
| Integrity | 2,114 | 183.90 | 171.67 | -3.0% | 0 | 0 |

The largest timing change came from the existing integrity cache and spill
thresholds. For 2,113 records, raising the limit from 2,112 to 2,114 reduced
the candidate's median check time from 360 to 172 ms. Both builds showed
this effect. In comparison, crossing the 256-link page boundary showed no
repeatable jump in closure verification. Candidate in-memory medians were
55.46, 54.66 and 56.64 ms for 255, 256 and 257 links.

Small in-memory collections warrant a closer look. At 257 links collection
was slower in 13 of 16 pairs, with a median paired increase of 7.0%.
The two sweeps measured +6.3% and +7.3%. At 255 links the paired median
also rose by 7.2%, and at 256 links it rose by 1.6%. At 2,048 links the
two sweeps disagreed on direction. The next measurement should separate
repository open and teardown from marking and sweeping before changing
the page size or the spill defaults.

## Method

The two release builds used Rust 1.97.1, the default Casita features and the
[same lockfile](Cargo.lock.gz). The working tree was based on `44cfd5c5`.
The [reverse patch](restore.patch.gz) restores the traversal implementation
from before the refactor and leaves the other working-tree changes in place.
Applying the patch to an isolated copy reproduced the measured baseline
source tree byte for byte.

Each suite ran twice on a shared Linux workstation with a Ryzen 7 7840S and
Btrfs storage. Each run used eight rounds. The second run reversed the
fixture sizes and used fresh repositories. Each pair used the same warm
local repository.
The first binary alternated each round. Setup and correctness audits ran
outside the timer. Results describe these fixtures on this machine.

- [Directory fanout samples](fanout.json.gz) include fresh CLI process startup,
  repository opening and shutdown. A one-link root keeps the output of
  `object show` small while its child has 255, 256, 257 or 2,048 unique
  files. Each closure had to include exactly the files and both directories.
  Each collection had to remove zero objects, payloads and chunks.
- [Integrity samples](fsck.json.gz) include the CLI wall time and the internal
  `logical_fsck_seconds` timer. Each fixture has 64 branches and a top-level
  directory. For N records, the metadata cache fits at N and the visited
  set spills at N. Both effects are visible with N minus one, N and N plus
  one. Limits of 32 and 128 exercise sustained spill.
- Checks covered revision, root, record and payload counts, checkout contents,
  spill expectations and cleanup. The saved results omit host names and
  mount details. Peak RSS covers the whole process. Temporary bytes come
  from traversal accounting and exclude other repository files.

The [second fanout run](fanout-reverse.json.gz) and [second integrity run](fsck-reverse.json.gz)
are included in the [summary](summary.csv). Each row pools 16 pairs.
Time, peak process RSS and peak spill bytes are medians for each build.
The percentage change is the median of the individual paired percentage
changes, computed before rounding. Positive values mean slower execution.
Spill byte columns are blank for closure verification because the command
does not report byte counts.

## Reproduction

Run from the repository root in the development shell. The commands create
isolated copies and share compiled dependencies. The second build must
recompile Casita.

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
        --bin casita --target-dir "$work/target" -j 6)
    cp "$work/target/release/casita" "$work/casita-$version"
done
python3 -m benchmarks.cli run graph-fanout --profile standard \
    --baseline-casita "$work/casita-before" --casita "$work/casita-after" \
    --repetitions 8 --output "$work/fanout.json"
python3 -m benchmarks.cli run fsck --profile smoke --files 256,2048 \
    --baseline-casita "$work/casita-before" --casita "$work/casita-after" \
    --repetitions 8 --output "$work/fsck.json"
python3 -m benchmarks.cli run graph-fanout --profile standard --links 2048,257,256,255 \
    --baseline-casita "$work/casita-before" --casita "$work/casita-after" \
    --repetitions 8 --output "$work/fanout-reverse.json"
python3 -m benchmarks.cli run fsck --profile smoke --files 2048,256 \
    --baseline-casita "$work/casita-before" --casita "$work/casita-after" \
    --repetitions 8 --output "$work/fsck-reverse.json"
```
