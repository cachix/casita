# A shared 4 ms deadline releases stalled pin batches

Keep the existing scheduler. For 128 files of 8 KiB at 16 file slots,
a shared deadline preserved the drop from 22 to 15 median ledger PUTs
with no injected pause. With one 100 ms pause it recovered progress,
but saved only one median PUT.

With that pause, the other 15 files in the first group spent a median
of **4.80 ms** waiting for the group, down from **100.11 ms** with
unbounded batching. Their median staging time fell from 109.20 ms to
13.11 ms. In the control it was 8.53 ms.

## What changed

The test-only `bounded` variant uses the same groups of known small
files as [selective batching](../2026-12-28-s3-pin-uniform/README.md).
The first file to enqueue a protection request sets one deadline for
the group. All waiting members proceed when the group finishes or the
deadline expires. Cancellation and late arrivals cannot restart the
timer. The existing ledger still has to confirm each file's protection
before upload. No timer runs for a skipped group.

## One delayed reader

Triples are medians in **control / unbounded / bounded** order. The
control is the existing single yield. Unbounded is the `uniform`
variant from the [slow-reader experiment](../2026-12-28-s3-pin-slow/README.md).
Staged counts include all files that finished staging before the first
reader resumed. The last three columns apply to bounded batching. Peer
wait is the median across runs of each run's median group wait among
the other files in the first group. Timeouts count files whose wait
expired. Bypasses count nonfinal members that found their group's
deadline had already passed.

| Files | Delay (ms) | Ledger PUTs | Staged before resume | Import (ms) | Peer wait (ms) | Timeouts | Bypasses |
| ---: | ---: | --- | --- | --- | ---: | ---: | ---: |
| 128 | 0 | 22 / 15 / 15 | 0 / 0 / 0 | 160.47 / 124.81 / 133.98 | 0.32 | 0 | 0 |
| 128 | 3 | 23 / 15 / 15 | 0 / 0 / 0 | 189.59 / 157.00 / 157.21 | 2.76 | 0 | 0 |
| 128 | 4 | 23 / 15 / 15 | 0 / 0 / 0 | 190.92 / 156.62 / 153.06 | 3.89 | 0 | 0 |
| 128 | 5 | 23 / 15 / 22 | 0 / 0 / 0 | 212.98 / 174.40 / 191.30 | 4.93 | 112.5 | 0 |
| 128 | 10 | 23 / 15 / 23 | 11 / 0 / 0 | 216.47 / 175.49 / 216.01 | 4.73 | 118.5 | 1.5 |
| 128 | 100 | 24 / 15 / 23 | 120.5 / 0 / 103 | 186.50 / 251.63 / 205.19 | 4.80 | 99.5 | 20.5 |
| 15 | 100 | 9 / 9 / 9 | 14 / 14 / 14 | 158.94 / 153.04 / 151.60 | 0.00 | 0 | 0 |
| 16 | 100 | 9 / 8 / 9 | 15 / 0 / 15 | 147.92 / 149.59 / 148.29 | 5.42 | 15 | 0 |
| 17 | 100 | 10 / 9 / 10 | 16 / 0 / 16 | 154.20 / 161.75 / 155.46 | 4.46 | 15 | 0 |

A delayed file keeps a file slot after its peers proceed. With 16
slots and groups of 16, the next group can have only 15 active files
while the first reader is still paused. A timeout lets the next file
start, but can leave subsequent groups split across two ledger updates.

For 128 files at both 10 and 100 ms, timeouts plus bypasses accounted
for all 120 possible waits in every run. Each of the eight groups
therefore reached its deadline. At 100 ms the bounded variant finished
staging 90 to 120 files before the first reader resumed. The unbounded
variant finished zero. At 10 ms the deadline allowed admission to begin,
but no file finished staging before the first reader resumed.

The change in PUT counts appeared near the tested deadline. At 4 ms,
one of six bounded runs used 23 PUTs and the other five used 15. At
5 ms the range was 15 to 23. The injected delay starts after opening
the first file. The deadline starts when a file enqueues its request.
Timer granularity and scheduling affect both, so a 4 ms wait budget
can yield longer observed waits.

## Controls without an injected delay

These medians use three runs per variant. The last three columns apply
to bounded batching. The mixed tree has no qualifying group. Changes
there reflect run-to-run variation.

| Fixture (KiB) | Slots | Ledger PUTs | Participants | Timeouts | Bypasses |
| --- | ---: | --- | ---: | ---: | ---: |
| mixed | 1 | 219 / 219 / 219 | 0 | 0 | 0 |
| mixed | 16 | 37 / 37 / 35 | 0 | 0 | 0 |
| outlier-128 | 1 | 137 / 137 / 137 | 0 | 0 | 0 |
| outlier-128 | 16 | 24 / 18 / 18 | 112 | 0 | 2 |
| 8 | 1 | 135 / 135 / 135 | 0 | 0 | 0 |
| 8 | 16 | 22 / 15 / 15 | 128 | 0 | 0 |
| 127 | 1 | 137 / 137 / 137 | 0 | 0 | 0 |
| 127 | 16 | 24 / 17 / 17 | 128 | 0 | 0 |
| 128 | 1 | 139 / 139 / 139 | 0 | 0 | 0 |
| 128 | 16 | 26 / 26 / 26 | 0 | 0 | 0 |
| 129 | 1 | 142 / 142 / 142 | 0 | 0 | 0 |
| 129 | 16 | 27 / 27 / 27 | 0 | 0 | 0 |

With one 128 KiB outlier in a tree of 8 KiB files, the group with the
outlier skipped batching. The other seven groups remained eligible.
Across all 378 imports the probe issued one ledger GET per import and
12,978 ledger PUT attempts. All attempts matched confirmed edits.

The next experiment should leave one slot outside each batch. At 16
slots, groups of 15 could still fill while one delayed file occupies
a slot. Check the effect on PUTs for ordinary trees and on progress
with one or more delayed files.

## Method and reproduction

The [raw samples](samples.csv) include actual pause lengths, paired
peer wait and staging times, ledger edits and HTTP request counts.
Each measurement used a new process and RustFS bucket. The runner
rotated the three variants over six repetitions for the delayed-reader
sweep with 128 files and three for all other cases. The 15, 16 and
17-file controls ran at every delay. The table shows their 100 ms rows.

The runner checks participant counts, waits, bypasses, timing samples,
roots and chunk counts. An independent client verifies the full closure
and each import must leave the pin inventory empty. The probe counts
requests on `state/online-pins-v1` during import and lease cleanup.
Payload traffic and subsequent verification are outside the counts.

This run used Rust 1.96.0 and RustFS 1.0.1 on Linux x86-64 with
memory-backed temporary storage. The host was shared and the test
binary used the debug profile. Treat whole-import times as local
observations. The deadline only applies to waiting for group members.

From the repository root with GNU time and RustFS on PATH, run

```sh
export CARGO_PROFILE_DEV_DEBUG=0 RUST_MIN_STACK=16777216
cargo test --locked -p casita --lib --no-default-features --features s3,experimental \
  --no-run --message-format=json > /tmp/casita-bounded-build.jsonl
export TMPDIR=$(mktemp -d /dev/shm/casita-bounded.XXXXXXXX)
probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < /tmp/casita-bounded-build.jsonl)
"$probe" slow_reader pin_batch
python3 -m benchmarks.cli run s3-pin-window --probe-binary "$probe" --compare bounded \
  --files 128 --file-kib slow --file-concurrency 16 --repetitions 6 \
  --output /tmp/pin-bounded-slow.json
python3 -m benchmarks.cli run s3-pin-window --probe-binary "$probe" --compare bounded \
  --files 16 --file-kib slow --batch-boundaries --file-concurrency 16 --repetitions 3 \
  --output /tmp/pin-bounded-edges.json
for shape in mixed outlier-128 8 127 128 129; do
  python3 -m benchmarks.cli run s3-pin-window --probe-binary "$probe" --compare bounded \
    --files 128 --file-kib "$shape" --file-concurrency 1,16 --repetitions 3 \
    --output "/tmp/pin-bounded-$shape.json"
done
```
