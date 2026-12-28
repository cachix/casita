# One slow reader stalls a full group of small files

Keep selective batching test-only. With 128 files, pausing the first
reader for 100 ms increased the median staging time of its 15 peers
from 8.67 ms with the current scheduler to 108.53 ms with batching.
The median wait at the group barrier alone was 100.22 ms. The current
scheduler finished staging 114 to 120 files before the first reader
resumed. Batching finished zero in all six runs.

The slow file and its 15 peers occupy all 16 file slots. Waiting for
every identity prevents any of those slots from opening up for the next
group. No waiter needs to hold a ledger lock or upload permit to cause
this stall.

## Results

Paired cells show medians for **control / selective batching**. Batch
wait applies only to selective batching. The control has no group
barrier. Delay is the requested pause before reading one file.

| Files | Delay (ms) | Batch wait (ms) | Peer staging (ms) | Staged before resume | Ledger PUTs | Import (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 15 | 0 | 0.00 | 8.77 / 8.29 | 0 / 0 | 8 / 8 | 76.67 / 76.25 |
| 15 | 10 | 0.00 | 8.35 / 8.21 | 14 / 14 | 9 / 9 | 79.32 / 78.46 |
| 15 | 100 | 0.00 | 9.14 / 9.33 | 14 / 14 | 9 / 9 | 174.69 / 173.00 |
| 16 | 0 | 0.39 | 9.20 / 11.29 | 0 / 0 | 8 / 8 | 86.30 / 100.65 |
| 16 | 10 | 10.00 | 8.72 / 18.65 | 15 / 0 | 9 / 8 | 84.37 / 85.99 |
| 16 | 100 | 100.21 | 9.60 / 110.28 | 15 / 0 | 9 / 8 | 185.98 / 190.96 |
| 17 | 0 | 0.37 | 9.29 / 11.47 | 0 / 0 | 9 / 9 | 97.74 / 105.69 |
| 17 | 10 | 10.03 | 9.40 / 17.77 | 13.5 / 0 | 10 / 9 | 88.67 / 89.55 |
| 17 | 100 | 100.14 | 9.52 / 109.17 | 16 / 0 | 10 / 9 | 182.87 / 193.60 |
| 128 | 0 | 0.29 | 8.57 / 8.73 | 0 / 0 | 22 / 15 | 182.81 / 151.00 |
| 128 | 10 | 9.63 | 9.63 / 19.47 | 13 / 0 | 23 / 15 | 202.19 / 177.82 |
| 128 | 100 | 100.22 | 8.67 / 108.53 | 118.5 / 0 | 23.5 / 15 | 186.27 / 260.15 |

With 15 files the root directory fills the last slot and disqualifies
the group. All 14 peers finished before the 100 ms pause ended in both
variants. With 16 files, batching held all 15 peers. With 17 files, it
also prevented the next file from starting.

For 128 files, batching saved seven median ledger PUTs without a pause.
It finished sooner in six of six pairs at 0 ms and five of six at
10 ms. At 100 ms it still used only 15 PUTs, but every batched import
took longer, by 63 to 89 ms. These three delays do not establish a
portable time limit for batching.

Across all 144 imports, the probe recorded one ledger GET per import
and 1,629 ledger PUT attempts, each matched to a confirmed edit. The
request counts exclude other bucket traffic.

A follow-up should let ready peers proceed when one reader stalls.
Measure how much of the PUT reduction survives, using the same delayed
reader and the mixed-tree controls.

## Method

The test opens the first file in a flat tree of deterministic 8 KiB files.
It pauses that task before the first read, leaving the executor free to
run other files. The zero-delay case skips the sleep. All runs used 16
file slots. The control uses the existing single yield. The test-only
`uniform` variant batches consecutive groups of known small files as in
the [selection experiment](../2026-12-28-s3-pin-uniform/README.md).

Each row combines six fresh imports per variant. The runner alternates
which variant runs first. Peer times are medians of the per-import
medians for the other files in the first group. Staging starts after
open and ends when the blob is staged. Group wait measures the part
spent waiting for the other members at the pin queue, before ledger
admission. Staged file counts include later groups and stop when the
first reader resumes. PUTs count HTTP attempts on
`state/online-pins-v1` through lease cleanup.

Each sample uses its own RustFS bucket and process. The runner checks
the root and chunk count across delays and variants for each file count,
checks the number of readers and waits, and validates paired timing
samples. A separate client verifies the full closure. Each import must
leave the pin inventory empty.

The [raw samples](samples.csv) include actual pause lengths, peer
timings in completion order and ledger edit counts. These measurements
use Linux x86-64, Rust 1.96.0, RustFS 1.0.1 and a debug test binary.
The host was shared and temporary storage was memory-backed. A
synthetic pause isolates the scheduling dependency. Absolute import
times depend on host load, storage and network latency.

## Reproduction

From the repository root with GNU time and RustFS on PATH, run

```sh
export CARGO_PROFILE_DEV_DEBUG=0 RUST_MIN_STACK=16777216
cargo test --locked -p casita --lib --no-default-features --features s3,experimental \
  --no-run --message-format=json > /tmp/casita-slow-build.jsonl
export TMPDIR=$(mktemp -d /dev/shm/casita-slow.XXXXXXXX)
probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < /tmp/casita-slow-build.jsonl)
"$probe" slow_reader pin_batch
python3 -m benchmarks.cli run s3-pin-window --probe-binary "$probe" \
  --file-kib slow --files 128 --file-concurrency 16 --batch-boundaries \
  --repetitions 6 --output /tmp/pin-slow.json
```
