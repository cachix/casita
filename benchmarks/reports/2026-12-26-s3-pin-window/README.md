# Does waiting for more staging pins save S3 requests?

**Keep the single yield and the default limit of 16 files.** Giving writers
4 ms to join an admission batch reduced median pin PUTs from 22 to 15 for
8 KiB files and from 24 to 17 for 127 KiB files. At 128 KiB it saved one
PUT. At 129 KiB it saved none. A fixed delay would also apply to serial
imports, where both nonzero windows caused 129 waits per import up to
129 KiB without saving a PUT.

## Results

Each row shows medians of three independent imports of 128 files. Values
within a cell follow the order **0 / 1 / 4 ms**. The control uses the
existing scheduler yield. The other cases count time spent waiting for
the previous ledger write towards the deadline. The [90 samples](samples.csv)
include import time and the root observed in each run.

| File KiB | Concurrent files | Pin PUTs | Batches with chunks | Timer waits | Peak RSS MiB |
|---:|---:|---:|---:|---:|---:|
| 8 | 1 | 135 / 135 / 135 | 129 / 129 / 129 | 0 / 129 / 129 | 74.8 / 74.6 / 74.8 |
| 8 | 16 | 22 / 17 / 15 | 16 / 11 / 9 | 0 / 7 / 9 | 79.1 / 79.0 / 78.9 |
| 127 | 1 | 137 / 137 / 137 | 129 / 129 / 129 | 0 / 129 / 129 | 120.1 / 119.6 / 119.1 |
| 127 | 16 | 24 / 24 / 17 | 16 / 16 / 9 | 0 / 2 / 9 | 134.1 / 133.9 / 132.9 |
| 128 | 1 | 139 / 139 / 139 | 129 / 129 / 129 | 0 / 129 / 129 | 119.8 / 118.9 / 118.8 |
| 128 | 16 | 26 / 26 / 25 | 16 / 16 / 15 | 0 / 1 / 3 | 133.1 / 133.7 / 133.6 |
| 129 | 1 | 142 / 142 / 142 | 129 / 129 / 129 | 0 / 129 / 129 | 119.6 / 119.4 / 119.6 |
| 129 | 16 | 27 / 27 / 27 | 17 / 16 / 16 | 0 / 1 / 3 | 138.3 / 138.0 / 138.9 |
| 1,024 | 1 | 537 / 526 / 411 | 257 / 246 / 131 | 0 / 84 / 129 | 173.5 / 174.5 / 175.1 |
| 1,024 | 16 | 72 / 72 / 72 | 25 / 25 / 25 | 0 / 1 / 1 | 234.4 / 235.1 / 239.1 |

The writer knows the blob and chunk identities together for files shorter
than 128 KiB. At 128 KiB it starts streaming, and blob protection can arrive
separately. At 16 concurrent files the 4 ms window reduced the 127 KiB case
from 16 to 9 batches containing chunks. At 128 KiB the change was from 16
to 15. The timer only applies when the request leading the batch includes
a chunk and its deadline has yet to expire.

A single large file can have several chunks in flight. With 1 MiB files
and one file at a time, the 4 ms window reduced median PUTs by 23%.
With 16 concurrent files, all three cases made a median of 72 PUTs.
Only one batch typically waited on a timer in each nonzero case.

A useful next experiment would group ready small-file requests before
issuing the first ledger update, with a bound on buffered bytes and
immediate progress for a lone writer. Compare it to the 0 ms control
on both sides of 128 KiB and with mixed file sizes.

## Scope and checks

Counts cover HTTP attempts on `state/online-pins-v1` during import and
lease cleanup. Every sample used one GET on that key. Opening the repository,
verifying the result and traffic on other keys are outside these counts.
The batch counters follow the staging lease so a background pack writer
leading a batch also counts any chunk requests it admits.

Each sample used a fresh process, RustFS instance and bucket, a 16 MiB
pack target and a 64 MiB cache. Every import left the pin ledger empty.
An independent client reopened the root and verified its full closure.
The root and number of admitted chunk identities matched across all
18 runs per file size.

The runs used a debug test binary on a shared Linux x86-64 host with
Rust 1.97.1 and RustFS 1.0.1. Scheduling affects which writers join a batch.
Peak RSS is the test process high-water mark through lease cleanup, excluding
the RustFS child. Treat timing and memory as indicative. Repeat on an idle
host with a release build and representative storage latency before changing
production behavior.

## Reproduce

Run from the repository root with GNU time and RustFS on PATH. The commands
use the same Cargo profile as the recorded samples.

```sh
cargo test -p casita --lib --no-default-features --features s3,experimental \
  --no-run --message-format=json > /tmp/casita-pin-build.jsonl
probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < /tmp/casita-pin-build.jsonl)
for kib in 8 127 128 129 1024; do
  python3 -m benchmarks.cli run s3-pin-window --compare timers --probe-binary "$probe" \
    --files 128 --file-kib "$kib" --file-concurrency 1,16 --repetitions 3 \
    --output "/tmp/pin-window-$kib.json"
done
```
