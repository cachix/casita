# Grouping small-file reads before staging pin admission

**Keep the current scheduler.** Waiting for small-file readers to finish
together saved one ledger PUT per 128 files at 8 KiB and none at 127 KiB.
On the mixed tree, the median increased by one PUT. These small differences
are comparable to the variation between repeats of the streaming controls,
where no files participated.

## What happened at 16 concurrent files

- **8 KiB** · All four comparisons went from 23 to 22 PUTs. The grouped
  runs had 68 to 82 readers wait for a sibling.
- **127 KiB** · Between 98 and 111 readers waited. Every run still made
  16 batches containing chunks and 24 pin PUTs.
- **Mixed** · 52 files qualified. The control recorded 35, 37, 34 and 36
  PUTs and grouped reads recorded 37, 40, 36 and 36. Pairing repeated
  imports in order, none of the four grouped runs saved a PUT.

The group closes to new members at the first EOF. Its readers share a
wakeup, but scheduling, hashing and durable pin admission still happen
independently. Other requests can already join the existing pin queue
during a ledger write. Aligning reads does not guarantee one admission per
group. A single slow reader can also hold up its peers.

## Measurements

Each cell with two numbers gives the **control / grouped** medians of four
imports of 128 files. The order alternated in each pair. The wait column
counts readers that reached EOF before the last member, including readers
that resumed immediately afterwards. The control never waits at EOF.
See the [96 individual samples](samples.csv).

| File KiB | Concurrent files | Pin PUTs | Batches with chunks | Grouped EOF waits | Import ms | Peak RSS MiB |
|---:|---:|---:|---:|---:|---:|---:|
| 8 | 1 | 135 / 135 | 129 / 129 | 0 | 12099.1 / 11744.5 | 72.8 / 73.1 |
| 8 | 16 | 23 / 22 | 17 / 16 | 79 | 2300.0 / 2868.0 | 77.0 / 76.8 |
| 127 | 1 | 137 / 137 | 129 / 129 | 0 | 7231.8 / 7751.9 | 118.2 / 118.3 |
| 127 | 16 | 24 / 24 | 16 / 16 | 108.5 | 1755.9 / 1995.5 | 131.8 / 129.6 |
| 128 | 1 | 139 / 139 | 129 / 129 | 0 | 5808.1 / 6466.9 | 117.2 / 117.4 |
| 128 | 16 | 26 / 26 | 16 / 16 | 0 | 2006.2 / 1898.9 | 131.6 / 131.1 |
| 129 | 1 | 142 / 142 | 129 / 129 | 0 | 6253.8 / 6479.7 | 117.6 / 117.9 |
| 129 | 16 | 27 / 28 | 17 / 17 | 0 | 1668.2 / 1620.9 | 135.8 / 136.8 |
| mixed | 1 | 219 / 219 | 154 / 154 | 0 | 10880.7 / 9430.6 | 137.4 / 137.6 |
| mixed | 16 | 35.5 / 36.5 | 20.5 / 22 | 20 | 2838.9 / 2569.2 | 170.9 / 170.7 |
| 1024 | 1 | 537 / 535.5 | 257 / 255.5 | 0 | 30963.0 / 30529.6 | 170.4 / 169.9 |
| 1024 | 16 | 70.5 / 69 | 24 / 24 | 0 | 5032.3 / 4978.0 | 237.0 / 244.1 |

The mixed fixture cycles through 8, 127, 128, 129 and 1024 KiB files.
The streaming controls start at 128 KiB. No timer fired in either variant.
No serial reader waited for a sibling. Both variants use the normal
file slots, writer buffers, 16 MiB pack target and 64 MiB cache. The test
grouping hook has no effect on production builds.

Each process used an independent RustFS server and bucket. Counts cover
HTTP attempts on `state/online-pins-v1` during import through lease cleanup.
Each sample made one GET on that key. Every import left the pin ledger
empty, reopened the published root with a fresh client and passed full
closure verification. Root and admitted chunk count matched across all
16 runs of each fixture.

The host was shared and busy. Scheduling can change request counts even
for identical inputs. Import times and peak RSS are diagnostic only.
Linux peak RSS covers the test process through cleanup and excludes the
RustFS child. Compare variants within this sweep. The [timer sweep](../2026-12-26-s3-pin-window/README.md)
used a different compiler and build configuration.

## Reproduce

From the repository root with GNU time and RustFS on PATH. The measured
runs used Linux x86-64, Rust 1.96.0 and RustFS 1.0.1.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 RUST_MIN_STACK=16777216
cargo test -p casita --lib --no-default-features --features s3,experimental \
  --no-run --message-format=json > /tmp/casita-pin-build.jsonl
probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < /tmp/casita-pin-build.jsonl)
for kib in 8 127 128 129 mixed 1024; do
  python3 -m benchmarks.cli run s3-pin-window --compare grouped --probe-binary "$probe" \
    --files 128 --file-kib "$kib" --file-concurrency 1,16 --repetitions 4 \
    --output "/tmp/pin-grouped-$kib.json"
done
```
