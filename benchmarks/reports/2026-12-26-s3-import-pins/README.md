# S3 import pin writes by file size

**Keep the default at 16 concurrent files.** With 1 MiB files and the
default 16 MiB pack target, increasing concurrency from 16 to 64 reduced
median pin PUTs from 71 to 47 (34%) and raised median peak RSS from
151.7 to 277.4 MiB (83%). The smaller 8 KiB files went from 23 to 11
PUTs and from 49.7 to 55.8 MiB.

For a tree of small files, try `--filesystem-concurrency 32` first. The
8 KiB fixture needed 13 PUTs at 32, just two more than at 64. For the
1 MiB files, a limit of 32 used about 96 MiB less peak memory than 64.
Choose a limit using a representative tree and the pack target you
use in production. The benchmark option is `--file-concurrency`.

## Measurements

Each cell lists medians at 16, 32 and 64 concurrent files in that order.
Each median covers three independent imports of 128 files. Ledger bytes
sum the encoded payloads of all pin PUT attempts during one import. Peak
RSS covers the helper process through both reopens, excluding the RustFS
server. See the [90 individual samples](samples.csv).

| Pack target | File size | PUTs at 16 / 32 / 64 | Ledger MiB at 16 / 32 / 64 | Peak RSS MiB at 16 / 32 / 64 |
|---:|---:|---:|---:|---:|
| 16 MiB | 8 KiB | 23 / 13 / 11 | 0.15 / 0.10 / 0.10 | 49.7 / 53.9 / 55.8 |
| 16 MiB | 127 KiB | 24 / 15 / 13 | 0.43 / 0.31 / 0.28 | 91.7 / 101.9 / 121.6 |
| 16 MiB | 128 KiB | 26 / 17 / 15 | 0.48 / 0.36 / 0.34 | 103.6 / 129.1 / 145.0 |
| 16 MiB | 129 KiB | 26 / 18 / 16 | 0.48 / 0.39 / 0.37 | 106.5 / 130.1 / 150.0 |
| 16 MiB | 1,024 KiB | 71 / 56 / 47 | 2.21 / 1.76 / 1.57 | 151.7 / 181.5 / 277.4 |
| 1 MiB | 8 KiB | 24 / 14 / 12 | 0.16 / 0.11 / 0.11 | 47.9 / 54.4 / 56.2 |
| 1 MiB | 127 KiB | 46 / 35 / 31 | 0.82 / 0.68 / 0.66 | 64.6 / 79.8 / 106.4 |
| 1 MiB | 128 KiB | 48 / 35 / 31 | 0.87 / 0.68 / 0.66 | 79.5 / 108.6 / 126.6 |
| 1 MiB | 129 KiB | 47 / 38 / 32 | 0.86 / 0.73 / 0.68 | 82.4 / 106.7 / 143.1 |
| 1 MiB | 1,024 KiB | 289 / 255 / 249 | 10.99 / 9.29 / 9.40 | 148.9 / 184.9 / 272.3 |

The pack target also matters. At 16 concurrent files, changing the pack
target from 1 to 16 MiB reduced pin PUTs for 1 MiB files from 289 to 71.
This was a larger reduction than changing file concurrency at either target.
A pack can exceed its target by one chunk.

The writer handles files shorter than half the default 256 KiB average
chunk size in a single fast path. Files of exactly 128 KiB enter the
streaming chunker. That changes buffering even when the file still fits
in one chunk. Multiple simultaneous uploads can share a staging lease
update only once their identities are known. Their scheduling affects
how many protections fit in each conditional write.

## Scope and reproduction

The debug helper from `3c2b8152` ran on Linux with RustFS 1.0.1. Each
case used a fresh bucket, one client, deterministic file contents and
the helper's disabled pack read cache. The 16 MiB target is the default
for remote packs. The 1 MiB target matches the earlier small-file sweep.
The host was busy and RustFS reported a temporary 503 during the 127 KiB
run. The saved times include stalls and should not be used to predict
throughput.

Every import made one logical GET of `online-pins-v1`. Counts include
pending lease releases and exclude retries inside the SDK, other objects
and reopen traffic. All 540 reopen request checks and all cold and warm
closure checks passed. The root for each file size matched across targets,
concurrency settings and repetitions.

Run from the repository root with RustFS on PATH. The original 1 MiB
target runs used separate invocations per file size. The combined command
below exercises the same matrix and checks root equality across targets.

```sh
cargo build -p casita --example pack_index_rustfs --no-default-features --features s3,experimental
benchmark run s3-pack-index --files 128 --file-kib 8,127,128,129,1024 \
  --targets-mib 1,16 --file-concurrency 16,32,64 --repetitions 3 \
  --no-build --helper "${CARGO_TARGET_DIR:-target}/debug/examples/pack_index_rustfs"
```
