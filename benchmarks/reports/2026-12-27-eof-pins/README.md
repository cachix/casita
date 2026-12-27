# Sharing pin updates at EOF

A chunk can be emitted before EOF and still be waiting for hashing when
the writer learns the blob identity. The writer now checks for that
identity when each chunk hash becomes ready. It includes the blob and any
Bao root path in the chunk's protection request. A chunk smaller than the
completed input proves the writer also needs a manifest, so the request
includes that path. Single-chunk blobs still omit the manifest.

The writer never waits for EOF to start an upload. Each chunk must still
have durable protection before a lookup or upload. When every upload
started before EOF, the final check protects the blob and its paths.
Already confirmed identities cost no additional ledger write.

## RustFS imports

Median pin ledger PUTs for 128 files of 1 MiB each fell from **71 to 53**
with 16 concurrent files and **523.5 to 272** with one file at a time.
Serial imports through 128 KiB were unchanged. In these smaller fixtures
the writer already protected each blob alongside its sole chunk.

Each cell shows **before / after** for two repetitions per writer. Only
HTTP PUT attempts on `state/online-pins-v1` during import and lease release
are counted. The fresh case starts with an empty bucket. The reuse case
forces a reread with a new client after seeding the same data under
another root. The order of fresh and reuse reverses on the second pass.

| File KiB | Serial fresh | Serial reuse | 16 files in flight, fresh | 16 files in flight, reuse |
|---:|---:|---:|---:|---:|
| 8 | 135 / 135 | 135 / 135 | 22 / 22.5 | 20 / 18 |
| 127 | 137 / 137 | 136 / 136 | 24 / 24 | 20.5 / 20.5 |
| 128 | 139 / 139 | 138 / 138 | 25.5 / 25 | 20 / 20 |
| 129 | 142 / 140 | 141.5 / 139 | 28.5 / 27 | 21 / 21.5 |
| 511 | 373 / 146 | 371 / 146.5 | 56.5 / 36 | 44.5 / 27 |
| 512 | 394.5 / 148 | 402 / 146.5 | 60 / 38 | 45.5 / 28 |
| 513 | 467 / 199.5 | 460.5 / 203 | 61 / 40 | 51 / 30.5 |
| 1024 | 523.5 / 272 | 497.5 / 248.5 | 71 / 53 | 61 / 36.5 |
| mixed | 217 / 164 | 212.5 / 161.5 | 34 / 27.5 | 28.5 / 24 |

All [144 imports](s3.csv) used one ledger GET each, reopened the expected
root with an independent client, passed full closure verification and
released all pins. Roots and distinct chunk counts matched across writers,
concurrency settings and modes for every fixture. Reuse uploaded zero
packs. The mixed fixture cycles through 8, 127, 128, 129 and 1024 KiB.

## Upload slots and early progress

The local fixture uses a 1,024-byte average chunk size and 16 files per
sample. A 2,048-byte chunk fills FastCDC's input buffer before EOF is
observed. With one upload slot, its protection must complete before the
writer can advance. With two slots the writer can observe EOF while that
chunk is queued. At 2,049 bytes it can also protect the manifest path
with the tail. The default limit is 32 slots per writer.

At the default upload limit the 2,049-byte case fell from 48 to 16 edits.
With one slot the same case fell from 49 to 32. The tail can share
protection with the blob and manifest even when the first chunk cannot.

Each pair is **before / after**, in median revisions of the durable
pin ledger over two repetitions. The [168 samples](local.csv) check exact
readback through a reopened store, duplicate identity without further
edits and release of every pin. The packed fixture uses local catalog
publication on both sides. A plain local object store cannot perform
the conditional catalog updates required by the remote publication path.

| Bytes per file | Layout | 1 slot | 2 slots | 32 slots |
|---:|---|---:|---:|---:|
| 64 | loose | 16 / 16 | 16 / 16 | 16 / 16 |
| 64 | packed | 16 / 16 | 16 / 16 | 16 / 16 |
| 511 | loose | 16 / 16 | 16 / 16 | 16 / 16 |
| 511 | packed | 16 / 16 | 16 / 16 | 16 / 16 |
| 512 | loose | 16 / 16 | 16 / 16 | 16 / 16 |
| 512 | packed | 16 / 16 | 16 / 16 | 16 / 16 |
| 513 | loose | 16 / 16 | 16 / 16 | 16 / 16 |
| 513 | packed | 16 / 16 | 16 / 16 | 16 / 16 |
| 2047 | loose | 16 / 16 | 16 / 16 | 16 / 16 |
| 2047 | packed | 16 / 16 | 16 / 16 | 16 / 16 |
| 2048 | loose | 32 / 32 | 32 / 16 | 32 / 16 |
| 2048 | packed | 32 / 32 | 32 / 16 | 32 / 16 |
| 2049 | loose | 49 / 32 | 48 / 16 | 48 / 16 |
| 2049 | packed | 49 / 32 | 48 / 16 | 48 / 16 |

The regression test `manifest_claim_blocks_only_chunks_still_pending_at_eof`
holds a deletion claim on the manifest path. With one slot the first
chunk finishes, while the tail and blob remain unprotected and the tail
is absent from storage. With two slots neither chunk reaches storage
during the claim. Releasing it lets both writers finish with exact readback.

## Reproduce

The measurements used Linux x86-64, Rust 1.96.0, RustFS 1.0.1, the
unoptimized test profile and memory-backed temporary storage. Host load
varied during the runs. Both baselines used full test binaries. The
RustFS baseline ran first.
The candidate used a temporary copy with unrelated tests disabled after
a full build was terminated. Both writers used the same RustFS probe
and settings. Scheduling changes the way requests
combine. Small differences can be noise. Timings are diagnostic only.

Use the benchmark commit and the production change from this PR as the
two revisions. The local suite is registered in `benchmark all`. To run
the RustFS comparison, apply the test instrumentation from
[PR #133](https://github.com/cachix/casita/pull/133) to both revisions.
The commands below use disposable worktrees, GNU time and RustFS on PATH.

```sh
set -eu
work=$(mktemp -d)
export TMPDIR=$(mktemp -d /dev/shm/casita-eof.XXXXXXXX)
export CARGO_PROFILE_DEV_DEBUG=0 RUST_MIN_STACK=16777216
probe_commit=7151f4dbce807a85a794d02ef4f822c45eb03708
git fetch origin pull/133/head
git diff dab7168273bad091eb1c8603d65356ed1deafedc "$probe_commit" -- \
  crates/casita/src benchmarks/all.py benchmarks/manifest.json \
  benchmarks/suites/pin_window.py > "$work/probe.patch"
for rev in dd4a08f0b8fab8dc017c57881ffa1777ceaa3f6d e77a9beb2d2fa27518837e4f572f1f161839817d; do
  git worktree add --detach "$work/$rev" "$rev"
  (
    cd "$work/$rev"
    git apply "$work/probe.patch"
    cargo test -p casita --lib --no-default-features --features s3,experimental \
      --no-run --message-format=json > "$work/$rev.jsonl"
    probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < "$work/$rev.jsonl")
    python3 -m benchmarks.cli run small-blob-pins --profile smoke \
      --probe-binary "$probe" --repetitions 2 --output "$work/$rev-local.json"
    python3 -m benchmarks.cli run s3-pin-window --compare packs --files 128 \
      --file-concurrency 1,16 --repetitions 2 --probe-binary "$probe" \
      --output "$work/$rev-s3.json"
  )
done
```
