# Restricting pin batching to groups of small files

For 128 files of 8 KiB with 16 file slots, checking the group before
batching preserved the drop from 22 to 15 median ledger PUTs. A single
128 KiB file disabled batching for its 16-entry group. The other seven
groups still batched, bringing the median from 24 to 18 PUTs. On the
mixed fixture every group followed the ordinary scheduler.

## Selection rule

This test-only variant divides each walk page into consecutive groups
bounded by the file concurrency. A group qualifies if it has at least
two entries and every entry is a regular file that needs to be read,
with a known size from 1 byte to just below 128 KiB. The walk already
collected these sizes. A cache hit, directory, symlink, unknown size,
empty file or streaming file causes the entire group to skip batching.
Later groups retain their original positions. Concurrency one always
runs without batching.

The size check is a scheduling hint. The writer derives blob and chunk
identities from actual bytes, drops membership if the file grows to the
streaming threshold and requires durable protection before upload. The
existing pin queue handles cancellation and conflicts with deletion.
A small file that reads slowly can still delay its peers.

## Results at 16 file slots

The [main sweep](samples.csv) measured HTTP PUT attempts on
`state/online-pins-v1` during import and lease cleanup. Counts exclude
payload uploads. The control yields once. **All groups** uses the
[previous batching experiment](../2026-12-27-s3-pin-batch/README.md).
**Small groups only** is the new `uniform` variant. The last two columns
show participating files and waits for that variant. Each cell gives
the median of three runs with rotated order.

| Fixture | Files | Control | All groups | Small groups only | Files batched | Queue waits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 KiB | 15 | 9 | 8 | 9 | 0 | 0 |
| 8 KiB | 16 | 9 | 8 | 8 | 16 | 15 |
| 8 KiB | 17 | 10 | 9 | 9 | 16 | 15 |
| 8 KiB | 128 | 22 | 15 | 15 | 128 | 120 |
| 17 KiB | 128 | 25 | 17 | 17 | 128 | 120 |
| 127 KiB | 128 | 25 | 17 | 17 | 128 | 120 |
| 128 KiB | 128 | 27 | 27 | 26 | 0 | 0 |
| 129 KiB | 128 | 27 | 27 | 28 | 0 | 0 |
| mixed | 128 | 36 | 43 | 37 | 0 | 0 |
| outlier-127 | 128 | 24 | 17 | 17 | 128 | 120 |
| outlier-128 | 128 | 24 | 18 | 18 | 112 | 105 |
| outlier-129 | 128 | 22 | 18 | 18 | 112 | 105 |
| outlier-1024 | 128 | 24 | 20 | 20 | 112 | 105 |

For 128 files of 8 KiB, the median number of writes protecting blobs
and chunks fell from 16 to 9. The other six writes stayed the same.
Two registered pins, two released them, one protected the pack path
and one protected publication inputs. At 127 KiB the writes protecting
Bao, blob and chunk identities together fell from 16 to 8. Serial
imports of 8 KiB files used 135 PUTs in every variant.

Each outlier tree used 8 KiB files except for the middle file. Its size in
KiB appears in the fixture name. At 127 KiB all eight groups qualified.
At 128 KiB and above, only the outlier's group skipped batching, leaving
112 files in seven groups with 105 waits. At 15 files the root directory
fills the sixteenth slot and disqualifies the group. At 17 files, the
first 16 still qualify. This conservative policy gives up a potential
saving at the end of a directory.

The mixed tree cycles through 8, 127, 128, 129 and 1024 KiB files.
It includes 52 small files but no qualifying group. The initial medians
were 36, 43 and 37 PUTs. We ran a [second comparison](repeat.csv)
with nine additional repetitions to check the one-PUT difference.

The nine additional runs per variant gave medians of **36 for the
control, 41 for all groups and 36 for small groups only**. The combined
12 runs per variant had the same medians. Unrestricted batching cost
more than the control in every repetition. Selective batching matched
the control six times, used more PUTs five times and fewer once. It
had zero queue waits in all 12 mixed runs. The equal medians do not
guarantee equal request counts for individual imports.

Across 207 initial imports and 27 repeat imports, all 16,417 ledger
PUT attempts matched confirmed edits. Each import issued one GET on
the ledger. These counts cover only the pin ledger. Other bucket
traffic, including reads for verification, is outside the measurement.

Keep this variant test-only until we measure how much a single slow
small-file read delays the rest of its group.

## Scope and reproducibility

Each run used a fresh RustFS bucket and a separate process. The runner
checked the number of participants and waits against the fixture, using
the sorted filenames, page boundaries and final directory entry. Every
variant and concurrency produced the same root and chunk count for each
fixture. An independent client reopened the root and verified its full
closure. Each run left an empty pin inventory. The initial sweep included
serial controls on all 128-file fixtures.

The host ran Linux x86-64, Rust 1.96.0 and RustFS 1.0.1. The full library
test binary used Cargo's rustc arguments with a separate output, 256
codegen units and incremental compilation disabled. Host contention and
memory pressure varied. Use timing and peak RSS only for diagnostics.
The streaming changes in [#137](https://github.com/cachix/casita/pull/137)
were outside this benchmark branch.

From the repository root with GNU time and RustFS on PATH, run

```sh
export CARGO_PROFILE_DEV_DEBUG=0 RUST_MIN_STACK=16777216 CARGO_INCREMENTAL=0
cargo test --locked -p casita --lib --no-default-features --features s3,experimental \
  --no-run --message-format=json > /tmp/casita-uniform-build.jsonl
export TMPDIR=$(mktemp -d /dev/shm/casita-uniform.XXXXXXXX)
probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < /tmp/casita-uniform-build.jsonl)
"$probe" pin_batch read_group late_chunk_joins ledger_edits_include
for kib in mixed outlier-128 8 outlier-127 outlier-129 outlier-1024 127 17 128 129; do
  set --
  if test "$kib" = 8; then set -- --batch-boundaries; fi
  python3 -m benchmarks.cli run s3-pin-window --compare uniform --probe-binary "$probe" \
    --files 128 --file-kib "$kib" --file-concurrency 1,16 --repetitions 3 "$@" \
    --output "/tmp/pin-uniform-$kib.json"
done
python3 -m benchmarks.cli run s3-pin-window --compare uniform --probe-binary "$probe" \
  --files 128 --file-kib mixed --file-concurrency 16 --repetitions 9 \
  --output /tmp/pin-uniform-repeat.json
```
