# Batching small-file identities at pin admission

At 16 file slots, explicit batching reduced median pin PUTs from 20.5 to
15 for 128 fresh 8 KiB files and from 25 to 17 for 127 KiB files. All
20 pairs of imports with uniform small files used fewer PUTs in the
batched run. The benefit depended on having several eligible files at once.

## What changed

The [earlier experiment](../2026-12-27-s3-pin-opening/README.md) aligned
file reads at EOF. The scheduler could still let a writer reach the ledger
before siblings had enqueued their identities.

The new test-only variant divides each walk page into consecutive groups
bounded by the file concurrency. A small file enqueues its own pending pin
request, then waits for its group before competing for the ledger lock.
The normal leader collects the union. Other writers can still lead an
earlier update. There is no timer, second hash pass or new payload buffer.

An empty file or stream leaves the group when the chunker determines the
length class. Failed opens and cancelled futures release membership. The
queue retains a weak reference to each request, so a cancelled request
can disappear before the leader collects it. A conflicting deletion claim
still uses the existing per-request fallback. The probe defers the small
file's upload memory permit until after protection. The existing per-file
buffers remain live during the wait.

## RustFS results

The table shows median HTTP PUT attempts on `state/online-pins-v1` from
import through lease cleanup. Each cell covers four repetitions. Serial
imports had zero waits. The final column gives the median number of files
that waited at the queue in the concurrent batch variant.

| KiB per file | Serial control | Serial batch | 16 slots control | 16 slots batch | Queue waits |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 | 135 | 135 | 20.5 | 15 | 120 |
| 15 | 135 | 135 | 21 | 15 | 120 |
| 16 | 135 | 135 | 22.5 | 15 | 120 |
| 17 | 137 | 137 | 23.5 | 17 | 120 |
| 127 | 137 | 137 | 25 | 17 | 120 |
| 128 | 139 | 139 | 25 | 25.5 | 0 |
| 129 | 142 | 142 | 26.5 | 26.5 | 0 |
| mixed | 214 | 217.5 | 36.5 | 41.5 | 48.5 |

Each row represents 128 files. With 16 slots and uniform small files,
120 writers waited and eight groups of 16 files protected all 128 file
identities. The directory payload required a ninth update containing a
chunk. At 8 KiB, six further edits covered the staging and publication
snapshot pin lifetimes, the pack path and publication inputs. At 17 KiB
and 127 KiB the Bao pack and index needed two additional edits.

With 8 KiB files and 16 slots, 15 and 16 files each needed eight PUTs
with batching, compared with nine for the control. At 17 files, the
second group contained only one file and batching needed nine PUTs,
compared with a control median of ten. All groups completed, including
the partial groups.

## Why this stays in the benchmark

Mixed trees cycled through 8, 127, 128, 129 and 1024 KiB files. Only 52
files entered the queue barrier. Ledger PUTs increased in all four
concurrent comparisons. The median number of edits containing chunks rose
from 21 to 24.5, while both variants uploaded three data packs each time.
Waiting at a fixed group boundary can interfere with the rolling admission
of files as earlier uploads finish. The probe does not isolate a single
cause for the regression.

The 128 and 129 KiB controls had no queue waits. Streaming files can
batch multiple requests even at file concurrency one, which also accounts
for variation in serial mixed runs. The experiment ran independently of
the streaming optimization in [#137](https://github.com/cachix/casita/pull/137).

Keep the normal scheduler for now. A follow-up should compare groups
known to contain only small regular files with groups containing one slow
or streaming file. A walk-time size is a scheduling hint. The writer
must still derive the protected identities from the bytes it reads.

## Verification and reproduction

The [152 samples](samples.csv) use four alternating repetitions, a fresh
RustFS bucket per import and the same deterministic fixtures for both
variants. The runner checks root identity and chunk count. A separate
client reopened every root, verified its full closure and left an empty
pin inventory. Each import used one ledger GET. All 11,114 ledger PUT
attempts matched confirmed edits. Data pack uploads are counted separately.

The host ran Linux x86-64, Rust 1.96.0 and RustFS 1.0.1. The full library
test binary used Cargo's rustc arguments with a separate output, 256
codegen units and incremental compilation disabled. The host was under
variable CPU and memory pressure. Use the unoptimized timing and peak
RSS readings only for diagnostics.

From the repository root with GNU time and RustFS on PATH, run

```sh
export CARGO_PROFILE_DEV_DEBUG=0 RUST_MIN_STACK=16777216 CARGO_INCREMENTAL=0
cargo test --locked -p casita --lib --no-default-features --features s3,experimental \
  --no-run --message-format=json > /tmp/casita-batch-build.jsonl
export TMPDIR=$(mktemp -d /dev/shm/casita-batch.XXXXXXXX)
probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < /tmp/casita-batch-build.jsonl)
"$probe" pin_batch read_group late_chunk_joins ledger_edits_include
for kib in 8 127 16 17 128 15 129 mixed; do
  set --
  if test "$kib" = 8; then set -- --batch-boundaries; fi
  python3 -m benchmarks.cli run s3-pin-window --compare batch --probe-binary "$probe" \
    --files 128 --file-kib "$kib" --file-concurrency 1,16 --repetitions 4 "$@" \
    --output "/tmp/pin-batch-$kib.json"
done
```
