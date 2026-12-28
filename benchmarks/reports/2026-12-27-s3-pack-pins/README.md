# Can a pack pin replace chunk pins?

**Keep chunk protection before reuse.** A staging pin can keep a pack
object in storage while vacuum removes one of its chunks from the current
catalog. A writer looking up an existing chunk needs both the chunk's
catalog entry and the selected pack's bytes. New chunks also enter staging
before their final pack identity is known.

## Vacuum check

The [vacuum test](../../../crates/casita/src/metadata/s3wal/coordination_tests.rs)
`pack_path_pin_retains_bytes_but_not_unpinned_chunk_entries`
uses s3wal with an in-memory object store. It publishes a multi-chunk blob
without a named root and checks that two different chunks share a pack.
It holds the original catalog and pack path in a staging lease and adds
an explicit pin for only the first chunk. This models the period before a
writer knows the identity of the complete blob it is constructing.

After another client vacuums, HEAD still succeeds on the original pack.
A fresh client can read the pinned chunk. The other chunk has no location
in the current catalog and lookup returns no bytes. After the lease is
released, another vacuum collects the remaining chunk.

The [collector](../../../crates/casita/src/repository/collection.rs)
marks chunk identities and expands known blob manifests.
It also checks chunk deletion claims against
[current pins](../../../crates/casita/src/metadata/pins.rs). Pack path
protection applies to retiring physical objects. A path alone does not
participate in either check on chunk identities. Changing this would
require a way to resolve pack membership during marking and to arbitrate
new pins against outstanding chunk deletion claims.

## RustFS measurements

The control imports 128 files into a fresh bucket. The reuse case seeds a
root, opens a separate client, forces every file to be read again and
publishes the same tree under a new name. Both use the normal scheduler
and pin protocol. The pack target is 16 MiB and the cache is 64 MiB.
Every reuse case required zero pack uploads. Only the measured import and
lease cleanup contribute to the HTTP counts.

Through 128 KiB, every batch containing chunks also protected another
resource. Removing chunk identities from those updates would leave every
ledger write in place for the observed grouping.

For 1 MiB files, serial reuse took a median of 528 pin PUTs, including
248 updates that protected chunks alone. With 16 concurrent files those
medians fell to 60 and 8.5. A useful next experiment is to submit the
blob and any ready chunk identities together as soon as the writer sees EOF.
Each chunk still needs durable protection before lookup or upload.

Each pair is **fresh / reuse**. Values are medians of two runs with reversed
order. Chunk counts are distinct identities confirmed by the staging lease,
including the directory. Pack PUTs count fresh upload attempts. Pin PUTs
count all attempts on `state/online-pins-v1`. The two batch columns count
successful staging updates containing at least one chunk and those
containing exclusively chunks. They exclude registration and release.
Actual savings would depend on how the grouping changes.

| File KiB | Concurrent files | Chunks | Pack PUTs | Pin PUTs | With chunks | Only chunks |
|---:|---:|---:|---:|---:|---:|---:|
| 8 | 1 | 129 | 1 | 135 / 135 | 129 / 129 | 0 / 0 |
| 8 | 16 | 129 | 1 | 22 / 20 | 16 / 14 | 0 / 0 |
| 127 | 1 | 129 | 1 | 137 / 136 | 129 / 129 | 0 / 0 |
| 127 | 16 | 129 | 1 | 24 / 19.5 | 16 / 12.5 | 0 / 0 |
| 128 | 1 | 129 | 2 | 139 / 138 | 129 / 129 | 0 / 0 |
| 128 | 16 | 129 | 2 | 26 / 21 | 16 / 12.5 | 0 / 0 |
| 129 | 1 | 130 | 2 | 142 / 141 | 129 / 129 | 1 / 1 |
| 129 | 16 | 130 | 2 | 27 / 21 | 17 / 12 | 0 / 0 |
| 511 | 1 | 263 | 4 | 399.5 / 401 | 160.5 / 163 | 143.5 / 146 |
| 511 | 16 | 263 | 4 | 56.5 / 42.5 | 31.5 / 29 | 1 / 0 |
| 512 | 1 | 263 | 5 | 415.5 / 415 | 159.5 / 161 | 158.5 / 159 |
| 512 | 16 | 263 | 4 | 58.5 / 46 | 30.5 / 27 | 2 / 3 |
| 513 | 1 | 279 | 5 | 496 / 485 | 221 / 215.5 | 220 / 212 |
| 513 | 16 | 279 | 4.5 | 66.5 / 55 | 28.5 / 24.5 | 5 / 9 |
| 1024 | 1 | 477 | 9 | 537 / 528 | 257 / 257 | 256 / 248 |
| 1024 | 16 | 477 | 9 | 73 / 60 | 25 / 25 | 9.5 / 8.5 |
| mixed | 1 | 194 | 3 | 219 / 217 | 154 / 154 | 51 / 50 |
| mixed | 16 | 194 | 3 | 35.5 / 29 | 20 / 19 | 0.5 / 0 |

All [72 samples in the table](samples.csv) recorded one pin ledger GET each, reopened
the expected root on an independent client, passed full closure verification
and left the ledger empty. Each fixture had a stable root and chunk count
across both concurrency settings, both modes and both repetitions. The mixed
fixture cycles through 8, 127, 128, 129 and 1024 KiB files.

## Sensitivity to the test environment

The table uses the full library test binary and memory-backed temporary
storage for RustFS and the fixtures. An [earlier 72-sample sweep](disk-samples.csv)
used disk-backed temporary storage under variable memory pressure. Its
binary excluded unrelated tests in a temporary copy. Both used the same
probe and vacuum test, the unoptimized test profile, Linux x86-64, Rust
1.96.0 and RustFS 1.0.1.

Every fixture had the same root and chunk count in both sweeps. Both
recorded one ledger GET per import and zero pack uploads during reuse.
The earlier sweep also had no chunk-only batches through 128 KiB. For
1 MiB files it recorded 248 chunk-only updates out of 528 ledger PUTs
during serial reuse and 11 out of 55.5 with 16 concurrent files, using
medians. Scheduling affects batch formation. Use timing only for diagnostics.

The earlier sweep rejected one 511 KiB run at the admission counter check.
The runner did not retain the rejected values, so the cause is unknown.
The disk results include the complete rerun with the same checks. The
runner now prints the counters on failure.

## Reproduce

From the repository root with GNU time and RustFS on PATH, build the full
library test binary and select the same probes. Omit the `TMPDIR` line
to use the default temporary filesystem.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 RUST_MIN_STACK=16777216
cargo test -p casita --lib --no-default-features --features s3,experimental \
  --no-run --message-format=json > /tmp/casita-pack-build.jsonl
export TMPDIR=$(mktemp -d /dev/shm/casita-pack.XXXXXXXX)
probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < /tmp/casita-pack-build.jsonl)
"$probe" pack_path_pin_retains_bytes_but_not_unpinned_chunk_entries
for kib in 8 127 128 129 511 512 513 1024 mixed; do
  python3 -m benchmarks.cli run s3-pin-window --compare packs --probe-binary "$probe" \
    --files 128 --file-kib "$kib" --file-concurrency 1,16 --repetitions 2 \
    --output "/tmp/pin-packs-$kib.json"
done
```
