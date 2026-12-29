# Where the RustFS requests go

All 48 imports made **zero GETs** after opening a fresh repository. The
first read of the shared pin ledger happens during open. A command starting
from scratch pays for both phases. With 128 files of 8 KiB and a 1 MiB pack
target, opening and importing took 42 requests. Running the complete
benchmark took 373. Two exhaustive closure checks accounted for 260 of 276
GETs.

These are medians from three runs per configuration on local RustFS 1.0.1,
based on Casita `a2cf5160` with the shared catalog bootstrap and request
instrumentation in this change. Each sample has an empty bucket, a single
writer, independent clients on reopen and zero payload cache capacity.
Concurrent writers, existing data and a populated payload cache can all
change the result. These counts cannot reconstruct an earlier bucket trace.

## One small import

| Phase | GET | HEAD | PUT | LIST | DELETE | POST | Total |
|---|---:|---:|---:|---:|---:|---:|---:|
| Create bucket | 0 | 0 | 1 | 0 | 0 | 0 | 1 |
| Open empty repository | 4 | 2 | 5 | 0 | 0 | 0 | 11 |
| Import | 0 | 4 | 27 | 0 | 0 | 0 | 31 |
| Prepare checkpoint and one delta | 2 | 2 | 28 | 0 | 0 | 0 | 32 |
| Count packs and delete advisory pointer | 0 | 0 | 0 | 1 | 0 | 1 | 2 |
| Cold open and two snapshots | 5 | 5 | 4 | 0 | 0 | 0 | 14 |
| Verify entire closure | 130 | 2 | 2 | 0 | 0 | 0 | 134 |
| Warm open and two snapshots | 5 | 5 | 4 | 0 | 0 | 0 | 14 |
| Verify entire closure again | 130 | 2 | 2 | 0 | 0 | 0 | 134 |
| Total | 276 | 22 | 73 | 1 | 0 | 1 | 373 |

* Import writes two payload packs, one WAL fragment, one manifest and
  23 updates to `online-pins-v1`. Its four HEADs check the manifest.
* Each reopen reads the manifest, two WAL fragments and the pin ledger.
  One more log GET returns 404. The three logical recovery reads remain
  a useful budget. Bootstrap admission and the two snapshot probes are
  included in the HTTP totals.
* Each closure check reads 129 ranges from payload packs for 128 files
  and their directory, plus one metadata shard. The two checks catch
  unreadable content after reopening. Keep them separate from import cost.

## Scale and design

| File KiB | Files | Pack target MiB | Packs | Import | Pin PUTs | Payload PUTs | Both checks | All GETs | All requests |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 | 127 | 1 | 1 | 29 | 22 | 1 | 266 | 274 | 369 |
| 8 | 127 | 16 | 1 | 29 | 22 | 1 | 266 | 274 | 369 |
| 8 | 128 | 1 | 2 | 31 | 23 | 2 | 268 | 276 | 373 |
| 8 | 128 | 16 | 1 | 29 | 22 | 1 | 268 | 276 | 371 |
| 8 | 129 | 1 | 2 | 32 | 24 | 2 | 270 | 278 | 376 |
| 8 | 129 | 16 | 1 | 30 | 23 | 1 | 270 | 278 | 374 |
| 8 | 512 | 1 | 5 | 89 | 76 | 7 | 1036 | 1044 | 1199 |
| 8 | 512 | 16 | 1 | 81 | 72 | 3 | 1036 | 1044 | 1191 |
| 127 | 128 | 1 | 15 | 74 | 44 | 24 | 268 | 276 | 416 |
| 127 | 128 | 16 | 1 | 33 | 24 | 3 | 268 | 276 | 375 |
| 128 | 128 | 1 | 17 | 80 | 47 | 27 | 268 | 276 | 422 |
| 128 | 128 | 16 | 2 | 37 | 26 | 5 | 268 | 276 | 379 |
| 129 | 128 | 1 | 17 | 84 | 50 | 28 | 272 | 280 | 430 |
| 129 | 128 | 16 | 2 | 41 | 28 | 7 | 272 | 280 | 387 |
| 1024 | 128 | 1 | 112 | 578 | 300 | 276 | 1022 | 1030 | 1672 |
| 1024 | 128 | 16 | 9 | 225 | 73 | 146 | 984 | 992 | 1283 |

Each column is a separate median. Import includes four HEADs and two WAL
PUTs in addition to the pin and payload PUTs. Pack boundaries and the
number of ledger edits can vary across repetitions.

Keep the existing 16 MiB remote pack target. For 128 one-MiB files it took
225 import requests versus 578 with a 1 MiB target. At 16 MiB, 128 of
146 payload PUTs wrote blob manifests. Changing pin coordination alone
cannot remove that cost.

A mutation already has a durable staging pin. Later edits extend its
protected resources as identities become known. A snapshot generation
cannot identify newly staged objects or reused chunks whose catalog entries
vacuum could retire. An unscoped hold could stall reclamation after a
writer crash because pins have no expiry. Keep the existing protection and
confirmation protocol. See [pin lifetimes](../../pin-ledger-protocol.md).

## Reproduce

Run from the repository root with RustFS on PATH. The debug build is for
counting operations. Elapsed times on this shared machine were excluded.

```sh
cargo build -p casita --no-default-features --features s3,experimental --example pack_index_rustfs
helper=${CARGO_TARGET_DIR:-target}/debug/examples/pack_index_rustfs
for kib in 8 127 128 129 1024
do
  files=128
  if [ "$kib" = 8 ]; then files=127,128,129,512; fi
  python3 -m benchmarks.cli run s3-pack-index --no-build --helper "$helper" \
    --files "$files" --targets-mib 1,16 --file-kib "$kib" --repetitions 3 \
    --output "benchmarks/results/kib-$kib.json"
done
```

[Samples](samples.csv) retain each repetition. [HTTP attempts](attempts.csv)
split them by phase, operation, key family and response status. LIST counts
ListObjects separately from GET. Pointer removal used a multi-delete POST.
The successful create-bucket PUT is counted once with SDK retries disabled.
The other requests are observed at dispatch below the retry loop. Expected
404s are included. No transport failures or 5xx responses were observed.

Both closures, request accounting and all 288 logical budget checks passed.
The benchmark drains asynchronous releases between phases. Earlier helper
versions read an unpinned checkpoint to initialize the catalog. Version 8
uses the same pinned catalog open as the S3 repository, so timings and the
phase of the first ledger GET differ from those older results.
