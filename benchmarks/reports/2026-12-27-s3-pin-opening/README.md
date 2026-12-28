# Where small-file pin writes go

Keep the existing single yield. Waiting for in-flight file opens saved
one median PUT at 8 KiB in the first sweep and cost one in the repeat.
On a mixed tree it cost one and two PUTs respectively. A slow open can
also delay every small file already waiting at EOF.

## Accounting for 22 PUTs

For 128 fresh 8 KiB files with 16 file slots, each control run in the
[repeat sweep](samples.csv) made one GET and 22 PUTs on
`state/online-pins-v1` during import and lease cleanup.

| Confirmed ledger operation | PUTs |
| --- | ---: |
| Register the staging pin and release it after use | 2 |
| Protect blob and chunk identities together, including the directory payload | 16 |
| Protect the pack path | 1 |
| Protect publication inputs by object key | 1 |
| Register the publication snapshot and release it after use | 2 |
| **Total** | **22** |

The 16 mixed edits covered 129 chunk identities. With a single file
slot those same identities required 129 separate edits, bringing the
total to 135. No batch protected chunks alone in either case. The pack
upload itself goes to another key and is excluded from this table.

The snapshot pair explains the two writes outside the staging lease in
every initial sample. [Publication](../../../crates/casita/src/repository/mutation.rs)
acquires a snapshot under the commit lock and keeps its pin through the
commit. Its lifetime lets the next publication select a new catalog
without retaining every previous catalog for the full import.

At 16 KiB, the repeat control still took a median of 22 PUTs. At 17 KiB,
the file batches also protected Bao outboard paths. These paths fit
into the existing blob and chunk edits. The two additional PUTs protected
the Bao pack and its index. The serial control rose from 135 to 137.
At 128 KiB this fixture also needed a second data pack and a second Bao
pack. Files of 128 KiB and above skip the EOF wait.

## Comparison

Each cell gives median ledger PUT attempts across three repetitions
at concurrency 16. The serial column uses the repeat sweep, where all
three variants had the same median and zero EOF waits.

| KiB per file | Initial control | Grouped | Opening | Repeat control | Grouped | Opening | Serial |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 22 | 21 | 21 | 22 | 23 | 23 | 135 |
| 15 | 22 | 23 | 23 | 22 | 23 | 23 | 135 |
| 16 | 22 | 20 | 22 | 22 | 23 | 23 | 135 |
| 17 | 25 | 25 | 25 | 24 | 25 | 25 | 137 |
| 127 | 24 | 24 | 23 | 24 | 21 | 24 | 137 |
| 128 | 26 | 26 | 26 | 26 | 26 | 26 | 139 |
| 129 | 28 | 28 | 28 | 27 | 27 | 27 | 142 |
| Mixed | 36 | 35 | 37 | 35 | 38 | 37 | 219 |

The control yields once before collecting pending protection requests.
`grouped` joins after open. `opening` joins as soon as the task starts
opening a file in its existing slot. The first EOF closes the group.
Empty and streaming files leave on open. The writer still requires
durable protection before dependent storage I/O. None of these variants
uses a timer. Mixed inputs cycle through 8, 127, 128, 129 and 1024 KiB.

In the repeat at 8 KiB, a median of 108 readers waited in each grouped
variant. Both still needed 17 blob and chunk edits compared with 16 for
the control. Releasing readers together leaves batch formation up to
the scheduler. A more direct experiment would submit a bounded set of
known small-file identities in one protection call before uploading
those files. It would need to respect memory limits, cancellation and
conflicts with collection.

## Checks and limitations

Both sweeps used 128 files, rotated variant order, a fresh RustFS bucket
per sample and a separate client to reopen the root and verify its
closure. Each run left an empty pin inventory. The roots and chunk
counts matched for every fixture across both sweeps. All 288 imports
made one ledger GET each.

The [initial sweep](initial.csv) used the staging counters in
[`fc839009`](https://github.com/cachix/casita/commit/fc8390098cb1eeb9ea43ac0bcf8d29ec4fc93f28). It retains
aggregate counters only because a digest shard named `b3` could confuse
the initial path classifier. The [repeat](samples.csv) counts each
successful conditional ledger write, including background operations.
It reads the storage kind relative to the end of the path. All 12,457
PUT attempts in the repeat matched confirmed edits. Each `edits_` column
counts one combination of resources. For instance, `blob` denotes a
logical identity and `blobs` denotes a physical manifest path.
`other_puts` is the difference between HTTP attempts and confirmed edits.

These were unoptimized full library test builds on a shared Linux x86-64
host with Rust 1.96.0, RustFS 1.0.1 and memory-backed temporary storage.
For the repeat, we compiled the full library test binary directly with
Cargo’s rustc arguments, a separate output directory, 256 codegen units
and incremental compilation disabled. Host contention
varied. Compare variants within each sweep and use timing only for
diagnostics. These measurements use the benchmark branch without the
separate change to streaming uploads in [#137](https://github.com/cachix/casita/pull/137).

## Reproduce the ledger sweep

From the repository root with GNU time and RustFS on PATH, run

```sh
export CARGO_PROFILE_DEV_DEBUG=0 RUST_MIN_STACK=16777216 CARGO_INCREMENTAL=0
cargo test --locked -p casita --lib --no-default-features --features s3,experimental \
  --no-run --message-format=json > /tmp/casita-opening-build.jsonl
export TMPDIR=$(mktemp -d /dev/shm/casita-opening.XXXXXXXX)
probe=$(python3 -c '
import sys
from benchmarks.suites.pack.catalog import parse_probe_binary
print(parse_probe_binary(sys.stdin.read()))
' < /tmp/casita-opening-build.jsonl)
"$probe" read_group late_chunk_joins ledger_edits_include
for kib in 8 127 16 17 128 15 129 mixed; do
  python3 -m benchmarks.cli run s3-pin-window --compare opening --probe-binary "$probe" \
    --files 128 --file-kib "$kib" --file-concurrency 1,16 --repetitions 3 \
    --output "/tmp/pin-opening-$kib.json"
done
```
