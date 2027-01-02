# Benchmark suite

## Local metadata cache

Build the probe and run it against fresh temporary repositories. The default
standard matrix includes 100,000 records of 16 KiB each and needs several GiB
of free space. Use a volume below the local disk-pressure threshold so autonomous
trimming does not invalidate the readback checks. If this checkout has no
Cargo.lock, the investigation includes the exact dependency lock used here.

If the fixture volume has reached 80% usage, use `--recent-trim` to
isolate publication or contention. This explicitly simulates the existing
60-second maintenance cooldown by touching the advisory trim marker every
30 seconds in the private fixture. It applies to cache, sorted, planned,
planned-all, held, layout, threads and processes. It does not measure admission under
disk pressure. Each raw result records whether this control was active.
For `benchmark all`, set `CASITA_BENCH_LOCAL_CACHE_RECENT_TRIM=1` for the
same control. It defaults to off.

```sh
test -e Cargo.lock || gzip -dc benchmarks/reports/2026-12-27-local-cache/Cargo.lock.gz > Cargo.lock
cargo build --release --locked --no-default-features --features native,experimental --example local_cache
benchmark run local-cache --probe-binary target/release/examples/local_cache \
  --profile smoke --repetitions 1 --output /tmp/cache.json
benchmark all --suites local-cache --bin-dir target/release/examples --output /tmp/cache-all
```

Add `--baseline-binary PATH` to alternate two builds on identical inputs.
Use `--work-dir PATH` for the fixture filesystem. Select individual workloads
with repeatable `--case MODE,RECORDS,BYTES,WRITE_WIDTH`. For example,
`--case cache,2150,0,1536` exercises the synthetic evaluator distribution.
The zero selects mixed sizes averaging 832 B, including a 1-in-32 tail of
8 KiB. It models precompressed application bytes at an assumed 3 to 1 ratio
for the 4 MiB uncompressed budget. Values and binary keys are deterministic.
Each record has a corresponding potential blob root to remove. Casita's
4096-change cap allows at most 2048 such pairs. The probe waits for each
publication. It does not time evaluator work, LZ4 or overlap with evaluation.

The cache fixture measures initialization, empty misses, insertion, last-handle
drop, reopen, restart reads, misses in a populated store, hits, alternating
misses and hits, retained snapshots, identical and changed overwrites, a 1%
edit, complete readback, flush and trim. The held variant retains the initial
snapshot across inserts. The sorted variant orders the same keys across
commit boundaries and times the global sort separately. It leaves the
incremental edit order unchanged. The transition case publishes a real staged blob
under multiple roots and replaces it with inline values. Concurrent tasks and
child processes race a conditional batch, then publish disjoint ranges while a
reader checks atomic visibility. The controls measure setup costs and compare
physical layouts with an offline SQLite copy of the closed fixture. The
layout case repeats the cache workload and copies its survivors after trim. The SQL
case isolates Turso preparation, execution and commit at eight widths, and
tests checkpoints from 999 through 1002 and from 1999 through 2001 frames.
Separate cases at 1900 through 1903 pages measure WAL frames written
before commit when dirty pages spill. A 1999-page control repeats the
transaction with a 4096-page cache to isolate the checkpoint limit.

The `refresh,2150,0,22` case populates the store in batches of up to 1,536,
then republishes every record in 22-record commits, first with identical
values and then with changed values. Each pass ends with a separately timed
flush that must truncate the WAL. The probe checks generations, roots and
all values, reopening for the final readback. The standard profile includes
single-record writes and widths 31, 32 and 33. Use `--trace-sync` to count
database syncs within the commit windows separately from the flushes.
The [cache refresh report](reports/2026-12-29-cache-refresh/README.md)
compares both checkpoint limits and includes raw traces and commands.

The `lookup,2048,768,1` case compares indexed outer joins, indexed cross joins
and `UNION ALL` for batches of 16, 32 and 64 keys. It checks query plans,
ordinals, returned bytes and row counts at 0%, 50% and 100% hit rates. A
separate control in the same case measures prepared transaction statements on a
query-only connection. See the [Turso read CPU report](reports/2026-12-28-turso-cpu/README.md)
for the repository comparison and reproduction commands.

The `planned` case uses `experimental::cache_population_batches` for the
initial population only. The `planned-all` case also plans both full
replacements, keeping the incremental edit in the original order. Compare
them with `cache` in the same release binary. The `plan` samples measure
validation and sorting separately from publication. Include these in
bulk totals. The planner counts keys and values against its 4 MiB limit.
For mixed sizes it conservatively allows one third of that budget to
model the same expansion as `cache`. Verify commit sizes when comparing
workloads where the byte limit binds. The
[ordered population report](reports/2026-12-27-ordered-cache/README.md)
includes a reversed-order comparison and the peak memory cost.

In the JSON, each process has raw samples plus per-operation totals and
nearest-rank latency percentiles with at least 2, 20 and 100 calls for p50,
p95 and p99. Inputs and validation are outside timed repository operations.
CPU is process-wide. Linux additionally reports the process peak RSS,
task scheduler delay and kernel-accounted bytes written. WAL and database
sizes are file lengths at phase boundaries. Use a separate Linux
`--trace-sync` run for successful fsync and fdatasync times. The tracer uses
strace's syscall filter to limit tracing overhead. The `--pressure` option
continuously overwrites and syncs a private 1 MiB file
on the fixture volume, waiting 5 ms after each sync. On glibc systems,
use `--allocations` with an explicit single-process case for a separate
libmemusage run. Both instrumentation modes affect latency.

See the [local cache investigation](reports/2026-12-27-local-cache/README.md)
for workload details, limitations and the paired procedure.

## Retention sets

Run `cargo bench --no-default-features --features native,experimental --bench retention_set`
or append `-- --test` for correctness only. The cases also run in
`benchmark all --suites core-primitives`.

The memory and local cases replace one member of a flat selection of existing
raw blobs. `manual` uses a sorted slice, `LinkedObject::encode`, `stage_object`
and `publish_rooted`. `replace` uses `stage_linked` on an ordered set
and the same `publish_rooted` call.
`unchanged` republishes the current set with the same helper. At 32, 256,
1024 and 4096 members, `grouped` prepublishes the stable members as one
linked object. Each replacement then links to that group and the changing
blob. This assumes one known changing slot. Each run starts
with a warm repository. The timer includes session acquisition through root
publication and excludes preparing the input, draining lease releases,
correctness checks and collection.

An independent root keeps all candidate blobs available. Rotate through 33
choices and collect every 32 replacements so the next manifest has no cached
closure. Each iteration checks that condition, the resulting root, canonical
key, exact links and payload length. The 256-key traversal batch and the
64 and 128 KiB payload boundaries are covered on both sides. A v1 manifest
of these blob keys takes 33 + 70 × members bytes before compression.

## Packed reader demand progress

`benchmark run pack-demand-progress` fills a delivery channel while its
prefetched window handle is left unpolled. Independently running windows must
release their I/O slots so a demanded chunk can complete. Cases with 2, 3, 4,
and 8 speculative requests cover both sides of the four-request limit; range
GETs are delayed by 100 ms. Every case verifies the demanded bytes and digest,
releases the blocked channel, joins the window, and checks that every request
and compressed-buffer permit is returned. Cancellation is also covered by the
packed-fetch seek and park tests. The suite is included in `benchmark all`.
Its timings measure demand progress, not storage throughput.

```sh
benchmark run pack-demand-progress --repetitions 3 --output /tmp/demand-progress.json
benchmark all --suites pack-demand-progress --output /tmp/demand-progress-all
```

Use `--probe-binary` and `--no-build` with an existing Casita library test binary.

For storage throughput, build `crates/casita/examples/packed_archive_read.rs`
with identical release flags for each revision:

```sh
cargo build --release -p casita --no-default-features \
  --features native,experimental --example packed_archive_read
```

Copy each resulting binary before changing revisions. Compare an existing repository
blob with alternating process order, one excluded warmup per revision, and
verified EOF plus expected size on every read:

```sh
benchmark run pack-demand-progress \
  --archive-binary serial=/path/to/serial-probe \
  --archive-binary demand-slot=/path/to/fixed-probe \
  --repository /path/to/repository --object-key casita.blob.v1:KEY \
  --expected-bytes 799102676 --repetitions 6 --output /tmp/archive-comparison.json
```

The archive mode reuses the registered suite and retains failed reads/timeouts.
Its page cache is uncontrolled, so report warm process reads separately from
cold storage or latency-shaped network measurements. It does not measure FUSE.

## Packed reader latency

`benchmark run pack-demand-latency` reads deterministic incompressible blobs
through the production packed reader over an in-memory object store. A calibrated
per-GET delay models request latency. It does not model TCP, shared bandwidth,
disk, or FUSE. Cold means a fresh Casita compressed-chunk cache. Every read must
match the expected bytes and an independent BLAKE3 digest. A fitting warm cache
must issue zero pack GETs. Failures and timeouts remain in the raw report.

The standard sizes 15/17 and 63/65 MiB straddle the 16 MiB fetch-window and
64 MiB shared-buffer boundaries. Cache capacities zero and 192 MiB cover
origin reads and fully fitting cached reads. Three binaries rotate through all
six process orders; two binaries alternate. Fixture setup is outside the read
timer and uses the unthrottled backend. Build each revision with identical flags:

```sh
cargo build --release -p casita --no-default-features \
  --features native,experimental --example packed_read_latency
benchmark run pack-demand-latency --profile standard --repetitions 3 \
  --probe-binary /path/to/fixed --baseline-probe-binary /path/to/serial \
  --original-probe-binary /path/to/original --no-build \
  --delay-ms 0,20,80 --cache-mib 0,192 --output /tmp/packed-latency.json
benchmark all --suites pack-demand-latency --output /tmp/packed-latency-all
```

The suite is registered for `benchmark all`; its bounded smoke matrix includes
1, 17, and 65 MiB at zero and 20 ms. Successful-read medians must be accompanied
by failure counts. They cannot characterize a variant that stalls.

The retained [2026-10-02 report](reports/2026-10-02-demand-request-slot/get-delay.json)
contains 432 verified reads across original, serial, and demand-slot readers,
with three repetitions per case on one Linux host. At 20 ms per GET, reserving
one demand slot increased cold origin-read time by 11–19% against the original;
at 80 ms, by 16–26%. Zero-delay cases showed no slowdown, and every fitting
warm cache issued zero pack GETs. This small deterministic fixture did not
reproduce the real repository's deadlock. These numbers describe this request
latency model and do not predict shared-bandwidth or real-S3 throughput.

The [2026-10-04 refactor report](reports/2026-10-04-prefetch-progress/get-delay.json)
compares independently running prefetch windows with the reserved-slot fix and
the original four-slot reader. All 432 reads passed verification. At 80 ms per
GET, cold read times were 13–22% lower than the reserved-slot fix and within
about 6% of the original. Zero-delay and 20 ms cases varied between cells; no
claim of zero scheduling overhead follows from these three-run medians. Builds
were running on this host during the comparison. Warm fitting-cache reads all
issued zero pack GETs. Use `--variant-binary LABEL=PATH` for named controls.

## s3wal commit preparation

`benchmark run s3wal-commit-preparation --iterations 100 --output /tmp/s3wal-commit-preparation.json`
compares the previous tail cloning and serializer with the current production
preparation helpers in the same executable, alternating their order. Cases cover
collection, 8 versus 9 deltas, and encoded records one byte below, exactly at,
and one byte above the 1 MiB limit. Every iteration checks identical checkpoint
selection and record bytes, and accepted tails must decode to the exact input.
The prior tail contains object records, root changes, validation keys, and a
payload catalog byte field. These are codec fixtures, not repository imports.

Input construction and correctness checks are outside timing. The reported
nanoseconds are totals across `iterations`, covering tail preparation, copies,
and encoding, without WAL append, shard compaction, retry admission, or S3 I/O.
Use an optimized test executable for performance comparisons. The suite runs in
`benchmark all --suites s3wal-commit-preparation --output /tmp/s3wal-preparation-all`;
`--bin-dir` may supply an existing `casita-lib-test` executable. Standalone runs
accept `--probe-binary`. Both runners retain raw timings and correctness gates.

## Raw blob closures

`benchmark run raw-blob-closures --blobs 8192 --output /tmp/raw-blob-closures.json`
publishes raw blobs in batches of 512, 1024 and 4096 to memory, local Turso and
in-memory s3wal repositories. Each batch is published as an import's
filesystem-constructed closure, the path that formerly stored a 70-byte witness
per blob; the batch sizes straddle the roughly 700- and 1,100-blob points where
those witnesses would cross s3wal tail limits. The same batches are then
republished unchanged, which must insert no objects, so s3wal deltas carry none,
and a disjoint range is published unrooted as a control that never stored blob
witnesses. Every case gates the inserted counts, that no blob in either range
gained a closure witness, that an incremental check of a directory rooted over
the first 1024 blobs settles at the root's witness, and that an audit of it
still reaches every blob. s3wal cases report fragment and shard writes and
stored bytes for the constructed, republished and unrooted phases. Nanoseconds
are totals across `--blobs`, which must be at least 4096 so every batch is
full; the smoke profile uses exactly that. The suite runs in
`benchmark all --suites raw-blob-closures`; `--bin-dir` or `--probe-binary` may
supply an existing `casita-lib-test` executable, which must be built with the
`s3` feature so the s3wal cases run.

## s3wal staging admission

With RustFS on PATH, run
`benchmark run s3wal-staging --output /tmp/staging.json` or
`benchmark all --suites s3wal-staging`.

The probe opens a mutation session on an empty log, after publishing one
blob, at eight deltas and after the ninth commit checkpoints the blob.
It counts HTTP attempts on the state pin ledger during admission only.
All four cases require one conditional PUT each. The first session reads
the ledger once. Later sessions on the same client must reuse the version
from the last successful PUT without another GET, including after rollover.

The probe inspects the live staging pin for the catalog and every referenced
shard, then closes the session and checks that no pin remains. The counts
exclude setup, validation and release. Total elapsed time includes those
steps and RustFS startup.

## s3wal recovery during publication

With RustFS on PATH, run
`benchmark run s3wal-recovered-append --output /tmp/recovery.json` or
`benchmark all --suites s3wal-recovered-append`.

The first writer pauses after uploading a fragment. A second client
recovers it and reads the root. The control stops there. In the other
cases the second client replaces the root before the first writer resumes.
With 0, 7 and 8 prior deltas, the two imports respectively stay below the
checkpoint threshold, checkpoint on the second import or checkpoint on
the first. A fresh reader must see the latest root.

Each case reports the generation change, successful state fragment and
manifest PUTs, and rejected manifest PUTs. Each import must advance the
generation once and publish one fragment and one manifest. The paused
manifest PUT must receive HTTP 412 exactly once, with no other state
publication attempts. Counts exclude repository setup and coordination
objects. Wall time includes RustFS startup and verification.

## s3wal publication after checkpoints

`benchmark run s3wal-publication-checkpoints --output /tmp/s3wal-publication.json`
times publications to an in-memory s3wal object store with warm and reopened handles.
Staging is untimed. The batch cases publish 511, 512 or 513 blobs on each
side of a checkpoint to cover the 512-record shard block boundary.

The corpus cases load `--checkpoint-corpora` blob counts (512, 8,080, 8,081,
8,192 and 131,072 by default) and 512 unrooted directories over evenly spaced
blobs. The smoke profile keeps 512 and 8,192. If loading leaves a WAL tail,
the probe commits empty edits until the checkpoint contains every object.
Zero `checkpoint_commits` means loading already checkpointed the corpus.
With these directories, the 8,080-blob case needs one empty edit and the
8,081-blob case crosses the 1 MiB delta limit during loading. When both
are selected the runner checks that they still straddle the limit.

Each corpus case times publishing 512 new blobs, republishing 512 checkpointed
blobs and naming all 512 directories. The first publication misses the
checkpoint, the second finds existing records and the third proves directory
closures and records their witnesses. Each case reports the checkpoint's
shards and blocks and each publication's shard, fragment and manifest work.
The probe rejects checkpoints during timed publications, verifies records and
closure witnesses and requires fsck to report only the unrooted objects.
For the batch cases and default corpora the runner checks exact logical
reads and physical GETs for publication and republication. Rooting must
read cached shards without issuing further GETs.
The in-memory object store isolates checkpoint work from network latency.
Run `benchmark all --suites s3wal-publication-checkpoints` to include the suite.
Use `--bin-dir` with `benchmark all` or `--probe-binary` with `benchmark run`
to supply a `casita-lib-test` executable built with the `s3` feature.

## s3wal checkpoint replay

`benchmark run s3wal-checkpoint-replay --output /tmp/s3wal-replay.json`
times application of a decoded, writer-produced tail of one or eight deltas.
Each tail inserts 511, 512 or 513 blobs or eight-link directories into gaps
inside a checkpoint shard. The probe verifies the resulting state against
the writer, including birth generations and revisions. Separate catalog
fixtures exercise 1 MiB minus one byte, exactly 1 MiB and one byte over.
The last must select a checkpoint and has no replay timing.

Encoding, decoding and setup are outside the timer. The witness cases
in `s3wal-checkpoint-memory` use the same round trip.

## s3wal checkpoint traversal

`benchmark run s3wal-checkpoint-traversal --output /tmp/s3wal-traversal.json`
first reads the first and last records of one 8,192-record shard. A cache
one byte short requires two GETs, while an exact fit requires one. It then
walks a checkpointed graph of 511, 512, 513 or 8,192 parents sharing a leaf.
A second 513-parent case shares 64 leaves. Each case checks the first parent
of a missing leaf, adds that leaf to the overlay, then times a complete walk.
The same command times snapshot witness lookups for 511, 512 and 513 parents
sharing one or 64 leaves. Every third parent has a stored witness. The probe
checks every result in order and separately checks duplicate keys, a missing
key, an overlay record and a witness added in the overlay.

Collection retains evenly spaced records from 4,096 around the 1,024-key
page size and the half-live threshold. A full read checks the retained
records, witnesses and birth generations. The runner checks the exact
number of logical reads and requires zero GETs for every warm walk,
witness query and retention case. The probe reports elapsed nanoseconds
per case and peak RSS for the whole process.

## s3wal checkpoint memory

`benchmark run s3wal-checkpoint-memory --output /tmp/s3wal-memory.json`
compares lookup budgets of 8, 16, 32 and 64 MiB on the same checkpoint.
Its 15 parent shards together exceed 64 MiB. The first exceeds 8 MiB so
the smallest budget must still make progress on an oversized shard.
Among 8,192 parents, one in eight links to one leaf and the rest share 64
leaves with 128-byte identifiers. Each selection walks 512 parents and
separately retains 960 parents plus their leaves. The probe reads back all
retained records and checks their links and birth generations.

At 16 MiB the probe also walks and compares 48 existing parents with 64 links
each in key order and in round-robin shard order. Three parent shards fit
16 MiB and four exceed it. Four-shard cases also cover 511, 512, 513,
1,024 and 1,025 parents to cross one and two 512-key windows. Each
operation starts with a fresh 8 MiB cache that can hold one parent shard.
The runner checks exact reads, GETs and peak decoded records. An ordered
batch split inside a shard can read it again from cache. Interleaved
windows revisit the first shard after eviction, requiring another GET.
A walk also reads the shared leaf shard.

The synthetic `compare_*` cases exercise insertion lookups for existing
records in caller order. Republishing those records would add no objects
to a persisted delta, whose objects must be new and sorted by key.

On a separate single-shard checkpoint the probe records and replays
witnesses for 511, 512 and 513 parents with one or 64 links each. It checks
the exact witness keys in the mutation, delta and replayed state.

Each operation reports elapsed nanoseconds, peak simultaneously live
decoded records with nonempty links (`peak_records`) and their total links
(`peak_links`). These counts include records awaiting collection output.
Witness-only operations must decode zero link arrays. Peak RSS covers
the entire process, including fixture creation and verification.

Across checkpoint suites, `shard_reads` counts logical accesses including
cache hits and `shard_gets` counts physical storage GET requests.
Run all four with
`benchmark all --suites s3wal-publication-checkpoints,s3wal-checkpoint-traversal,s3wal-checkpoint-memory,s3wal-checkpoint-replay`.

## Bulk closure publication

`benchmark run bulk-closure --compare-per-root --repetitions 3 --output /tmp/bulk.json`
alternates per-root lookups and shared metadata pages in the same release
test binary. Each sample starts a new process. Use `--probe-binary` for an
existing Casita library test executable or `--baseline-binary` to compare a
second instrumented build. The suite also runs in `benchmark all --suites
bulk-closure --profile smoke --output /tmp/bulk-all`.

The standard matrix crosses memory and local repositories, distinct and
shared children, newly staged and previously published files, and cold and
populated repositories. Cold starts empty before child preparation. Populated
adds 512 unrelated published envelopes. Both use a fresh repository per run.
Filter with `--backend local --case cold-distinct-verified --roots 16 400 512 528`.
The 513 and 528 cases start a second publication after 512 envelopes. Every
root must have a witness and audit to two objects. The smoke profile covers
15, 16 and 17 envelopes, four writers racing a reader and GC, and the two
shared directory cases on either side of the metadata page limit.

`shared-fanout-254` and `shared-fanout-255` publish two distinct directories
over the same previously published files. The two parents leave space for
254 children in the verifier's 256-record page. The full matrix also covers
253, 256, 257, 284, 285, 511, 512 and 513 children. At 284 and 285 children
each directory encodes to 16,370 and 16,428 bytes respectively, crossing
the first 16 KiB Bao block. Each parent must have a witness
and audit to the expected number of distinct objects. Use
`--compare-point-links` to alternate individual and batched file record
lookups with identical witness handling. Add `--skip-walk-timers` to disable
per-step queue, visited-set and proof timing on both sides. See the
[directory link results](reports/2026-12-28-bulk-publication/README.md#wide-directories).

The local-only `durable-1`, `durable-2` and `durable-16` cases stage and
publish a new file and its directory in each commit, all under one mutation
session. The corresponding `durable-warm-1`, `durable-warm-2` and
`durable-warm-16` cases precreate the 256 pack prefix directories outside
the timed region. The probe checks insert counts, closes the repository
and audits every witness and closure after reopening. Smoke includes the
first two cold cases and the two-commit warm case. Set `TMPDIR` to a
directory on the filesystem of interest to measure its durability costs.

```sh
benchmark run bulk-closure --case durable-1 --case durable-2 --case durable-16 \
  --case durable-warm-16 --repetitions 5 --output /tmp/durable.json
```

The [local publication investigation](reports/2026-12-28-bulk-publication/README.md#durable-publication)
explains pack flush, catalog build, marker, root and sync timings.

The local Bao cases keep the directory fixed and change its file from
16,384 to 16,385 bytes. Only the larger file needs an outboard, the
extra data used to verify partial reads. Smoke covers both cold cases.
The standard profile also repeats them after publishing an unrelated
outboard and exercises the 128-entry index leaf limit with 127, 128 and
129 files. Each run checks physical write counts and reopens the repository
to verify every file, including the earlier one. Only publication is timed.

```sh
benchmark run bulk-closure --case bao-cold-16384 --case bao-cold-16385 \
  --case bao-populated-16384 --case bao-populated-16385 \
  --case bao-files-127 --case bao-files-128 --case bao-files-129 \
  --repetitions 3 --output /tmp/bao.json
```

See the [Bao publication measurements](reports/2026-12-28-bulk-publication/README.md#durable-publication)
for chunk pack, Bao pack and index write timings.

The [Bao index investigation](reports/2026-12-28-bulk-publication/README.md#bao-index-updates)
separates the first leaf split from the 16-write concurrency limit.
Keep 129 files and 16,385 bytes per file while changing the number of
occupied digest prefixes. The first four cases below write 3, 15, 16
and 17 index nodes. Smoke includes the 16 and 17 node cases. The warm cases
pre-create only the Bao index shard directories, so every node is new.

```sh
benchmark run bulk-closure --case bao-nodes-3 --case bao-nodes-15 --case bao-nodes-16 \
  --case bao-files-129 --case bao-warm-128 --case bao-warm-129 \
  --repetitions 5 --output /tmp/bao-index.json
```

The [incremental Bao cases](reports/2026-12-28-bulk-publication/README.md#bao-index-updates)
publish an initial directory before timing the next publication. Replace
one file in a 127, 128 or 129 file directory, or replace a batch in the
129 file directory. Both versions must pass verification after reopening.
The warm cases pre-create the Bao index shard directories. The probe counts
authenticated index reads and their encoded bytes separately from directory
payload bytes. Smoke includes a single edit and 16 replacements after the split.

```sh
benchmark run bulk-closure --backend local \
  --case bao-edit-127 --case bao-edit-128 --case bao-edit-129 \
  --case bao-edit-warm-127 --case bao-edit-warm-128 --case bao-edit-warm-129 \
  --case bao-replace-2 --case bao-replace-15 --case bao-replace-16 \
  --case bao-replace-17 --case bao-replace-32 --case bao-replace-128 \
  --skip-walk-timers --repetitions 5 --output /tmp/bao-edit.json
```

[Physical Bao compaction](reports/2026-12-28-bulk-publication/README.md#bao-index-updates)
uses `compact-<indexed roots>-<affected packs>-<removals per pack>`.
Each affected pack starts with 16 roots. Removing seven leaves the pack
in place, eight triggers repacking and sixteen retires the whole pack.
The probe times pack catalog preparation and commit on the memory and
local object stores. It reopens both catalogs and checks all indexed
payloads, removals and relocations. The sample's `roots` field counts
removed entries. These lower-level cases have no repository lock or SQL
transaction. Smoke includes the last unsplit index at 128 roots, the
seven and eight removal cases at 129 roots and a two-pack rewrite.
With 64-byte values and 40-byte rows a 64 KiB
pack holds 630 survivors. At nine removals per input pack, the 89, 90
and 91 pack cases exercise both sides of that boundary.

```sh
benchmark run bulk-closure --case compact-128-1-8 --case compact-129-1-8 \
  --case compact-4096-1-7 --case compact-4096-1-8 --case compact-4096-1-9 \
  --case compact-4096-64-8 --case compact-4096-256-8 \
  --case compact-4096-89-9 --case compact-4096-90-9 --case compact-4096-91-9 \
  --repetitions 5 --output /tmp/bao-compact.json
```

The [small index comparison](reports/2026-12-28-bulk-publication/README.md#bao-index-updates)
uses 127 through 130 roots around the first split. For compaction cases,
`--compare-serial-inventory` alternates one and up to sixteen simultaneous
inventory reads in the same binary. Planning, packing and writes use the
same policy in both modes. The runner checks the selected limit and equal
index and pack read counts, read bytes and write counts. Both profiles of
`benchmark all` include this comparison. Other cases run once per repetition.

```sh
benchmark run bulk-closure --compare-serial-inventory --backend local \
  --case compact-127-1-8 --case compact-128-1-8 --case compact-129-1-8 \
  --case compact-130-1-8 --repetitions 24 --output /tmp/bao-inventory.json
```

On Unix, [index shard durability](reports/2026-12-28-bulk-publication/README.md#bao-index-updates)
cases `shards-N-D` publish N distinct 1 KiB files across D shard directories
in a fresh local store. They exercise the same bounded file writer as Bao,
with no index planning or catalog updates. They count file, shard and
ancestor syncs and verify every file after timing. Batches over 16 files
must sync each distinct shard once, including when using `--probe-binary`.
Only an explicit `--baseline-binary` may report the older per-file behavior.
Standard cases straddle the 16 concurrent directory jobs and the 256
possible shards. Compare them with
actual index edits and compactions on the same filesystem. Set `TMPDIR`
to select the volume. Sync times sum across workers and can exceed wall time.

```sh
benchmark run bulk-closure --backend local \
  --case shards-15-15 --case shards-16-16 --case shards-17-16 \
  --case shards-32-1 --case shards-256-128 --case shards-256-256 \
  --case bao-edit-129 --case compact-4096-64-8 \
  --repetitions 6 --output /tmp/bao-sync.json
```

The [file sync comparison](reports/2026-12-28-bulk-publication/README.md#concurrent-writers)
records temporary creation, bytes written, file sync and rename time.
The `shards-64-32-B` cases write B deterministic pseudorandom bytes per
file. They cover small nodes, 4 KiB and a full 128-row leaf. Linux Btrfs
uses up to 32 file writers starting at 128 files if the descriptor budget
allows it. Other batches use 16.
Compare the default writer with 1, 4, 8, 16 or 32 concurrent file writes by passing
`--compare-file-workers`. Forced limits are per batch and bypass the
shared file budget. All limits use the same directory sync schedule.
The runner alternates order and rejects differences in bytes and sync
counts. On Unix, `benchmark all` runs the 16-worker comparison in smoke
and all five limits in standard.

```sh
benchmark run bulk-closure --backend local --compare-file-workers 16 32 \
  --case shards-127-127 --case shards-128-128 --case shards-129-129 \
  --case shards-64-32-4095 --case shards-64-32-4096 --case shards-64-32-4097 \
  --case bao-files-129 --case compact-4096-64-8 \
  --repetitions 6 --output /tmp/bao-files.json
```

The [concurrent writer comparison](reports/2026-12-28-bulk-publication/README.md#concurrent-writers)
uses one process and a common start time. `writers-W-shards-N-D` launches
W batches of N disjoint files in the same D shard directories. The cases
cover one, two, four and eight writers at 127, 128 and 129 files and at
256 files in 128 directories. `writers-W-compact-4096-64-8` prepares
one, two or four independent catalogs under separate prefixes on the
same store. Each removes half the entries from 64 packs. Setup and the
old and new catalog audits run outside the measured interval.

`writer_I_ns` includes queueing and records writer I's completion relative
to the common start. On Linux kernels that report a count from
`stat("/proc/self/fd")`, `fd_initial` and `fd_peak_sampled` include all
descriptors in the process. The sampler waits 500 microseconds between
checks and can miss brief peaks. Change `TMPDIR` to select the volume.
The standard Unix suite runs all cases and smoke runs two 128-file writers.

On Linux with `prlimit`, the `-nofile-L` suffix lowers the soft descriptor
limit to L in the probe child. Cases run when the current limit permits.
They exercise the default policy, even with worker controls enabled.
Standard covers 32, 48, 96 and 192 descriptors as well as both sides of
the 64-descriptor threshold. Smoke includes the 32-descriptor check.
Use `--case writers-4-shards-128-128-nofile-96` to run a single check.

```sh
benchmark run bulk-closure --backend local --compare-file-workers 16 \
  --case writers-4-shards-127-127 --case writers-4-shards-128-128 \
  --case writers-4-shards-129-129 --case writers-4-compact-4096-64-8 \
  --repetitions 12 --output /tmp/bao-writers.json
```

The additional cases have fixed sizes. `glibc` publishes a single tree of
946 files and 148 directories. `project16` and `project512` model a build
after archive decoding, including staging, 409 trees in groups of up to 16,
envelopes, 202 linked manifests, 202 bindings and conditional named roots.
They check every name and audit the action graphs. `concurrent` checks all
512 writer targets, the independent reader and the collection result.

The nested `metrics` measure publication, including staging for the durable
and project cases. CPU nanoseconds use the process clock on Linux. Lock wait and
hold, snapshot, verification, commit and payload timings sum over writers.
Format checks include link lookups and payload consumption. Metadata calls
count snapshot requests during root checks and verification. Local lookup
statement counts follow the backend query shapes. Payload bytes count logical
reads by the verifier. Outer elapsed time, user and system CPU, and peak RSS
include setup, readback and flush. See the [investigation and comparison
commands](reports/2026-12-28-bulk-publication/README.md#closure-verification).

## Concurrent publication

`benchmark run concurrent-publication --depth 64 --files 16 --output /tmp/concurrent-publication.json`
starts 1, 4 and 16 writers at once on memory and local repositories. Each
publishes a rooted chain of `--depth` directories with `--files` files per
level, so each publication's closure holds `depth × (files + 1)` new objects.
Every root must audit complete afterwards. The probe reports the concurrent
wall time and the summed publication phases, where `coordination_wait` is time
queued for the commit lock. One writer is the uncontended baseline for the
contended cases.

The probe decided where closure walks run. Moving them before the commit
lock let 16 local writers walk alongside each other's Turso commits: summed
validation grew from 0.5 s to 10–30 s and wall time from 1.4 s to 2.4–6.7 s
across runs, while memory showed no gain. Walks therefore stay under the lock
and run once per publication; a retried commit reuses their proofs, which the
publication's pins keep valid.

## Filesystem reuse

`benchmark run filesystem-reuse` separates cached tree import from forced rereads
and profiles directory staging and pin-journal work. See the
[commands, correctness gates, and timing interpretation](filesystem-reuse.md).

## Remote pins and maintenance publication

The [pin protocol investigation](pin-ledger-protocol.md) traces shared-ledger
costs, existing coalescing, a writer-owned collection barrier, RustFS lock
timeouts and checkpoint retry classification. Four permanent entrypoints run
in `benchmark all`:

* `touch-roots` compares individual and grouped last-use updates on a local
  repository with 1, 8, 31, 63, 64 and 65 evictable names. Each group uses
  one `touch_roots` call over all names, compared with one `touch_root` call
  per name. It checks the commit count, every target and every policy record
  after each operation, including the two commits required for 65 names.
  Run `benchmark run touch-roots` or
  `benchmark all --suites touch-roots --output /tmp/touch-roots`.
* `remote-pin-cost`: actual optimistic pin edits and wire-codec request/byte
  accounting at 1/10/32/64/100 active pins. Each case checks one cold GET,
  the exact conditional PUT count, complete protection and final release
  on one versioned client without network I/O.
* `pin-protocol`: independent 1/10/32/64/100-process **protocol model**, with
  concurrent GC, killed writers, cancellation, lost write responses and fresh
  process readback. JSON/file-CAS results are not Casita/S3 throughput.
* `pin-protocol-s3`: the same three protocol prototypes on real RustFS GET,
  conditional PUT, LIST and DELETE, with fresh process readback after GC.
  These use JSON records rather than Casita's production WAL/catalog format.
* `pin-http`: real raw S3 disjoint/hot-key/CAS controls, per-request HTTP status
  and latency, plus a 2-second RustFS lock-timeout control in `benchmark all`.
  Defaults use isolated RustFS; production requires an explicit test location.

`pin-protocol-s3` retains every attempted case and audits durable roots after
failed cases. The aggregate completion ledger records expected, recorded,
failed and unaudited case counts. Known liveness failures still make
`benchmark all` exit nonzero; a passing readback audit does not turn them into
passing performance samples.

```sh
benchmark run remote-pin-cost
benchmark run pin-protocol --profile smoke --output /tmp/pin-protocol.json
benchmark run pin-protocol-s3 --profile smoke --output /tmp/pin-protocol-s3.json
benchmark run pin-http --profile smoke --output /tmp/pin-http.json
```

The [retained evidence](reports/2026-09-20-pin-protocol/README.md) distinguishes
production-code counts, protocol-model results and backend HTTP controls.
The [implementation follow-up](reports/2026-09-20-pin-batching-retries/README.md)
adds bounded typed checkpoint retries and combines known loose-chunk protection.
`small-blob-pins` permanently compares loose and packed staging around the
chunker minimum and maximum, with fresh-store readback and duplicate/release gates.
The default `--upload-concurrency 1,2,32` varies the number of simultaneous
chunk uploads per file. One slot forces a maximum-sized chunk to start
uploading before EOF. Two slots let the writer observe EOF while that
chunk is still queued. Run `benchmark all --suites small-blob-pins` for the
full matrix across both layouts.
See the [EOF pin measurements](reports/2026-12-27-eof-pins/README.md)
for ledger edits and RustFS request counts.

## Transfer hold scope

`benchmark run transfer-holds` compares whole-snapshot and selected named-root
acquisition in the same binary, using persistent local repositories and either
direct calls or the real SSH stdio transfer protocol over a bounded in-process
duplex connection. It measures session acquisition and end-to-end copy time
separately for 4 KiB and 4 MiB incompressible payloads. Each fixture also contains
16 unrelated, unrooted 256 KiB blobs. Repository construction and staging are
outside timing; copies use fresh destinations, with no deduplication shortcut.

GC cases pause a payload stream after its first byte, collect while the session
and reader remain live, verify the rest, then time a copy. Non-GC cases avoid that
extra source-cache warmup. Compare hold policies within the same GC setting.
Correctness gates check exact payloads, the original named-root revision after
root removal, logical reclamation during the hold, and complete pack reclamation
after release. Physical measurements sum file lengths under `blobs/packs`;
metadata/catalog size and filesystem allocated blocks are excluded.
The 4 MiB selected case retains historical packs while the read remains open;
the 4 KiB case exercises mixed-pack retention below the local 4 MiB pack target.
Both GC during an active read and GC after release retain wall-clock and phase
timings plus pin-ledger operation counts. GC during selected reads also caps
journal syncs at 16 to catch per-file deletion-claim regressions.

```console
benchmark run transfer-holds
benchmark all --suites transfer-holds --repetitions 6 --output /tmp/transfer-holds
```

The all-suite runner retains every JSON sample and alternates paired execution
order each repetition. Both profiles run the same bounded 16-case matrix.
For an existing build, supply `--bin-dir` containing a `transfer_holds` executable.
This isolates retention policy in the current implementation; it is not a
historical binary comparison. The SSH case excludes process startup, encryption,
and network RTT, so it cannot predict WAN throughput or startup latency.
The [six-repetition report](reports/2026-09-13-transfer-holds.md) includes raw
measurements, timing ranges, and logical versus physical reclamation results.
The historical [scoped-catalog](reports/2026-09-13-scoped-catalog-gc.md) and
[batched-cleanup](reports/2026-09-13-batched-cleanup.md) experiments record physical
narrowing and its cost; that narrowing was removed. The
[batching-only comparison](reports/2026-09-13-batching-only.md) validates cleanup
without changing historical pack retention.

`benchmark cleanup-batches --output results.json` measures real local cleanup
and file-ledger claims at 999 and 1,001 paths while preserving a disjoint held
file. It also measures a queue-only workload at 999, 1,001 and 100,000 paths,
recording RSS before cleanup and while its first deletion is paused. That probe
uses absent files and an in-memory object store to isolate queue iteration;
it is not storage throughput. RSS is optional off Linux. `--queue-counts` changes
its sizes; `--counts` changes the filesystem workload. `benchmark all` includes
both workloads. The [cleanup audit](reports/2026-09-13-cleanup-audit.md) covers
recovery and durability; the [retirement-queue comparison](reports/2026-09-13-retirement-queue.md)
measures the removal of the full-queue temporary copy.

`benchmark catalog-marking --output results.json` isolates historical payload
marking with a memory ledger and in-memory immutable catalog objects. Standard
cases use 1,024 and 65,536 entries per base, one or eight holds, and identical,
overlapping, or disjoint sharded roots. Each entry names one pack, one chunk and
one blob (four retained paths). Distinct overlapping roots differ in generation
but share the complete base; disjoint roots share no payload paths. Every sample
checks the exact union of all expected paths. Setup and validation are outside
timing; inventory acquisition, root decoding, shard loading and path marking are
inside. Each sample starts in a fresh process with an empty shard cache.

```console
benchmark run catalog-marking --profile standard --repetitions 3 --output /tmp/catalog-marking.json
benchmark all --suites catalog-marking --repetitions 3 --output /tmp/catalog-marking-smoke
```

Supply `--probe-binary` for a prebuilt library test executable, or `--bin-dir`
containing `casita-lib-test` for `benchmark all`. `--counts` and `--holds` override
the matrix. `--baseline-binary` adds paired baseline/candidate execution and
alternates their order each repetition, retaining both executable hashes and all
raw samples. The [shared-shard comparison](reports/2026-09-13-catalog-marking-dedup.md)
uses this mode. RSS before/after marking includes allocator reuse and catalog caches;
it is neither peak heap nor an exact retained-set allocation measurement. The
fixture also keeps its expected-path set alive. Path-string bytes give a separate
lower bound on retained data. This probe does not measure durable-ledger cost,
payload I/O, deletion, run overlays, or full GC latency. See the
[scaling investigation](reports/2026-09-13-catalog-marking.md) for results and limitations.

`benchmark held-catalog-gc --output results.json` measures whole local repository
GC with one, eight or ten selected transfer sessions holding distinct catalogs that
share a sharded base. Standard cases contain 65, 66, 128 and 1,024 deterministic
4 KiB blobs; smoke includes 65, 66 and 128. With one hold, 65 and 66 blobs
exercise 64 and 65 logical deletions, covering the proposed SQL batch boundary.
The [SQL batching experiment](reports/2026-09-14-delete-batch.md) was rejected;
these cases remain in the permanent corpus.
The subsequent [individual row-ID deletion comparison](reports/2026-09-14-rowid-delete.md)
keeps one prepared DELETE statement and was retained after paired and cutoff checks.
Later holds add one unrooted blob each. Setup uses the existing test-only
rebase threshold to create shards at bounded sizes, then reopens with normal
settings. It does not benchmark production rebase thresholds. All storage,
pin-ledger updates, logical pruning, compaction and cleanup during GC are real.

Each sample verifies distinct held roots and their common base, exact logical
removals, every original historical pack file, complete paused and freshly opened
reads through all sessions after GC, and complete pack reclamation after release.
It retains whole-GC and post-release timings, GC phase events and live-GC ledger
counters. Setup and correctness checks are outside timing. Compaction may create
new packs while the originals remain held. Compaction diagnostics split loading,
classification, copying/hash verification, sealing, retirement, replacement writes
and marker writes. The `compaction` and `release_compaction` summaries report
per-phase call counts, summed durations and the union of wall-clock intervals
(`busy_seconds`). Up to two packs run concurrently: sums can exceed elapsed time,
and busy times for different phases can overlap. Older binaries without these
events still work and produce empty compaction summaries. The retained
[marker-batching experiment](reports/2026-09-13-gc-marker-batch.md) adds a later
`compact_pack_marker_commit` phase outside the per-pack interval; use
`finish_deletions` and whole-GC time when comparing that prototype. The 128-blob
cases with eight and ten holds contain seven and nine wholly dead packs, covering
both sides of its eight-marker batch limit. The runtime prototype was not adopted;
its patch and correctness test are retained with the report.

```console
benchmark run held-catalog-gc --profile standard --repetitions 3 --output results.json
benchmark run held-catalog-gc --baseline-binary BEFORE --probe-binary AFTER --no-build --repetitions 3 --output paired.json
benchmark all --suites held-catalog-gc --repetitions 1 --output /tmp/held-catalog-gc-smoke
```

Logical-pruning diagnostics also split metadata work into writer-lock/blocking-pool
wait, transaction begin, revision preparation, retained-set SQL, state update,
transaction commit and WAL checkpoint attempt (`prune_db_*`). These are nested
inside `prune_commit`; fence admission, validation and release remain separate.
Checkpoint timing measures the existing best-effort attempt, not proof that all
WAL pages were checkpointed. No extra command or benchmark entry is needed.
See the [logical-pruning profile](reports/2026-09-14-logical-pruning-profile.md)
for the measured breakdown and reproduction commands.

On Linux, add `--strace-dir FRESH_DIRECTORY` to retain per-thread file-sync and
rename traces. Traced runs retain all correctness gates but include tracing
overhead and must be kept separate from performance comparisons. Sync summaries
cover the entire probe (setup, both collections and cleanup); concurrent syscall
durations are summed, not elapsed wall time. Marker-directory totals omit shared
ancestors outside `pack-replacements`. Raw traces, hashes and unparsed-line counts
are retained. Existing trace prefixes are rejected to avoid mixing runs.

```console
benchmark run held-catalog-gc --counts 128 --holds 8 --repetitions 1 --probe-binary LIB_TEST --no-build --strace-dir /tmp/gc-sync-traces --output traced.json
```

The runner accepts `--counts`, `--holds` and prebuilt library test executables.
Paired runs alternate binary order each repetition and retain raw samples and
executable hashes. `benchmark all` includes the bounded smoke profile. See the
[whole-GC comparison](reports/2026-09-13-held-catalog-gc.md) and
[compaction profile](reports/2026-09-13-gc-compaction-profile.md), and
[individual marker write comparison](reports/2026-09-13-gc-local-marker-put.md)
for results and limits.

`benchmark mutation-catalog --output results.json` exercises 63 and 65 successive
1 MiB catalog witnesses through one mutation and the real bounded file ledger.
It gates active catalog bytes and complete release, covering both sides of the
former cumulative 64 MiB history limit. It is included in `benchmark all`.

`benchmark run mutation-rotation --output results.json` publishes 7, 8, 9, 16
and 17 batches of 64 blobs, four times, through one long session, a new session
every eight publications, or `MutationSession::rotate` every eight
publications. `--profile smoke`, which `benchmark all` uses, publishes 7, 8 and
9 batches once; `--counts` and `--repetitions` override either profile. A
mutation-start hook counts admissions and, in its eligible state, runs real
collection. Each process checks the peak objects pinned by one
writer, the admission count, exact bytes after collection and an empty pin
inventory once released; timing excludes these audits. Pass
`--probe-binary LIB_TEST --no-build` to reuse a release library test executable.
The `casita.mutation-rotation.v1` results keep publication count, writer mode
and collection eligibility separate in revision comparisons. Each revision
must include the library probe. Compare two such revisions with
`benchmark revisions BASE HEAD --suite mutation-rotation -- --profile smoke`.

`benchmark run output-import --profile smoke --output results.json` measures the
same raw output staging path used by Obrador. It compares a mutation session and
metadata publication for every output with one session and one atomic publication
for all outputs. Smoke crosses the 128 KiB chunker threshold at 131,071, 131,072
and 131,073 bytes, and checks exact roots, byte-for-byte payload reads and a clean
`fsck` outside timing. The result retains session, staging and publication phase
times so batching tradeoffs are visible. It is included in `benchmark all`.

## Verified file I/O

`verified_io` is a permanent Criterion target, registered under `core-primitives`
in `manifest.json` and included in `benchmark all`. Run its correctness gates
or collect timings with:

```console
cargo bench --features experimental --bench verified_io -- --test
cargo bench --features experimental --bench verified_io -- --warm-up-time 1 --measurement-time 3
```

Cases cover BLAKE3's 1 KiB boundary, Bao's 16 KiB boundary, the default CDC
128 KiB minimum, the 64 KiB outboard spill boundary (16 MiB + 16 KiB of input),
and the leaf-value spill boundary (32 MiB of input), each on both sides.
They measure ingestion with retained proofs, time to the first 1,024 verified
bytes, complete verified streaming, and 300-byte overwrites both within and
across proof groups. Input comes from the deterministic seed-91 random corpus.
Each sample checks its digest or authenticated bytes; setup additionally checks
complete reconstructed old and edited contents against independently computed
BLAKE3 hashes. The backend is an in-memory object store with ordinary
chunked/zstd storage; overwrite timings reuse previously uploaded changed chunks.
They do not represent cold disk, network, or unique-edit upload latency.

Companion correctness tests assert bounded source reads: a 20 MiB input needs
less than 1 MiB of payload reads for either its first verified prefix or a
300-byte middle overwrite; prefix startup reads less than 32 KiB of metadata.
Paged overwrites also keep metadata reads and writes below 64 KiB in that
20 MiB regression case.

## Fresh edits with shared metadata pages

`overwrite_pages` is registered in `manifest.json` and `benchmark all` under
core primitives. It uses deterministic seed-91 input, explicit 16 KiB storage
chunks, and fresh 300-byte replacements within/across a chunk boundary. Sizes
are 63, 64, 65, 66, 4095, 4096, 4097, 4098, 4099, and 16384 chunks. These cover
both sides of flat-to-paged conversion and fanout-64 tree-height thresholds
for both chunk maps and Bao metadata, plus a 256 MiB scaling point.

```console
cargo bench --features experimental --bench overwrite_pages -- --test
cargo bench --features experimental --bench overwrite_pages -- --quick
cargo bench --features experimental --bench overwrite_pages
```

Every iteration computes an independent full-file BLAKE3 digest, times only the
edit, checks its returned identity, then checks full readback. It removes the
fresh result and reclaims its orphan pages outside timing, so repeated edits do
not accumulate storage. Setup, independent hashing, readback, and cleanup are
excluded from reported latency. This measures fresh uploads into an in-memory
object store, not disk or network latency, nor the repository's root commit.
The existing `verified_io` benchmark separately covers repeated deduplicated edits.

Object-store counters record actual range bytes read and bytes submitted to
PUT for payload and metadata separately. A benchmark-only global allocator
records peak extra Rust heap above the quiescent fixture baseline during the
edit. Native codec workspace and allocator internals are outside that counter;
latencies include its atomic-accounting overhead. Per-case maxima are printed
beside Criterion output. Gates require less than 256 KiB payload reads, 192 KiB
metadata reads, 128 KiB metadata writes, and 1 MiB extra Rust heap per edit, in
addition to content correctness. The thresholds allow runtime variation while
rejecting whole-file metadata copying and hashing at the larger sizes.

The [shared metadata pages report](reports/2026-09-11-shared-metadata-pages.md)
retains the first complete scaling run and its machine-readable measurements.

## Existing reports

The [chunk slicing investigation](reports/2026-09-16-chunk-slicing/README.md)
retains the rebuilt store path, whole closure, and shaped link measurements
behind the sliced SSH transfer. Its raw results are saved alongside the report.
The [pack buffer admission follow-up](reports/2026-09-20-pack-buffer-admission.md)
records the shaped S3 read check for the shared buffer budget change.

The [local metadata primitives report](reports/2026-09-08-metadata-kv.md)
measures batched reads, ordered scans, and atomic record/root commits, including
an 8× improvement in registration of already rooted, verified content.
It retains correctness gates and scaling cases around the collection regression
found at 8,192 records.

The [2026-09-08 statement-cache comparison](reports/2026-09-08-statement-cache.md)
measures collection, imports, retained histories, and publication contention.
It records faster warm metadata collection below the inline cutoff, noisy
end-to-end results, and a pre-existing collection slowdown above 65,536 objects.
The [collection paging follow-up](reports/2026-09-08-collection-paging.md)
isolates repeated SQL sorting and measures a 96.8% reduction in warm metadata
collection time by paging physical row IDs.

The [2026-09-06 performance report](reports/2026-09-06-performance.md) compares
catalog refresh, cache pressure, and RPC changes, including measured tradeoffs
and the discarded OID lookup experiment.
The [cache/network follow-up](reports/2026-09-06-cache-network.md) measures the
latency cost of extra cache misses, including concurrent-read regressions.
The [discarded adaptive promotion experiment](reports/2026-09-06-cache-adaptive.md)
records the timing gains, increased traffic and limited workload coverage that
led to reverting the policy.
The [publication snapshot profile](reports/2026-09-06-publication-snapshot.md)
isolates the primary index clone; it accounts for only a small share of the
measured retained-history update time.
The [publication phase investigation](reports/2026-09-06-publication-phases.md)
identifies the state-commit cost and measures releasing the validation snapshot
before the write transaction.

This directory contains the reproducible benchmark suite behind Casita
performance claims. The existing Criterion benches isolate the payload write
path and deduplication primitives; this harness measures complete user-facing
operations in fresh repositories.

The September 2026 optimization work is recorded in [EXPERIMENTS.md](EXPERIMENTS.md).
`--casita-incremental-sync` explicitly selects destination-closure reuse for
Casita sync measurements. The default retains exhaustive source discovery.
`experiments/compare_local.py` alternates two retained executables through the
validated standard suite and records their hashes, keeping build time outside
measurement.

## Layout and discovery

`manifest.json` is the canonical registry. `benchmark list` shows every
runnable entrypoint and `benchmark run NAME --help` shows suite-specific
options. Python implementations live under `suites/`, shared helpers under
`lib/`, and harness tests under `tests/`. Cargo Criterion microbenchmarks remain
in the `crates/casita/benches/` directory. Exploratory output belongs in
the ignored `results/` directory; only reviewed release evidence belongs in
`baselines/`.

```console
$ benchmark list
$ benchmark run catalog-index --help
```

### Run every registered suite

Memory index tradeoffs include full-key reads, ordered pagination, collection
removing 0/1/50/99/100 percent, and releasing all snapshot/store owners. Each
sample audits exact inventory, validation marks, roots and birth history:

```console
$ benchmark run memory-index-lifecycle --profile standard --output benchmarks/results/memory-index-lifecycle.json
$ benchmark all --suites memory-index-lifecycle --profile smoke --output benchmarks/results/memory-index-lifecycle-all
```


Memory publication distinguishes updates that change roots, application
records, the payload catalog or objects, plus idempotent updates and collection.
Both held-reader and no-reader cases are included at each repository size:

```console
$ benchmark run memory-publication --profile standard --output benchmarks/results/memory-publication.json
$ benchmark all --suites memory-publication --profile smoke --output benchmarks/results/memory-publication-all
```

Timing includes the commit and release of its reader; fixture construction,
snapshot acquisition and correctness audits are outside timing. Held-reader
cases also retain the original generation throughout the run. Every sample
checks exact inventory, roots, application records, catalog and birth generations.

Memory metadata snapshot scaling, including acquisition/drop and publication
while a reader retains an older revision:

```console
$ benchmark run memory-snapshots --profile standard --output benchmarks/results/memory-snapshots.json
$ benchmark all --suites memory-snapshots --profile smoke --output benchmarks/results/memory-snapshots-all
```

The standard corpus covers 256, 4,096 and 16,384 objects with one root and
validation mark per object. The `deep-copy` control models the old whole-index BTreeMap clones from a
template prepared before timing; `shared` uses the public snapshot API.
Both use the current publication path, which shares unchanged tree nodes.
Every sample checks the held revision's object, root, validation and catalog
views, plus the current root and inventory. Fixture creation is outside timing.

```console
$ benchmark all --profile smoke --nixpkgs /path/to/nixpkgs \
    --output benchmarks/results/all-smoke
```

This builds release artifacts once, copies them into the result directory,
records SHA-256 identities, and runs suites sequentially. Every suite has a
pending/running/passed/failed/timeout/skipped entry in `execution.json`.
Failures do not suppress subsequent suites. A skipped external nixpkgs corpus
makes the run incomplete and returns a nonzero exit status. The rebuilt store
path corpus is also opt-in: pass `--cdcs-store-names NAME,NAME` to include
`cdcs-corpus`, otherwise it is recorded as skipped. Use `--suites` for
a subset, `--bin-dir` for prebuilt artifacts, and `--build-dir` to isolate Cargo
intermediates from shared-cache cleanup. The output directory must be new.
The standard profile uses suite defaults; online holds covers both 60 and 300
imports with all four reader/GC combinations and application readers. Smoke uses
3 imports and 2 files per import. Physical frontier runs remain opt-in.
Core primitives include `write_path`, `dedup`, `repairing`, `optimization`, `verified_io`, and `cdcs`;
the codec and metadata experiments therefore run and retain Criterion results
through both `benchmark run core-primitives` and `benchmark all`.

Additional coverage is available through:

- `fsck`: full integrity checks just below, at, and above the metadata-cache
  limit, with process RSS, spill metrics, and exact checkout audits.
- `state-publication`: immutable snapshots and concurrent exact-revision CAS,
  including losing writers and independent commit retries on memory and Turso.
- `deletion-ordering`: collection passes deleting 1, 64, and 1024 unrooted
  payloads, and an idle pass after each, on a local repository. Each deleting
  pass must flush committed state the same number of times regardless of how
  much it deletes, an idle pass must not flush, and the reopened repository
  must pass `fsck`.
- `build-cache-retention` runs on a local Casita repository without a compiler
  or external build tool. It compares a full snapshot hold with `retain_only`
  on three results from caches of 1,024 and 4,096 evictable names. Each build
  has 15 distinct deterministic 4 KiB files and a directory linking them.
  Every file and directory has a cache name. The first directory also has
  a permanent release name. Each conditional commit checks that every new
  name is absent and publishes 512 cache entries with their policies.
  Timings separate publication (excluding staging), narrowing, eviction
  under sustained simulated 75% disk usage, checkout and final vacuum.
  The probe checks the surviving names, policies and logical object counts,
  verifies all 45 checked-out files byte for byte after eviction and runs
  `fsck` after reopening. Iterations alternate the order of the two holds.
  See the [standalone release measurements](reports/2026-12-23-build-cache-retention/README.md).
  Reproduce with `benchmark run build-cache-retention --iterations 2
  --repetitions 3 --output benchmarks/results/build-cache-retention.json`
  or `benchmark all --suites build-cache-retention,root-eviction --profile smoke`.
- `build-cache-batches` holds just the three selected builds and compares
  two fixed schedules in a test-only loop. Both start with one root, use
  the same candidate scan, checked removals and vacuums, and cap batches at
  256. Doubling takes 2, 4, 8, 16, 32, 64 and 128 roots before the cap.
  Pairing takes 6, 24, 96 and 128. Each iteration reverses the order.
  The probe drains each fresh cache and records cumulative time after each
  vacuum. Each sample's `recovery` groups all possible recovery goals by the
  first vacuum that could stop eviction. For a goal of 32 names, for example,
  doubling stops at 63 and pairing stops at 127. The difference is 64
  additional names. The model assumes recovery after a given number of
  released names, independent of how many physical bytes were reclaimed.
  The probe checks every batch boundary, all 45 checked-out files, the
  surviving release and the reopened repository's integrity.
  Run `benchmark run build-cache-batches --iterations 2 --repetitions 3
  --output benchmarks/results/build-cache-batches.json` or
  `benchmark all --suites build-cache-batches --profile smoke`.
  See the [paired timings and recovery tradeoffs](reports/2026-12-24-build-cache-batches/README.md).
- `build-cache-vacuum` profiles the same local build cache workload in a
  separate process with collection timing enabled. Run
  `benchmark run build-cache-vacuum --iterations 2 --repetitions 3
  --output benchmarks/results/build-cache-vacuum.json` for both hold orders
  or `benchmark all --suites build-cache-vacuum --profile smoke` for one.
  Each sample's `profiles` maps case names to the pressure pass and the
  cleanup vacuum after checkout. `pressure.scan_seconds` covers candidate
  selection. Each item in `pressure.batches` separates root removal time
  (`release_seconds`) from vacuum time (`seconds`). The serial `phases` and
  `other_seconds` account for that vacuum. Database work inside pruning
  and pack compaction inside sweeping are nested diagnostics. For concurrent
  compactions, `busy_seconds` counts overlapping intervals once. Both windows
  include `pin_ledger.journal_append_sync` with the number of journal syncs
  and their summed duration inside the measured phases. Raw events remain in
  `stdout`. The driver checks every vacuum boundary and phase, including
  cleanup. Use `build-cache-retention`
  for end-to-end timings without the tracing subscriber.
  See the [Btrfs and tmpfs phase breakdown](reports/2026-12-24-build-cache-vacuum/README.md).
- `root-eviction` measures publication separately from pressure
  eviction and vacuum for 1 to 4,096 evictable names. It also times a pressure
  pass over 4,096 permanent names and checks that all survive.
  Sixteen build names share an artifact. One permanent root keeps
  the first artifact live. Cases cover batch growth, the 256-root cap and the
  1,024-name scan page boundary. A fixed 75% usage probe keeps pressure active
  in those cases. A separate 202-name graph compares 79% and 80% usage.
  The probe reports recovery once the 1st, 2nd, 8th or 32nd oldest name
  disappears, or keeps pressure active until all 202 names disappear.
  The `eviction_202_used80_goal32_extra_roots` metric counts names released
  beyond 32 before the probe sees recovery. The corresponding `_vacuums`
  metric counts collection passes. The early recovery cases include a
  metadata lookup per disk probe. Sustained cases omit that lookup.
  Each eviction case checks the release and vacuum counts, reopens the store, checks
  the surviving roots, objects and policies, and runs `fsck`.
  Reproduce with `benchmark run root-eviction --iterations 1 --repetitions 3
  --output benchmarks/results/root-eviction.json` or
  `benchmark all --suites root-eviction --profile smoke`.
- `metadata-durability`: Turso commit latency from empty commits to 16384-object
  batches, with the production `fsync` against the drive-cache flush of
  `PRAGMA fullfsync`, which is what flushing every commit would cost on Apple
  platforms (the modes differ nowhere else). A reopened inventory audit gates
  each mode.
- `process-contention`: independent CLI writers beside root-list snapshot readers and fsck scans;
  every writer's root and restored bytes must survive.
- `casitar`: export, import, duplicate-payload import, tar import and malformed rejection.
- `fault-and-recovery`: a receiver killed before EOF, restart/reimport, and
  truncated-input rejection. The exact staging position at interruption is
  unspecified; this does not claim deterministic coverage of every crash point.
- `generations --generations N`: tiny updates and unchanged imports against
  retained histories, with root, fsck and restore gates for every generation.
- `catalog-synchronization`: changing and unchanged state-catalog selection for
  materialized and sharded bases, at 16 and `--entries` base manifests, with
  0/1/64 pending changes. Legacy and queryable deferred runs add one manifest
  and report listing/materialization time after each changed-root selection.
  Exact membership and publication/reopen checks gate each case. The in-memory
  component probe reports latency and catalog requests/bytes;
  see [the synchronization invariants and regression coverage](catalog-state-synchronization.md)
  and [before/after measurements](reports/2026-10-05-catalog-synchronization/README.md).
- `catalog-maintenance`, `catalog-durability`, `logical-state`: the previously
  unregistered native maintenance and logical-state probes.

`edited-import` retains the copied-tree dedup workload. Use
`edited-import-in-place` for ordinary edits: its sample-local source preserves
all stat identities of unchanged regular files. `graph-traversal` accepts
`--spill-thresholds 4,1024,250000` and `--spill-expectation spill|memory|either`
so forced spilling and an in-memory control have separate result identities.
Gix's `below-cache` and `cache-pressure` profiles hold body size constant while
crossing the default metadata cache capacity. Path transfer accepts
`--bandwidth-kib` (per TCP connection, in each direction) and reports RPC
command counts separately from source S3 requests. `--max-rpc-requests N`
enforces a per-phase command budget; the all-suite smoke matrix allows five.

Local catalog writers now compare and durably replace their pointer under an
OS file lock, retrying and merging competing publications. Turso writers take
the write transaction before reading the expected revision. The multi-process
test verifies every published root after simultaneous writers exit.

The catalog point-read budget now includes bytes as well as requests. Newly
written large chunk shards use an authenticated routing footer and 1,024-entry
blocks; readers fetch a footer plus candidate blocks, while small shards use
one complete read. V2 maps and V1 chunk shards remain readable. New writes use
V3 maps and V2 chunk shards and require this reader version. Streaming rebase
still authenticates and processes complete shards.

### Adding a suite

Always promote benchmarks from performance investigations into this corpus,
including threshold cases on both sides of any discovered cliff. Temporary
probes and reports alone are insufficient. Wire new suites into `benchmark all`
and retain their correctness gates.

Add a module below `benchmarks/suites/` with a
`main(argv: Sequence[str] | None) -> int` entrypoint, register it once in the
`entrypoints` array in `manifest.json`, and add its harness tests below
`benchmarks/tests/`. The module should write versioned raw JSON plus a report to
`benchmarks/results/` by default. Add a dashboard normalizer only when the new
result schema is ready to be compared or published.

### Mutable metadata and Obrador indexes

```console
$ benchmark run metadata-kv --profile smoke --repetitions 1 --output benchmarks/results/metadata-kv.json
$ benchmark all --suites metadata-kv --profile smoke --output benchmarks/results/metadata-kv-all
$ benchmark run metadata-kv --profile standard --repetitions 3 --output benchmarks/results/metadata-kv-standard.json
$ benchmark run metadata-kv --counts 256,257,65536,65537 --batches 1,16,256,257 --value-bytes 4096 --page-size 256 --output benchmarks/results/metadata-kv-large-values.json
$ benchmark run metadata-kv --counts 256,257 --batches 256,257 --page-size 257 --output benchmarks/results/metadata-kv-page-boundary.json
```

One-shot `get-current-N` reads compare the short transaction path with
`get-current-reference-N`, which opens a metadata snapshot before reading the
same key. Both paths run the same revision, catalog-reference, and generation
validation inside their read transaction. Paired execution order alternates per
iteration. Widths 1/7/8/9 bracket
the shared pool's eight-idle-connection limit; the pool does not limit active
readers. Widths 15/16/17 retain the historical investigation's sixteen-idle
boundary cases without changing the current pool limit. Both paths check exact
returned bytes. These cases run in every
`metadata-kv` profile and through `benchmark all`. Their timings include worker
dispatch and transaction setup, and exclude fixture construction. They do not
measure whole derivations or cold OS-cache reads.

`metadata-kv` measures the implemented public local `get`, `scan`, and `commit`
APIs. Single hit/miss and mixed batch reads preserve input order, duplicates,
and absent values. An identical scalar-read control measures batching's
benefit on the same snapshot and keys. First-page, deep-page, and complete
prefix scans read a fixed 257 reverse references amid a growing unrelated
`paths/` inventory, excluding neighboring prefixes and another namespace.

Commit cases cover expected-absent insert, expected-value replace/delete,
first/last-check conflicts, atomic path descriptor plus reverse references and
GC root registration, disjoint writers, and same-key contention with exactly
one winner. Each process audits persisted row counts after reopen and confirms
that roots protect payloads while index records survive collection without
retaining their targets. Dedicated tests additionally cover binary/empty/0xff
prefixes, snapshot and cursor consistency, result-byte limits, independent
repository handles, additive schema migration, and process death partway
through record/root transactions.

Smoke crosses 256/257 and 8,191/8,192 initial path records with batches of 1/16
and two iterations. The larger pair retains the collection reader-lifetime
regression found by this investigation. Standard uses 256, 257, 8,191, 8,192,
65,536 and 65,537 path records with
batches of 1, 16, 256 and 257 and ten iterations. `--counts`, `--batches`,
`--iterations`, `--repetitions`, `--value-bytes` (1..4096), and `--page-size`
(1..1024) select explicit sweeps. The 257 matching referrers remain fixed, so
unrelated-inventory growth cannot masquerade as increased requested work.

Timing excludes fixture construction, format verification and assertions.
Reads reuse a reopened snapshot; OS caches are not flushed. Registration adds
one descriptor and a batch of edges per iteration. Contention timings include
task scheduling for two writers. Raw timings, medians, sample p50/p95/p99,
process RSS including setup/audits, binary identity, and failed-process output
are retained. Sparse smoke samples validate execution, not tail-latency claims.
The harness is registered in `benchmark all`, revision comparisons, and the
dashboard; batch, value size and page size remain separate dimensions.

`metadata-primitives` remains the earlier **object metadata baseline**: object
point/batch reads, full ordered object inventories and exact-revision commits.
It is deliberately separate from mutable application records. Existing
`state-publication` and `process-contention` suites cover revision-level writers.
These new mutable-record APIs support local Turso and an in-memory reference;
S3 returns an explicit unsupported error rather than accepting unpersisted data.

### Metadata collection cutoff

```console
$ benchmark run metadata-collection --profile smoke --repetitions 1 --output benchmarks/results/metadata-collection.json
```

Both smoke and standard cover 65,536 and 65,537 objects. Standard also covers
256 and 8,192 objects and measures three warm commits per fresh process;
smoke measures one. `--counts`, `--iterations`, and `--repetitions` override
these dimensions. The suite is included in `benchmark all` and supports
revision comparisons and dashboard normalization.

Every case retains all verified blobs and audits the exact object inventory and
revision after reopening. Commit timing excludes setup and audit; first and warm
collections are separate observations, with raw iterations and process RSS
retained. This isolates metadata collection, not graph traversal or payload
reclamation. The first collection follows seeding and does not imply a cold OS
cache. The paging investigation's paired results remain in the report above.

### Collection graph marking

The [named-root comparison](reports/2026-12-16-collection-mark/README.md)
measures shared records and the effect of small spill buffers on lookup batches.
The [snapshot comparison](reports/2026-12-15-snapshot-marking.md)
covers closure-only pins, mixed dependencies and spill offsets.

```console
$ benchmark run collection-mark --profile smoke --repetitions 1 --output benchmarks/results/collection-mark.json
```

Both profiles also run 256 distinct parents with 8, 255 and 257 memory keys
alongside the usual 256-key case. Compare `batch_calls` with `record_reads`
to see how spill boundaries split requests for the same number of keys.
Explicit `--parents` or `--memory-limits` values override the extra cases.

Named-root and pin marking run over reopened Turso metadata in which each
parent has one edge: to a shared leaf, to its own leaf, or, for a single-root
chain, to the next directory. Smoke uses 127, 128, 255, 256, 257, 511, 512 and
513 parents. Standard adds 8,192 and checks the distinct `snapshot-forward`
case at 8,064, 8,191 and 8,193 parents with a 256-key spill buffer to vary
where a flush falls within a batch. Both use 256- and 250,000-key (default) spill
limits, so the small cases straddle the spill limit and the 256-key traversal
frontier, and 511 to 513 parents bracket two full frontiers. Use `--shape`,
`--parents`, `--memory-limits`, `--iterations` and `--repetitions` to select
dimensions. Repeat `--mode` to select traversal modes.

- `named` marks named roots; `pins` protects every parent through closure pins.
- `snapshot-full` pins the final generation without closure pins.
  `snapshot-partial` and `snapshot-sparse` combine closure pins with a snapshot
  pin covering half the parents or only the first one.
- `snapshot-forward` publishes unrooted parents before their leaves and pins
  only the parents' generation. With distinct leaves every dependency is new.
- `snapshot-mixed` runs only with distinct leaves. The first
  `min(parents - 1, 512)` parents have newer leaves. All following parents
  point to scanned leaves. At 513 parents the first covered leaf follows two
  complete frontiers of misses.

By default the suite compares the original unfiltered traversal (`legacy`)
with `current`. Choose `--baseline adaptive` to compare against an experimental
two-batch fallback, `--baseline prefix` for filtering all direct scan
dependencies only, or `--baseline recheck` for filtering every frontier and
repeating membership checks on insertion. Use `--strategy` to run just one
strategy. For `named` and `pins`, `legacy` compares the previous traversal
with the current one. Other baselines run the current traversal under both
labels as a timing control. Each process runs one strategy and mode.
Pairs run adjacently, in reversed order on even repetitions.

Every process checks exact membership, cardinality, spill status, scanned
record count and reopened revision. Named roots and closure pins check exact
lookup counts under both labels. Snapshot cases also check exact lookup
counts for `current` and `recheck`, and mixed cases check all strategies.
Timing excludes fixture construction, audits and returned mark-set cleanup.
The output retains record reads, scanned records, spill files and bytes, and
process RSS. The suite is
registered in `benchmark all`, revision comparisons and the dashboard.

### Full collection inventory

```console
$ benchmark run collection-inventory --profile smoke --repetitions 1 --output benchmarks/results/collection-inventory.json
$ benchmark run collection-inventory --shape large --manifest-chunks 255,256,257,4096 --output benchmarks/results/large-inventory.json
```

The probe times lock acquisition, logical marking and physical collection
planning with memory metadata and an in-memory chunked payload store. Spill
files use the process temporary directory. Setup, plan disposal, a separate
collection and the retained-data checks run outside the timer. Process peak
RSS includes those phases.

One live directory has shared edges and one eight-byte file with an elided
manifest. The other live files use 2,048-byte chunks. Only the prefix before
FastCDC starts scanning varies. The probe checks the resulting manifests and
digest distribution before timing.

| Shape | Contents of each manifest-backed live file |
|---|---|
| `repeated` | Two copies of a chunk unique to that file |
| `distinct` | Two chunks unique to that file and position |
| `shared` | A private chunk followed by a chunk common to every such file |
| `large` | One file with a configurable number of distinct chunks, alongside the eight-byte file |

Smoke covers 254–257 files for `repeated`, 257 for `distinct` and `shared`,
and one 257-chunk manifest for `large`. Standard covers 249–252, 254–257 and
8,192 files for all three two-chunk shapes. With five orphan files and one
directory, the logical scan has N+6 records, the manifest scan N+5 entries
and the live set N+1 objects. Each crosses 255, 256 and 257 entries. Standard
also covers individual manifests of 255, 256, 257 and 4,096 chunks.

The default memory limits include 17 keys, one below, at and one above the
live-object spill threshold, and a fully in-memory control. The large case
uses the live-chunk threshold instead, including the small file and directory.
Other inventories may spill independently. Repeat `--shape` to select workloads.
`--counts` sets file counts for the two-chunk shapes, `--manifest-chunks` sets
the large manifest sizes and `--memory-limits` overrides the memory limits.

Every sample checks the exact preview and sweep of five orphan records, five
manifests and five chunks, the unchanged preview revision, all live records and
bytes, the exact remaining chunk set and spill cleanup. Named-root and pin-scope
graph traversal are included in the timing. Their per-key mark inserts are
outside the inventory batching optimization.

For a stack with membership checks followed by inventory inserts, run from
the tip with a clean harness and a fixed toolchain.

```console
$ benchmark revisions upstream=HEAD~2 membership=HEAD~1 candidate=HEAD \
    --suite collection-inventory --repetitions 6 --require-clean \
    --output-dir benchmarks/results/collection-inventory-series -- --profile standard
```

The runner installs the harness's test module temporarily in each checkout,
builds with `--locked` in separate Cargo targets and checks that the compiler,
lockfile and probe source match. `execution.json` records the original crate tree,
the effective crate and probe hashes, the Cargo arguments, executable hashes
and rotating execution order. The runner checks executable identity and requires
one audited sample per scheduled case. `series.md` reports the median and range of paired
planning time ratios and the number of faster rounds for each configuration.
It includes every round. Compare spill counts, peak spill bytes and process
RSS alongside timings. Keep raw samples with the local execution ledger.

### Ordered metadata inventory

The [2026-09-08 ordered-scan investigation](reports/2026-09-08-ordered-scan.md)
records the scaling curve, repeated-sort query plan, and a diagnostic reader
teardown failure excluded from the successful measurements.
The [ordered-pagination fix and paired results](reports/2026-09-08-ordered-paging.md)
record the implemented range searches and a 65,537-object warm median reduction
from 14.028 seconds to 220.104 milliseconds across three matched pairs.

```console
$ benchmark run metadata-scan --profile smoke --repetitions 1 --output benchmarks/results/metadata-scan.json
```

This measures the public ordered `MetadataSnapshot::objects()` stream in a
reopened snapshot. Every scan checks exact records in canonical key order and
the snapshot revision. Smoke covers 256, 257, and 8,192 objects; standard adds
65,536 and 65,537. Setup, reopen, and correctness comparisons are outside scan
timing. First and warm scans remain separate, with raw iterations and diagnostic
SQL query plans retained. `benchmark all` and revision comparisons include this
suite. Diagnostic alternative query plans do not represent implemented scans.

### Metadata batch reads

The [2026-09-09 batched SQL investigation](reports/2026-09-09-metadata-bulk.md)
records direct read improvements, boundary costs, and inconclusive full-fsck results.

```console
$ benchmark run metadata-batch --profile smoke --repetitions 1 --output benchmarks/results/metadata-batch.json
$ benchmark run metadata-batch --profile standard --repetitions 3 --output benchmarks/results/metadata-batch-standard.json
```

This compares `MetadataSnapshot::object_batch` with the frozen a0a8b89 per-key
implementation (one task and lock per batch, cached point queries inside).
Both paths share a reopened snapshot and alternate order on each iteration.
Smoke uses 512 records and 1,024 requests; standard uses 8,192 and 65,536 records
with 4,096 requests. Both cover widths 1, 127, 128, 129, 255, 256, 257, and 1,024 with random
hits and mixed hits, duplicates, and misses across three namespaces.
`--counts`, `--widths`, and `--requests` support explicit sweeps.

Every iteration checks exact results in caller order; the probe also checks
reopened inventory and snapshot isolation across a commit. Setup and correctness
comparisons are outside timing. First and warm results, raw iterations, process
RSS, and the executable hash are retained. These are same-process comparisons
against a reference algorithm, not separate revision builds. `benchmark all`,
revision comparisons, and the dashboard include this suite.

### Full repository integrity checks

The [2026-09-09 sustained-spill investigation](reports/2026-09-09-spill-insertion.md)
records batched insertion results, individual pairs, and cache-boundary controls.
The [indexed spill membership investigation](reports/2026-09-09-spill-membership.md)
records a rejected multi-key SQL experiment: sustained-spill medians were
essentially unchanged against cached point lookups. It retains the candidate
patch, all paired results, and the same five memory limits and correctness gates.

`fsck` measures the complete `fsck --audit-only` command in a separate process,
including startup, repository open, and teardown. It also retains the CLI's
logical fsck timer and process peak RSS; import and checkout are outside timing
and outside the measured process. Setup audits warm the repository's OS cache.

```console
$ benchmark run fsck --profile smoke --casita target/release/casita --repetitions 1 --output benchmarks/results/fsck-smoke.json
$ benchmark run fsck --profile standard --casita target/release/casita --seed-probe /path/to/casita-lib-test --output benchmarks/results/fsck-standard.json
```

The deterministic wide-tree fixture contains one unique blob per file, branch
directories with at most 1,024 files each, and one top-level directory. Smoke uses 256 files (321
records); standard uses 8,192 and 65,536 files (8,257 and 65,601 records).
Frontier uses 249,755 files and 244 branches, giving exactly 250,000 records, the default
in-memory object limit. `--files` accepts an explicit comma-separated sweep.

Each fixture runs with the memory limit set to N−1, N, and N+1, where N is its
exact record count. N−1 exercises streamed metadata and spilled traversal sets.
At N and N+1 both the metadata cache and the sets fit in memory. When comparing
with an older build that spills at N, pass `--baseline-spills-at-limit` as
well as `--baseline-casita` to check the earlier behavior on that build.
Standard and frontier also use limits of 1,024 and 4,096 objects, exercising
sustained spilling after the first buffer fills. Smoke includes 32 and 128.
`--memory-objects` replaces the default limits for explicit sweeps, for example:

```console
$ benchmark run fsck --files 65536 --memory-objects 1024,4096 --casita target/release/casita --repetitions 3 --output benchmarks/results/fsck-sustained.json
```
The limit applies per structure and is not a bound on total process RSS.

Every sample requires a healthy report with exactly one root, N objects and N
payloads, an unchanged revision, the expected spill behavior, and no leftover
spill files. Before and after the matrix, checkout must match the source tree's
paths, types, content hashes, and executable bits; the retained root must remain
unchanged. Failed samples and partial matrices are saved and excluded from
dashboard comparisons. The suite is registered in `benchmark all` and revision
comparisons, and dashboard groups keep each memory limit separate.
Pass `--baseline-casita /path/to/baseline` to alternate two binaries on the same
fixture, reversing their order each repetition. Binary hashes are checked
before and after the matrix. `--work-dir /new/directory` retains the source and
repository for follow-up profiling. `--reuse-work-dir /existing/directory`
reuses those fixtures and repeats all correctness audits.

`--seed-probe /path/to/casita-lib-test` uses the registered ignored library test
`repository::fsck_benchmark::benchmark_seed_fsck_fixture` for untimed setup.
It constructs a new, exclusively owned repository with packed payloads,
format-verified records, and an atomic metadata/catalog commit. This avoids
charging fsck investigations for online import pin-ledger staging. It refuses
to write an existing repository. The normal CLI performs all timed fsck scans
and checkout audits; the seeder's binary identity and output are retained.
`benchmark all` supplies this probe automatically. Without it, direct runs use
the filesystem importer, whose setup can take substantially longer at scale.

The [2026-09-08 fsck investigation](reports/2026-09-08-fsck.md) records the
three-pair comparison, process memory, and CPU profile of the remaining spill
cost. At 65,601 records, the scan fix reduced streamed fsck from 23.047 seconds
to 9.529 seconds.

The [spill statement reuse investigation](reports/2026-09-08-spill-statements.md)
records the next optimization using the same permanent suite. Against a freshly
built baseline, streamed fsck at 65,601 records improved from 11.619 seconds to
8.100 seconds (30% faster); sampled SQL compilation fell from 22.29% to 0.27%
of user CPU cycles.

The [batched membership investigation](reports/2026-09-08-spill-membership.md)
uses the same suite to measure fewer blocking jobs for spill lookups. At 65,601
records, fresh paired medians improved from 7.904 seconds to 6.549 seconds for
streamed fsck (17% faster), and from 5.229 seconds to 4.051 seconds when metadata
remains cached but traversal sets spill (23% faster).

The [streaming inventory investigation](reports/2026-09-08-fsck-inventory.md)
replaces the final per-key inventory lookups with ordered stream comparisons.
At 65,601 records, fresh paired medians improved from 5.804 seconds to 4.535
seconds for streamed fsck (22% faster), and from 3.472 seconds to 2.115 seconds
with cached metadata and spilled sets (39% faster).

The [ordered metadata batch experiment](reports/2026-09-08-metadata-batches.md)
found no convincing fsck improvement from sorting and deduplicating batch keys.
The large streamed case changed by +1.71% initially and −2.03% in a five-pair
follow-up, with comparable control variation. The optimization was reverted;
both runs and the regression tests are retained.

## Quick smoke run

From the pinned development environment:

```console
$ devenv shell
$ benchmark --profile smoke \
    --implementations casita,git,tar-zstd \
    --cache-policies warm \
    --repetitions 1
```

Unavailable optional tools are reported as skips. Pass `--require-all` for a
publication run so a missing comparator is an error.

## Publication run

The root development environment supplies Casita's Rust toolchain, Python,
Git, GNU time, GNU tar, zstd, restic, and Borg from the single `devenv.lock`:

```console
$ devenv shell
$ benchmark \
    --profile standard \
    --implementations casita,git,tar-zstd,restic,borg \
    --operations cold-import,unchanged-import,edited-import,checkout,sync-cold,sync-warm,verify,collect \
    --cache-policies warm,cold \
    --repetitions 10 \
    --require-all \
    --require-clean \
    --output benchmarks/baselines/REVISION-MACHINE.json \
    --report benchmarks/baselines/REVISION-MACHINE.md

$ benchmark-dashboard \
    --output docs/public/benchmarks/index.html \
    --catalog-output docs/public/benchmarks/catalog.json
```

`devenv.lock` pins the complete build and comparison environment. The JSON also
retains the resolved tool versions. Borg 2 uses a different command surface and
is deliberately rejected until it has a separately reviewed adapter.

Use comma-separated selectors to make iteration cheaper. `--keep-work PATH`
preserves every sample workspace for inspection; otherwise workspaces are
created in a private temporary directory and removed after the result files are
written.

Regenerate and validate a suite-specific report from its authoritative raw
result without rerunning timed work:

```console
$ benchmark --render-existing benchmarks/baselines/REVISION-MACHINE.json
```

The public page is the unified dashboard, not a suite-specific report.
`benchmark-dashboard` reads the suite registry in `manifest.json`, normalizes
every selected result, and exposes both the interactive page and its catalog.
By default it includes every checked-in JSON result below
`benchmarks/baselines/`; repeat `--result PATH` to render an explicit set.

## Commit-to-commit comparisons

The harness keeps workload execution and correctness validation local, then
exports a small registered metric set for historical tracking. Metric IDs,
units, direction, and comparison policy live in `manifest.json`; unregistered
diagnostic counters remain in the raw result without creating a new time
series.

The revision runner accepts two or more Git revisions. It resolves every input
to an exact commit, checks each out sequentially in one isolated worktree, and
copies its release artifact aside. It then uses the current stable harness to
rotate revisions between benchmark rounds:

```console
$ benchmark revisions \
    baseline=v0.1.0 candidate=HEAD~1 current=HEAD \
    --suite repository \
    --repetitions 10 \
    --baseline baseline \
    --output-dir benchmarks/results/revision-series \
    -- \
    --profile standard \
    --implementations casita,git \
    --operations cold-import,unchanged-import,checkout,verify \
    --cache-policies warm,cold \
    --require-all
```

Options after `--` belong to the selected suite. The runner supports
`repository`, `nixpkgs`, `pack-limits`, `pack-index`, `catalog-index`,
`pack-gc`, `s3-pack`, `s3-pack-index`, `s3-pack-gc`, `s3-path-transfer`,
`graph-traversal`, `collection-inventory`, `git-scale`, and `gix-odb`. It builds the exact Casita CLI,
Rust example, library test probe, or hashed Cargo bench executable required by
the selected suite. The native Criterion `core-primitives` entrypoint keeps
Criterion's own result format and is run once per checked-out revision instead
of through this JSON-series runner.
The runner controls repetitions, builds, revision metadata, workspaces, and
result paths so those suite options cannot accidentally invalidate the
comparison. Round one runs baseline/candidate/current, round two rotates to
candidate/current/baseline, and so on. Use `--keep-worktrees PATH` only when
the isolated source and target trees are needed for debugging.

When an exact artifact was already built and retained, pass one
`--artifact LABEL=PATH` for every revision label. The runner records each
provided artifact's size and SHA-256 digest in `execution.json` and skips only
the build step; suite execution and interleaving are unchanged. This is useful
when several suites consume the same CLI binary.

Large repository corpora can use `--skip-post-fsck` after the `--` separator
to avoid repeating a full integrity scan after every timed command. Checkout
and manifest validation still run for every sample, and timed `verify` samples
still execute the selected `--casita-fsck-mode`.

The output directory contains every raw per-round JSON and Markdown artifact,
`execution.json` with the exact schedule, resolved commits, and built-binary
SHA-256 digests, `series.json`
and `series.md` with values against both the chosen baseline and the preceding
revision, and one Bencher Metric Format document per revision. A failed sample
remains visible and prevents that observation from being exported as a valid
performance point. Builds use one worktree and normally share a Cargo target
cache to reuse dependencies across revisions. The collection inventory suite
isolates each target to compare builds with the same injected probe. Each
completed revision artifact is copied aside before the next commit is checked
out, so timed runs still use exact immutable per-revision executables.

For example, compare exact persistent-open request counts across three
revisions with a small RustFS matrix:

```console
$ benchmark revisions before=REV1 candidate=REV2 current=HEAD \
    --suite s3-pack-index --repetitions 5 -- \
    --targets-mib 16 --files 8192 --file-kib 8
```

The same pattern works for `s3-pack-gc`, `s3-path-transfer`, and `gix-odb`;
their normal suite options remain available after `--`.

Run the same benchmark matrix for the base and head commits on the same pinned
testbed, preferably in interleaved order, and retain both raw JSON artifacts.
For already existing artifacts, compare a pair without rerunning either side:

```console
$ benchmark compare \
    --base-result results/base-repository.json \
    --head-result results/head-repository.json \
    --output results/comparison.json \
    --report results/comparison.md \
    --bencher-output results/head.bmf.json
```

The comparison matches observations by suite, workload, profile, cache policy,
operation, and implementation. Commit IDs and timestamps are deliberately not
part of the benchmark identity. Missing observations remain visible rather
than being compared as zero, and failed observations are not exported to the
performance history.

For Bencher, the exporter writes the documented Bencher Metric Format. Keep
export and upload as separate steps so the exact payload is retained with the
raw benchmark artifacts:

```console
$ benchmark export-bencher \
    --result results/head-repository.json \
    --output results/head.bmf.json
$ bencher run \
    --host http://127.0.0.1:36610 \
    --project PROJECT \
    --branch BRANCH \
    --hash COMMIT \
    --testbed PINNED-TESTBED \
    --adapter json \
    --file results/head.bmf.json
```

For the free self-hosted tier, bind the API and Console to loopback or place
them behind the repository's private network boundary. Projects are public to
anyone who can reach that instance; Bencher-level private-project access
control is a paid feature. Do not use the default `bencher up` port mapping on
an externally reachable host because it binds container ports to all host
interfaces.

The API-only local prototype was validated with the pinned v0.6.11 images. Its
database and configuration survive container replacement in named volumes:

```console
$ docker volume create casita_bencher_etc
$ docker volume create casita_bencher_data
$ docker volume create casita_bencher_logs
$ docker run -d --name casita_bencher_api --restart unless-stopped \
    -p 127.0.0.1:36610:6610 \
    -v casita_bencher_etc:/etc/bencher \
    -v casita_bencher_data:/var/lib/bencher \
    -v casita_bencher_logs:/var/log/bencher \
    ghcr.io/bencherdev/bencher-api:v0.6.11
```

On NixOS, where the generic Linux CLI binary does not use the system dynamic
linker, run the pinned CLI image and mount only the exported payload:

```console
$ docker run --rm --network host \
    -v "$PWD/results/head.bmf.json:/data/results.json:ro" \
    ghcr.io/bencherdev/bencher:v0.6.11 run \
    --host http://127.0.0.1:36610 \
    --project PROJECT --branch BRANCH --hash COMMIT \
    --testbed PINNED-TESTBED --adapter json \
    --file /data/results.json
```

The open-source server supports the history, branch, testbed, threshold, alert,
and GitHub-reporting workflow needed here. Bencher Plus is only needed if the
instance itself must enforce private-project access or another explicitly
Plus-licensed capability. For a private repository, keep the free instance
unreachable outside the trusted CI network and do not expose its public project
URLs.

Bencher owns history, branches, thresholds, alerts, and PR reporting; the raw
harness JSON remains the authoritative evidence. Exact request budgets can gate
immediately. Timing and RSS thresholds should be enabled only after enough
clean runs exist to model the testbed's noise. The integration targets Bencher
v0.6.11 until the self-hosted server and CLI are upgraded together.

The release-facing controlled-RustFS path matrix is published separately from
the comparator run because it measures protocol request shape rather than tool
semantics. Run it from a clean worktree after building the release helper:

```console
$ benchmark run s3-path-transfer \
    --transports direct-s3 --rtt-ms 0,30,80 \
    --depths 0,4,16 --subtree-files 1,16,64 \
    --cache-mib 0,64 --repetitions 10 \
    --require-clean \
    --output benchmarks/baselines/REVISION-MACHINE-s3-path-transfer.json \
    --report benchmarks/baselines/REVISION-MACHINE-s3-path-transfer.md
```

## Gix object-database benchmark

The native-Git history benchmark exercises import and fetch. The separate Gix
ODB benchmark isolates the compatibility traits used inside a Git operation:
bounded writes plus flush, cold and warm body lookup, header lookup, missing
OID lookup, and lookup after reopening persistent storage.

```console
$ benchmark run gix-odb --profile smoke --repetitions 3
$ benchmark run gix-odb --profile standard --repetitions 10
$ benchmark run gix-odb --profile smoke --pack-cache-mib 0 --repetitions 3
```

Every timed row has a Gix in-memory or loose-object baseline where the
operation has a direct counterpart. The report retains Casita pack range,
whole-pack, and cache counters so a latency improvement cannot hide backend
request amplification. Full OID and payload validation runs outside the timed
regions.

## Verified-repair benchmark

The Criterion repair target measures healthy full and Bao range reads, repair
of a corrupt compressed chunk, rebuilding corrupt Bao state from verified local
bytes, and eight readers sharing one repair flight. Destructive scenarios build
and damage a fresh in-memory near tier before the timer starts; every timed
repair sample validates the returned payload after the timer stops.

```console
$ cargo bench --features experimental --bench repairing
```

## Workloads

Each sample gets a fresh repository. Setup, cache conditioning, and validation
are outside the timed region.

| Operation | Timed work |
|---|---|
| `cold-import` | Add the base tree to an initialized, empty repository |
| `unchanged-import` | Add the byte-identical tree after one base snapshot |
| `edited-import` | Add a deterministically edited tree after one base snapshot |
| `checkout` | Materialize the base snapshot into an empty directory |
| `sync-cold` | Copy the selected snapshot into an initialized, empty repository |
| `sync-warm` | Copy an edited snapshot after the destination received the base |
| `verify` | Run the implementation's full available data-integrity check |
| `collect` | Remove an unreachable base snapshot and reclaim its physical data |

Not every tool supports every operation. Unsupported pairs are omitted, while
missing executables are explicit skips in the result. In particular, tar+zstd
has no retention or synchronization model and Borg 1.x has no direct local
repository-copy operation.

The standard profile has three deterministic corpus shapes:

- `small-files`: 4,096 small structured and pseudo-random files;
- `mixed`: 512 small files plus eight 4 MiB structured/binary files;
- `large-files`: four 32 MiB structured/binary files.

The edited tree inserts deterministic bytes into one file and adds one file.
Every file is generated from a named SHA-256 counter stream or a fixed text
pattern. Paths, executable bits, symlinks, and timestamps are fixed. The JSON
records SHA-256 hashes of the complete base and edited manifests.

## Cache policies and ordering

`warm` reads every regular source and repository file immediately before the
timed operation. `cold` calls `POSIX_FADV_DONTNEED` for those files after a
filesystem sync. This needs no root privilege, but it cannot evict directory
metadata or storage-device caches. Results must retain the policy label and
must not describe this as a whole-machine cold boot.

For each corpus, cache policy, and operation, implementation order is shuffled
from the recorded seed and rotated between repetitions. This balanced,
deterministic ordering reduces first-tool and thermal bias without making the
run order irreproducible.

## Measurement and validation

The timer uses GNU time to measure child CPU and peak resident memory, with
wall time measured by Python's monotonic clock. GNU time starts the measured
process from a native launcher, so Python's heap does not contaminate child RSS.
CPU counters have GNU time's 10 ms reporting resolution. RSS is the maximum
individual process peak in the command sequence, not aggregate concurrent RSS. Repository apparent bytes,
allocated bytes, and entry count are measured after the operation. Throughput
uses logical source-file bytes; it is not compressed or transferred bytes.

After timing, the harness runs the tool's integrity check. It restores the
selected result and compares a deterministic manifest containing every path,
file SHA-256, size, executable bit, and symlink target. A command that exits
successfully but restores different data is a failed sample.

The JSON contains raw samples, bounded stdout/stderr captures,
operation-specific Casita transfer counters, exact command lines,
pack list/footer/range/whole-object request and byte counters, cache activity,
configuration, environment, tool versions, corpus identities, failures, and
derived aggregates. The Markdown report is always rendered from that
in-memory result. Median and p95 use the nearest-rank definition.

## Nixpkgs acceptance workload

`nixpkgs` is an opt-in real-corpus entrypoint in the same repository benchmark
schema. It exports an exact committed tree from a local checkout, excluding
dirty and untracked files, and records the full commit, tree, manifest, path
count, and logical byte identities without publishing the local checkout path.

```console
$ benchmark run nixpkgs \
    --source /path/to/nixpkgs \
    --nixpkgs-revision HEAD
```

The release defaults run Casita and Git ten times under both warm and cold
policies for cold import, unchanged import, checkout, and full verification.
Every timed sample reports wall/user/system time, peak RSS, logical-byte
throughput, apparent and allocated repository bytes, entry count, and
backend-specific pack metrics. Checkout output is compared byte-for-byte and
by mode/symlink metadata with the exported source manifest; every other
operation is followed by integrity verification and an independently validated
checkout. Git and Casita both ingest the same exported single tree, so unrelated
nixpkgs history does not inflate Git's storage result. The nixpkgs entrypoint
forces Git to include paths matched by the source tree's `.gitignore`, then
runs `git gc --prune=now` after ingest so its storage and checkout measurements
use a pack rather than tens of thousands of loose comparator objects.

For a quick development run, override the matrix explicitly:

```console
$ benchmark run nixpkgs \
    --source /path/to/nixpkgs \
    --operations cold-import,checkout \
    --cache-policies warm \
    --repetitions 1
```

The workload accepts only operations with well-defined semantics for one
committed tree. Edited import, warm incremental sync, and collection require a
separately pinned second tree and are deliberately rejected instead of silently
benchmarking a zero-change substitute.

## Interpretation

These tools overlap; they are not interchangeable:

- Casita verifies native object identity and graph closure before publication.
- Git is a source-tree object database and version-control system.
- restic and Borg are backup systems with snapshot policies. Restic's mandatory
  repository encryption remains enabled; the Borg adapter uses
  `--encryption=none` to match Casita's local plaintext-at-rest profile.
- tar+zstd is a deterministic one-shot archive baseline without deduplication,
  named retention, repository sync, or object-graph verification.

Reports must keep these semantic differences beside the tables. A result from
one filesystem and machine is evidence about that environment, not a universal
ranking or a performance regression threshold.

## Pack-limit sweep

`pack-limits` runs the validated Casita adapter at several compressed pack
targets and produces both the ordinary raw results and a cross-target report:

```console
$ benchmark run pack-limits \
    --targets-mib 1,4,16,64,256 \
    --profile standard \
    --operations cold-import,checkout \
    --cache-policies warm,cold \
    --repetitions 3
```

Every sample records pack count, pack/body/footer bytes, entry count, largest
pack, loose-chunk count (required to stay zero), and the exact index-rebuild cost: one 16-byte
trailer range plus one encoded-footer range per pack. The local sweep finds
filesystem and index-rebuild knees; it does not replace remote validation.

## Persistent pack-index benchmark

`pack-index` isolates repository reopen cost. It imports one deterministic
repository, measures the one-time footer rebuild after the inventory changes,
then opens the unchanged repository in fresh processes:

```console
$ benchmark run pack-index \
    --files 1024 --file-kib 32 --pack-target-mib 1 --warm-opens 5
```

The harness requires the cold open to read exactly two footer ranges per pack
and publish one checksummed v1 root with a compare-and-swap update. Its small
fixture keeps the base inline, so every warm open must load the authoritative
catalog in one GET with zero LIST, separate checkpoint, or footer reads.
Missing or corrupt catalogs fall back to four inventory LISTs over the packs,
replacement records, GC deltas, and blob manifests.

For cliff finding without materializing millions of payload files, the catalog
suite runs the production-format encoder, a fresh-process decoder/RSS probe,
and lookup/list/GC operation probes at every requested cardinality:

```console
$ benchmark run catalog-index \
    --entries 65536,262144,1000000 \
    --manifest-percents 0,1,10,100 \
    --shard-bits 0 \
    --projection-storage-tb 500 \
    --projection-average-chunk-kib 256 \
    --projection-pack-mib 16 \
    --projection-run-mib 1 \
    --repetitions 3 --lookups 1000000 --threads 8 --gc-percent 10
```

It records exact catalog bytes, encoding, hashing, decoding, Linux peak RSS,
chunk and manifest membership lookup, concurrent chunk lookup, full ID
enumeration, and in-memory GC marking. Manifest density is expressed relative
to the chunk-entry count; zero-density samples retain the established
acceptance budgets while nonzero samples expose the manifest catalog's
incremental cost.

The same run also exercises the v1 exact-mutation publication codec. It adds one
pack and 1,024 manifest IDs, then compares a full inline catalog rewrite with a
content-addressed base checkpoint and one bounded inline delta. The report
includes publication bytes and CPU plus exact reopen reconstruction. It forces
the external-base mode to expose its cold-open tradeoff: smaller ordinary PUTs
require two GETs (root and base), while small live repositories retain an
inline base and one-GET open. When inline deltas reach their encoded-byte
bound, production v1 seals them into one immutable run; binary level carries
merge older runs without rewriting the base checkpoint. Large sharded bases
are opened through a small map object without fetching their referenced runs.
The authenticated sharded map includes run block routing while the s3wal root
stays small, so point lookup fetches one candidate chunk block without
materializing the run; clean-base point reads fetch only
the addressed shard, while enumeration and GC visit one shard at a time.

The immutable-shard table reports the map size, nonempty object count, largest
object, total bytes, and encode time for separate chunk-location,
manifest-membership, and pack-state tables. `--shard-bits 0` selects a width
from a 32 MiB maximum chunk-shard target; explicit widths 1–24 are available
for sweeps. At 65,536 chunks, the automatic one-bit layout produced six
objects and a 377-byte map, compared with 5,041 objects and a 256 KiB map for a
fixed 12-bit layout. This request-count difference is why a fixed global width
is not acceptable for S3.

At the 500 TB frontier and a 256 KiB average stored chunk, the same policy
projects about 1.907 billion chunks and selects 13 bits (up to 8,192 prefixes).
The current exact dual access orders project roughly 290 GB of immutable index
objects: about 183 GB for 96-byte chunk locations and about 107 GB for pack
state. This is a format/capacity projection, not yet a passing 500 TB runtime
result.

The request-amplification section deliberately tests and rejects eager
affected-shard rewriting. With the default 500 TB projection, one 1 MiB inline
delta batch holds about 278 changes for 16 MiB packs; its queryable immutable
run object is larger because it also contains range-readable location blocks.
The batch's 17,792 chunks are expected to touch 7,259 of 8,192 chunk prefixes
plus 274 pack prefixes. Fetching and replacing those objects would require
about 7,533 GETs and 7,534 PUTs per seal. Across an initial 500 TB ingest that
is roughly 1.62 billion incremental index requests, versus about 322,000 for
immutable run PUTs, binary merge GETs, and authenticated routing-map PUTs. The other
29.8 million catalog publications ride inside the s3wal state fragments already
required by logical commits, so they add no standalone S3 request. Immutable
byte-bounded delta runs, binary leveled merging, and s3wal root co-publication
are now active in the v1 production path; the benchmark reports their seal and
reopen costs. A fresh-process sharded-base probe also gates cold open, point
lookup, cache reuse, shard-by-shard enumeration and GC by exact object-store
request counts, with a separate peak-RSS limit at the canonical scale. A
streaming rebase folds long-lived immutable run levels into a new sharded base;
the benchmark gates one GET per old data shard and one PUT per new data shard
plus its map, and applies a 256 MiB peak-RSS ceiling at one million entries.
Normal publications append exact deltas and immutable binary-leveled runs.
Their exact block routing is stored in the authenticated sharded map already
fetched at open, keeping s3wal small without adding a GET. At 4 GiB of aggregate
encoded run data or 12 run references, the rebase folds them into a fresh
immutable base one shard at a time. The 500 TB threshold sweep selects 4 GiB
under a 32 MiB open-map routing budget, cutting projected complete-base rebase
requests from 149 million to 2.4 million, including routing-map PUTs. RustFS
integration tests use a per-instance,
test-only threshold to exercise the same s3wal publication path with racing
writers without weakening the production threshold.
The deferred-run probe separately gates sharded open at one map GET, first run
point lookup at one range GET, and subsequent lookups at zero GETs.
The 500 TB routing probe additionally materializes the selected rebase interval's
full changed-pack and chunk-block routing map, then measures authenticated map
encode/decode time and peak RSS rather than extrapolating from the small run.
It complements the RustFS benchmark; it does not measure network transfer or
s3wal recovery.

The canonical 1,000,000-entry run is also an acceptance gate. Reader peak RSS
must stay at or below 256 MiB, hit and miss lookups must each stay at or below
1 us/op, and removing 10% (100,000 entries) must finish within 100 ms. Smaller
cardinalities remain useful for finding scaling cliffs but do not decide the
gate. The limits live in `benchmarks/manifest.json`, so reports and exit status
cannot silently disagree with the documented targets.

`s3-pack-index` repeats the same contract through temporary RustFS buckets
and Casita's real S3 payload plus s3wal state profile:

```console
$ benchmark run s3-pack-index \
    --targets-mib 16 --files 512,2048,8192 --file-kib 8 --repetitions 3
```

The [RustFS breakdown](reports/2026-12-28-s3-requests/README.md) includes
the complete matrix and reproduction commands. Each sample reports bucket
attempts by phase, operation, key family and HTTP status. Misses and retries
count. LIST is separate from GET, and batch deletes use POST. Both full
closure checks are separate from the import. The helper also counts logical
GETs and conditional PUTs against `online-pins-v1` during import. Each open
uses the repository's pinned catalog bootstrap. Payload open time includes
this admission step.

The helper times repository open and an open-plus-first-snapshot operation,
including s3wal state recovery. It separately reports the state-first s3wal and
payload-index stages, first-snapshot time, unchanged cached-snapshot time, and
payload-catalog hashing and decoding CPU. The s3wal phase table further separates
writer/manifest recovery, fragment GET transfer, fragment parsing, Casita state
decoding, and manifest verification latency. It also reports record count and
logical record bytes beside physical fragment bytes so format amplification is
visible. Sweeping `--files` shows whether state recovery scales with repository
cardinality independently of pack size. This distinguishes S3 request fan-out
from CPU-bound parsing and verifies that the payload catalog is seeded from the
opened s3wal checkpoint without an advisory-pointer request, while s3wal reuses a
checkpoint only while its manifest witness remains current. Treat mmap or a
zero-copy table as justified only when decode is a material share of the target
open latency; it cannot reduce s3wal freshness checks.

Every RustFS sample enforces the S3 request-cost gate from the same manifest.
The logical inline-catalog recovery budget covers three GETs for the
manifest, the delta tail and its base checkpoint. It must use zero payload-pointer,
LIST, or footer-range requests. Each subsequent unchanged snapshot must use
exactly one s3wal manifest HEAD and no fragment request. The bucket table
also covers log probes, pins and cleanup outside these budgets. The Base column distinguishes inline,
content-addressed checkpoint, and sharded bases and includes the number of
immutable run objects. A clean sharded base is allowed exactly one additional
GET for its map object, so its warm-open total is four requests.

## S3 path-selected transfer benchmark

`s3-path-transfer` isolates the path-selection behavior added by
`transfer_path()`. It creates deterministic nested trees, imports each through
the real S3/s3wal profile, and transfers the selected directory closure into
fresh verified destinations. The default uses temporary RustFS buckets:

```console
$ benchmark run s3-path-transfer \
    --depths 0,4,16 --subtree-files 1,64 \
    --cache-mib 0,64 --repetitions 3
```

The matrix reports cold and same-handle warm latency, pack range and whole GET
counts, bytes, cache hits, and s3wal snapshot requests. Repository construction,
import, and correctness validation are outside the timed interval. Loopback
RustFS establishes request amplification; it does not simulate production RTT,
so an RPC or auxiliary path index should be proposed only after the same shape
is material on a deployed endpoint.

`--subtree-files` also exposes selected-closure width. The path spine remains
dependent, but range reads for independent selected payloads run under one
bounded physical-I/O gate and can overlap after resolution. Sweep at least
`1,16,64` with the pack cache disabled when validating that behavior; the
request ledger should remain unchanged while fitted client-visible turns stop
growing one-for-one with file count.

For a repeatable latency sensitivity experiment without root privileges, put a
user-space TCP delay relay in front of RustFS with `--rtt-ms`. The driver splits
each configured RTT evenly across both directions and routes all S3 traffic
through the delayed endpoint; import and source open remain outside the timer:

```console
$ benchmark run s3-path-transfer \
    --rtt-ms 0,10,30,80 \
    --depths 0,4,16 --subtree-files 1 \
    --cache-mib 0,64 --repetitions 10
```

RTT is part of the deterministically interleaved matrix. The zero-delay row
keeps the same proxy hop, making within-run depth and RTT comparisons fair.
This isolates dependent request latency, but does not model cloud throttling,
TLS termination, routing variance, or service-side queueing.

To compare that direct path with the atomic path-proof protocol, add both
transports to the same interleaved run:

```console
$ benchmark run s3-path-transfer \
    --transports direct-s3,atomic-rpc \
    --rtt-ms 0,10,30,80 \
    --depths 0,4,16 --subtree-files 1 \
    --cache-mib 0,64 --repetitions 10
```

For `direct-s3`, the controlled RTT sits between the client and RustFS. For
`atomic-rpc`, it sits between the client and a resolver that holds the same
S3/s3wal repository open beside RustFS; resolver-to-RustFS traffic remains on
loopback. The receiver verifies the bounded proof bindings exactly as it does
over the SSH transport, but the in-process benchmark channel deliberately
omits peer authentication and encryption so it measures protocol turns rather
than cryptography.

Pass a caller-owned bucket prefix to measure that endpoint using credentials
and region from the standard `AWS_*` environment:

```console
$ benchmark run s3-path-transfer \
    --s3-url s3://benchmark-bucket/casita-path \
    --latency-label us-east-1-from-runner-a \
    --depths 0,4,16 --subtree-files 1 \
    --cache-mib 0,64 --repetitions 10
```

The driver deterministically interleaves the complete configuration matrix in
each repetition. Remote sample prefixes are unique and intentionally retained;
the versioned JSON result lists every exact URL for cleanup under the bucket
owner's retention policy. Published deployed-endpoint results should use at
least 10 repetitions and report median and p95.

## S3 pack sweep

`s3-pack` uploads each pack target once below a unique caller-owned prefix,
then reads those same immutable packs into fresh validated local repositories
while sweeping cache capacity and promotion threshold:

```console
$ benchmark run s3-pack \
    --s3-url s3://benchmark-bucket/casita \
    --targets-mib 4,16,32 \
    --cache-mib 0,64,256 \
    --promotion-reads 1,2,3 \
    --profile standard --corpus mixed --repetitions 3
```

The report includes source-side range, whole-object, cache, footer-request, and
footer-byte counters. Run it once per representative network condition and set
`--latency-label` accordingly. The harness never deletes bucket data: its JSON
lists the unique prefixes that the operator may remove through normal bucket
retention tooling after recording the result.

The optional `pack-tuning` profile expands the deterministic corpora enough to
fill candidate packs: 32,768 small files, a roughly 224 MiB mixed tree, and a
512 MiB large-file tree. It is intentionally heavier than the publication
profile and should normally be used with only the corpus under investigation.

## Pack GC density sweep

`pack-gc` isolates immutable-pack reclamation at several requested deletion
densities. It snapshots pack footers, replacement records, and immutable GC
deltas containing durable bitmap tombstones, so the report uses the actual percentage of entries removed from
dirty packs and records read/write amplification rather than assuming file
deletion density maps directly to pack density:

```console
$ benchmark run pack-gc \
    --targets-mib 4,16 \
    --dead-percent 1,10,50,100 \
    --files 512 --file-kib 64 --repetitions 3
```

Every sample validates that fully dead packs use no whole-pack read, sparse
packs below the 50% compressed-byte threshold share one batched delta PUT,
denser partially live packs use exactly one whole-pack read and one replacement,
survivor range reads remain zero, the retained tree checks out, and the
repository passes `fsck`.

`s3-pack-gc` runs the same requested-density matrix through a temporary
RustFS endpoint using Casita's real S3 payload and s3wal state implementations:

```console
$ benchmark run s3-pack-gc \
    --targets-mib 4,16 \
    --dead-percent 1,10,50,100 \
    --files 512 --file-kib 64 --repetitions 3
```

The RustFS report measures GC latency, whole-object requests and bytes, and
removed chunks. Its complete request ledger includes payload inventory, reads,
writes and deletes, the catalog update, s3wal's state refresh and durable
append, immutable logical-state shards, and the checkpoint publication
barrier. Manifest-backed gates require twelve total s3wal/state requests: the
five core s3wal requests, at most two changed logical-shard PUTs, and the
first-use barrier's two GETs plus three conditional PUTs. They also require
zero logical-shard inventory LISTs during repository collection, zero payload
inventory LISTs, zero standalone catalog PUTs, no survivor ranges or catalog
recovery reads, and at most one batched tombstone PUT. Each sample gets a fresh
bucket; setup is outside the timer and the temporary server is removed after
the run. Use `s3-pack` separately for real-endpoint latency and adaptive
read-cache tuning.

## Native-Git scale suite

`git-scale` complements the filesystem corpus above with deterministic Git
histories generated directly through `git fast-import`. It measures the paths
that determine whether a multi-gigabyte repository remains usable:

- cold and unchanged native import;
- immutable-view service bind;
- full clone, including server peak memory;
- incremental import and rebind after a small history extension;
- incremental fetch, with native Git clone/fetch baselines.

The four shapes independently stress object count, delta-heavy history,
physical pack bytes, and very wide trees. Start with the smoke profile:

```console
$ benchmark run git-scale \
    --profile smoke \
    --shape many-objects \
    --keep-work /fast-disk/casita-git-scale
```

`standard` is intended for a dedicated benchmark machine. `huge` is an
explicit cliff-finding matrix and may take hours. Its `pack-heavy` corpus uses
deterministic incompressible payloads and represents more than 30 GiB of
physical pack input. Keep its work directory on the filesystem being evaluated
and retain the raw JSON report:

```console
$ benchmark run git-scale \
    --profile huge \
    --shape pack-heavy \
    --cache-policy cold \
    --max-pack-bytes 34359738368 \
    --repetitions 3 \
    --keep-work /benchmark-volume/casita-git-scale \
    --output benchmarks/results/git-scale-huge.json
```

The suite passes its recorded `--max-pack-bytes` value through to `git serve`;
its default is 8 GiB so the standard physical-pack case exercises a complete
stream instead of intentionally tripping the service's conservative 512 MiB
default. Increase it explicitly for huge corpora whose generated Git pack can
exceed that bound.

`--pack-compression-level` records and forwards the generated-entry zlib level
(`0..=9`, default `6`). Lower levels can expose CPU/transfer tradeoffs, but they
must be compared on both incompressible and delta-heavy shapes: level 1 can be
faster on physical-pack data while materially increasing bytes on compressible
histories.

The separate `delta-heavy` shape represents more than 30 GiB of logical blob
versions that Git can pack efficiently; it does not satisfy the physical-byte
frontier. `many-objects` and `wide-tree` isolate metadata and path-count costs.
The remaining canonical targets—500 TB of unique physical storage, one million
revisions, 10,000 generations, a 0.001% delta, a 1 GiB process budget, and cold
restoration—are defined in `manifest.json` and remain visible as partial
coverage until dedicated runners enforce them. The 500 TB frontier is a
catalog and object-store scale target (about two billion 256 KiB chunks), so it
may be generated without materializing 500 TB of payload bytes; it must still
measure exact shard sizes, request counts, and peak memory.

The huge profile is not part of CI. Failures at configured traversal, protocol,
or pack limits are retained in the report and make the runner exit non-zero.
Operations whose prerequisites fail are reported as failures rather than
silently omitted. A release claim requires both the synthetic axis runs and at
least one locally supplied real repository; reports record its content identity
without publishing sensitive names.

## Graph traversal and spill

`graph-traversal` times `fsck --audit-only` and collection on a tree with
up to 64 branches. Its historical `verify-closure` label refers to the full
integrity check. Both commands report actual spill files and peak temporary
bytes. The timer also records wall time and peak process RSS.

`graph-fanout` measures exhaustive closure verification through `object show`
and collection. The root has one child directory so inspection output stays
small while the child grows. Smoke covers 255, 256 and 257 distinct links.
Standard adds 2,048 links. Both profiles run with limits of 32 and 250,000
objects per traversal structure. Use `--links` and `--memory-objects` to
choose other comma-separated counts.

```console
$ benchmark run graph-traversal --profile smoke --spill-thresholds 4,1024,250000 \
    --repetitions 1 --output benchmarks/results/graph-traversal-smoke.json
$ benchmark run graph-fanout --profile standard --casita target/release/casita \
    --baseline-casita /path/to/previous/casita --repetitions 8 \
    --output benchmarks/results/graph-fanout.json
```

Omit `--baseline-casita` for a single build. Paired runs use the same local
repository and alternate binary order each round. Each inspection must
report exactly the files plus two directories. An untimed one-byte spill
budget verifies the expected failure or success because `object show` has
no spill counters. Collection must remove nothing and report the expected
spill behavior. Checks before and after timing verify revision, root,
inventory and checkout contents. Both suites reject leftover spill files.
The [December traversal comparison](reports/2026-12-16-graph-traversal/README.md)
includes paired timings and peak spill usage for both builds.

`collection-phases` uses the same fixtures for ordinary GC, traced GC and
a `root ls` control that never walks the graph. The traced samples separate
repository open, collector admission, logical and physical marking, payload
sweep, CLI teardown and process exit. Use the untraced pairs to compare
end-to-end latency. The [phase report](reports/2026-12-16-collection-phases/README.md)
explains the timing boundaries and summarizes the controls.

```sh
benchmark run collection-phases --profile smoke --memory-objects 250000 \
  --casita target/release/casita --baseline-casita /path/to/previous/casita \
  --repetitions 40 --output benchmarks/results/collection-phases.json
```

`collection-reuse` times only `Repository::collect()` on a local repository.
Each repetition opens one handle per build and memory limit, reads the
retained root, then measures one first call and `--iterations` more calls
without reopening. `collect-first` records the first duration and
`collect-reused` records the median of the subsequent calls on that handle.
Both keep the raw timings and spill counters in order. The probe checks for
zero removals and no new revision on every pass. The runner checks spill
behavior, file cleanup, a clean fsck with exact counts and both checkouts.

```sh
cargo build --release -p casita --example collection_reuse
benchmark run collection-reuse --profile standard \
  --probe-binary target/release/examples/collection_reuse \
  --iterations 10 --repetitions 3 --output benchmarks/results/collection-reuse.json
benchmark all --suites collection-reuse --profile smoke
```

Add `--baseline-binary /path/to/previous/collection_reuse` to pair builds
on the same fixture, alternating which runs first. Both profiles cover 255,
256 and 257 links. Standard adds 2,048 links. Each fixture uses limits of
32 and 250,000 objects plus N minus one, N and N plus one for N records
(links plus two directories). Use `--memory-objects` to replace the limits.
The [open repository comparison](reports/2026-12-16-collection-reuse/README.md)
includes the build commands and individual timings.

`spill-phases` runs the same matrix with database timing enabled. Each
call records elapsed nanoseconds for opening spill databases, reading
entries and writing entries. The timers include waiting for the blocking
pool and connection lock. Queue deletions count as writes. The probe checks
the number of open events against the collector's file count. The runner
checks the three intervals against each call's elapsed time and requires
zeroes for in-memory controls. Use `collection-reuse` for unprofiled latency.

```sh
benchmark run spill-phases --probe-binary target/release/examples/collection_reuse \
  --links 257 --memory-objects 32,258,259,260,250000 --iterations 3 --repetitions 6 \
  --output benchmarks/results/spill-phases.json
benchmark all --suites collection-reuse,spill-phases --profile smoke
```

By default both builds must keep a set of exactly N objects in memory
at limit N. For an older baseline that spills at N, add
`--baseline-spills-at-limit` to the paired command. This option also works
with `graph-fanout` and `collection-phases`. The [spill comparison](reports/2026-12-16-spill-phases/README.md)
includes the boundary tests and phase measurements.

## History, cache, and network scale matrix

```sh
benchmark run history-scale --profile standard --repetitions 3 \
  --output benchmarks/results/history-scale.json
benchmark run pack-cache-scale --profile standard --repetitions 3 \
  --output benchmarks/results/pack-cache-scale.json
benchmark run network-scale --profile standard --repetitions 3 \
  --output benchmarks/results/network-scale.json
benchmark run gix-odb --profile below-cache --repetitions 3 \
  --output benchmarks/results/oid-below-cache.json
benchmark run gix-odb --profile cache-pressure --repetitions 3 \
  --output benchmarks/results/oid-above-cache.json
```

`history-scale` retains **100, 1,000, and 10,000 distinct named snapshots**.
Each snapshot changes a 256-byte file beside a shared 64-KiB file. The default
seeds older snapshots in batches of 64, then measures the last 100 individual
publications at each checkpoint (`--window`). This isolates retained-root
cardinality without forcing one physical pack per historical generation.
All earlier roots remain named, and every root and its exact directory/file
bytes plus clean `fsck` are audited after reopening at each checkpoint.

Use **`--seed-batch-size 1`** for the separate fragmented sequential-history
stress case: every generation is then an individual measured publication. This
can be much slower and must not be compared as the same fixture as batched setup.
The JSON records the setup batch size and seeded generation count, which remain
separate dashboard identities. Each measured update retains its latency and
catalog PUT bytes/requests; the interval and last-window distributions preserve
compaction spikes. Reports also include storage growth and reopen latency.
Per-update diagnostics split mutation startup, blob staging, directory staging,
and publication, with catalog bytes read and hash/decode counters. The catalog
GET count counts external catalog objects; byte counts also include decoded
pointer bytes. Use `--idle-sessions 3` to measure repeated mutation
starts without staging or publishing after each integrity audit, outside
publication timings. The usual automatic maintenance policy still applies.
Setup, validation, and fixture generation are outside timing; no filesystem scan
runs on every update. `--generations` selects other increasing checkpoints.
Storage growth measures file lengths, including the database WAL, not allocated
blocks or writes below the filesystem. Catalog PUT counters exclude payload and
database writes. The sequential stress runner is deliberately available even
when a full 10,000-generation run is too expensive for routine smoke testing.

Each history update also reports `catalog_snapshot_calls`,
`catalog_snapshot_nanos`, `catalog_snapshot_payload_bytes_lower_bound`, and
`catalog_snapshot_accounting_nanos`. These test-only counters isolate the primary
index clone in state preparation and standalone publication. They exclude lock
acquisition, lazy-catalog/witness copies and additional background-rebase clones.
Payload bytes count live owned data; spare capacity, hash-table control data and
allocator overhead are excluded. Memory accounting is outside clone timing and
reported separately. Older probe binaries without these fields remain readable.
The `publication_phases` map further separates coordination wait, snapshot read,
validation/mutation assembly, payload preparation, state commit and catalog
finalization. `catalog_build_calls` and `catalog_build_nanos` are nested within
payload preparation, not additional time to sum. `coordinates_payload_catalog`
records which publication path the fixture used. Local Turso uses standalone
catalog publication during flush; coordinated backends prepare a catalog for
the state commit. The reader rejects missing/invalid phase counters and phase
totals exceeding their enclosing publish duration.

`pack-cache-scale` compares **4 MiB and 32 MiB** of incompressible data against an
**8-MiB pack cache**, with 256-KiB pack targets and the default two-read promotion
threshold. It verifies that actual packed bytes lie on the advertised side of
cache capacity. Sequential, seeded shuffled, and skewed (80% of reads choose
from 12.5% of objects; the remaining 20% choose from all objects) access patterns
each run cold and warm, recording individual read
latencies, p50/p95/p99/max, backend pack bytes, GETs, hits and evictions. Each pattern
reopens the store, clearing application caches; the warm pass follows an
additional untimed full sweep. Operating-system caches are not dropped.
Below-cache warm reads must avoid backend payload reads, and above-cache warm
sequential reads must actually evict and fetch. Every timed payload is compared
byte-for-byte after its timer stops. `--working-set-kib`, `--cache-mib`,
`--promotion-reads`, and `--reads` expose the fixture dimensions. Peak process
RSS includes the expected-byte fixture and all phases, so it is not a direct
measure of cache memory alone.

The existing Gix profiles separately straddle its **8,192-entry OID cache** with
4,096 and 16,384 objects of equal body size. These are metadata-cache workloads;
compressible Gix fixture bodies are not evidence of physical pack-cache pressure.

`pack-cache-network` crosses the physical cache boundary with real S3 reads
through the TCP delay/rate proxy. It supports sequential, shuffled, and skewed
access, cold and primed caches, and read concurrency. Its optional
`--baseline-helper` alternates before/after execution for every case and checks
that fixture bytes, pack layouts and access sequences match. Start with a
focused comparison; the complete default matrix can take hours:

```sh
benchmark run pack-cache-network --profile smoke --no-build \
  --helper /path/to/after/pack_cache_network \
  --baseline-helper /path/to/before/pack_cache_network \
  --patterns random --phases warm --concurrency 1 \
  --rtt-ms 100 --bandwidths-kib 8192 --repetitions 3 \
  --output benchmarks/results/cache-network.json
```

Build the identical `crates/casita/examples/pack_cache_network.rs` helper against each source
revision with `cargo build --release --features s3,ssh,experimental --example
pack_cache_network --locked`, then copy each executable before building the
other revision. Revisions lacking this helper need its source and example
declaration added; record that harness-only patch with the results.

The smoke fixture uses a **1 MiB cache, 512 KiB / 4 MiB working sets, and 128
reads**; standard uses **8 MiB, 4 MiB / 32 MiB, and 2,048 reads**. A cold phase
opens a fresh Casita cache. A warm phase opens another fresh handle and primes
it with one complete sequential scan. Every read is checked byte-for-byte.
Wall time includes verification, while p50/p95/p99 read latencies exclude
verification and time waiting for admission. The maximum in-flight count is
for logical reads, not individual S3 requests. OS caches are not flushed. Rates
apply per TCP connection in each direction, so increasing concurrency may also
increase aggregate bandwidth. Fixture upload and cache priming are untimed.
Helper binary hashes, raw output, process resources and server log tails are
retained, including failures. Dashboard grouping separates revision variants
and concurrency settings.

`network-scale` crosses **0/25/100 ms RTT** with **unlimited/1/8 MiB/s**, using
both direct S3 and atomic RPC, with cold and warm source caches. Each phase
uses a fresh in-memory destination; warm does not mean destination deduplication. Each standard
subtree contains 64 files of 16 KiB (1 MiB total) at depth four. Bandwidth blocks
are deterministically shuffled across repetitions; the underlying runner also
shuffles transport/RTT cases. Each phase retains the existing transfer harness's
verified selected-closure and installed-root checks. The shaping rate applies **per connection,
per direction**, not to an aggregate shared link. The RustFS endpoint is local:
these are controlled transport experiments, not production WAN measurements.
Three repetitions are exploratory; use more before making timing regression
claims. Select axes with `--rtt-ms` and `--bandwidths-kib`.
RustFS setup allows up to 60 seconds for readiness and includes recent server
logs in startup errors; this wait is outside transfer timings.

All four scale runners have `smoke` profiles and participate in
`benchmark all`, `benchmark revisions`, and dashboard normalization. Pass
`--probe-binary` (history/cache) or `--helper` (network) with `--no-build` to use
retained binaries. Reports record artifact hashes, process RSS, and environment
metadata. They save completed cases incrementally; failure leaves `complete:
false` and an error, and incomplete matrices cannot enter revision comparisons.
Different generation counts, working-set sizes, RTTs and bandwidths remain
separate dashboard observations.

## Local repository reopen and retained readers

The [retained reader benchmark](retained-readers.md) times opening a local
repository and acquiring its first reader in fresh processes with and
without an initialized pin ledger. Run the synthetic startup cases with
`benchmark run retained-readers -- --reopen`. The [GCC snapshot
comparison](retained-readers.md#gcc-store-reopen-on-linux) also records
process CPU time on Linux and supports alternating pairs of binaries.

## Online holds under contention

The [contention report](reports/2026-09-08-online-holds.md) records the initial
import failure, the local-ledger fix, and a successful full-workload rerun.
The [GC progress investigation](reports/2026-09-08-gc-progress.md) separates
snapshot-protected garbage from unnecessary conflicts caused by empty writers.
The [object-scoped read report](reports/2026-09-08-scoped-reads.md) records the
narrower reader protection, correctness checks, and benchmark rerun.

```sh
cargo bench --features experimental --bench online_holds
# Compare with the historical experimental object reader:
CASITA_BENCH_READER_SCOPE=object cargo bench --features experimental --bench online_holds
# Compare with full snapshot readers:
CASITA_BENCH_READER_SCOPE=snapshot cargo bench --features experimental --bench online_holds
# Short correctness/smoke run:
CASITA_BENCH_IMPORTS=3 CASITA_BENCH_FILES=2 cargo bench --features experimental --bench online_holds
# Also discoverable as: benchmark run online-holds
```

This standalone experiment emits four JSON lines for imports alone, imports with
one reader, imports with GC, and all three together. Each scenario uses a fresh
local repository, 30 sequential generic filesystem imports of 16 unique,
deterministic 4 KiB files, and a four-thread Tokio runtime. Corpus generation and
repository setup are outside timing. Imports replace the same named root so
previous versions become collectible. The reader repeatedly opens a rooted
sentinel payload through the application API's process-owned reader and verifies
its bytes. The default scope is `application`; `CASITA_BENCH_READER_SCOPE=object`
selects the historical experimental `open_payload` path, and `snapshot` selects
full snapshot holds. Each result records `reader_scope`. The application mode
opens a second local repository handle before timing; all modes share the same
on-disk repository. `benchmark all` therefore exercises application readers by
default too.
Set `CASITA_BENCH_SCENARIO` to `imports`, `imports_readers`, `imports_gc`,
or `imports_readers_gc` to run only that scenario; unset runs all four.
Readers pause 1 ms between operations; GC attempts pause 5 ms. Actual request
rates depend on operation latency and runtime scheduling.

`files_per_second` includes mutation admission and publication. Writer admission
percentiles time `mutation_session`; `reader_open` percentiles include pin and
snapshot admission plus opening the payload stream, excluding reading its bytes.
Historical `reader_admission` results timed only snapshot-hold acquisition and
are not directly comparable to this metric. `ledger_revision_changes`
is the durable pin inventory revision delta, measured through the final worker
and deferred-release drain. It includes reader and collector activity, and is
**not** a count of physical writes, bytes written, or failed CAS attempts. The
import timer ends when imports finish; background operations already in flight
may finish afterward and contribute to the ledger count.

GC reports successful passes, busy attempts, other typed retryable errors, and
logical objects removed by successful passes during the concurrent workload.
`gc_busy_reasons` and `gc_retryable_error_reasons` count the exact error messages
within each total. Messages are diagnostic text, not stable error identifiers;
revision conflicts include revision IDs and may occupy separate entries.
`gc_completed_passes` records each successful pass's elapsed completion time
and reported removals, so repeated runs can distinguish progress spread across
the import interval from progress concentrated near its end.
The `gc_passes_during_imports` and `gc_removed_objects_during_imports`
fields count successful passes whose completion timestamp is at or before the
writer's completion timestamp. The corresponding `_after_imports` fields count
in-flight passes completed afterward; the two groups sum to the existing totals.
These are pass-completion measurements: a pass completed after imports may have
performed some deletions earlier. They do not timestamp individual deletions.
Retryable failures can occur after partial progress, so these removal counts can
undercount actual concurrent reclamation. `cleanup_removed_objects` reports a separate final
collection, excluded from measurements. A successful run verifies sentinel reads,
recovers unfinished GC claims before checking for leaked pins/deletion claims,
runs fsck, and checks out and byte-compares
the final import after collection. Non-retryable GC errors and all import/read
errors fail the run; scenarios time out after
five minutes. Small smoke runs need not reclaim anything during concurrent GC.

Use larger `CASITA_BENCH_IMPORTS` values for meaningful tail percentiles, and
repeat runs on an idle machine before comparing changes. This measures one local
writer with optional reader/collector contention; it does not cover multiple
writers, separate processes, S3, or long-lived reader snapshots. Scenarios run in
a fixed order without statistical warmup. Save JSON output under `results/`
alongside the revision, command, hardware, filesystem, and machine-load details.
`benchmark all --suites online-holds` runs and retains this experiment too;
its smoke profile uses three imports of two files, and `--repetitions` repeats
all four scenarios. Standard uses the defaults above.

### Object reader protection

The [local reader report](reports/2026-09-08-object-reads.md) records the original
GC progress and admission costs. The [process-reader follow-up](reports/2026-09-09-process-readers.md)
measures ordinary local reads with process-owned protection and retains the final
correctness, crash recovery, and reservation-boundary results.

```console
$ benchmark run object-reads --profile smoke --repetitions 1 --output benchmarks/results/object-reads.json
$ benchmark all --suites object-reads --profile smoke --output benchmarks/results/object-reads-all
$ benchmark run object-reads --profile standard --repetitions 3 --output benchmarks/results/object-reads-standard.json
```

`snapshot-connections` measures snapshot acquisition, a checked generation read,
and release with fresh versus reused database connections. It covers 1, 7, 8, 9,
and 16 simultaneously live snapshots around the eight-connection idle bound.
Every burst checks the latest committed generation; the suite also rejects
writes and verifies that idle connections retain no transaction. Writer commits
are outside timing. The fresh control includes destruction of idle connections;
this is a connection-reuse experiment, not a historical binary comparison.

```sh
benchmark run snapshot-connections --profile standard --repetitions 3 --output benchmarks/results/snapshot-connections.json
benchmark all --suites snapshot-connections --profile smoke --output benchmarks/results/snapshot-connections-all
```

`object-reads` compares ordinary object protection with explicit snapshot protection
on local packed storage. It measures admission, physical resolution, total open,
temporary lease cleanup, payload consumption, release, and collection separately.
Total open includes admission and resolution, so those metrics overlap. Each case
checks exact bytes and seek after independent collection and vacuum, the expected
logical removals, physical GC progress for object readers, and complete pin release.
Pack cache is disabled; OS caches remain warm. RSS includes setup and audits.

Both profiles include empty and tiny objects, 65535/65536/65537 bytes around the
64 KiB inline verification threshold, and a guaranteed multi-chunk object.
Smoke uses 1 and 4 unrelated garbage objects; standard uses 1, 16, and 64.
The default modes are `object`, `durable-object`, and `snapshot`, each with cold
and warm reader admission. Cold means first process-owner setup, not a cold OS
cache. `durable-object` is a test-only control using the previous durable pin
handoff with the same narrow GC contract. Snapshot mode has broader retention
and provides context rather than an equivalent performance baseline. Warm object
opens and all object releases must leave the durable ledger unchanged in these
bounded fixtures; cold setup, durable-object, and snapshot admission must change
it. Raw results retain these gates and the combined ledger revision transitions.

```console
$ benchmark run object-reads --sizes 64,1048593 --garbage-counts 1,64 --modes object,durable-object --admissions warm --repetitions 3 --output benchmarks/results/reader-comparison.json
$ benchmark run reader-coordination --profile smoke --repetitions 3 --output benchmarks/results/reader-coordination.json
$ benchmark all --suites object-reads,reader-coordination --profile smoke --repetitions 1 --output benchmarks/results/readers-all
```

`reader-coordination` measures registration, pack protection, and release with 1
and 64 other active readers. Both profiles cover the last reserved revision,
the next transition that renews the durable reservation, and a transition after
renewal. Test setup positions the real revision counter just below the boundary
outside timing; the timed operation follows the production reserve path. Warm
operations must avoid durable changes, rollover must persist its reservation,
stale and protected deletion claims must fail, and durable staging must survive
with no leaked reader pins. Smoke uses 8 warm cycles; standard uses 128. Raw
iterations, binary hashes, commands, and environment metadata are retained.

### Durable local ledger

```console
$ benchmark run durable-ledger --profile smoke --repetitions 3 --output benchmarks/results/durable-ledger.json
$ benchmark run durable-ledger --counts 1,64,4096,16384 --writers 1,8,64 --contexts quiet,readers,claims --iterations 8 --repetitions 3 --output benchmarks/results/durable-ledger-scale.json
$ benchmark run ledger-boundaries --repetitions 3 --output benchmarks/results/ledger-boundaries.json
$ benchmark all --suites durable-ledger,ledger-boundaries --profile smoke --repetitions 1 --output benchmarks/results/ledger-all
```

These Linux/macOS suites retain optimized Rust test probes, binary hashes, raw process
logs, environment metadata, and correctness gates. `durable-ledger` compares the
journal and a preallocated full-inventory replacement control in the **same binary**.
On macOS this control is not the historical temporary-file backend; use the
pinned Obrador revision comparison to measure the actual before/after change.
Journal runs also cover active reader pins and outstanding deletion claims. Their
correctness gate requires `cached_edits == operations` and zero inventory copies
or diffs, preventing regressions to whole-inventory CPU work.
It measures registration, payload pin extension, catalog publication pin
extension, release, deletion claims, and deletion completion separately. The
publication phase measures ledger protection; actual payload sealing and metadata
publication are outside this probe. Counts select retained records; writers select
concurrent operations. Reported time is phase completion time divided by logical
operations, **not individual request latency**. Setup, rejection gates, and cold
replay audits are outside timing. Filesystem caches remain warm.

`ledger-boundaries` includes every boundary in both profiles: 255/256/257 journal
operations (grouped below the byte limit); the third/fourth/fifth 256 KiB catalog record (the fourth crosses the
1 MiB frame window); 1/2 and 63/64/65 operations through the production group executor;
and legacy migration with growth denied/allowed. The group probe runs the batch
executor on a blocking worker and excludes asynchronous queue arbitration. The
space probe injects allocation denial; it does not fill a physical device.

Counters record frames, bytes submitted, append/checkpoint syncs, checkpoint
count, cross-handle journal adoptions, group size, and replacement updates.
`max_group` is the process-local store’s cumulative high-water mark; other
reported counters are measured interval deltas.
`journal_syncs` counts the append file sync or the checkpoint file and directory
syncs; capacity growth and adoption syncs are not included. Every acknowledged
journal update crosses the required durability boundary. Gates verify exact cold
replay, protected resources, stale-revision rejection, deletion arbitration, no
leaked protection, and exact checkpoint/group limits. Both suites run through
`benchmark all`, revision comparisons, and dashboard normalization.

The [active-GC progress report](reports/2026-09-08-active-gc.md) separates
pass completions during and after imports and covers duplicate-reader mark validation.

The [GC conflict investigation](reports/2026-09-08-gc-conflicts.md) identifies
collector admission races as the dominant conflict in a follow-up run.

The [admission-retry experiment](reports/2026-09-08-admission-retries.md)
eliminated observed admission failures but still found no reclamation during
the combined reader/import workload.

The [logical-protection experiment](reports/2026-09-08-logical-protection.md)
separates logical prune validation from physical resource protection and
records the remaining logical-pin conflicts.

The [already-covered root experiment](reports/2026-09-08-covered-roots.md)
permits protection already covered by the retained mark and reports 289
objects reclaimed in passes completed during combined imports and reads.

The [three longer repetitions](reports/2026-09-08-repeated-online-gc.md)
passed integrity checks but did not reproduce useful GC pass completions during
combined imports and reads; the earlier progress observation is not consistent.

The [unpublished-root investigation](reports/2026-09-08-unpublished-roots.md)
classifies the remaining mark conflicts without relaxing GC protection rules.

The [absent-root validation follow-up](reports/2026-09-08-absent-root-validation.md)
implements that exception and cached retry checks, but six runs still found
no useful GC pass completions during imports because prune-fence admission raced.

The [fenced-validation experiment](reports/2026-09-08-fenced-validation.md)
moves final root checks inside the fence but still finds admission races.
The [atomic-admission follow-up](reports/2026-09-08-atomic-prune-admission.md)
combines inventory capture and fence installation in one ledger operation.
Its three runs eliminate prune-admission failures but still show inconsistent
GC progress and long reader waits; phase timing is the next investigation.

The [GC phase investigation](reports/2026-09-08-gc-phase-timing.md) adds
wall-clock timings to every benchmark GC attempt, including failures. Nested
phase timings distinguish collector admission, marking, prune validation/commit,
physical deletion claims, deletion calls, and catalog work.

The three profiled runs identify collector admission and repeated physical
chunk-claim admission as the dominant delays; metadata pruning stays short.

The [atomic collector and physical-claim follow-up](reports/2026-09-09-atomic-collector-and-claims.md)
checks ownership and current validated protection within ledger transactions,
with per-page caching of successful immutable manifest expansions.

The follow-up eliminates measured collector-admission failures and chunk-page
retries in all three runs. Catalog-reclamation conflicts still prevent sustained
successful collection during imports.

The [deferred payload-cleanup follow-up](reports/2026-09-09-deferred-payload-cleanup.md)
allows ordinary GC to finish when pins change before a cleanup batch starts
deletion. All three repetitions reclaimed 95–97% of obsolete logical objects
during imports, with zero catalog-cleanup errors; remaining objects were
reclaimed afterward. Tests cover late holds, historical catalogs, cancellation,
failed deletion recovery, and strict emergency fences.

The [pin-ledger latency investigation](reports/2026-09-09-ledger-latency.md)
separates lock waits, file syncs, and GC admission phases. Syncs dominate local
ledger writes. Removing a redundant spare-file allocation sync reduces the
steady-state sync count from four to three per update. Three follow-up runs
preserve active GC progress and integrity; reader p99 is 460–521 ms, while
shared-host throughput results remain inconclusive.

The local journal suites and their correctness gates run identically on Linux and
macOS. The 1/2 cases distinguish individual writes from the first shared barrier;
63/64/65 cross the maximum group size. Neither profile skips these boundaries.

The [shared Linux/macOS pin persistence report](reports/2026-09-09-shared-pin-persistence.md)
retains common correctness gates, threshold probes, raw Linux comparisons and
traces, macOS improvements, and the inconclusive Linux timing comparison.

The [merged-main GC report](reports/2026-09-09-merged-main-online-gc.md) compares
three application-reader runs with three historical experimental-reader runs
on the combined journal/GC implementation. Application reader p99 is 29–33 ms;
GC reclaims 78–85% of obsolete logical objects during imports. Temporary broad
reader holds introduce snapshot-generation conflicts, making their narrowing
the next investigation. The permanent benchmark now defaults to application
readers; `CASITA_BENCH_READER_SCOPE=object` retains the historical path.

The [narrow reader-admission follow-up](reports/2026-09-09-narrow-reader-admission.md)
protects the requested closure while preserving catalog and physical protection.
Three application-reader runs show no snapshot-generation conflicts and reclaim
97–98% of obsolete logical objects during imports. Reader p99 is 45–66 ms;
these shared-host runs demonstrate improved GC progress, not a latency gain.

The [alternating before/after comparison](reports/2026-09-09-paired-reader-admission.md)
adds six pairs each at 60 and 300 imports plus a no-GC control. Short-workload GC
progress improves at a reader-latency cost; the longer workload reproduces a
catalog-publication cleanup failure in both versions. This blocks a clean
performance claim and needs a deterministic regression and fix. Standard
`benchmark all` now retains both import counts.

The [publication-cleanup fix](reports/2026-09-09-deferred-publication-cleanup.md)
lets pinned online cleanup defer a writer's pending catalog publication while
keeping unpinned and emergency cleanup strict. Its deterministic regression
passes, and all three 300-import follow-up runs finish with integrity intact,
reclaiming 99.3–99.7% of obsolete logical objects during imports.

The [checkpoint investigation](reports/2026-09-10-checkpoints.md) separates
checkpoint and append-sync cost and adds permanent single-record byte boundaries.
The `checkpoint-record-bytes` cases make three tiny protection edits to catalogs
just below, at, and above 1 MiB, with exact replay and durability-counter gates.

### FSKit setup reuse

The [`filesystem-transports` baseline](reports/2026-09-10-filesystem-transports/README.md)
measures real mounted metadata, reads, concurrency, mmap, execution and lifecycle
with integrity and isolation gates. It is registered in `benchmark all` and runs
the native Linux FUSE or macOS native FSKit transport (run `casita-fs-setup` once with the packaged app before mounting). Its first/repeat passes do
not imply cold backing storage; native FSKit uses Apple-managed IPC.

## Whole-blob hash reuse at chunk boundaries

`hash_write_boundaries` in the permanent `write_path` Criterion target measures
cold writes to the in-memory object-store backend. It is registered under
`core-primitives` in `benchmarks/manifest.json` and runs through `benchmark all`.
The deterministic random and zero-filled corpora cover 0 B, 64 B, 1 KiB,
16 KiB, 64 KiB, 128 KiB minus/exact/plus one byte, 256 KiB, 512 KiB
minus/exact/plus one byte, 1 MiB, and 4 MiB. These are controlled fixtures,
not a claim about representative repository size distributions.

Every timed write checks its returned size. Outside the timed region, every
sample checks the whole-blob BLAKE3 digest, exact chunk identities and sizes
against the standalone FastCDC implementation, and complete readback. Store
creation and verification are excluded from the elapsed write duration.

```sh
devenv shell cargo bench --features experimental --bench write_path -- hash_write_boundaries --save-baseline before-hash-reuse
# Run the same command on the changed implementation:
devenv shell cargo bench --features experimental --bench write_path -- hash_write_boundaries --baseline before-hash-reuse
```

Use identical toolchains, host conditions, and Criterion options for both runs.
The matrix includes both sides of the small-file fast path and the maximum
chunk buffer boundary, where EOF may not yet have been observed when the first
chunk is emitted. Digest reuse must never infer EOF from a full buffer.

The writer shares one borrowed upload context across queued chunks. When the
streaming hasher has observed EOF and FastCDC yields a first chunk covering
exactly that byte count, the writer reuses its completed digest and skips the
second hash and blocking-pool dispatch. Multi-chunk uploads retain independent
worker hashes. Repository-level checks against dishonest backend completions
remain independent. No extra payload buffering or lookahead is introduced.

The [hash-reuse investigation](reports/2026-09-10-hash-reuse.md) retains the
correctness results and raw timing data. Its shared-host timings are
inconclusive; use an isolated paired run before making a speedup claim.

## NAR decoder blocking-pool capacity

NAR intake runs the synchronous archive decoder on its own native thread, with
16 process-wide admission slots shared across repositories and runtimes. It
previously ran on Tokio's blocking pool, which the import's consumer needs for
hashing, compression and metadata work. The `nar_import` target has two groups
for it, registered through `core-primitives` in `manifest.json` and run by
`benchmark all`:

- `nar_decoder_pool/workers-{1,2}/{8388608,33554432}` imports one deterministic
  regular-file NAR into a fresh durable repository on a current-thread runtime
  limited to one or two blocking workers. With the former decoder and one
  worker, the 8 MiB import completes and the 32 MiB import stalls. These sizes
  bracket the observed stall; they are not a general buffer threshold.
- `nar_decoder_admission/{16,17,32}` runs that many concurrent imports of
  distinct 2 MiB archives into one repository, each its own task on a
  multi-threaded runtime. 16 and 17 straddle the admission limit; at 32, half
  of the decoders queue.

Only imports are timed. Outside the timed interval, every sample checks NAR
size and SHA-256 and scrubs each stored tree against its archive.

`tests/nar_decoder_admission.rs` runs each case in a child process under a
60-second watchdog, since a stalled decoder can block runtime shutdown. It
covers both pool limits and sizes, two concurrent 32 MiB imports on one blocking
worker, three and four on four blocking workers (the former decoder stalls once
large imports are as many as the workers), and 17 concurrent 2 MiB imports on
one blocking worker. Bound standalone benchmark runs the same way:

```sh
devenv shell cargo test --test nar_decoder_admission
devenv shell timeout 600 cargo bench --bench nar_import -- 'nar_decoder_(pool|admission)'
```

A queued decoder can be cancelled; an active one keeps its slot until its input
ends or its caller drops the pipes, so a stalled input holds a slot until then.
Sixteen is a resource bound, not a measured optimum. The
[decoder admission report](reports/2026-10-09-nar-decoder-admission/README.md)
compares both groups and the existing `nar_import` cases with upstream.

## Standalone filesystem imports

`nar_filesystem_files` in the `nar_associations` Criterion target measures
the cost of importing a changed object file or executable. It runs in
`benchmark all --suites core-primitives`. Each sample starts with a fresh
repository and a separate temporary source file. One untimed import warms
the repository. Each timed import changes the first eight bytes or reuses
the original file in the warm case. The timer excludes fixture writes,
reference hashing, the final scrub, flushing and cleanup.

The local cases cover 1,536 bytes, 42,001 bytes and 1 MiB. The memory
repository still reads a real source file. Its cases include one byte
below, at and above the 64 KiB read buffer. Every import checks the
canonical digest, length, association hit and verified byte count. Each
sample also checks the last result with a full scrub of stored bytes.

```sh
cargo bench -p casita --no-default-features --features native,experimental --bench nar_associations -- nar_filesystem_files --test
CASITA_PROFILE_FILES=1 cargo bench -p casita --no-default-features --features native,experimental --bench nar_associations -- nar_filesystem_files --noplot
```

With profiling enabled, each `FILES` line on stderr gives the case, file
size, iteration count and totals for wall ns, verification ns, canonical
tree encoding passes, verified payload bytes and process CPU ns (Unix).
The verification interval includes availability checks, association lookup
and persistence. It is an upper bound on the time spent hashing.
Set `CASITA_TRACE_FILES=1` for start and end markers on stderr around each
import. The [file import report](reports/2026-12-29-direct-file-imports/README.md)
includes the Linux heap and syscall profiler and paired measurements.

## Repeated durable NAR imports

The `nar_import` Criterion target includes `nar_import_sequence/{15,16,17,18,19,32}`,
registered through `core-primitives` in `manifest.json` and `benchmark all`.
Each iteration imports distinct one-KiB regular files into a fresh local
repository and retains every import report until the sequence ends. Historical
catalog pins therefore remain live while later mutations run maintenance.
These counts bracket the 16-start metadata reclamation interval, including
the initial import needed to create pending catalog work.

Only imports are timed. Every sample checks canonical SHA256 and NAR size,
rejects association hits, and independently scrubs each retained root before
releasing the reports and collecting. The corresponding library test reports
pin-ledger sync counts without imposing a scheduler-sensitive exact count.

```sh
devenv shell cargo bench --bench nar_import -- nar_import_sequence
devenv shell cargo test --bench nar_import
devenv shell cargo test --lib repeated_nar_intake_reports_maintenance_syncs -- --nocapture
```

The [maintenance investigation](reports/2026-09-20-metadata-maintenance/README.md)
retains the paired sync measurements, raw traces and cleanup tradeoffs.
## Content-defined chunk slicing

`chunk_slicing` in the permanent `cdcs` Criterion target compares the current
whole-chunk FastCDC deduplication with an encoder that stores a rebuilt blob
as slices of blobs the store already holds. Sampled small discovery chunks
find a candidate, a byte comparison confirms it, and the match extends in
both directions until the first mismatch, so one copy token covers the whole
run between two edits. All literals of one blob share one zstd frame. The
target is registered under `core-primitives` in `benchmarks/manifest.json`
and runs through `benchmark all`.

The strategy matrix holds exact chunking at 256 KiB (the production default),
64 KiB, 8 KiB and 1 KiB; slicing with 8 KiB, 2 KiB and 1 KiB discovery chunks
sampled 1 in 16; and 1 KiB discovery sampled 1 in 4 and unsampled. The exact
rows down to the discovery sizes separate the effect of slicing from the
effect of merely cutting smaller chunks. The sampling sweep brackets the cliff
where a gap between two edits holds no sampled chunk and is lost whole.

The synthetic fixture is four 1 MiB files of alternating aperiodic text and
random 64 KiB blocks with a fake Nix store path every 512 B, 4 KiB, 64 KiB and
1 MiB; the rebuilt tree maps each of eight dependency hashes to a new hash
consistently. The spacings bracket both cliffs: below the 1 KiB discovery
chunk no discovery chunk survives an edit, and below the 256 KiB production
chunk no whole chunk survives one. Files never share content with each other,
so every saving comes from the base tree.

Every strategy reconstructs each rebuilt blob through its compressed frames
before it is reported. Exact rows decompress every chunk frame; slicing rows
decompress the literal frame and resolve copies from base bytes or from the
already verified decode of an earlier rebuilt blob. The whole-blob BLAKE3
identity must match. JSON rows on stderr report physical bytes (new payload
plus 40-byte manifest entries or token metadata), literal and copy bytes,
token counts, index entries, the longest reference chain, and how many
distinct sources a verified 16 KiB group read must touch. Timed iterations
encode the rebuilt tree against a prebuilt base index.

```sh
cargo bench --features experimental --bench cdcs -- chunk_slicing
```

`cdcs-corpus` runs the same matrix on two real trees with identical layouts,
by default two rebuilds of one Nix store path discovered in the local store.
Among all `<hash>-NAME` paths, the first two with equal file layouts but
different contents form the pair; identical copies and layout changes are
skipped so a zero-change import or a version upgrade is never reported as a
rebuild. `benchmark all --cdcs-store-names icu4c-76.1,gmp-6.3.0` includes it;
without that option the suite is recorded as skipped.

The closure form pairs every store path that is new in the rebuilt closure
with its old counterpart: the same name for a rebuild, or the unique old path
with the same package key for an upgrade. Shared paths cost nothing under any
strategy and are only counted; derivations and paths without a counterpart
are listed as unpaired. Each pair is encoded against its own counterpart, not
the whole old closure, so cross-package matches are not counted. Process
output is discarded and the result keeps per-strategy totals beside the rows.

```console
$ benchmark run cdcs-corpus --store-name icu4c-76.1 --store-name gmp-6.3.0
$ benchmark run cdcs-corpus --base /path/to/tree --rebuilt /path/to/rebuilt-tree
$ benchmark run cdcs-corpus --closure-base /nix/var/nix/profiles/system-149-link \
    --closure-rebuilt /nix/var/nix/profiles/system-150-link
```

With `--wire`, every pair is also imported into a source and a destination
repository and its rebuilt root is synced through the stdio transfer protocol
by the `sliced_wire` example, behind an in-process relay that delays each
direction by half the round trip and paces it at the bandwidth of each
`--links` entry (`KIB:MS`, default unpaced, 100 Mbit at 5 ms, and 20 Mbit at
50 ms). Each link runs a cold sync into an empty destination and a sync into
the destination that holds the base, and the report gains an "Over the wire"
table with bytes per direction, transport requests and wall time. Every
destination closure must verify complete.

```console
$ benchmark run cdcs-corpus --wire --store-name gmp-6.3.0 --store-name icu4c-76.1
```

## Sliced payload transfer

`sliced_transfer` is the permanent Criterion target for the sliced payload
frame the SSH transfer uses (layout in `crates/casita/src/sync/sliced.rs`).
An 8 MiB blob is rebuilt with a different 32-byte hash every 512 B, 64 KiB
and 1 MiB; the first spacing sits below the 1 KiB discovery chunk, where
nothing can be sliced, the others above it. The codec cases time indexing the
base, encoding the rebuilt blob against it and decoding the frame back, and
every timed iteration is compared with the original bytes outside the timer.
The sync cases move the same blobs through the stdio transfer protocol
between two in-memory repositories with a byte-counting server writer, first
into an empty destination and then into one that already holds the base under
the root being replaced, so the server pairs the two roots and indexes the
base when the rebuilt payload is requested. The cost cases split one rebuild
between the sides against the chunked backend: indexing, server encode,
receiver decode to a sink and into the store, and a plain write baseline. JSON rows report frame and wire bytes, copy and
literal counts, transport requests and wall time; the rebuild rows must copy
at least 95 percent of the blob above the discovery chunk and use under 5
percent of the cold wire bytes, and every destination closure must verify
complete. It is registered under `core-primitives` and runs through
`benchmark all`.

`sliced_pipeline` compares the streaming encoder with encoding a whole
32 MiB literal-only frame before writing it, through a writer paced at 128
MiB/s to 1 GiB/s, which brackets the encoder's own throughput.

```sh
cargo bench --features ssh,experimental --bench sliced_transfer
```

The [chunk slicing investigation](reports/2026-09-16-chunk-slicing/README.md)
retains the synthetic, six-package and whole-closure results, and the wire
results of this target. On a full
NixOS system rebuild (1763 paths, 14.6 GiB) slicing at 1 KiB sampled 1 in 4
stores 1.5 times fewer bytes than the 256 KiB backend because most of the
remaining bytes are new content; on hash-only rebuild pairs it stores 2 to
78 times fewer than 8 KiB exact chunks. Slicing rows model an encoder
that does not exist in Casita; exact rows model the current backend without
pack, catalog, or transfer costs.

## Tar path and hardlink scaling

The `tar_scaling` Criterion target runs in `core-primitives` and `benchmark all`.
It imports 256, 1,024 and 4,096 entries into fresh memory repositories.
Flat archives repeat a tiny executable file under distinct names. Forward
chains use the same names, each linking to the next until the final file.
Both must produce the same independently constructed directory. Each iteration
checks the published root, counts and payload bytes outside the timed import.

```sh
devenv shell cargo bench --features experimental --bench tar_scaling
devenv shell cargo test --features experimental --bench tar_scaling
```

## Pipelined tar imports

The permanent `tar_import` Criterion target compares `max_in_flight_files=1`
and `16` on identical archives, using the real chunked payload backend over
an in-memory object store and in-memory metadata. It runs in `core-primitives`
and `benchmark all`. Cases contain 0, 1, 15, 16, 17, and 256 one-KiB files,
four 4-MiB files, or 32 one-KiB files plus four 4-MiB files. The 15/16/17 cases
cover both sides of the default pipeline admission window.

The timed region includes parsing, copying, finalization, verification,
metadata staging, and root publication. Archive and repository construction
are excluded. Every iteration checks the canonical root (including executable
bits), published root, file/entry counts, total logical bytes, and full payload
readback before its sample is accepted. File bytes come from the deterministic
SplitMix64 generator with seed `97 + file_index`.

```sh
devenv shell cargo bench --features experimental --bench tar_import
# Fast correctness-only execution of the same cases:
devenv shell cargo test --features experimental --bench tar_import
```

The importer keeps archive parsing sequential and co-polls body copying with
bounded file finalization. One admission permit follows each file through
copying, queueing, close, and verification. It does not introduce a whole-file
buffer or detached task. Backend buffers and the backend's shared chunk byte
budget still determine the payload working set. This suite measures pipeline
concurrency, not multithreading within one BLAKE3 hash.

The [tar pipeline investigation](reports/2026-09-10-tar-pipeline.md) retains
the concurrency/cancellation checks and exploratory timing data. Use isolated,
repeated measurements before making throughput claims.

## Ingest concurrency

The [filesystem scheduling investigation](reports/2026-09-11-ingest-scheduling/README.md)
records the release baseline, controlled-delay improvement, alternating mixed-size
repeats, correctness checks, and shared-host measurement limits.

`benchmark run ingest-concurrency` is included in `benchmark all`. It sweeps file
limits 1/16/32 and per-writer chunk limits 1/32/64 for tiny files, inputs immediately
below and above the 128 KiB chunker minimum, 20 MiB blobs, and mixed file sizes
(one 4 MiB file followed by fifteen 1 KiB files). Select a subset with `--corpora`.
Every fresh import
is gated by reopened root identity across configurations, exact checkout bytes
and metadata, and fsck. Source preparation, repository initialization, and audits
are outside timing; the suite records CLI wall time, CPU time, peak RSS, binary
identity, commands, and environment. These are warm OS cache measurements.

```sh
devenv shell benchmark run ingest-concurrency --profile smoke --repetitions 1 \
  --output /tmp/ingest-concurrency.json --report /tmp/ingest-concurrency.md
devenv shell benchmark run ingest-concurrency --profile standard --repetitions 3 \
  --file-concurrency 1,8,16,32 --chunk-concurrency 1,16,32,64 \
  --output /tmp/ingest-concurrency-standard.json
```

`benchmark run ingest-scheduling` isolates admission behavior using the real
handle-rooted walker, file reads and hashes. It compares the previous ordered
window with completion-order admission, restoring traversal order within each
page. The uniform control injects no delay. The skewed case waits 20 ms before
each sixteenth file and 1 ms before the others; these are controlled delays,
not a measurement of a particular remote filesystem. Repository publication is
excluded from this fixture and is covered by `ingest-concurrency`.

The default cases include 15/16/17 files around the default concurrency window,
and 1,023/1,024/1,025 files around the walk-page boundary (the root directory also
occupies an entry). Serial admission is a control. Every sample checks exact
post-order paths, bytes via their digests, sizes, active-read bounds, and page
bounds. Both schedulers live in the same release test binary; the ordered
reference is compiled only for tests. Raw fixture output and process RSS are
retained. Both suites are included in `benchmark all`.

```sh
devenv shell benchmark run ingest-scheduling --profile standard --repetitions 3 \
  --output /tmp/ingest-scheduling.json
```

## Native Git ingestion concurrency

The [bounded Git ingestion investigation](reports/2026-09-11-git-ingest/README.md)
retains the original baseline, candidate sweeps, paired comparisons, controlled
upload-latency results and resource-bound checks.

`git-ingest-concurrency` measures fresh durable CLI imports and fast-forward
incremental imports across loose objects, packed objects without deltas, and
delta-heavy packs. It retains the source object-count check, reopened view/ref
identity, exact checkout manifest and fsck gates. Pack caching is disabled so
source representation cannot change the selected view. Source creation, audits
and checkout are outside timing. Sources are warm in the OS cache.

`git-ingest-scheduling` isolates upload latency using the real Git importer and
an instrumented memory payload store, with either zero delay or a controlled
5 ms wait per upload. Both initial and incremental imports must match an
independent `git rev-list`/`git cat-file` inventory and have a complete verified
closure. Every upload checks active-object and byte bounds, including exclusive
oversized uploads. Every checkpoint requires zero active uploads before flushing.
The fixture uses seven-object publication batches to exercise checkpoints while
the configured staging window can be larger than a batch.
Process output, timing, RSS and binary hashes are retained.
The controlled delay does not represent any particular network backend.

Both suites are registered in `manifest.json`, `benchmark all` and revision
comparisons. Standard counts cross the 16-object admission window. Byte budgets
65,535/65,536/65,537 cross the 64 KiB fixture-object size, alongside the default
64 MiB budget. Concurrency 1 is the serial control. A byte budget governs decoded
staging bodies, not Gix caches, decoding workspace, payload-store memory or RSS.

The `git-closure-source-window-*` and `git-view-source-window-*` cases straddle
the current 32 MiB and previous 128 MiB thresholds for reopening a Git source.
Closures use 1 MiB blobs and views use 64 KiB blobs. The `oversized-32` and
`oversized-128` cases each import two blobs of 33 MiB or 129 MiB respectively.
`benchmark all --profile smoke` selects the outer counts and concurrency 16.
Direct runs keep the manifest counts and concurrency unless overridden.

`git-ingest-concurrency --file-bytes N` sets a uniform blob size. Git independently
inventories reachable and newly added bytes per revision. Dashboards and
`benchmark revisions` group samples by operation, file count, blob size, layout,
concurrency and byte budget.

Git views select refs and pinned revisions from object headers, so the importer
can skip the decoded-object cache. The
[Git import results](reports/2026-12-16-git-source-window.md) include incremental
imports below both thresholds to isolate the effect of this change.

```sh
benchmark run git-ingest-concurrency --profile standard --repetitions 3 \
  --output /tmp/git-ingest.json --report /tmp/git-ingest.md
benchmark run git-ingest-scheduling --profile standard --repetitions 3 \
  --output /tmp/git-scheduling.json --report /tmp/git-scheduling.md
```

`--counts`, `--concurrency`, and `--max-buffered-bytes` select explicit sweeps.
The CLI suite accepts `--layouts loose,packed,delta`; the scheduling fixture
accepts `--layout loose|packed|both` and `--delays-ms 0,5`. To benchmark a CLI
predating these options, use `--omit-limits --concurrency 1` with one byte budget.

## Hash input distributions from committed repositories

`hash_inputs` is a permanent Criterion target in `core-primitives` and
`benchmark all`. Its default deterministic random/zero corpus covers the
same 28 size/flavor combinations as `hash_write_boundaries`, including both
sides of the 128-KiB and 512-KiB writer boundaries. It measures whole-file
BLAKE3 hashing and cold payload writes. Each write checks the full digest,
exact standalone FastCDC chunk IDs/sizes, and complete readback; readback and
reference construction are outside the write timer. Each corpus iteration
starts with an empty chunked in-memory store; duplicate contents within that
iteration can deduplicate.

Set `CASITA_HASH_REPOSITORY` to load every committed regular-file occurrence
at that repository's resolved HEAD, including duplicate contents. Git object
IDs pin the content during the run; working-tree changes are excluded.
Symlinks and submodules are counted as skipped. There is no file sampling or
silent truncation; corpora over 1 GiB of logical file data are rejected. The
benchmark holds the corpus in memory, so allow additional space for the
backend and reference chunks.

```sh
CASITA_HASH_REPOSITORY=/path/to/repo CASITA_HASH_REPORT=/tmp/hash-inputs.json \
  devenv shell cargo bench --features experimental --bench hash_inputs -- --test
# Omit --test to measure the same correctness-gated cases.
```

The JSON records the source commit/tree-listing digest and cumulative count
and byte percentages through 0 B, 64 B, 1 KiB, 16 KiB, 64 KiB, 128 KiB,
256 KiB, 512 KiB, 1 MiB, 4 MiB, and an unbounded final bucket. Empty
populations have null percentages. Whole-file inputs, reference storage
chunks, and predicted independently hashed chunks are separate populations.
Reuse counts are derived from reference chunks and current writer EOF rules,
not runtime call instrumentation. A report requires the cold-write case to
execute successfully.

These distributions describe cold payload writes for the selected snapshots.
They exclude metadata hashes, repository-level verification, readback hashes,
and incremental imports that skip unchanged files. They are not a claim about
all repositories or production traffic.

For repeated tar comparisons, build first, then run the permanent 16-case
matrix using its binary without rebuilding between samples:

```sh
devenv shell cargo bench --features experimental --bench tar_import --no-run
python3 -m benchmarks.tar_compare --binary /path/from/cargo/tar_import-BUILD_ID \
  --output /tmp/tar-paired-new --repetitions 4
# Compare two immutable builds using the same benchmark source and fixtures:
python3 -m benchmarks.tar_compare --baseline-binary /path/to/baseline-tar-import \
  --binary /path/to/candidate-tar-import --output /tmp/tar-versions-new --repetitions 4
```

The runner alternates concurrency order 1/16 and 16/1, uses a fresh Criterion
directory per repetition, checks binary SHA-256 before/after, retains raw
samples and estimates, and requires all 16 cases. It waits for ten quiet
seconds and monitors external CPU/compiler activity throughout each matrix
with the existing Linux `/proc` guard. Use `--max-external-cpu-percent 30`
to permit up to 30% sampled background CPU across all logical CPUs instead
of the default 5%. The selected limit applies to admission and measurement
and is retained in the report. Add `--allow-competing-builds` to record
compiler/benchmark processes without vetoing them separately; the CPU limit
still applies to every measured interval. For shared-host timing with a 30%
budget, use both options. Otherwise active compiler/benchmark processes still
veto a run. A contended run or quiet-wait timeout
is retained and returns failure; only a complete set of accepted repetitions
supports comparison. Sampled quietness is not proof of physical host isolation.
With `--baseline-binary`, it also alternates baseline/candidate execution order,
uses a separate Criterion directory per variant, and requires both matrices
in every pair to pass. Only a complete accepted set produces per-case paired
candidate/baseline time ratios; values below one favor the candidate. The
report retains each pair and its median ratio, without asserting statistical
significance from a small number of repetitions. Scoped profiling environment
variables are cleared so they cannot alter a throughput comparison.
The matrix's archive-root, counts, bytes, and full-readback correctness gates
remain active. `CASITA_TAR_REVERSE=1` also reverses order when invoking the
benchmark directly.

The [2026-09-11 hash-input investigation](reports/2026-09-11-hash-inputs.md)
retains correctness-gated distributions for committed Casita, devenv, and
nixpkgs snapshots, including the different conclusions from count and byte
shares.
The [2026-09-11 tar quiet-host report](reports/2026-09-11-tar-quiet.md) retains
two rejected timing attempts and the retry's activity samples; no new speedup
claim was made on the busy workstation.
The [current-main tar retry](reports/2026-09-11-tar-current.md) passed all 16
release correctness cases but again failed its 180-second quiet-host wait;
it provides no accepted timing baseline.
The [September 12 retry](reports/2026-09-12-tar-current.md) completed all 16
cases, but a new Clippy build overlapped measurement and invalidated the timing.
The [post-publication baseline attempt](reports/2026-09-12-tar-baseline.md)
completed all 16 cases on `f0b369b`, but background CPU and compiler activity
again caused the timing guard to reject the matrix.
The [build-suspension attempt](reports/2026-09-12-tar-reserved/README.md)
retains explicit pause/resume evidence and the stopped-process guard fix.
All 16 cases passed, but desktop CPU bursts and new build launches invalidated
the timing. Its optional controller requires permission to pause other builds.
The [30% CPU-budget attempt](reports/2026-09-13-tar-cpu30/README.md)
records the relaxed shared-host policy and its admission result.
The [30% retry](reports/2026-09-13-tar-cpu30-retry/README.md) completed all
64 case executions: three matrices passed, while the fourth exceeded the CPU
limit. Its accepted measurements and rejected matrix are retained separately.
The [FastCDC 3 versus 5 comparison](reports/2026-09-11-fastcdc5-comparison.md)
retains matched release builds, their complete lockfiles and shared harness,
correctness results, and two rejected admission attempts. No version speedup
is established by these attempts.

## Blob verification scratch buffers

`optimization` includes `verification_buffers/{known,unknown}/{size}` for
0, 1, 1,024, 16,384, 65,535, 65,536, 65,537, and 262,144-byte payloads. These
cases cover both sides of the default 64 KiB scratch-buffer cap and are part
of `benchmark all`. Each iteration verifies the complete payload identity,
size, EOF, and configured scratch bound. Preflight JSON lines record the
largest buffer supplied to the reader; this is a scratch-size metric, not
total process memory.

```sh
devenv shell cargo bench --features experimental --bench optimization -- verification_buffers
# Correctness and deterministic scratch sizes, without collecting timings:
devenv shell cargo bench --features experimental --bench optimization -- --test verification_buffers
```

Known short payloads need only their own length in scratch space. Unknown
lengths retain the configured capacity. A length hint changes allocation only:
verification still consumes EOF, hashes every byte, and enforces payload limits.
The [verification buffer report](reports/2026-09-11-verification-buffers.md)
retains baseline/candidate scratch sizes and validation results.

## Metadata read buffers

`metadata_verification` reads 0, 1, 128, 1,024, 16,384, 65,535, 65,536,
65,537 and 262,144-byte payloads with known and unknown lengths, and payloads
over one byte with a one-byte understated length, through three helpers:
`production` (`VerificationContext::read_to_end_bounded`), `scratch_64k` (the
former 64 KiB scratch helper) and `hybrid` (a rejected alternative that reads
known payloads up to 64 KiB straight into the output). Each iteration checks
complete bytes, identity, size, EOF and the 64 KiB read cap, and that an
accurate hint sizes production scratch to the payload; preflight JSON lines
record the largest buffer supplied to the reader. All cases run in
`benchmark all`.
`CASITA_METADATA_READ_REVERSE=1` reverses helper order; `benchmark all`
clears it.

```sh
cargo bench --no-default-features --features experimental --bench metadata_verification
cargo bench --no-default-features --features experimental --bench metadata_verification -- --test
```

The [metadata buffer report](reports/2026-10-06-metadata-buffers/README.md)
retains both orders and build and host provenance.

## Verified manifest reads

`verified_manifest_reads` opens and reads 64 prepared blobs through
authenticated EOF per iteration, one at a time and 64 at a time, through
`ChunkedBlobStore::open_verified`: the unscoped verified stream, built on
`open_proof`. Scoped proof streams such as `Repository::open_verified` are not
measured. Three backends: `memory-loose`, `local-packed` (a flushed local
packed store) and `memory-get-1ms`, an in-memory store that simulates request
latency by charging 1 ms per GET or HEAD. Fixture construction and output
comparisons are outside timing; authentication is inside. Two groups run in
`benchmark all`:

- `verified_manifest_reads` builds blobs of 0, 1, 2, 63, 64 and 65 1 KiB
  chunks: a real empty flat manifest, a single self-addressed chunk with no
  manifest, and both sides of the 64-entry flat/page boundary. The
  `-legacy-flat` cases rewrite manifests of 65, 256, 257, 320 and 321 chunks
  flat, as older writers did: the one form whose rows do not all arrive with
  the verified reader's single manifest request. They cover both sides of the
  64-row probe window, of one 256-row batch counted from the first row, and of
  one batch after the window. Each case checks that its manifest has the
  intended physical form. `memory-get-1ms` runs 0, 1 and 2 chunks with both
  reader counts, and the larger cases with 64 readers only.
- `verified_bare_group_reads` stores single chunks of 1, 16,383, 16,384, 16,385
  and 32,768 bytes, crossing the 16 KiB Bao group boundary, and checks each
  has no manifest. `memory-get-1ms` runs only 16,384 and 16,385 bytes.

Before timing, every `memory-loose` case counts the requests of one warmed
verified read of its first blob: it reads the blob twice through a
request-counting store, asserts both reads made the same requests, and prints
the second read's manifest GETs, manifest HEADs and total request count.
Only `memory-loose` is counted. The chunked-store tests assert the manifest
request counts.

```sh
cargo bench -p casita --features native,experimental --bench verified_manifest_reads
cargo bench -p casita --features native,experimental --bench verified_manifest_reads -- --test
```

The [paired results](reports/2026-12-17-verified-manifest-requests/README.md)
include per-layout request counts, timings and the build inputs for both versions.

## Native Git import phase profiling

`git-import-profile` runs the permanent `git-scale` many-object, delta-heavy,
and wide-tree workloads through the production local importer. Test-only clocks
measure source headers and decoding, staging, checkpoints, root publication,
compaction, and entry into the mutation session. Publication has separate
coordination, validation, payload and metadata counters. The defaults remain
16 active objects and 64 MiB of decoded staging bodies; source pack caching is
disabled. Explicit source repacking exercises delta chains.

Each initial, unchanged and incremental import runs in a fresh process against
the same destination. Import time excludes source generation, repository open,
and correctness auditing. Linux peak RSS is captured immediately after import,
before loading the independent expected inventory and auditing the closure;
it includes repository opening. Verification and upload durations are summed
across concurrent operations and overlap staging waits. They must not be added
to the other phase durations to reconstruct wall time.

Every sample requires an exact independent `git rev-list`/`git cat-file`
inventory, the expected main ref, the persisted view identity, and a complete
verified closure. Sources pass `git fsck --full --strict`. Raw process output,
phase counters, source statistics, environment and binary hashes are retained.
The suite is registered in `manifest.json`, `benchmark all` and revision builds.
Use a persistent fixture directory to reuse identical sources between binaries:

```sh
benchmark run git-import-profile --profile standard --repetitions 3 \
  --fixture-root /tmp/casita-git-profile-fixtures \
  --output /tmp/git-import-profile.json
```

`--shapes` selects a comma-separated subset. `--probe-binary PATH --no-build`
uses an existing release `cli,git` libtest binary containing the profiling probe.
Run builds and fixture generation before timing when comparing binaries, and
record shared-host or storage-pressure conditions with `--measurement-note`.

`pin-growth` isolates the durable staging-pin update underneath the importer.
It seeds one pin outside timing and measures sequential additions to that same
pin at 1, 8,192 and 16,384 retained resources. Fixed-width paths put the latter
two cases on opposite sides of the 1 MiB journal window. Both smoke and standard
profiles retain all three sizes; standard takes more additions per sample.
Standard measures 1,024 additions, crossing multiple periodic checkpoints; smoke
measures two. Resource-addition frames avoid re-encoding the retained pin.
The `ledger-boundaries` suite also retains catalog sizes just below, at and
above the former 1 MiB single-record cliff, with exact write-volume gates.
After timing, each case discards the in-memory cache, replays the exact resource
set from disk, checks that protected deletion is rejected, and confirms release
permits deletion without leaving pins or claims. Journal byte, checkpoint and
sync counters accompany the timings. It is also included in `benchmark all`.

```sh
benchmark run pin-growth --profile standard --repetitions 3 \
  --output /tmp/pin-growth.json
```

## Bounded chunk decompression

The `optimization` target includes 108 `chunk_decompression` cases comparing
the former streaming chunk decoder with the shared bounded reusable codec.
Random/text inputs cover both sides of 64 KiB and 128 KiB, plus 1 KiB,
256 KiB, and 512 KiB. Sized, unsized, and concatenated frames exercise the
bulk path and legacy streaming fallback. All cases run in `benchmark all`.
Each iteration checks complete decoded bytes outside its decode timer;
preflight also checks undersized output limits and truncated frames. JSON
records output Vec capacity, which is not total allocation or process memory.
`CASITA_CHUNK_DECODE_REVERSE=1` reverses decoder order for repeated comparisons;
`benchmark all` clears that ambient override.

The [September 13 decoder investigation](reports/2026-09-13-chunk-decode/README.md)
records passing correctness checks and reduced output Vec capacity. Timing
retries produced one accepted decoder matrix, but the repeat exceeded the
30% background CPU limit. Repeated and end-to-end speedups remain unverified.

```sh
cargo bench --features experimental --bench optimization -- chunk_decompression
cargo bench --features experimental --bench optimization -- --test chunk_decompression
```

## Compression scheduling

`compression_handoff` compares the current blocking-pool handoff with inline
compression and a variant that yields before inlining chunks up to 4 KiB.
It uses the production codec source and covers random/text chunks, sizes on
both sides of 4 KiB, concurrency 1/16, and current-thread/four-worker runtimes.
All 144 cases run through `benchmark all`, checking frame lengths and complete
roundtrips for every indexed chunk.

```sh
devenv shell cargo bench --features experimental --bench compression_handoff
```

Before Criterion measurements, each configuration emits four paired JSON
diagnostics with a competing ready task, reversing variant order between pairs.
The diagnostics measure batch completion, longest compression-task poll, and
longest ready-task scheduling gap. Criterion times batches without that task.
Even `--test` runs the bounded diagnostic matrix and all correctness gates.

The [compression scheduling investigation](reports/2026-09-11-compression-handoff/README.md)
retains the fairness tradeoff, a yielding experiment, identical-path controls,
host activity, and reproducible commands. Production scheduling remains unchanged.


## Scoped tar CPU profiling

The tar benchmark supports acknowledged perf FIFO control through
`CASITA_BENCH_PERF_CONTROL` and `CASITA_BENCH_PERF_ACK`. Without those variables
it follows the normal benchmark path. The permanent profile runner prepares
the pipes and runs the small-256, large, and mixed cases at concurrency 1/16:

```sh
python3 -m benchmarks.tar_profile --binary /path/to/tar_import-BUILD_ID \
  --perf /path/to/perf --output /tmp/tar-profile-new --seconds 10
```

Events are enabled only around `TarImport::import`, including importer
verification/publication, and disabled during fixture creation and benchmark
readback. The runner preserves correctness gates, executable fingerprints,
raw recordings, flat symbol reports, and host-activity samples. It rejects
empty profiles and reports with fewer than 100 approximate samples. The cases
remain in the permanent tar matrix and `benchmark all`; profiling is an
optional diagnostic invocation of those same cases.

The [September 13 profiles](reports/2026-09-13-tar-profile/README.md) retain
large/mixed hashing and memory costs, resolved copy caller edges, and the
bounded chunk-decoder reuse candidate. Background load exceeded 30% in five
cases, so the evidence is diagnostic CPU attribution rather than timing.

The [2026-09-11 scoped tar profiles](reports/2026-09-11-tar-profile.md) show
roughly 5–7% BLAKE3 self CPU for tiny files versus 31–35% for large/mixed
archives. They were collected under contention and do not establish a
throughput improvement. Assembly unwinding limits exact hash-call attribution.

## Filesystem read batching

`cargo bench --features experimental --bench filesystem_import` measures fresh
filesystem import into memory storage, including publication. It is registered
in `core-primitives` and runs in `benchmark all`. Cases use empty and 1 KiB
files plus 256 KiB − 1, 256 KiB, 256 KiB + 1 and 1 MiB files, at concurrency
1 and 16. Every iteration checks the independently constructed canonical root,
executable bits and complete payload readback. Fixture setup, validation and
repository destruction are outside the timed import. See the
[small-file investigation](reports/2026-09-13-small-file-import/README.md) for
results and the unpromoted spike; production import remains streamed.
## Catalog WAL investigation

`benchmark run catalog-wal --profile standard --repetitions 3 --output /tmp/catalog-wal.json`
measures SQLite WAL file length using production catalog encodings and the native
Turso metadata backend. The permanent suite is also included in `benchmark all`.
It covers both sides of the 4 MiB inline checkpoint and 1 MiB inline delta limits,
catalog resubmission and metadata-only commits, and retained/unretained readers.
A 48-byte reference is a SQL-only control, not an implemented storage protocol.
The `external` mode uses the production 56-byte reference and includes durable
root-object publication on each commit, plus authentication of the reopened root.
Every process verifies catalog membership, the original retained snapshot, the
reopened catalog/revision/generation, and successful WAL truncation after release.
The end-of-run passive checkpoint records busy/log/checkpointed frame counts.
WAL file length measures footprint, not cumulative writes or physical allocation;
timing includes commits and file stat calls but excludes fixture setup and audits.

## Native Rust FSKit feasibility

`benchmark run native-fskit` compares native Rust FSKit with host filesystem
reads on macOS 15.4+. It is included in `benchmark all`; Linux records a skip.
`native-fskit-portable` uses identical portable names; the raw-name suite keeps
the native byte-name gate and records APFS exclusions. Preparation and activation
are required on first use. See [current commands](../crates/casita-fskit/BENCHMARKS.md#memory-transport).

`benchmark run native-fskit-repository` compares a real Casita snapshot through
native FSKit with host reads (macOS 26+). It retains first-touch counters,
execution, publication, sandbox, and lifecycle gates. See
[reproduction](../crates/casita-fskit/BENCHMARKS.md#repository-workloads). Historical comparisons
remain in reports; the removed adapter and its installer are no longer runnable.

`benchmark run native-fskit-launch` isolates launch latency over the same real
repository. It includes a host control, direct/interpreted scripts, blocking/timed
waits, observed `posix_spawn`, spawn/wait phases and per-launch storage counters.
`native-fskit-launch-uncached` disables the native immutable-directory cache in
the same binary. Both are included in `benchmark all`.
See [launch findings and reproduction](reports/2026-09-15-native-fskit-launch/README.md).

The launch suite also includes `F_GETPATH`, open/close, libc `realpath`, name/full-path
attribute queries, code-signing object creation and extended-attribute controls.
It now includes timed directory listings with an independent name/count oracle
and public CoreFoundation bundle discovery. The native prototype defaults to
one-second-after-epoch immutable timestamps.
`native-fskit-launch-zero-times` retains the old zero-timestamp regression;
`--item-timestamps store|zero` is supported by launch and density runners.
Both are in `benchmark all`, and the harness checks VFS-visible timestamps.
See [the timestamp fix and directory controls](reports/2026-09-18-native-fskit-directory-controls/README.md).
`native-fskit-first-launch` measures setup, optional preparation, first execution
and immediate second execution on fresh mounts or fresh host file identities.
It retains all correctness/lifecycle gates and includes direct 15/16/17-file
reader-cache pressure cases. `native-fskit-first-launch-uncached` is its
same-binary baseline with native reader reuse disabled. Both are in
`benchmark all`; `--reader-cache enabled|disabled` is also supported by ordinary
launch and density runners. See [first-launch results](reports/2026-09-18-native-fskit-first-launch/README.md).
`native-fskit-workloads` runs relocated GNU awk, sort and gzip executables with
checked stdin-processing results, at 1/8/15/16/17/31/32/33 concurrent processes.
`native-fskit-workloads-readers-16` permanently runs the old-limit control.
`--reader-cache-capacity 16` compares the old reader limit with the default 32;
`--workload-workers 17` selects a focused matrix while preserving the full fixture. The suite measures
first and immediate repeat batches on fresh mounts, using shared and distinct
executable paths. `native-fskit-workloads-uncached` disables native reader reuse.
These cases are in `benchmark all`; smoke retains every concurrency boundary with one
repetition. Set `CASITA_WORKLOAD_AWK`, `CASITA_WORKLOAD_SORT` and
`CASITA_WORKLOAD_GZIP` to executable binaries, including the underlying binary
when a package supplies a wrapper script. The runner retains tool and payload
hashes and validates copied programs before importing the fixture.
See [real-tool and concurrency results](reports/2026-09-18-native-fskit-workloads/README.md).
`native-fskit-workloads-read-trace` adds opt-in native read-range diagnostics to
the same matrix and is included in `benchmark all`. It records calls, returned
bytes, service time and errors by inode/offset/request size, capped at 8,192
unique ranges per mount. Traced workload gates reject truncated traces or missing
callbacks. Completed FSKit read callbacks also record backend, buffer-copy and
reply-call durations. Diagnostic-file reads are excluded; final unmount gates
require exact callback coverage. These service-time sums can overlap across
threads and do not partition launch wall time. They exclude framework dispatch,
argument validation and callback accounting. Timing includes instrumentation; use the ordinary workload case as
the control. See [read-range analysis](reports/2026-09-18-native-fskit-read-ranges/README.md)
and [FSKit callback phase results](reports/2026-09-19-fskit-callbacks/README.md).
`native-fskit-launch-eager` retains unnecessary enumeration attribute
allocation; `native-fskit-launch-density` varies metadata sibling counts.
`native-fskit-launch-enumeration-uncached` and
`native-fskit-launch-density-enumeration-uncached` disable shared immutable entry
vectors while keeping the older repository metadata cache enabled. These are
same-binary controls included in `benchmark all`.
See [entry-vector cache results](reports/2026-09-16-native-fskit-entry-cache/README.md).
`native-fskit-launch-density-phases` enables per-entry filename construction,
packing and release timers across the same directory sizes. Ordinary launch
runs keep those timers disabled. Both modes retain correctness/lifecycle gates;
the phase suite is registered in `benchmark all`.
See [filename and packing phase results](reports/2026-09-18-native-fskit-phases/README.md).
`native-fskit-launch-profile` takes a rootless stack sample of the benchmark's
native extension during the permanent launch workload. It retains result and
lifecycle gates, writes adjacent `.stacks.txt` and `.sample.log` artifacts, and
is included in `benchmark all`. Its timings are diagnostic because sampling
perturbs execution. Use `--sample-extension-seconds 0` to disable sampling.
See [native packer stack findings](reports/2026-09-18-native-fskit-packer/README.md).
`native-fskit-launch-density-filename-bytes` selects direct byte-based
`FSFileName` construction during native enumeration. The normal density suite
retains the temporary-`NSData` path. Both constructors run byte-preservation and
copy-ownership checks before mounting, including invalid UTF-8 and a 255-byte
name. Both modes are in `benchmark all`; `--filename-construction data|bytes`
selects a same-binary control.
See [direct-byte constructor results](reports/2026-09-18-native-fskit-filenames/README.md).
`native-fskit-launch-capabilities` tests explicit volume capability declarations
at 512 metadata siblings and verifies their VFS-visible bits before timing.
The default remains minimal; `--volume-capabilities minimal|explicit` selects
the same-binary control in launch and density runners. The case is included in
`benchmark all`. See [capability results](reports/2026-09-18-native-fskit-capabilities/README.md).
`native-fskit-launch-explicit-xattrs` and
`native-fskit-launch-density-explicit-xattrs` select the opt-in empty-xattr
experiment. All are in `benchmark all`; see
[enumeration, xattr and directory-density results](reports/2026-09-16-native-fskit-enumeration/README.md).
`--host-only` is a harness control and never substitutes for native measurements.
`--baseline-server` optionally adds the production Casita transport, which is
excluded from controlled ratios because it uses repository storage. Reports
pair matching cases and record caching policies, runtime hashes, and run order.

### Decoded-chunk reuse under seeks

`decoded-seek-replay` replays the measured extra FSKit launch ranges through the
production packed reader, with decoded caching disabled and enabled in the same
binary. It separately measures compressed-frame fetch, decoding admission and
decode/verification time. It includes sequential/one-seek/two-seek controls,
2 MiB byte-capacity boundaries, 63/64/65-chunk entry-capacity boundaries,
and 15/16/17 simultaneously retained readers around the 32 MiB shared cap.
Admission keeps chunks until repeated missed seek targets account for at least
the retained set's decoded size without a cache hit. Hits reset this evidence,
and read-ahead never contributes. Reads never wait for cache space.
Phase-changing cases fill the cache with an initial chunk just below, at, or above
2 MiB, then measure repeated seeks through a disjoint working set. Cases also
cover the 64-target miss-history limit, the demand-byte threshold, and doubled
reads in a 65-chunk cyclic scan.

The `pack-*` controls start with an empty compressed cache. Nine measure
compressed range requests and bytes on a single pass through 32 distinct
frames. Sixteen disjoint 4 KiB probes should fetch exactly the frames they
touch. Compare a full scan with a scan starting one byte in to check how
quickly the reader resumes coalescing. The three window cases end one byte
before, exactly at, and one byte past the first 128 KiB window's last frame.
The last case must fetch the next 256 KiB window. The probe checks actual
frame lengths so the totals exclude unused capacity in each window.

The three `pack-gap-*` cases change only the physical order of the frames.
They place the last frame of an eight-frame window after one, two or three
frames of the next window. These gaps fall below, at and above the 25%
allowance for merging adjacent ranges. In the first two cases a resumed scan
must read every compressed frame exactly once with the same request count as
the ordered control. Above the allowance the first range splits and the
next window may reread one frame. Compare `chunk_range_bytes` with
`compressed_frame_bytes` to quantify the excess on these full scans.

The four `pack-pipeline-*` cases use a single pack of roughly 32 MiB.
After the initial frame, seven growing windows consume 1, 2, 4, 8, 16, 32
and 64 frames. Reads ending one byte before or exactly at that boundary
require eight requests. Reading one byte further fetches the first 16 MiB
window in a ninth request. A full scan with one extra frame needs a tenth
request. The probe checks the actual compressed sizes, exact bytes fetched
and return of all request, buffer and decode permits after dropping the reader.

```sh
benchmark run decoded-seek-replay --profile smoke --repetitions 1 --output /tmp/decoded-seek-replay.json
```

Every returned byte, resident-cache bound and reader release is checked.
The case is included in `benchmark all` and revision comparisons. Synthetic
inputs are portable; `--input` accepts the hash-matched measured GNU awk binary.
See [decoded seek replay](reports/2026-09-18-decoded-seek-replay/README.md) and
[stable admission and shared memory bounds](reports/2026-09-19-stable-decoded-cache/README.md),
[remaining launch costs and phase changes](reports/2026-09-19-launch-service-phases/README.md),
and [adaptive admission and reader capacity](reports/2026-09-19-adaptive-cache/README.md).

## Multiple filesystem outputs

`benchmark run filesystem-outputs --profile standard --output results.json`
compares separate filesystem imports inside one mutation session with one
multi-root import inside one mutation session. Each sample uses a fresh persistent
local repository. The default matrix covers 2, 8 and 32 outputs with distinct
4 KiB files, nested and empty directories, executable bits, and an escaping
symlink whose text must remain unchanged on Unix. Fixture preparation, independent
tree-digest checks, exact named-root checks, payload reads, and `fsck` are outside
timing. Both modes reread source files.

The result records discovery, traversal plus staging, publication, maintenance,
and total elapsed time. Discovery is a subset of traversal plus staging and
includes blocking-pool scheduling. Shared pages reduce dispatches and permit
file ingestion across output boundaries; every directory entry still must be
visited. `walks` counts traversal drivers, not directories read. Publication
counts include bounded checkpoints and the final root publication.

Smoke includes 1, 27, 28, 29 and 30 files per output, bracketing the 1,024-entry
page boundary for 32 outputs on Unix and Windows. Standard adds 123, 125 and 126
files, bracketing the 4,096-object publication batch boundary at 32 outputs.
The benchmark asserts exact page and publication counts as well as correctness.
It is registered in `benchmark all` and revision comparisons.

```console
benchmark run filesystem-outputs --profile standard --repetitions 5 --output results.json --report results.md
benchmark all --suites filesystem-outputs --repetitions 1 --output /tmp/filesystem-outputs
```

Use `--counts`, `--files`, and `--sizes` to select a matrix. `--probe-binary`
accepts a prebuilt release library test executable; add `--no-build` to require
it. These synthetic Casita timings do not measure Obrador end-to-end build time.

## Casitar record protection and destination reuse

The permanent Casitar scaling corpus measures archive creation, inspection, and
imports into empty, half-seeded, and fully seeded repositories. Every import
checks exact reuse counters, archive identity, root preservation, full checkout
contents and executable bits, and fsck. Corrupted incoming bytes must fail even
when the destination already has their payload.

The following runners participate in `benchmark all`.

- `file-publication` times a small archive with and without `--force`, then
  workspace creation and reuse against a warmed, isolated global repository.
  It checks verified archive bytes, temporary cleanup and the workspace UUID.
  With `--baseline-bin` it alternates binary order each round.
- `casitar-scaling`: payload sizes around 64 KiB and object-count scaling.
- `casitar-import-profile`: opt-in import phase timings.
- `casitar-pin-profile`: pin-journal counts with a bounded append budget.
- `casitar-quiet-import`: paired latency measurements without phase timing.

The object-count cases include 254 and 256 files, giving 255 and 257 records
including the directory, on opposite sides of the 256-record publication batch.
The standard import matrix also includes 4,096 files.

```sh
benchmark run file-publication --repetitions 20 \
  --casita-bin target/release/casita --baseline-bin /path/to/main/casita \
  --output publication.json
benchmark run casitar-pin-profile --profile smoke --repetitions 1 \
  --casita-bin /absolute/candidate --baseline-bin /absolute/baseline \
  --output /absolute/boundary.json
benchmark run casitar-quiet-import --profile standard --file-counts 4096 \
  --repetitions 4 --max-external-cpu-percent 40 \
  --casita-bin /absolute/candidate --baseline-bin /absolute/baseline \
  --output /absolute/paired.json
```

The latency runner alternates binary and case order. It requires ten consecutive
seconds under the external CPU ceiling before each case and samples activity
through setup, timing, and verification. The default ceiling is 40% across all
logical CPUs. Compiler activity is recorded without a separate rejection rule.
This measures a shared host, with no disk-isolation claim. Incomplete or rejected
runs retain their evidence and cannot be normalized as completed comparisons.

See [the current-main comparison](reports/casitar-current-main-20260925/README.md)
for exact source, binary, dependency, and result provenance.

## Named-root prefix reads

The [root-prefix](root-prefix.md) suite checks indexed named-root ranges at
255 and 257 matches, plus sparse and dense prefixes in a 4,096-root store.
It is registered in `manifest.json` and included in `benchmark all`.

## Verified Git blob files

`benchmark run git-blob-file` compares metadata-only registration of stored Git
blobs with rereading the stored payload in the same binary. It is included in
`benchmark all`; every sample checks identity, length, complete closure and exact
readback. Single files cover empty and one-byte files and both sides of 64 KiB
on memory and local storage; the standard profile adds both sides of 4 MiB.
Batches register 64 (smoke) or 1024 (standard) distinct files around 64 KiB in
one `stage_git_blob_files` call against one reread per file. Timing covers each
strategy's metadata reads and staging and publishing the files with
`publish_closures`; fixture creation, session setup and audits are excluded.
Selections with no supported case, such as batches of 4 MiB files, are rejected
before anything is built.

```sh
benchmark run git-blob-file --profile smoke --output /tmp/git-blob-file.json
```

Use `--repetitions 7 --cpu-affinity 0,1,2,3` for paired investigation runs, choosing
CPUs allowed on the host. Frozen integration executables can be supplied through
`--probe-binary` with `--no-build`. `--file-bytes` and `--files` override the
profile's cases.

## One-pass verified Git ingestion

`git-verified-stream` compares the existing `stage_object_reader` write-then-read
path with `stage_object_reader_with_size`, which verifies the native identity
while writing the same source bytes. Both strategies run in the same executable
in alternating order, with fresh repositories and deterministic random input.
Timing covers staging; fixture creation, mutation setup, publication, exhaustive
closure verification and byte-for-byte readback are excluded. The writer's digest
and length remain independently checked.

Both profiles cover empty, one-byte and 65535/65536/65537-byte payloads on
memory and local backends; the standard profile adds both sides of 4 MiB, and
`--file-bytes` overrides either. The suite is included in `benchmark all`.
Process RSS includes the fixture and audits, so it cannot establish the importer's
streaming memory footprint. Source decoding is outside this measurement.

```sh
benchmark run git-verified-stream --profile smoke --output /tmp/git-verified-stream-smoke.json
benchmark run git-verified-stream --backend both --repetitions 7 --cpu-affinity 0,1,2,3 --output /tmp/git-verified-stream-paired.json
```

## Git closure import

`git-closure-import` measures cold import, source-free warm reuse, a changed root
sharing a complete subtree, and a changed wide tree sharing individual blobs.
Every sample checks exact imported/reused counts and exhaustively verifies the
resulting closure outside the timed region. The suite is included in
`benchmark all`; both memory and local persistent backends run by default.
Memory cases use a 64-object publication limit; local cases use the production
limit, recorded in each sample. Both use a 64-object in-memory spill threshold.
The standard profile includes 509/510/511 and 1022/1023 files, plus two tree
objects, to exercise the memory backend around eight-publication writer
boundaries. Finishing a decoded group can extend a writer past the boundary;
these counts use the suite's small default byte budgets. A wide tree can pin
all its child keys at once, so these cases measure boundary overhead rather
than asserting a fixed memory cap.
Each sample also reports `blob_witnesses`, the stored witnesses among every
blob imported so far, which must match the probe's declared
[witness policy](#git-witness-policies) exactly. On Linux, `written_bytes` is
what the probe process passed to write calls during the import, including
payload, metadata and pin ledger writes. `peak_rss_bytes` is its resident
high-water mark during the import: the probe resets the mark through
`/proc/self/clear_refs` just before each import and reports none if it cannot,
so the peak starts from what the fixture and earlier operations left resident.
Before each reset the probe saves `prior_peak_rss_bytes`. The harness takes the
maximum of these readings, the import peaks and GNU time's final reading for
the whole-process `max_rss_bytes`, including setup and verification. Paired
summaries give the median and range of each resource's paired reductions
when every pair has readings and every baseline is positive. `writer_rotations`
counts the writer rotations each import performed, from the importer's
`tracing` events.

```sh
benchmark run git-closure-import --profile smoke --output /tmp/git-closure-smoke.json
benchmark run git-closure-import --counts 1024 --max-buffered-bytes 67108864 --file-bytes 1024 --concurrency 1,4,16 --backend local --repetitions 5 --output /tmp/git-closure-small.json
benchmark run git-closure-import --counts 16 --max-buffered-bytes 67108864 --file-bytes 4194304 --content random --backend local --repetitions 5 --output /tmp/git-closure-large.json
benchmark run git-closure-import --counts 256 --max-buffered-bytes 67108864 --file-bytes 4194304 --content mixed --backend local --repetitions 5 --output /tmp/git-closure-mixed.json
```

`--layout loose|packed|both` selects Git source layout. Repeated contents are
highly compressible and differ by file index, encouraging Git pack deltas.
Random contents use a deterministic xorshift sequence; mixed workloads use a
large file every 16 entries and 1 KiB files otherwise. Cold imports start
with a fresh Casita destination. The probe does not clear the operating
system's page cache.

The shared fixture for `git-closure-import`, `git-closure-import-small-files`
and `git-closure-import-rotation` now writes loose blobs in-process with
gix. Earlier versions spawned Git for each blob. Git still builds the
trees and packs. Setup runs outside the import timer, but can affect
allocator and cache state. Use the same fixture on both sides of a
comparison, including when revisiting older results.

For comparisons, preserve the baseline integration-test executable and supply
`--baseline-binary /path/to/baseline --probe-binary /path/to/candidate --no-build`.
Runs alternate baseline/candidate order on successive repetitions and retain
executable SHA-256 fingerprints, raw process output and all audited samples.
Builds use `--no-default-features --features native,git,experimental`, matching
the evaluator library. Use the same flags for both binaries. The per-operation
wall time excludes fixture creation and audits; process CPU time and peak RSS
include them and must not be described as import-only measurements.
Large-object memory claims need a separate import-only measurement to avoid the
fixture's high-water mark.

When `/path/to/probe.build.json` exists, the closure harness checks that its
`executable_sha256` matches the binary and records the build metadata. Paired
manifests must agree on `lockfile_sha256`, `features`, `default_features`, and
any recorded `rustc_version` and `rustflags`. Archives must copy the exact
`Cargo.lock` before building: Git archives omit this repository's ignored lockfile.
A report without manifests does not establish dependency equality. Preserve each
built executable outside the shared Cargo target directory before building
another checkout, which can replace the same test-executable filename.

On Linux, `--cpu-affinity 0,1,2,3` restricts the benchmark and its children to
those allowed CPUs and restores the caller's affinity afterwards. Choose CPUs
from the same core class on heterogeneous machines. Reports record the actual
affinity and available maximum-frequency metadata. This controls placement,
not exclusive access: competing workloads can still add noise. Paired summaries
include each workload's median and range of paired wall-time reductions; fewer
than five pairs are explicitly marked as insufficient samples.

The default byte budgets include 1023/1024/1025 and 2047/2048/2049
bytes: the former straddle single-body admission and the latter straddle
two-body read-ahead for 1 KiB blobs. Paired reports preserve every sample,
including noisy or negative results.

Dashboards and `benchmark revisions` report one observation per operation,
variant and complete workload: backend, layout, file count and size, content,
concurrency and byte budget. Only repetitions of one configuration share an
observation.

`git-closure-import-small-files` registers the workload where storing a
witness per blob was a large share of import cost: 16384 64-byte files from
a packed source into a local repository, with a 64 MiB byte budget and 16
objects staged concurrently. It uses the same probe and correctness gates,
and is included in `benchmark all`. Deriving Git blob completeness was
measured on it against the last `stored-blobs` revision:

```sh
benchmark run git-closure-import-small-files --repetitions 11 --baseline-binary /path/to/baseline --probe-binary /path/to/candidate --no-build --output /tmp/git-closure-derived-blobs.json
```

Over eleven pairs, cold imports fell from a median 4.46 s to 3.10 s, a median
paired reduction of 31% (23% to 44%), as the stored blob witnesses fell from
16384 to none. Wide deltas probe every present blob either way and stayed
within noise: a median 3% reduction, with pairs from 26% slower to 9% faster.
The host was shared.

### Git closure writer rotation

`git-closure-import-rotation` imports 1 KiB files from a loose source into a
local repository. Two trees and 32,766 files fill eight publications of
4,096 objects. The writer finishes that 16-object decode group before
rotating. The next group starts at file 32,769. The suite manifest passes
`--rotation-profile` automatically, both standalone and in `benchmark all`.
Smoke requires zero rotations at 32,768 files and one at 32,769. Standard
adds 65,536 and 131,072 files and requires one and three rotations. Warm
and delta imports must never rotate in this fixture.

Use `--counts` to select a subset. The rotation check accounts for the
backend's publication batch size, concurrency and byte budget. At 32,768
files, `--concurrency 1,16` requires one rotation with a single worker and
zero with 16. Each candidate sample records its `expected_writer_rotations`.

For other counts or mixed file sizes where the byte budget changes the
decode group size, supply `--expected-rotations FILES=ROTATIONS,...`.
An explicit count applies to every candidate workload with that file count.
In `benchmark revisions`, the selected baseline (the first revision by
default) may predate rotation.
Other revisions must emit the expected rotation events. All revisions
must pass the import, reuse, witness and closure checks.

`git-closure-import-links` isolates publications triggered by the link
limit. Seven, eight or nine trees share already stored blobs. Each tree
has one fewer link than the limit, exactly that many, or one more. With
one tree per decode group, only the ninth tree at or above the limit
requires a new writer. Smoke uses a limit of 64 and standard uses 4,096
in the same importer that normally publishes at 1,000,000 links. The
probe checks reuse, rotations and complete witnessed closures after
collection. Rotation limits the publication history on one writer.
Individual wide trees, a group's remaining objects and the final proof
of selected roots can still require substantial space.

```sh
benchmark run git-closure-import-links --profile smoke --output /tmp/git-closure-links.json
benchmark run git-closure-import-rotation --profile smoke --output /tmp/git-closure-rotation.json
benchmark run git-closure-import-rotation --counts 32768 --concurrency 1,16 --output /tmp/git-closure-groups.json
benchmark revisions BASE HEAD --suite git-closure-import-rotation -- --profile smoke
```

For paired measurements, compare the rotation change with its parent to
isolate rotation, then with the upstream base to measure the whole change
set. Use the same source reopening window and the same measurement code
in all three builds. In isolated baseline checkouts, replace the permanent
workload in `crates/casita/tests/git_closure_import.rs` with the candidate's
version. Copy from the doc comment on `process_written_bytes` through the
closing brace and newline of `run_git_closure_benchmark`. This block is the
input to `probe_sha256`. Leave each revision's witness policy and library
unchanged. Record the probe patch, source revisions, common lockfile,
toolchain, flags and executable digests in the build manifests.

```sh
# In each checkout, use a separate target directory and save the reported executable.
CARGO_TARGET_DIR="$PWD/target" cargo test --locked --release -p casita \
  --no-default-features --features native,git,experimental \
  --test git_closure_import --no-run --message-format=json
# In the candidate checkout, use the same tmpfs and allowed CPUs for both runs.
for base in parent upstream; do
  TMPDIR=/dev/shm benchmark run git-closure-import-rotation --profile standard \
    --repetitions 5 --cpu-affinity 0,1,2,3 --no-build \
    --baseline-binary "/path/to/$base" --probe-binary /path/to/candidate \
    --output "/tmp/git-closure-rotation-$base.json"
  gzip -k "/tmp/git-closure-rotation-$base.json"
done
```

Keep compressed raw samples and build manifests together in the local
results archive under `benchmarks/results/`. Commit the report and its
build and result fingerprints. Report the median and range across
alternating pairs for each count, including any regressions at the first
rotation.

The [writer rotation report](reports/2026-12-17-git-closure-rotation/README.md)
compares both baselines with the 32 MiB source window. It separates the
cold import's peak RSS from the peak over all four operations and audits.

## Git closure audit

`git-closure-audit` imports one packed linear Git history whose commits each
add a distinct tree and blob. A built-in registry trusts the importer's closure
construction; a custom registry wrapping the native formats must audit every
imported object with its link verifier before closure witnesses are recorded.
Each sample reports `link_audits`, the custom verifier's call count during the
cold import, or null for a built-in registry, whose trusted construction calls
no verifier. Candidates must audit each object exactly once, since walks that
repeated shared history would grow quadratically; a paired baseline must audit
each at least once.

Samples also report `witnesses`, `witness_commits` and `max_witness_batch`
from the witnesses each metadata commit of the cold import records. Proofs
spill and stream into witness-only commits, so the largest commit, and the
witness inventory held in memory, is one publication batch. The gate requires
exactly the witnesses the probe's declared [witness policy](#git-witness-policies)
implies, in full batches of the configured size.

Every sample also checks exact imported counts, a source-free warm import and
an exhaustive closure verification outside the timed region. Defaults straddle
publication batching for custom registries, which witness every object: 16
commits (48 objects) fit one 64-object witness batch while 64 commits span
three, and 4096 commits span three default 4096-object batches. Built-in
registries under `derived-blobs` witness only trees and commits, two per
commit. Custom registries can only be configured over in-memory stores, so
every case uses the memory backend. The suite is included in `benchmark all`.

```sh
benchmark run git-closure-audit --profile smoke --output /tmp/git-closure-audit-smoke.json
benchmark run git-closure-audit --registry custom --repetitions 5 --output /tmp/git-closure-audit.json
```

Paired runs accept `--baseline-binary /path/to/baseline --probe-binary
/path/to/candidate --no-build`, alternate execution order and report each
variant's deterministic `link_audits`, `witnesses` and `max_witness_batch`
beside paired wall-time reductions. Build both executables with `cargo test
--release -p casita --no-default-features --features native,git,experimental
--test git_closure_custom_formats --no-run`. Dashboards and `benchmark
revisions` report one cold-import observation per commit count, registry,
publication batch and variant.

### Git witness policies

Both Git closure probes declare a witness policy: a constant in their source
naming the closure witnesses their revision's imports store. Under
`stored-blobs`, imports witness every object they import. Under
`derived-blobs`, a present built-in Git blob is complete without a witness, so
built-in imports store none for one unless it is a selected root. The harness
never infers a policy from what a probe measured, so a regression fails the
policy its own revision declares. Each probe asserts its own measurements
against its declaration, and the harness holds every artifact exactly to it,
rejects an unknown or changing one, and records it with the artifact.
`benchmark revisions` therefore checks every revision strictly, including
revisions on either side of a deliberate witness change.

### Chunk upload completion

`chunk-upload-completion` compares production writers using separate immutable
executables. Controlled stragglers delay one in eight chunk puts; `--delays-ms 0`
provides the zero-delay control. The timer covers the payload write only. Every
sample verifies independent FastCDC boundaries and hashes, exact blob identity,
full Bao-verified readback, and that all started uploads finished. Standard cases
cover the 512-byte chunker minimum, 2048-byte maximum, and byte-budget admission
on both sides of one-upload and four-upload windows. Reservations round up in
64 KiB units even for small chunks; 64 KiB therefore permits only one upload.
`--concurrency` sets the per-writer upload window: 4 by default, with standard
runs adding 2 and 32, the production default, which a 4 MiB budget fully
admits. A writer buffers 16 upload windows of completed metadata behind its
earliest pending chunk, never fewer than 64 entries, so 2 and 4 uploads share
that floor while 32 buffer 512 entries. Standard runs include 8 ms and 50 ms
stragglers to exercise different amounts of reordering. The scaled bound avoids
retaining every completed chunk behind a stalled upload. This suite is included
in `benchmark all`.

```sh
cargo test --release -p casita --no-default-features --features native,experimental --test chunk_upload_completion --no-run
benchmark run chunk-upload-completion --profile smoke --probe-binary /path/to/probe --no-build --output /tmp/chunk-completion-smoke.json
benchmark run chunk-upload-completion --file-bytes 65536,1048576 --budgets 196607,196608,196609,1048576,4194304 --delays-ms 0,8,50 --concurrency 2,4,32 --repetitions 5 --cpu-affinity 0,1,2,3 --baseline-binary /path/to/before --probe-binary /path/to/after --no-build --output /tmp/chunk-completion-paired.json
benchmark run chunk-upload-completion --file-bytes 4194304 --budgets 4194304 --delays-ms 50 --concurrency 4,32 --repetitions 5 --cpu-affinity 0,1,2,3 --baseline-binary /path/to/before --probe-binary /path/to/after --no-build --output /tmp/chunk-completion-window.json
```

Build each source checkout in its own Cargo target directory, freeze both
executables before subsequent builds, and preserve the same Cargo.lock and
settings. Optional `.build.json` fingerprints are checked before comparing.
Reports retain failed gates, every sample, and paired ranges;
synthetic storage-delay results are not end-to-end Git import speedups.

Measured against the parent of `perf: admit chunk uploads in completion order`
(source-order completion), with 1 MiB writes, a 4 MiB budget, and five alternating
pairs on four pinned physical cores. Builds used Rust 1.96.0, release mode, and
identical fixtures and lockfiles. Times below are medians; the percentage is the
median paired time reduction, so negative values mean slower writes.

| Uploads | Straggler delay (ms) | Parent | Completion order | Time reduction |
| --- | --- | --- | --- | --- |
| 4 | 0 | 0.0194 s | 0.0200 s | -9.5% |
| 32 | 0 | 0.0183 s | 0.0197 s | -9.2% |
| 4 | 50 | 5.3137 s | 1.6786 s | +68.4% |
| 32 | 50 | 1.1908 s | 0.2431 s | +79.6% |

These measurements isolate completion scheduling before hash batching. The
zero-delay pairs spanned both gains and regressions; five pairs do not establish
a stable difference without storage delays. Synthetic delayed storage does not
predict end-to-end Git import speedups.
[Samples and build fingerprints](reports/2026-10-04-chunk-writer/completion.json)
retain all five pairs for each configuration.

```sh
benchmark run chunk-upload-completion --file-bytes 1048576 --budgets 4194304 --delays-ms 0,50 --concurrency 4,32 --repetitions 5 --cpu-affinity 0,1,2,3 --baseline-binary /path/to/parent --probe-binary /path/to/completion-order --no-build --output /tmp/chunk-completion-parent.json
```

### Streaming chunk manifests

`chunk-manifest-stream` measures writing and closing a payload generated from a
repeated deterministic 64 KiB block. Both the fixture and verified readback use
fixed-size buffers. Every sample checks an independently streamed BLAKE3 digest,
all returned bytes, and the stored manifest identity. Paired runs reject differing
blob or manifest hashes. The periodic source limits unique payload data in the
memory backend while retaining one manifest entry per source chunk.

The probe captures Linux process high-water RSS immediately after close, before
readback; it includes the runtime and backend, not just manifest allocations.
The runner also preserves whole-process RSS separately. Standard sizes range
from 64 KiB to 256 MiB, with memory and local backends. Exact flat/page and
page-tree fanout boundaries (63/64/65 and 4095/4096/4097 entries) are covered by
the `streaming_chunk_manifests_preserve_flat_and_paged_bytes_with_bounded_buffers`
unit test. The stalled-first-upload test covers the reorder bound.

```sh
benchmark run chunk-manifest-stream --profile smoke --probe-binary /path/to/probe --no-build --output /tmp/manifest-smoke.json
benchmark run chunk-manifest-stream --file-bytes 65536,16777216,67108864 --backend both --repetitions 5 --cpu-affinity 0,1,2,3 --baseline-binary /path/to/before --probe-binary /path/to/after --no-build --output /tmp/manifest-paired.json
```

Measured against `perf: admit chunk uploads in completion order`, the actual
parent, which retains all completed chunk metadata and sorts it after EOF.
The candidate is `perf: build chunk manifests incrementally`; neither includes
hash batching. Five alternating pairs wrote 256 MiB using four uploads and a
1 MiB budget on the same four pinned physical cores, compiler, and release
settings as the completion comparison above.

| Backend | Parent time | Streaming time | Parent peak RSS | Streaming peak RSS | Time reduction |
| --- | --- | --- | --- | --- | --- |
| memory | 2.519 s | 2.391 s | 13.58 MiB | 5.13 MiB | +4.9% |
| local | 2.799 s | 1.753 s | 13.03 MiB | 4.88 MiB | +12.8% |

Times and RSS are medians; time reductions are medians of paired reductions.
The goal is bounded manifest metadata, not a guaranteed speedup. RSS includes
the runtime and backend, and these periodic-input measurements do not establish
a bound on the entire writer's memory.
[Samples and build fingerprints](reports/2026-10-04-chunk-writer/manifest.json)
retain every observation and the paired ranges.

```sh
benchmark run chunk-manifest-stream --file-bytes 268435456 --backend both --repetitions 5 --cpu-affinity 0,1,2,3 --baseline-binary /path/to/completion-order --probe-binary /path/to/streaming --no-build --output /tmp/manifest-parent.json
```

### Chunk hash batching

`chunk-hash-batch` measures cold and duplicate writes across chunk sizes,
upload concurrency, memory admission, and the inline-hashing boundary. It runs
in `benchmark all`. See the
[cases, correctness gates, and measurement notes](chunk-hash-batch.md)
for reproducible commands and retained paired reports.

### Full physical fsck latency

`python -m benchmarks.cli run physical-fsck --profile standard --output benchmarks/results/physical-fsck.json`
measures complete physical byte, digest, and size verification over synthetic
packed payloads with zero or one millisecond of modeled storage wait per read.
Standard cases cover 6/7/8/9/166/840 files, including both sides of the bounded
read window; these file counts are not Relay revision counts. Each sample also
requires exact payload counts, a clean full logical audit, and rejection of
subsequent physical pack corruption. Those audits are outside timing. The suite
is included in `benchmark all` and accepts an immutable `--probe-binary` with
`--no-build`. This controlled wait model is not a paced Relay, cold-cache,
provider-capacity, or device/network qualification.
