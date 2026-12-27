# Batching local inline cache operations

On 2,150 small cache records, batching SQL inside the existing Turso
transaction reduced median process CPU by **36% for fresh writes, 45%
for identical replacements and 41% for changed replacements**. The disk
footprint and number of syncs for fresh writes stayed the same. The
multiprocess results below show a higher p95 for disjoint commits.

## Workload and results

The synthetic evaluator fixture uses 32-byte binary keys, 1,800,832 bytes
of opaque values and a potential root removal for every set. A 4 MiB
uncompressed budget assumes 3× expansion. Two commits publish 1,536 and
614 records. The caller waits for each commit. Timers exclude generating
the input, checking the result and any application-side computation.
Restart means dropping the last handle and reopening in the same process.
The 1% edit touches 22 records, below the write batching threshold.

Each cell shows baseline / candidate medians in milliseconds for ten
alternating pairs of fresh processes. Read phases cover all 2,150 keys
in requests of up to 64. Each write phase sums the two commits before
taking the median, except for the single incremental edit.

| Phase | Process CPU | Wall time |
| --- | ---: | ---: |
| Create repository | 44.17 / 43.54 | 263.32 / 237.30 |
| Insert | 101.61 / 65.44 | 246.29 / 153.99 |
| Unchanged replacement | 73.24 / 39.95 | 158.60 / 102.11 |
| Changed replacement | 96.62 / 56.90 | 266.60 / 188.77 |
| Incremental edit | 4.20 / 4.58 | 20.89 / 18.20 |
| Empty misses | 9.88 / 7.72 | 19.49 / 17.91 |
| Populated misses | 14.18 / 10.42 | 33.97 / 19.66 |
| Warm hits | 19.83 / 17.46 | 35.47 / 36.13 |
| Half hits | 17.26 / 14.30 | 37.33 / 29.80 |
| Hits with a retained snapshot | 16.54 / 14.14 | 32.84 / 27.36 |
| Flush | 11.02 / 10.66 | 37.35 / 39.44 |

Fresh throughput rose from 8,730 to 13,962 records/s. Median peak
RSS was 39.7 / 39.4 MiB. All ten pairs used less CPU in all three bulk
write phases. Hits used less CPU but took slightly longer on the clock.
Larger values showed little gain. Six pairs with 100 records of 16 KiB
took 18.68 / 18.10 ms CPU and 30.00 / 35.81 ms wall for insertion.

The Linux host had 16 logical CPUs (Ryzen 7 7840S) and encrypted Btrfs
with zstd compression. One-minute load averages ranged from 52 to 56.
The median summed runnable delay across threads during insertion was
137 / 79 ms. This can overlap execution. Six separate pairs with sync
tracing at load 10.3 to 10.4 measured 60.88 / 40.63 ms insert CPU and
73.50 / 53.56 ms wall. Four untraced pairs with a concurrent 1 MiB write
and sync loop took 109.67 / 65.34 ms CPU and 257.59 / 158.92 ms wall.
Treat elapsed times as observations on this host.

## Why these statements

The two commits previously ran two UPSERTs and two DELETEs per pair.
When both root indexes are empty, the same work now takes 138 UPSERTs
and two presence queries. Including transaction and state operations,
that gives 8,610 / 150 SQL executions derived from the two code paths.
A 64-key read takes 64 / 2 data queries. The largest statement binds 65
parameters. All statements in a call share its transaction.

Four direct Turso runs on 2,048 rows of 768 bytes compared widths 1 to 256.
Hit CPU flattened around 16 keys and changed UPSERT CPU was lowest at
32 rows (9.42 ms vs 17.21 ms for singletons). Deleting existing policies
with a 32-key IN list cost 119.23 ms vs 17.11 ms for point deletes.
The query plan used only the namespace prefix for IN. The implementation
therefore checks root and policy presence independently under the writer
lock and retains point deletes for each nonempty index.

## Durability and contention

Both builds used Turso 0.9.0-pre.9 with multiprocess WAL and FULL sync.
Fresh writes charged 3,192 KiB to each process and added 752 WAL frames.
Separate traces counted two syncs on each build for insertion, two for
unchanged replacement and six for changed replacement. The first changed
commit crossed the automatic checkpoint threshold. The direct SQL probe
observed a checkpoint at 1,001 frames with a limit of 1,000. Moving the
limit to 1,001 deferred it until 1,002 frames.

At 100,000 records of 256 bytes the baseline stalled for 4.18 s on an
unchanged commit, including 4.08 s in WAL sync. A candidate insert took
3.40 s including a 3.07 s database sync during checkpointing. These traced
syscall durations include descheduling. The SQL changes leave both waits
possible.

In eight pairs two processes raced a conditional commit and then made
16 disjoint 256-record commits each round. Each race had one winner.
Across 128 disjoint commits per build, p50 fell from 27.47 to 20.00 ms
and **p95 rose from 56.28 to 72.89 ms**. A separate three-pair run also
showed a higher p95. Repeat on isolated storage before attributing the
change to locking or scheduling.

## Final build

After adding a guard for forwarding stores that extend a cache mutation
with objects or roots, four more alternating pairs at load 28.4 to 28.7
used normal cache admission. All four showed lower CPU in each bulk
phase and higher CPU on the small edit. The edit still takes the existing
small-write path. These samples include other builds running on the host.

| Phase | Process CPU ms | Wall ms |
| --- | ---: | ---: |
| Insert | 97.68 / 60.23 | 171.33 / 107.33 |
| Unchanged replacement | 71.54 / 38.06 | 164.64 / 82.60 |
| Changed replacement | 92.42 / 59.41 | 218.39 / 196.29 |
| Incremental edit | 3.88 / 4.58 | 15.28 / 19.18 |
| Populated misses | 14.39 / 9.84 | 30.00 / 18.07 |
| Warm hits | 19.98 / 16.91 | 40.59 / 32.01 |

A separate eight-pair multiprocess check at load 27.6 to 28.4 simulated
recent maintenance on both builds because the volume had crossed 80%
usage. The conditional winner must survive for readback. For 128 disjoint
commits per build, p50 was 33.17 / 24.17 ms, p95 was 61.03 / 56.85 ms,
and p99 was 83.80 / 199.40 ms. The median consistently improved across
experiments. Upper percentiles varied in both directions.

## Reproduction

[Raw samples](raw.json.gz) include 142 process results grouped by run,
with artifact hashes, phase timings and correctness checks. The host name
is omitted. The sorted-input control was added after the initial runs,
so the probe hashes vary across groups. Both sides of each pair used the
same probe source. The check-final and check-processes groups use the
final guard. The other groups precede it.

Use Rust 1.96.0, Python 3.12 with sqlite3 and Linux strace. From the
candidate checkout, build with the same example and dependency lock in
two disposable trees. Put TMPDIR on the filesystem of interest, with
enough space to stay below the automatic trimming threshold. See the
[suite instructions](../../README.md#local-metadata-cache) for individual
cases and the optional maintenance cooldown control.

```bash
report=benchmarks/reports/2026-12-27-local-cache
work=$(mktemp -d)
for variant in base current; do
  mkdir "$work/$variant"
  ref=HEAD
  if [ "$variant" = base ]; then ref=9e636ff427c91ffa76f051b4910ffafc462dfe0d; fi
  git archive "$ref" Cargo.toml crates README.md docs/src/content | tar -xf - -C "$work/$variant"
  cp crates/casita/Cargo.toml "$work/$variant/crates/casita/"
  cp -R crates/casita/examples/local_cache "$work/$variant/crates/casita/examples/"
  gzip -dc "$report/Cargo.lock.gz" > "$work/$variant/Cargo.lock"
  (cd "$work/$variant" && cargo build --locked --release --no-default-features \
    --features native,experimental --example local_cache --target-dir "$work/$variant/target")
done
base=$work/base/target/release/examples/local_cache
current=$work/current/target/release/examples/local_cache
bash "$report/run.sh" "$base" "$current" "$work/results"
python3 -m benchmarks.cli all --suites local-cache --profile smoke --repetitions 1 \
  --bin-dir "$(dirname "$current")" --output "$work/smoke"
```
