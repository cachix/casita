# Retained reader ownership

Run correctness gates before measuring:

```sh
devenv shell cargo test --features experimental --test retained_process_pins --test application_api
devenv shell cargo test --features experimental --lib metadata::pins
```

Run the permanent corpus:

```sh
devenv shell benchmark run retained-readers
# Reopen and ownership cases through the aggregate runner, retaining logs and samples:
devenv shell benchmark all --suites retained-readers --profile smoke --output /tmp/casita-retained-readers
# Override repetitions within each standalone case:
CASITA_BENCH_RETAINED_ITERATIONS=100 devenv shell benchmark run retained-readers
```

## First reader after reopening

Run the reopen cases alone, or increase the number of separate publications.

```sh
devenv shell benchmark run retained-readers -- --reopen
CASITA_BENCH_REOPEN_PUBLICATIONS=225 devenv shell benchmark run retained-readers -- --reopen
```

Each import publishes a unique 4 KiB blob under a distinct root. The
`cleanup` sample times the first `Repository::local` after publication in
the writer process. It checks that the reclaim marker exists before open
and disappears during open. Cleanup must remove at least one obsolete
index object in addition to the marker. The timer excludes both directory
scans and the final flush.

After closing the fixture, the harness moves the checkpointed database
and blob directory into an empty directory. One fresh process opens this
store without a pin ledger. A second fresh process reopens the same store
with its ledger initialized. Filesystem caches stay warm.

The `reopen` samples time `Repository::local` and the first
`retained_reader()` separately in wall seconds. Process startup, fixture
creation, pack counting, verification and shutdown are outside the timers.
Each process checks that opening left the ledger state unchanged and
that a ledger exists after reader admission. It verifies at least one pack
per publication, the exact root count and every named payload's bytes.
The standalone default and smoke profile use 1, 4 and 16 publications
to exercise single deletions and batches below and above the eight-worker
limit for Btrfs shard syncs. The standard profile adds 225. Use
`benchmark all --repetitions 5` with the suite selection above to repeat
the matrix.

### Btrfs measurements

Median wall time in milliseconds across five paired trials on a shared
Linux host. The baseline was `994b223e` with the same cleanup timer. The
two binaries alternated order each trial. Both used the unoptimized Cargo
dev profile with debug info disabled and the `native,experimental` features.

| Publications | Indexes removed | Cleanup before | Cleanup after | First reader before | First reader after |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 25.08 | 26.34 | 7.51 | 6.15 |
| 4 | 3 | 29.44 | 26.90 | 7.41 | 5.97 |
| 16 | 15 | 40.65 | 33.90 | 7.89 | 6.29 |

Cleanup includes repository open. The single deletion still uses the
serial path. Its timings varied from 20 to 46 ms across both builds.
The 16-publication case improved in all five pairs.

First reader times use the initialized ledger after the previous process
exited. The new owner publishes its reservation and the previous owner's
revision fence in a single journal frame. An independent syscall trace
on a closed eight-path Obrador store measured three file syncs across the
pin ledger and owner lock, down from four.

## GCC store reopen on Linux

The `gcc-reopen` suite measures the two phases reported in
[PR #146](https://github.com/cachix/casita/pull/146). It records wall seconds
and process CPU seconds for the direct repository API, with a two-worker
Tokio runtime. Each pair runs on one logical CPU. The order of the binaries
and ledger states reverses each trial. The report includes raw samples and
median CPU milliseconds by phase, binary, ledger state and clone preparation.

Use a closed, checkpointed Obrador store containing the GCC 15.3.0 wrapper.
Keep it closed throughout the run. The runner needs GNU `cp`, `taskset` and
a writable parent directory on a reflink-capable filesystem such as Btrfs.
The original snapshot had 440 roots and 769 packs, including earlier builds.
It is an external input. Use `--require-original` below to check the database
SHA-256 and both counts. For a fresh workload, use the
[Nix+ compiler import](https://github.com/cachix/nixplus/blob/fd029af6000f7845d5489c042d2739ae12ff4d6c/spec/build-systems/scale/toolchain.py)
with the pinned compiler closure present in the host store. Keep the fixture
by setting its directory explicitly.

```sh
export GCC_SNAPSHOT="$(mktemp -d)"
cc=/nix/store/1pin5ppvqb4k98yms7xw7xpwb88gilwh-gcc-wrapper-15.3.0
NIXPLUS_OBRADOR_STORE="$GCC_SNAPSHOT" nix+ --offline --no-casita realize "$cc"

devenv shell benchmark all --suites gcc-reopen --gcc-snapshot "$GCC_SNAPSHOT" \
  --profile standard --repetitions 7 --output /tmp/casita-gcc-reopen
```

The smoke profile syncs the clone directory before startup. Standard also
runs an unsynced control, reported separately because the first reader can
pay for flushing clone metadata. Both use a fresh reflink copy per process.
Only the database and blobs are copied for the absent-ledger case. One
untimed admission creates the initialized template shared by both binaries.
Every run checks the ledger state across open, verifies the store directory
bytes equal `/nix/store`, and checks that all named roots and their targets
survive unchanged without a pressure collection.

To compare the original revisions, build the same probe against both using
a Casita development shell. Set `GCC_SNAPSHOT` to the original snapshot.
For a newly imported store omit `--require-original` and compare only samples
from the same database. Replace `fa125ea8` with `HEAD` to test current code.

```sh
work=$(mktemp -d)
for revision in af6ef7c1 fa125ea8
do
  git worktree add --detach "$work/$revision" "$revision"
  cp crates/casita/benches/retained_readers.rs "$work/$revision/crates/casita/benches/"
  (cd "$work/$revision" && cargo bench --no-run --no-default-features \
    --features native,experimental --bench retained_readers --message-format=json) \
    | jq -r 'select(.target.name=="retained_readers" and .executable) | .executable' \
    > "$work/$revision.path"
  cp "$(cat "$work/$revision.path")" "$work/$revision.probe"
done
benchmark run gcc-reopen --snapshot "$GCC_SNAPSHOT" --require-original \
  --baseline-binary "$work/af6ef7c1.probe" --probe-binary "$work/fa125ea8.probe" \
  --repetitions 7 --output "$work/paired.json"
```

## Reader ownership

Each run compares durable owned holds with application `retained_reader()`
sessions at 1 and 32 simultaneous readers, both with and without concurrent GC.
Every iteration drops the session before reading, checks every payload byte,
and verifies that all its readers share exactly one active pin. Each case checks
that protection is released, GC ran when requested, and fsck is clean. JSON lines
report admission p50/p95, opening time per reader, total wall time, ledger revision
changes, and collection passes. Setup and final integrity checks are outside the
wall interval. Each iteration checks correctness and drains released leases
inside the timer. The final checkpoint runs after the collector finishes.
Local sessions use the existing process-reader ledger. After owner admission,
ordinary snapshot admission and release avoid durable ledger writes; the corpus
checks unchanged durable bytes in warmed process-reader cases without GC.
Writes and remote admission retain their existing durable protection. The existing
`reader-coordination` and `ledger-boundaries` suites cover revision reservations
and ledger rollover thresholds.
