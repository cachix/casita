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

Each import publishes a unique 4 KiB blob under a distinct root. An untimed
reopen drains catalog cleanup from the last publication. After flushing
and closing the fixture, the harness moves the checkpointed database
and blob directory into an empty directory. One fresh process opens this
store without a pin ledger. A second fresh process reopens the same store
with its ledger initialized. Filesystem caches stay warm.

The `reopen` samples time `Repository::local` and the first
`retained_reader()` separately in wall seconds. Process startup, fixture
creation, pack counting, verification and shutdown are outside the timers.
Each process checks that opening left the ledger state unchanged and
that a ledger exists after reader admission. It verifies at least one pack
per publication, the exact root count and every named payload's bytes.
The standalone default and smoke profile use 1 and 4 publications. The
standard profile adds 225. Use `benchmark all --repetitions 5` with the
suite selection above to repeat the matrix.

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
