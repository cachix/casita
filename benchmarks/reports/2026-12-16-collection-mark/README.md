# Named-root marking and spill limits

Collection marks each key before requesting its record. When several roots
share a child, only the first encounter needs a lookup. The first incoming
edge supplies the diagnostic if the child is missing. A malformed result
batch aborts collection before it can skip a key or its descendants.

The marked set and the queue share a spill budget. Before another insert
can flush the buffer, the traversal validates the earlier records in order.
Otherwise a later spill failure can hide an earlier missing record. Tests
compare errors with the original traversal for either child missing and
both present at three object limits, three memory limits and two budgets.

The benchmark counts keys requested and calls to `object_batch` separately.
A small memory limit can split a frontier across multiple calls even when
the number of keys stays constant.

## Measurements on 2026-12-16

The `legacy` and `current` traversals run in the same release executable on
reopened Turso metadata. In the tables, reads count keys requested from
metadata and calls count lookup batches. The columns show legacy → current.
Each process runs a first traversal followed by two warm iterations. Times
are medians of the process warm means in milliseconds. Change is the median
of the paired percentage changes. A negative value means less time. Each
pair runs in adjacent processes, reversing order on even repetitions.
Setup, auditing and cleanup of the returned mark set are outside timing.

### 8,192 parents

| Shape | Memory keys | Reads | Calls | Legacy ms | Current ms | Change | Faster pairs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Shared | 250,000 | 16,384 → 8,193 | 64 → 33 | 48.62 | 33.08 | −31.7% | 6/6 |
| Shared | 256 | 16,384 → 8,193 | 64 → 65 | 359.85 | 341.35 | −5.2% | 6/6 |
| Distinct | 250,000 | 16,384 → 16,384 | 64 → 64 | 57.00 | 57.17 | +0.7% | 2/6 |
| Distinct | 256 | 16,384 → 16,384 | 64 → 128 | 575.51 | 577.29 | +0.2% | 2/6 |
| Chain | 250,000 | 8,193 → 8,193 | 8,193 → 8,193 | 136.03 | 136.84 | +0.9% | 1/6 |
| Chain | 256 | 8,193 → 8,193 | 8,193 → 8,193 | 299.74 | 299.61 | −0.1% | 4/6 |

Shared leaves benefit most. Distinct leaves and chains have no repeated
edges to remove. With spills, the distinct traversal makes twice as many
calls for the same keys, with little change in elapsed time on this backend.

### 256 parents with distinct leaves

All four cases request exactly 512 keys under both strategies. Each of
the two 256-key frontiers takes one lookup in the original traversal.

| Memory keys | Calls | Legacy ms | Current ms | Change | Faster pairs |
|---:|---:|---:|---:|---:|---:|
| 8 | 2 → 66 | 24.82 | 26.83 | +8.9% | 0/8 |
| 255 | 2 → 4 | 13.55 | 13.15 | −2.4% | 7/8 |
| 256 | 2 → 4 | 13.47 | 13.49 | −1.0% | 6/8 |
| 257 | 2 → 2 | 6.78 | 6.72 | −2.5% | 6/8 |

With eight slots, each frontier splits into 33 batches to preserve error
order. All eight pairs took longer. Backends with higher per-call latency
may pay more. At 257 slots the queue fits in memory and the mark buffer
can flush on the first key of the next frontier. Both strategies opened
one spill database there and two at the smaller limits. Compare timings
within a row, since the amount of disk work changes between rows.

## Reproduction

Use the named-root commit directly above `729209c9`. The
[paired observations](named.csv) include execution order, counts and
warm time totals in nanoseconds. Divide each total by `warm_iterations`
for its process mean. The [lockfile](Cargo.lock.gz) is the one used for
these measurements. Its decompressed SHA-256 is
`f502c5beac0845e47084920e219c86823cf385e57df59ca531647a9244327bda`.

The host was a shared AMD EPYC 9454P running Linux 6.18.42, ZFS and
rustc 1.96.0. Measurements ran sequentially on CPU 24. The source came
from a Jujutsu export with revision metadata supplied separately. The
digest below identifies the manifests, traversal, probe and harness
independently of changes to documentation or commit messages.

From a fresh checkout, run the following commands at the repository root.

```sh
gzip -dc benchmarks/reports/2026-12-16-collection-mark/Cargo.lock.gz > Cargo.lock
sha256sum Cargo.toml Cargo.lock crates/casita/Cargo.toml \
  crates/casita/src/spill.rs crates/casita/src/repository/collection.rs \
  crates/casita/src/repository/collection_mark_tests.rs \
  benchmarks/manifest.json benchmarks/all.py benchmarks/suites/collection_mark.py | sha256sum
cargo test --locked --release --features cli --lib --no-run --message-format=json
benchmark all --suites collection-mark --profile smoke --repetitions 1 --output /tmp/named-smoke
taskset -c 24 benchmark run collection-mark --mode named --parents 8192 \
  --memory-limits 256,250000 --iterations 2 --repetitions 6 --output /tmp/roots.json
taskset -c 24 benchmark run collection-mark --mode named --shape distinct \
  --parents 256 --memory-limits 8,255,256,257 --iterations 2 --repetitions 8 \
  --output /tmp/buffers.json
```

The source digest was
`e3e572af921f38c86b1af95e4a7cdbb1120b53a1ecd5842f300e92cdd9a98c77`.
The measured executable had SHA-256
`7f6cc48cb02cc27dcf4911e4f5603a25a73706c8dbca10275c3e0198972d0c9f`.
The smoke run completed 102 processes and recorded 204 first and warm
samples. Every run checked membership, cardinality, spill status, read
counts and the reopened revision.
