# Repository engine refactor

The engine separates planning a logical publication from executing it and
keeps snapshot protection with the view it covers. The public Rust API,
stored encodings, backend traits and durability contract stay unchanged.

## Publication ownership

| Owner | Lifetime | Responsibility |
| --- | --- | --- |
| [MutationSession](../crates/casita/src/repository/mutation.rs) | One or more publications | Hold the staging pin and payload batch. Protect the inputs before waiting for the catalog lock. |
| [PublicationPlan](../crates/casita/src/repository/mutation/plan.rs) | One publication | Check limits and provenance, index staged records, order expectations and enumerate the objects to protect. |
| VerifiedPublication | From the first successful verification through the last attempt | Bind closure witnesses to the plan that produced them. Build each owned metadata mutation from that pair. |
| Session retry loop | One snapshot per attempt | Check the exact revision and watched roots on every attempt. Drop the snapshot before submitting the commit. |
| [Publication](../crates/casita/src/repository/publication.rs) | Until storage work settles | Keep the lock and protection alive through cancellation. Prepare or flush payloads, commit metadata, then finalize or abort the prepared catalog. |

The plan has two views of staged data. A lookup by key sees one record. The
original sequence preserves bottom-up verification order and multiplicity for
the backend. Check the origin of **every** staged object before coalescing
identical records. A foreign record can have exactly the same bytes and key.

The session protects staged keys, direct links, new root targets and explicit
closure requests. An earlier proof supplied by the session already has
protection. Keep the closure walk under the commit lock where the backend
uses one. The [concurrent publication experiment](../benchmarks/README.md#concurrent-publication)
found that moving walks outside the lock increased local writer contention.

A retry can reuse a proof while those immutable inputs remain protected.
It must read a new snapshot, check the original conditions and pass the
lease covering that snapshot to the commit task. An exact revision conflict is final.
A stale revision on a conditional update and a pre-append maintenance refusal
share the existing retry budget. Never replay a commit after a lost response.

Only a publication with explicit metadata and zero staged objects can take
the metadata-only path. An ordinary empty batch can still have outstanding
payload work. The separate catalog-only and pruning protocols stay in place.

## Snapshot admission

[AdmittedSnapshot](../crates/casita/src/metadata/admission.rs) owns a view
and its lease. After registration, both metadata readers and repository
operations confirm the revision and the full set of external files. A
metadata-only read with no external files can return immediately. Object
reads and full snapshot holds still register their distinct logical scopes.

Publication consumes the admitted view before committing. The task keeps the
lease and the mutation carries a weak reference to it. Copying a mutation
cannot keep a snapshot alive. The reference stays in process and never
appears in a checkpoint or delta.

[s3wal](../crates/casita/src/metadata/s3wal.rs) can acquire a strong reference
only when the issuing ledger handle, revision and exact shard paths match.
Clones share that handle. An independent open, an expired lease, different
paths, a direct commit without a hint, a reloaded view or collection uses
ordinary admission. s3wal checks the manifest in both paths and holds every
admitted lease through the conditional append, even if its caller cancels.

## Checked commits

The [application API](../crates/casita/src/api.rs) delegates to the
[repository engine](../crates/casita/src/repository/mutation/checked.rs).
The engine validates the batch once before selecting a backend protocol.
Application checks preserve caller order and can repeat a name. The first
mismatch returns its original index. Conditional publication through
`publish_if_roots_match` still requires unique expectations and compares
them in canonical name order.

On memory and local stores, the write transaction checks current values
and applies changes atomically. Setting a root directly requires both a
persisted verification witness and a current root protecting the target.
Only batches that set roots keep a copy for fallback. If the store requests
verification, a mutation session pins and verifies the graph, then submits
the original checks and changes together. A racing writer can still cause
a conflict at that point.

Root-only stores reject any record operation before comparing values.
The engine checks roots against a snapshot, releases it and publishes at
that exact revision. A stale revision restarts the comparisons.

## Pack staging

[Staging](../crates/casita/src/blob/pack/staging.rs) keeps one readable
batch until the pack enters the index. The writer guard serializes chunk
admission, sidecar writes, upload and catalog preparation. Readers can
probe the batch during an upload. They check staging before the index so
the transition cannot hide a chunk. No batch lock spans an await.

An upload error or cancellation leaves the original batch in place.
The next writer retries a full batch before adding another chunk. After
upload, indexing and clearing the batch run without a cancellation point.

## Catalog publication and reclamation

[Publication](../crates/casita/src/blob/pack/publication.rs) owns a delta
and the paths it retires together. Standalone publication loads any required
immutable runs before clearing the pending-work flag. Cancelling that read
leaves the next flush responsible for the same changes.

For a catalog stored with repository metadata,
[preparation](../crates/casita/src/blob/pack/publication/prepare.rs) captures
the index, overlay and changes under the writer and checkpoint guards.
If the build needs more runs, the changes stay in the queue while it loads
them. A candidate can start a background rebase or install a completed one.
While a candidate awaits the metadata commit, later mutations accumulate
separately. Abort or cancellation restores the captured changes ahead of them.
A reader can synchronize the catalog before the writer receives its commit
result. Synchronization replays the prepared delta and newer pending changes
under the same lock. If the reader observed a successor, acknowledgement
keeps that newer catalog and replays only the later local writes. This
prevents an older commit from undoing a subsequent deletion. Acknowledgement
also makes the committed retirements available to cleanup.

[Reclamation](../crates/casita/src/blob/pack/reclamation.rs) marks the
installed catalog and pinned historical catalogs. Before each deletion batch
it checks collector ownership and the pin inventory. A new pin can defer
advisory cleanup until a fresh mark. [Payload cleanup](../crates/casita/src/blob/pack/reclamation/payload.rs)
checks retired paths against the published catalog in case a later commit
has brought them back into use. An interrupted pass restores the pending
batch and the unvisited tail.

## Graph traversal

[Frontier](../crates/casita/src/repository/traversal.rs) takes up to 256
steps from the spillable queue in breadth-first order. It retains each
parent alongside its target, including repeated targets, so diagnostics
identify the first referring object even across page and spill boundaries.
Each walk controls when a key counts toward its limit. Collection marks
named-root targets before fetching their records so shared edges need only one
read. Pin traversal waits for a successful lookup before marking a key. This
keeps absent staging inputs out of the mark set, even at the spill boundary.

| Walk | Handling a missing record |
| --- | --- |
| [Closure verification](../crates/casita/src/repository/closure.rs) | Return the first missing key and its parent. Even an incremental proof requires a present record. |
| [Named-root collection](../crates/casita/src/repository/collection.rs) | Abort before pruning any objects. |
| Pin retention | Skip absent inputs that a writer may still be staging. |
| [Integrity checking](../crates/casita/src/repository/integrity.rs) | Report each missing key once and continue checking the graph. |

A staged record takes precedence over the pinned snapshot. A complete
integrity cache can also answer misses. Snapshot batches must return one
entry per key in order, including explicit misses. Malformed batches fail
the walk before it can silently omit a live subtree. Verification and
integrity checks scan direct links in pages and use the record's canonical
link order to restrict what a format verifier can read.

## Spill storage

[Spill limits and metrics](../crates/casita/src/spill.rs) apply to each
traversal. The [set](../crates/casita/src/spill/set.rs) preserves membership
and sorted iteration across the transition to disk. The
[queue](../crates/casita/src/spill/queue.rs) preserves insertion order.

## Acceptance checks

Run the following on the baseline and candidate with the same toolchain,
features and machine. The benchmark already runs with one, four and sixteen
writers on both memory and local repositories. It audits each graph after
timing and records lock wait, validation and commit phases.

```sh
cargo test -p casita --lib -- repository:: metadata::record_tests:: blob::pack::
cargo test -p casita --test publication_snapshot --test publication_cancellation --test mutation_sessions
cargo test -p casita --test spillable_traversal
cargo test -p casita --test online_collection
benchmark run concurrent-publication --depth 64 --files 16 --repetitions 5 \
  --output /tmp/concurrent-publication.json
```

Require identical publication results, witness coverage, retry counts and
cancellation protection. Compare optimized builds in alternating order and
investigate repeatable increases in wall time or peak memory before merging.
Debug runs check the workload and its assertions only.

For s3wal, check that only a live pin for the same ledger, revision and
exact shard set can replace a new registration.

```sh
cargo test -p casita --features s3 --lib snapshot_pin
```

The [graph traversal and spill suites](../benchmarks/README.md#graph-traversal-and-spill)
exercise both sides of the memory limit. A set of N distinct keys stays
in memory at a limit of N. A duplicate at that limit does not open a spill
file. Inserting a new distinct key beyond the limit requires spill space.
