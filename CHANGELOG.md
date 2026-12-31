# Changelog

All notable user-visible changes to Casita are recorded here.

Casita is currently pre-release. Until the first tagged release, changes are
collected under **Unreleased**. This changelog describes product and API
changes.

The project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and will use [Semantic Versioning](https://semver.org/) for tagged releases.

## [Unreleased]

### Added

- The experimental `MutationSession::transfer_from_with_options` lets callers
  skip source traversal below verified destination closures while keeping
  transferred content protected by the session. `transfer_from` continues to
  discover the full source closure.

- The experimental `RootBatch` and `MutationSession::publish_root_batch` APIs
  commit each root and its retention policy together on local and in-memory
  repositories. Batches can check root targets or an exact revision.
  Borrowed and owned retention holds and `RetainedReader` now offer
  `retain_only` to keep selected graphs alive between lookup and checkout.

- The experimental Rust API adds `MutationSession::stage_linked` to stage a
  `casita.linked.v1` object from a set of required links and an opaque body.
  Applications can publish it under a local root to retain several objects
  together.

- `MetadataError::ForeignSqliteLock` reports a conflicting SQLite lock.
  `MetadataError::DatabaseReplaced` reports a missing or replaced database
  or write-ahead log and maps to the new `RestartRequired` error category
  (`restart_required`). `MetadataError` now implements `Clone` and exposes
  `retry_disposition()`. Repository operations preserve these errors as
  `RepositoryError::Metadata` even through payload and I/O wrappers.

- `GitClosureImport` imports selected native Git closures without named views or
  per-revision inventories. It reuses verified subtrees and returns a retained
  reader protecting the result until application roots are published. A
  malformed selection, or a selected root of the wrong type, fails as invalid
  input before decoding. Closure witnesses are committed in batches of at most
  `max_batch_objects`, and only once the whole selection is proven complete.
  Repeating an interrupted import completes them.
- `GitClosureImport::with_cancellation_check` stops an import cooperatively
  between discovery, decoding and object publication batches, between decoded
  objects, and before completeness marking. Once marking starts, the importer
  stops polling for cancellation. The experimental API returns
  `GitClosureImportError::Cancelled` on cancellation. The application API
  reports the non-retryable `ErrorKind::Cancelled`.
  Partially imported records stay unrooted without completeness marks, and
  repeating the import reuses any that collection has not removed.
- `MutationSession::rotate` replaces a session's staging pin and payload batch
  within the same admitted operation, releasing what earlier publications
  pinned without repeating mutation-start maintenance or discovery. Callers
  retain published objects independently first. A failed or cancelled
  rotation keeps the original session.

- `MutationSession::stage_object_reader_with_size` verifies an exact-length
  source while writing it, avoiding a verification reread of the stored payload.
  Native identity, complete consumption, and backend digest and length remain
  independently checked.
- `MutationSession::stage_git_blob_file` and `stage_git_blob_files` register
  stored verified native Git blobs as ordinary files without reading or
  writing their payloads again. A batch takes one metadata read, one
  protection request and one recheck. The receiving mutation pins the reused
  bytes, and repositories with a replacement format registry refuse it.
- `MutationSession::publish_closures` atomically publishes records and checks
  bounded closure targets without creating named roots. Only the targets gain
  reusable witnesses, raw blobs need none, and the mutation keeps the checked
  graphs protected.
- `RepositoryGeneration` orders the logical states of one repository.
  `MetadataReader::generation` and `RetainedReader::generation` report a
  reader's position in the commit order, so an application holding several
  readers can tell which one observes the newest state without comparing
  their unordered `RepositoryRevision`s.
- `experimental::RepositoryProfile` groups a repository's deployment policy
  (cross-process coordination, spill placement and limits, emergency
  collection, the import cache and disk-pressure maintenance) in one value.
  `RepositoryProfile::local(root)` is the policy `Repository::local` applies,
  so `Repository::new(payloads, metadata).with_profile(profile)` gives a
  composition of caller-owned backends the full local behaviour, which the
  individual `with_*` builders could not.
- Native Rust FSKit extension and rootless repository-backed macOS mounts,
  with packaging, activation, and permanent launch/read/cache-pressure benchmarks.
- Adaptive verified decoded-chunk reuse bounded to 2 MiB per reader and 32 MiB
  across the process, preserving byte verification and repository release gates.

- Multi-owner S3 conformance tests in which independent owners share one
  repository through opaque named roots, with writers, readers and collection
  in separate processes, and a guide documenting the supported composition,
  the current-value semantics of conditional roots with a fenced transition
  pattern, and recovery from killed readers and abandoned collectors.
- `Repository::try_collect` on the supported API collects only when a pass can
  start immediately and otherwise returns `Busy` with the retry disposition,
  so external schedulers never block behind another collector.
- `NarImport` and `FilesystemNarImport` bring Nix archives and native trees
  into a repository with locally measured NAR, flat, text, and Git hashes,
  reusable through `lookup_nar`, `ensure_nar`, and `scrub_nar`. Reference
  needles are 32-byte Nix base32 store-path hash parts, scanned across the
  whole archive exactly as Nix does; Git object hashing follows
  `nix hash path --mode git`, both through nix-archive.
- Sliced payloads over the SSH transfer: the receiver names the current and
  next closure of each root a transfer will replace, the serving process pairs
  the trees by path and indexes each counterpart when it is needed, and every
  payload arrives as copies of byte ranges the receiver already has plus
  compressed literal segments. A rebuilt blob that
  differs only in embedded store hashes costs a few kilobytes on the wire.
  Transfer progress reports the copied and literal bytes.
- SSH transfers pipeline requests on one connection and answer a discovery
  request with the records of the whole reachable closure plus the small
  payloads the receiver lacks, so a tree costs one round trip per answer
  bound instead of one per level.
- Local IPC importer selection for filesystem, tar, Casitar, and optional Git
  imports, with importer-specific options and results. Initialization advertises
  available importers; existing path/root filesystem requests remain supported.
- `casita holds PATH|s3://BUCKET/PREFIX [--json]` inspects durable holds without
  waiting for repository admission. Admission reports blockers periodically;
  informational traces record token ownership and release. Default CLI writer
  names include a random instance suffix, and CLI warnings are visible by default.

- Durable online pins for reads, staged writes, payload catalogs, and lazy
  metadata files on local and S3 repositories. Collectors serialize with each
  other while data pins allow ordinary work to continue. Cancellation retains
  pin and deletion ownership until storage I/O settles.
  Packed S3 collection publishes its catalog before deleting old representations;
  vacuum retries retired pack deletion after interruption.
  Integrity scans use snapshot pins and return `Busy` when collection prevents
  safe admission. Snapshot holds exclude unrelated objects published later.
- A generic verified object repository with immutable records, revisioned named
  roots, receiver-side verification, retention holds, and reachability-based
  collection.
- Canonical filesystem trees, raw and linked IPLD objects, native Git SHA-1 and
  SHA-256 objects, and immutable Git ref views.
- Local repository storage with chunking, compression, bounded traversal spill,
  integrity inspection, repair of rebuildable physical state, and disk-pressure
  collection.
- An opt-in corruption-aware near/far payload adapter with complete pre-read
  verification, single-flight replica repair, Bao outboard rebuilding, and
  near-tier collection coordination.
- Local, authenticated SSH, and experimental S3-compatible synchronization,
  including path-selected transfer from one stable source revision.
- Casitar v1 deterministic offline export, inspection, verification, and import.
- Native Git import, safe checkout, and experimental read-only fetch and smart
  HTTP features.
- A bounded `CasitaGixOdb` compatibility layer implementing Gix object reads,
  writes, headers, existence checks, explicit flushing, and atomic Git-view
  compare-and-swap publication over Casita storage.
- Reproducible benchmark suites for repository workflows, graph traversal,
  packed storage, S3-compatible transfer, native Git scale, and Gix object
  database compatibility, plus verified-read and replica-repair primitives.
- Structured runtime tracing across repository, state, payload, transfer,
  collection, repair, archive, Git, SSH, IPC, filesystem, contention, and spill
  paths. The CLI adds scoped `--log-filter`/`RUST_LOG` filtering and compact or
  JSON stderr output, while library builds install no subscriber.

### Changed

- Local disk-pressure eviction scans policies and roots in name order,
  skipping the root scan when there are no policies. It starts with one
  root and vacuums after each batch. At or above 80% usage it combines
  adjacent doubling steps that fit the batch limit of 256 roots. This can
  release more evictable names before the next disk check.

- The experimental S3 profile uses [s3wal](https://github.com/cachix/s3wal).
  Existing wal3 logs require a fresh repository prefix and re-import with the
  new binary. See [S3 maintenance](docs/src/content/docs/guides/s3-maintenance.md).
  The experimental Rust API now accepts `Arc<dyn ObjectStore>` in
  `S3WalMetadataStore::open`. The `wal3_config` and `wal3_storage` re-exports
  have been removed.

- Tar import accepts a `./` root directory and normalizes `.` components in
  member paths and hard link targets before detecting duplicates and conflicts.

- Tar and OCI filesystem imports use `tar-codec` instead of `astral-tokio-tar`.
  The decoder requires UTF-8 paths and link targets and rejects legacy v7,
  mixed POSIX/GNU framing, sparse files, and unknown PAX vendor extensions.
  Any execute bit marks a regular file executable. Sparse expansion limits
  remain available for compatibility, and reported sparse expansion is zero.
  The experimental `TarImportError::UnsupportedEntry` now carries
  `tar_codec::SpecialKind`.

- Native Git imports release pack mappings and caches sooner by lowering the
  source reopening threshold from 128 MiB to 32 MiB of decoded objects.
  Closure imports drop the old source before opening the next one.
- Git view imports use object headers to select refs and pinned revisions.
  Deferring full reads until traversal removes the need for the 64 MiB Gix
  cache of decoded objects.
- Collection reads each object record once while marking named roots, even
  when many roots or parents share the object.
- After a snapshot pin's generation scan, pin marking skips metadata
  lookups for every scanned object, including those reached through other
  pins or newer descendants.
- Collection planning checks logical objects, manifests, payloads and chunks
  against live and pinned sets in batches of up to 256 keys. It also batches
  inserts into the live-payload, live-chunk, manifest, pinned-payload and stale
  inventories. This reduces disk jobs when inventories spill to temporary
  storage. Collection results are unchanged.
- Verified streaming through `RetainedReader` and SSH proof serving now use one
  manifest request for every layout the chunked store writes. Single-chunk
  blobs previously required two manifest requests and flat manifests of 2 to
  64 chunks required four. Longer legacy flat manifests reuse the first 64
  rows. Scoped reads through `Repository::open_verified` keep their existing
  request pattern.
- Bounded metadata probes now reject responses whose returned range or byte
  count disagrees with the requested prefix and reported object length.
- s3wal batches checkpoint lookups for publication, replay and snapshots
  in groups of up to 512 keys. Closure walks queue each reachable key once.
  Sparse collection reads pages of up to 1,024 keys. Internal full-record
  lookups split each group at 16 MiB of distinct encoded shards, allowing
  a single larger shard to make progress.
- s3wal reuses encoded shard buffers on writes and single-buffer reads.
  It checks response lengths against checkpoint references and rejects
  oversized chunks before appending them.
- s3wal decodes only requested checkpoint records. Read-only closure witness
  queries read the validation bits directly. Recording or replaying a witness
  checks the selected record without allocating its links.
- s3wal now checks that checkpoint block directories cover the entire
  shard body and that selected blocks match their declared key ranges.
  If cached bytes fail verification, s3wal evicts the damaged entry and
  retries once from storage.
- Bounded metadata reads during verification size their scratch buffer from
  the payload's length hint instead of always allocating 64 KiB.
- `Repository::import` limits how many Git closure publications accumulate
  on one staging pin. After eight publications it finishes the current
  decoded group and replaces the writer if another group arrives. A read
  hold protects earlier publications. Imports into a caller's
  `MutationSession` keep that session's writer.
- Chunk hashing batches up to four chunks and 1 MiB per blocking job;
  larger individual chunks run alone. A lone chunk of at most 4 KiB
  is hashed inline.
- Chunked blob writes store manifest pages as their source-ordered prefix
  completes. Completed metadata behind a straggler is bounded to 16 upload
  windows, with a minimum of 64 entries, plus in-flight uploads. A stalled
  writer releases queued memory admission, and publication checks that the
  manifest covers every hashed byte. Encodings and blob identities are unchanged.
- Chunked blob writes refill their upload window whenever any upload
  completes and keep driving uploads while source reads are pending.
- Publishing a built-in raw blob no longer stores a closure witness for it,
  and incremental closure checks no longer open its payload. A blob record has
  no links and names its own payload, so its presence already proves a
  complete closure. Imports no longer record a witness for every file, and the
  import cache recognizes any present blob. Named root targets still keep a
  witness.
- Built-in Git blobs, like raw blobs, need no stored closure witness. Git
  closure imports record witnesses only for trees, commits, tags and selected
  roots, probe blobs for presence alone, and incremental closure checks settle
  stored or staged Git blobs without opening their payloads.
- Republishing objects or witnesses that already exist no longer rewrites
  them. Turso stores a new object's witness with its row and updates only
  rows still unwitnessed; s3wal deltas carry only objects and witnesses the
  commit adds, so republished batches no longer re-encode into every later
  tail record.
- A publication whose commit is refused by a concurrent change no longer
  walks its closures again on retry. Its pins retain every closure it proved,
  so the proofs hold at the newer revision.
- On macOS, repositories whose state is a `TursoMetadataStore`, including
  `Repository::local` and custom compositions, flush the drive cache
  (`F_FULLFSYNC`) before each deletion batch. Commits sync only to the drive's
  volatile cache there, so a power loss could previously keep a collection's
  deletions while losing the commit that allowed them, leaving roots that
  referenced deleted payloads.
  Commits themselves cost nothing more; collection pays per deletion batch.
- Publishing a packed catalog to an object store that lacks conditional
  updates now fails with `NotSupported` instead of silently overwriting the
  catalog pointer, which let concurrent writers lose each other's updates.
- SSH transfers pass `ConnectTimeout=30`, `ServerAliveInterval=15`, and
  `ServerAliveCountMax=3` to OpenSSH, so an unreachable or silent host fails
  the sync instead of blocking it indefinitely.
- Object-store pin ledgers recognize their own write when its response is
  lost, such as when the connection drops after the store applied it or a
  client retry is refused by its own precondition. A retry previously applied
  the edit again under a new token, leaving the first pin, deletion claim,
  collector or logical prune recorded with no owner, and reported
  revision-conditional edits as conflicts although they had landed. An
  ownerless pin kept its payloads from ever being collected, an ownerless
  claim blocked writers of its resources, and an ownerless collector blocked
  collection. A store error on a ledger write is now retried within the
  edit's attempt budget instead of returned at once.
- Transfer has two entry points, `transfer` and `transfer_path`, each taking
  `TransferOptions`. `transfer_session`, `transfer_session_with_discovery`,
  `transfer_path_session` and `transfer_path_session_with_discovery` were
  removed; pass an open session as `&HeldSession(session)` and select the
  discovery policy with `TransferOptions::with_discovery`.
- The SSH transfer protocol has one version, `casita-ssh-source-v3`. Client
  and server no longer negotiate capabilities or fall back for v1 and v2
  peers, so both ends must speak the same protocol version.
- The local IPC service moved from the library into the `casita` CLI. The `ipc`
  Cargo feature and `casita::experimental::{serve_ipc, serve_ipc_with_options,
  IpcOptions}` were removed; run `casita ipc` from a `cli` build instead. The
  endpoint path and wire protocol are unchanged.
- The `casita::nar` module is private. Its application items, such as
  `NarRequirements`, `NarError`, `ensure_nar`, `lookup_nar`, `scrub_nar` and
  `prune_nar_associations`, are re-exported at the crate root.
- `casita-fs` now uses native FSKit by default on macOS 26+. `PersistentMount::new`
  takes repository and mount-parent paths; publication takes a `casita::Node`.
  Independent processes mount different repositories using one explicitly
  installed extension, with protocol checks and shared installation locks.
  The fuser/FUSE-T dependency, installer, features, and comparison
  backend are removed. Historical reports remain; current benchmarks use host
  filesystem controls. Distribution signing and fresh-host activation remain
  release gates.

- Remote catalog rebases now retain repository admission through publication or
  discard and finish without another user write. Shutdown draining waits for
  maintenance; S3 vacuum reclaims obsolete immutable catalog objects.

- Publication finishes catalog preparation, metadata commit, and finalization
  after caller cancellation; shutdown draining waits for that work. Cancelled
  catalog builds restore pending changes for retry. Custom repository backends
  must now own their dependencies (`'static`); `Clone` is not required.
- Online GC releases its durable exclusive hold after a rejected logical prune.
  It retains the recovery hold once physical collection begins.

- Repository construction now selects the publication strategy once and shares
  it across cloned handles. Generic constructors require `BlobStore` and
  `MetadataStore`; built-in repository APIs are unchanged.
- All public imports now use `Repository::import` and `Importer<R>` with
  `FilesystemImport`, `TarImport`, `CasitarImport`, or `GitImport`. The same
  requests support built-in and custom repository storage; filesystem imports
  also support existing mutation sessions. Format-specific repository methods
  are no longer public. Archive and Git application imports return their typed
  reports, and importer futures are now `Send` for service callers.

- Local and S3 repositories now publish the payload catalog in the same atomic
  metadata commit as records and roots. Local repositories reopen directly from
  SQLite without a separate catalog pointer. The local database layout is now
  schema version 3; older pre-release repositories must be recreated or
  re-imported, following the existing policy of no automatic schema migrations.
- Git fetch planning and pack generation now require the explicit experimental
  `git-fetch` Cargo feature. The default `native` feature no longer includes
  their pack-serving dependencies.
- Git fetch request parsing and validation are asynchronous so future
  disk-backed planning does not require a public API break.
- One payload batch now carries 16 MiB and 256 objects rather than 1 MiB and
  64, and a transfer round is sized to a batch, so a closure costs far fewer
  round trips: a rebuilt 349-path closure fell from 926 to 179 requests cold
  and from 433 to 133 on the rebuild, for the same bytes. A receiver also
  holds four discovery answers' worth of volunteered payloads instead of one,
  so payloads an answer already sent are no longer dropped and fetched again.
  What a discovery answer may volunteer keeps its own narrower bound, because
  those payloads are a guess the receiver has not asked for.
- A discovery answer volunteers payloads only when it can tell they are wanted:
  to a receiver that holds nothing, or to one syncing a tree rather than
  walking a closure. A receiver walking a closure runs a payload batch pipeline
  that asks its own store what it already holds, which the serving side cannot
  know, and it threw away 9 percent of what a rebuilt 349-path closure sent it.
  That closure's rebuild now costs 65.5 MB rather than 72.2 MB; a cold sync is
  unchanged.
- Packed reads no longer wait on the buffer budget they share with every other
  reader of a store. Read-ahead runs only while that budget has room, and a
  read a caller is waiting on takes whatever room is left, down to one chunk
  fetched uncharged. Several readers open at once over one store, which is how
  sliced payloads are served, could previously wedge each other: a reader that
  sits idle mid-blob holds the windows its read-ahead already fetched, and
  releases them only when it is polled again. Two new pack read counters,
  `readahead_deferrals` and `buffer_bypasses`, report how often the budget runs
  out.

### Fixed

- Grouped pin-ledger edits now release the worker’s store handles before
  notifying any caller, so a cancelled peer cannot delay reader teardown.

- Successful collection no longer schedules a redundant pin-ledger read that
  could recreate a repository directory during teardown.

- Retained verified reads now invalidate cached NAR associations when they
  detect malformed flat manifests, including zero-byte objects, inconsistent
  row counts and invalid stored chunk sizes. Backend failures that leave
  manifest damage unconfirmed preserve cached associations.

- Catalog synchronization preserves flushed and prepared payload changes across
  concurrent publication, retries, and cancellation. Readers capture a coherent
  catalog view and retry deferred-run loading when synchronization replaces it.

- On Unix, `casita init` now publishes a fully synced `.casita` marker and
  syncs the workspace directory on creation and reuse. If the directory
  sync fails, retrying `init` preserves the workspace UUID. Workspace imports
  skip marker staging files left by concurrent or interrupted initialization.
- On Unix, `casita archive create` and the Casitar Rust API sync the destination
  directory after publishing an archive. If the directory sync fails, export
  reports an error and leaves the complete archive in place.

- Combined and repairing blob stores support object-scoped reads and Bao
  proofs. Repair uploads use the reader's pin during concurrent collection.

- Blob overwrites now report `InvalidInput` for non-blob objects and
  replacement ranges outside the blob or beyond the integer limit.

- Memory and SQLite now reject validation marks for missing objects with
  `MissingObject`, matching s3wal even when the commit sets no roots.

- On Unix, including Linux and macOS, Casita prevents SQLite tools from
  rolling back published roots by checkpointing stale state and deleting
  the live write-ahead log (WAL). An attached tool, even an idle reader,
  now blocks opening the repository. Close it and retry. Up to 509
  Casita processes can hold one database open concurrently. Handles in the
  same process share one lock claim. A conflicting lock or an exhausted
  claim range returns `MetadataError::ForeignSqliteLock` (`Busy`).
- On Windows, Casita blocks deletion and renaming of the database and WAL
  while they are open. Close SQLite tools before starting Casita. They can
  still read, write or checkpoint live files.
- On all platforms, Casita checks the database and WAL identities on open,
  around commits and before deleting payloads. Once it detects a missing or
  replaced file, existing handles to this database in the current process
  permanently reject queries, writes and payload deletions. Pin lookups
  report the same replacement error even when the pins are cached or the
  database path has disappeared. Retained snapshots reject fallible reads,
  including buffered rows. The cached revision and payload catalog remain
  accessible.
  If Casita reports `MetadataError::DatabaseReplaced`, restart every
  process using the repository.
- Opening a second filename for a database already open in the same process
  now returns `MetadataError::InvalidMetadata` (`InvalidInput`, `Never`)
  without disrupting existing handles. Directory symlinks, which keep the
  database and WAL together, still work.
- Casita resolves relative database paths and local repository roots once
  at open. Changing the working directory no longer invalidates live handles
  or redirects the collector lock or traversal spills. The absolute Turso
  database path must be valid UTF-8, including the working directory used
  to resolve a relative name. Otherwise opening returns
  `MetadataError::InvalidMetadata` (`InvalidInput`, `Never`).
- Opening a Turso database with an empty name or a name starting with
  `:memory:` or `file::memory:` returns `MetadataError::InvalidMetadata`
  before creating any files. An empty local repository root still selects
  the working directory.
- NAR intake no longer stalls when Tokio's blocking pool is exhausted. The
  archive decoder occupied a blocking worker while waiting on the consumer,
  which needs that pool to store the archive; with one worker, a 32 MiB file
  never finished importing. Decoders now run on their own threads, at most 16
  per process; further imports wait for a decoder slot.
- A chunked writer waiting on the shared chunk memory budget keeps its
  place in the queue while its own uploads complete.
- A lone loose chunk whose blob identity is known at EOF is protected
  together with its blob and Bao path, avoiding a second ledger edit.
- A new loose chunk uses one existence probe. Pinned writers remember
  chunks they store so repeated chunks in the batch need no further probe.
- A cancelled chunked write retains its chunk memory budget while queued
  hashing or compression still holds the chunk bytes, preventing concurrent
  writers from exceeding the budget.
- Traversals that spill to temporary storage open their spill database on
  the blocking pool, like every later statement, instead of parsing its schema
  on the caller's stack. Deep publications with small spill limits could
  overflow the stack of a debug build.
- An S3 repository no longer becomes unreadable after a commit raced a WAL
  collection run by another handle. The collection appends a checkpoint of the
  unchanged state, so the commit found its log position taken, saw the same
  revision, and retried the record it had built on the old log: a delta then
  named a checkpoint the collection deletes, or the committing handle recorded
  its checkpoint at the position it first aimed at and broke the revision chain
  with its next commit. Every commit was acknowledged, but a freshly opened
  handle failed with `wal3 manifest has no record at position …` or
  `wal3 delta revision chain is invalid`. A commit whose log moved under it is
  now rebuilt on the log as it is, and caches the position where its record
  actually lands.
- Filesystem, NAR and Git imports into a repository built with a custom
  `FormatRegistry` no longer bypass its verifiers' relational rules. Their
  construction proofs cover only the built-in formats, so such imports now
  audit each constructed closure before publishing it or its witnesses. The
  walks of one publication share their proofs, so each object is read once.

### Security

- Filesystem import and checkout resolve descendants beneath already-open root
  handles and reject unsafe object and path shapes.
- Native Git SHA-1 verification uses a frozen collision-detection policy.
- Hostile-input fuzz targets cover logical records, frozen formats, Casitar,
  native Git parsers, and command input boundaries.

[Unreleased]: https://github.com/cachix/casita/commits/main
