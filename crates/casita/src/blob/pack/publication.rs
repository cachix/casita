//! Publish pack catalogs through a standalone pointer or a metadata commit.
//! Both protocols own a captured delta until publication or rollback.

mod build;
mod prepare;
mod rebase;

use super::*;

/// One publication owns both its delta and the paths that delta retires.
#[derive(Default)]
pub(super) struct CatalogChanges {
    pub(super) mutations: IndexMutations,
    pub(super) retirements: HashSet<Path>,
}

impl std::ops::Deref for CatalogChanges {
    type Target = IndexMutations;
    fn deref(&self) -> &Self::Target {
        &self.mutations
    }
}

impl std::ops::DerefMut for CatalogChanges {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.mutations
    }
}

impl CatalogChanges {
    pub(super) fn is_empty(&self) -> bool {
        self.mutations.is_empty() && self.retirements.is_empty()
    }

    fn prepend(&mut self, older: Self) {
        self.mutations.prepend(older.mutations);
        self.retirements.extend(older.retirements);
    }
}

pub(super) struct PreparedIndexCatalog {
    parent: Option<Digest>,
    sidecars: BTreeMap<BlobId, u64>,
    changes: CatalogChanges,
    witness: IndexCatalogWitness,
    rebase: PreparedRebase,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReplayCleanup {
    /// On rollback, lock the transition, restore pending changes, and clear replay.
    ClearOnRollback,
    /// Restore pending changes without touching the replay slot.
    LeaveUntouched,
}

/// Pending deltas belong to this guard across catalog-building awaits. Both
/// errors and cancellation restore them ahead of mutations staged meanwhile.
struct CatalogPreparation<'a> {
    packed: &'a PackedChunks,
    changes: Option<CatalogChanges>,
    background_start: Option<u64>,
    replay_cleanup: ReplayCleanup,
}

impl<'a> CatalogPreparation<'a> {
    fn new(
        packed: &'a PackedChunks,
        changes: CatalogChanges,
        background_start: Option<u64>,
        replay_cleanup: ReplayCleanup,
    ) -> Self {
        Self {
            packed,
            changes: Some(changes),
            background_start,
            replay_cleanup,
        }
    }

    fn into_changes(mut self) -> CatalogChanges {
        self.changes.take().expect("publication owns its changes")
    }

    /// Retirements become eligible for cleanup only after installing the witness.
    fn publish(self) {
        let ready = &self.packed.published_retirements;
        ready
            .lock()
            .unwrap()
            .extend(self.into_changes().retirements);
    }
}

impl Drop for CatalogPreparation<'_> {
    fn drop(&mut self) {
        let Some(mutations) = self.changes.take() else {
            return;
        };
        // In-progress preparation owns the replay slot before its first await.
        // Restore pending ownership before making that replay unavailable.
        let mut transition = match self.replay_cleanup {
            ReplayCleanup::ClearOnRollback => Some(self.packed.catalog_transition.lock().unwrap()),
            ReplayCleanup::LeaveUntouched => None,
        };
        self.packed
            .pending_catalog
            .lock()
            .unwrap()
            .prepend(mutations);
        if let Some(id) = self.background_start {
            let mut background = self.packed.background_catalog_rebase.lock().unwrap();
            if background.job.as_ref().is_some_and(|job| job.id == id) {
                background.job = None;
            }
        }
        self.packed.index_dirty.store(true, Ordering::Release);
        if let Some(transition) = transition.as_mut() {
            **transition = None;
        }
    }
}

// A publication can arm a new rebase or install a completed one. The
// ordinary delta path need not carry either of the large index snapshots.
enum PreparedRebase {
    None,
    Start(Box<CatalogRebaseSnapshot>),
    Install(Box<PreparedCatalogRebaseInstall>),
}

impl PreparedRebase {
    fn armed_id(&self) -> Option<u64> {
        match self {
            Self::Start(start) => Some(start.id),
            _ => None,
        }
    }
}

struct CatalogRebaseSnapshot {
    id: u64,
    candidate: Index,
    lazy: LazyCatalogOverlay,
    /// Frozen root and hydrated map installed by the triggering commit. When
    /// present, background rebase streams this exact epoch from scratch files.
    root: Option<DeltaCatalog>,
    base: Option<ShardedIndexBase>,
}

struct PreparedCatalogRebaseInstall {
    id: u64,
    base: ShardedIndexBase,
    candidate: Index,
    mutations: IndexMutations,
}

enum CatalogBackgroundRebasePhase {
    Armed,
    Building,
    Ready(ShardedIndexBase),
    Failed(Box<CatalogRebaseSnapshot>),
}

pub(super) struct CatalogBackgroundRebase {
    id: u64,
    phase: CatalogBackgroundRebasePhase,
    pub(super) followups: IndexMutations,
}

#[derive(Default)]
pub(super) struct CatalogBackgroundRebaseState {
    pending: Option<CatalogRebaseSnapshot>,
    next_id: u64,
    pub(super) job: Option<CatalogBackgroundRebase>,
}

pub(super) struct CatalogObjectPublication<'a> {
    packed: &'a PackedChunks,
    pending: FuturesUnordered<BoxFuture<'static, io::Result<PreparedLocalPut>>>,
    prepared: Vec<PreparedLocalPut>,
}

impl CatalogObjectPublication<'_> {
    pub(super) async fn put(&mut self, digest: Digest, bytes: Bytes) -> io::Result<()> {
        self.packed
            .read_counters
            .index_put_requests
            .fetch_add(1, Ordering::Relaxed);
        self.packed
            .read_counters
            .index_put_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        let path = sharded_path(&self.packed.base, INDEXES_KIND, &digest);
        let Some(local) = &self.packed.local_durability else {
            return put_object(&self.packed.object_store, &path, bytes, true)
                .await
                .map_err(io::Error::other);
        };

        let local = local.clone();
        self.pending
            .push(async move { local.prepare(&path, bytes).await }.boxed());
        if self.pending.len() >= MAX_CONCURRENT_CATALOG_SYNCS {
            self.collect_one().await?;
        }
        Ok(())
    }

    pub(super) async fn collect_one(&mut self) -> io::Result<()> {
        if let Some(prepared) = self.pending.next().await {
            self.prepared.push(prepared?);
        }
        Ok(())
    }

    pub(super) async fn finish(mut self) -> io::Result<()> {
        while !self.pending.is_empty() {
            self.collect_one().await?;
        }
        if let Some(local) = &self.packed.local_durability {
            local.commit(self.prepared).await?;
        }
        Ok(())
    }
}

impl PackedChunks {
    #[cfg(test)]
    fn record_index_build(&self, started: Instant) {
        self.read_counters.index_build_nanos.fetch_add(
            started.elapsed().as_nanos().try_into().unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.read_counters
            .index_build_calls
            .fetch_add(1, Ordering::Relaxed);
    }

    fn publication_snapshot(&self, index: &Index) -> Index {
        #[cfg(test)]
        let started = Instant::now();
        let snapshot = index.clone();
        #[cfg(test)]
        {
            self.read_counters.index_snapshot_nanos.fetch_add(
                started.elapsed().as_nanos().try_into().unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            let accounting = Instant::now();
            // Count the payload the snapshot shares, separately from clone
            // timing. Collections are shared copy-on-write, so this is the
            // state a snapshot keeps alive, not bytes copied per snapshot. It
            // is a lower bound, not a claim about exact allocator consumption.
            let bytes = std::mem::size_of_val(index.chunks.base.as_slice())
                + std::mem::size_of_val(index.chunks.fanout.as_ref())
                + index.chunks.overlay.len() * std::mem::size_of::<(ChunkId, Location)>()
                + index.chunks.overlay_duplicates.len()
                    * std::mem::size_of::<(ChunkId, Vec<Location>)>()
                + index
                    .chunks
                    .overlay_duplicates
                    .values()
                    .map(|v| std::mem::size_of_val(v.as_slice()))
                    .sum::<usize>()
                + index.packs.len() * std::mem::size_of::<(PackId, Vec<PackEntry>)>()
                + index
                    .packs
                    .values()
                    .map(|v| std::mem::size_of_val(v.as_slice()))
                    .sum::<usize>()
                + index.pack_lengths.len() * std::mem::size_of::<(PackId, u64)>()
                + index.superseded.len() * std::mem::size_of::<PackId>()
                + index.tombstoned.len() * std::mem::size_of::<(PackId, HashSet<ChunkId>)>()
                + index
                    .tombstoned
                    .values()
                    .map(|v| v.len() * std::mem::size_of::<ChunkId>())
                    .sum::<usize>()
                + index.tombstone_records.len() * std::mem::size_of::<(PackId, HashSet<Digest>)>()
                + index
                    .tombstone_records
                    .values()
                    .map(|v| v.len() * std::mem::size_of::<Digest>())
                    .sum::<usize>()
                + std::mem::size_of_val(index.manifests.base.as_slice())
                + std::mem::size_of_val(index.manifests.fanout.as_ref())
                + (index.manifests.overlay.len() + index.manifests.removed.len())
                    * std::mem::size_of::<BlobId>();
            self.read_counters
                .index_snapshot_payload_bytes_lower_bound
                .fetch_add(bytes as u64, Ordering::Relaxed);
            self.read_counters
                .index_snapshot_calls
                .fetch_add(1, Ordering::Relaxed);
            self.read_counters
                .index_snapshot_accounting_nanos
                .fetch_add(
                    accounting
                        .elapsed()
                        .as_nanos()
                        .try_into()
                        .unwrap_or(u64::MAX),
                    Ordering::Relaxed,
                );
        }
        snapshot
    }

    #[tracing::instrument(
        name = "blob.pack_index.publish",
        skip_all,
        fields(force = force)
    )]
    pub(super) async fn publish_current_index(&self, force: bool) -> io::Result<()> {
        let _checkpoint = self.checkpoint_lock.lock().await;
        if !force && !self.index_dirty.load(Ordering::Acquire) {
            return Ok(());
        }
        // Hold the process-shared lock across snapshot selection, merge and
        // pointer CAS. Waiting happens before taking pending mutations, so
        // cancellation while waiting leaves all unpublished work intact.
        let local_lock = match &self.local_durability {
            Some(local) => Some(local.lock_catalog().await?),
            None => None,
        };
        // Loading can suspend or fail. Leave pending work visible until
        // we can capture it without another cancellation point.
        self.ensure_catalog_runs_loaded().await?;
        let dirty = self.index_dirty.swap(false, Ordering::AcqRel);
        if !force && !dirty {
            return Ok(());
        }
        // Every mutation takes the index lock before the mutation lock. Taking
        // both here makes the snapshot and its exact change set indivisible.
        let (mut candidate, mutations, mut lazy) = {
            let index = self.index.read().unwrap();
            let mut pending = self.pending_catalog.lock().unwrap();
            let lazy = self.lazy_catalog.read().unwrap().clone();
            (
                self.publication_snapshot(&index),
                std::mem::take(&mut *pending),
                lazy,
            )
        };
        let preparation =
            CatalogPreparation::new(self, mutations, None, ReplayCleanup::LeaveUntouched);
        let mutations = preparation.changes.as_ref().unwrap();
        let delta = if mutations.is_empty() {
            None
        } else {
            Some(encode_index_mutations(&candidate, mutations)?)
        };
        let mut witness = self.index_catalog.lock().unwrap().clone();
        for _ in 0..MAX_INDEX_PUBLISH_ATTEMPTS {
            match self
                .publish_index_catalog(
                    &candidate,
                    delta.as_deref(),
                    force,
                    &witness,
                    &lazy,
                    local_lock.as_ref(),
                )
                .await
            {
                Ok(mut next) => {
                    let rebased = next.prepared_rebase.take();
                    let published_map = next.prepared_map.take();
                    if let Some(base) = rebased {
                        self.install_rebased_base(base)?;
                        *self.index_catalog.lock().unwrap() = next;
                        preparation.publish();
                        return Ok(());
                    }
                    // Preserve mutations that landed after the snapshot while
                    // also retaining unrelated state learned after contention.
                    let mut current = self.index.write().unwrap();
                    let pending = self.pending_catalog.lock().unwrap();
                    if !pending.is_empty() {
                        let pending_delta = encode_index_mutations(&current, &pending)?;
                        let decoded = decode_index_delta(&pending_delta)?;
                        lazy.apply(&decoded);
                        apply_decoded_index_delta(&mut candidate, decoded);
                    }
                    if let (Some(current), Some(base)) = (&mut lazy.base, published_map) {
                        *current = base;
                    }
                    *current = candidate;
                    *self.lazy_catalog.write().unwrap() = lazy;
                    *self.index_catalog.lock().unwrap() = next;
                    preparation.publish();
                    return Ok(());
                }
                Err(error) if index_publish_contended(&error) => {
                    let loaded = self
                        .load_authoritative_index_catalog(false)
                        .await?
                        .expect("catalog reuse is disabled during CAS retry");
                    witness = loaded.witness;
                    lazy = loaded.lazy;
                    if let Some(mut latest) = loaded.index {
                        if let Some(delta) = &delta {
                            let decoded = decode_index_delta(delta)?;
                            lazy.apply(&decoded);
                            apply_decoded_index_delta(&mut latest, decoded);
                        } else {
                            latest.merge(candidate);
                        }
                        candidate = latest;
                    } else {
                        return Err(io::Error::other(
                            "contended pack catalog could not be reconstructed",
                        ));
                    }
                }
                Err(error) => {
                    return Err(io::Error::other(error));
                }
            }
        }
        Err(io::Error::other("pack index catalog remained contended"))
    }

    async fn publish_index_catalog(
        &self,
        candidate: &Index,
        delta: Option<&[u8]>,
        force: bool,
        witness: &IndexCatalogWitness,
        lazy: &LazyCatalogOverlay,
        local_lock: Option<&LocalCatalogLock>,
    ) -> Result<IndexCatalogWitness, object_store::Error> {
        #[cfg(test)]
        let build_started = Instant::now();
        let (mut next, catalog) = self
            .build_index_catalog(candidate, delta, force, true, witness, lazy)
            .await?;
        #[cfg(test)]
        self.record_index_build(build_started);
        self.read_counters
            .index_put_requests
            .fetch_add(1, Ordering::Relaxed);
        self.read_counters
            .index_put_bytes
            .fetch_add(catalog.len() as u64, Ordering::Relaxed);
        let mode = match &witness.version {
            Some(version) => PutMode::Update(version.clone()),
            None => PutMode::Create,
        };
        let catalog_path = self.base.clone().join(INDEX_POINTER_NAME);
        let result = if let Some(local) = local_lock {
            let published = local
                .compare_and_put(
                    &catalog_path,
                    catalog.clone(),
                    witness.pointer_digest.map(|digest| *digest.as_bytes()),
                )
                .await
                .map_err(|source| object_store::Error::Generic {
                    store: "durable local pack catalog",
                    source: Box::new(source),
                })?;
            if !published {
                return Err(object_store::Error::Precondition {
                    path: catalog_path.to_string(),
                    source: Box::new(io::Error::other(
                        "local catalog advanced during publication",
                    )),
                });
            }
            object_store::PutResult {
                e_tag: None,
                version: None,
                extensions: Default::default(),
            }
        } else {
            // The pointer is the shared catalog's compare-and-swap. A store
            // that cannot condition the write would let concurrent publishers
            // overwrite each other, so refuse rather than degrade to `put`.
            self.object_store
                .put_opts(
                    &catalog_path,
                    catalog.clone().into(),
                    PutOptions {
                        mode,
                        ..Default::default()
                    },
                )
                .await
                .map_err(|error| match error {
                    object_store::Error::NotImplemented { .. }
                    | object_store::Error::NotSupported { .. } => {
                        object_store::Error::NotSupported {
                            source: Box::new(io::Error::other(format!(
                                "pack catalog publication requires conditional writes \
                                 from the object store (for a local directory, use \
                                 ChunkedBlobStore::local_packed): {error}"
                            ))),
                        }
                    }
                    error => error,
                })?
        };
        next.version = Some(result.into());
        next.pointer_digest = Some(blake3::hash(&catalog).into());
        Ok(next)
    }

    pub(super) fn catalog_rebase_due(&self, previous: &DeltaCatalog, next: &[u8]) -> bool {
        let run_bytes = previous
            .runs
            .values()
            .map(|run| run.encoded_bytes)
            .chain(previous.deltas.iter().map(|delta| delta.len() as u64 + 8))
            .fold(next.len() as u64 + 8, u64::saturating_add);
        let routing_bytes = previous.runs.values().fold(0_u64, |total, run| {
            total.saturating_add(CATALOG_RUN_REF_BYTES).saturating_add(
                run.query.as_ref().map_or(0, |query| {
                    CATALOG_RUN_QUERY_REF_BYTES.saturating_add(query.routing.len() as u64)
                }),
            )
        });
        run_bytes >= self.catalog_rebase_run_bytes.load(Ordering::Relaxed)
            || (!matches!(previous.base, CatalogBase::Sharded { .. })
                && routing_bytes >= CATALOG_REBASE_INLINE_ROUTING_BYTES)
            || previous.runs.len() >= CATALOG_REBASE_RUN_REFS
    }

    async fn put_catalog_object(&self, digest: Digest, bytes: Bytes) -> io::Result<()> {
        self.read_counters
            .index_put_requests
            .fetch_add(1, Ordering::Relaxed);
        self.read_counters
            .index_put_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        let path = sharded_path(&self.base, INDEXES_KIND, &digest);
        if let Some(local) = &self.local_durability {
            local.put(&path, bytes).await
        } else {
            put_object(&self.object_store, &path, bytes, true)
                .await
                .map_err(io::Error::other)
        }
    }

    pub(super) fn catalog_object_publication(&self) -> CatalogObjectPublication<'_> {
        CatalogObjectPublication {
            packed: self,
            pending: FuturesUnordered::new(),
            prepared: Vec::new(),
        }
    }

    fn install_rebased_base_with_overlay(
        &self,
        base: ShardedIndexBase,
        candidate: &Index,
        committed: &IndexMutations,
    ) -> io::Result<()> {
        let mut overlay = Index {
            manifests_complete: true,
            ..Index::default()
        };
        let mut lazy = LazyCatalogOverlay {
            base: Some(base),
            ..LazyCatalogOverlay::default()
        };
        if !committed.is_empty() {
            let delta = encode_index_mutations(candidate, committed)?;
            let decoded = decode_index_delta(&delta)?;
            lazy.apply(&decoded);
            apply_decoded_index_delta(&mut overlay, decoded);
        }
        let mut current = self.index.write().unwrap();
        let pending = self.pending_catalog.lock().unwrap();
        if !pending.is_empty() {
            let delta = encode_index_mutations(&current, &pending)?;
            let decoded = decode_index_delta(&delta)?;
            lazy.apply(&decoded);
            apply_decoded_index_delta(&mut overlay, decoded);
        }
        *current = overlay;
        *self.lazy_catalog.write().unwrap() = lazy;
        self.catalog_run_indexes.lock().unwrap().clear();
        Ok(())
    }

    pub(super) fn install_rebased_base(&self, base: ShardedIndexBase) -> io::Result<()> {
        let mut current = self.index.write().unwrap();
        let pending = self.pending_catalog.lock().unwrap();
        let mut overlay = Index {
            manifests_complete: true,
            ..Index::default()
        };
        let mut lazy = LazyCatalogOverlay {
            base: Some(base),
            ..LazyCatalogOverlay::default()
        };
        if !pending.is_empty() {
            let delta = encode_index_mutations(&current, &pending)?;
            let decoded = decode_index_delta(&delta)?;
            lazy.apply(&decoded);
            apply_decoded_index_delta(&mut overlay, decoded);
        }
        *current = overlay;
        *self.lazy_catalog.write().unwrap() = lazy;
        self.catalog_run_indexes.lock().unwrap().clear();
        Ok(())
    }
}
fn index_publish_contended(error: &object_store::Error) -> bool {
    matches!(
        error,
        object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }
    )
}
