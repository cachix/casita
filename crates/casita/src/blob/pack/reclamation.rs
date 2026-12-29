//! Mark catalog objects and admit deletion batches against a stable pin inventory.

mod payload;

use super::*;
use crate::metadata::{PinInventory, PinResource, PinStore, PinToken};

#[derive(Clone)]
pub(super) struct CatalogPinMark {
    store: Arc<dyn PinStore>,
    inventory: Arc<PinInventory>,
    owned_claims: Arc<BTreeSet<PinToken>>,
}

impl CatalogPinMark {
    pub(super) async fn capture(
        store: Arc<dyn PinStore>,
        owned_claims: BTreeSet<PinToken>,
    ) -> io::Result<Self> {
        let inventory = Arc::new(store.inventory().await.map_err(io::Error::other)?);
        Ok(Self {
            store,
            inventory,
            owned_claims: Arc::new(owned_claims),
        })
    }

    /// Every pin may retain both its original catalog and additional views.
    fn catalogs(&self) -> BTreeSet<&[u8]> {
        let mut catalogs = BTreeSet::new();
        for pin in self.inventory.pins.values() {
            if let Some(catalog) = &pin.catalog {
                catalogs.insert(catalog.as_slice());
            }
            for resource in &pin.resources {
                if let PinResource::Catalog(catalog) = resource {
                    catalogs.insert(catalog.as_slice());
                }
            }
        }
        catalogs
    }

    /// Recheck the mark before each batch. Already owned deletion claims
    /// cover their paths until the collector resolves them.
    async fn claim(&self, paths: &[Path]) -> io::Result<Option<PinToken>> {
        loop {
            let inventory = self.store.inventory().await.map_err(io::Error::other)?;
            if inventory.collector != self.inventory.collector {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "collector changed during catalog reclamation",
                ));
            }
            if !inventory.same_payload_pins(&self.inventory) {
                if inventory.collector.is_some() && inventory.logical_prune.is_none() {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        CatalogPinsChanged,
                    ));
                }
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "catalog pins changed during reclamation",
                ));
            }
            let resources: BTreeSet<_> = paths
                .iter()
                .map(|path| PinResource::StorageObject(path.to_string()))
                .collect();
            let covered: BTreeSet<_> = inventory
                .deletions
                .iter()
                .filter(|(token, _)| self.owned_claims.contains(token))
                .flat_map(|(_, resources)| resources.iter().cloned())
                .collect();
            let resources: BTreeSet<_> = resources.difference(&covered).cloned().collect();
            if resources.is_empty() {
                return Ok(None);
            }
            if !self.store.allows_deletion(&inventory)
                || inventory
                    .pins
                    .values()
                    .any(|pin| !pin.resources.is_disjoint(&resources))
                || inventory.deletions.iter().any(|(token, claim)| {
                    !self.owned_claims.contains(token) && !claim.is_disjoint(&resources)
                })
            {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "catalog deletion conflicts with a pin or deletion",
                ));
            }
            if let Some(token) = self
                .store
                .claim_deletions(inventory.revision, resources)
                .await
                .map_err(io::Error::other)?
            {
                return Ok(Some(token));
            }
            // Concurrent disjoint compactions also advance this
            // ledger. Retry admission against their settled state.
        }
    }
}

// A mark-local cache of fully processed references. Keep payload table kinds
// separate, and include all reference metadata so a conflicting reference is
// still loaded and validated even when its immutable bytes were seen earlier.
#[derive(Default)]
pub(super) struct PayloadShardMarks {
    pub(super) packs: HashSet<ShardRef>,
    pub(super) manifests: HashSet<ShardRef>,
}

pub(super) struct PayloadPinMark {
    pub(super) ledger: CatalogPinMark,
    pub(super) retained: HashSet<Path>,
}

const PAYLOAD_DELETE_BATCH: usize = 1_000;

/// The current batch has neither acquired a claim nor started deletion.
/// Only ordinary post-publication cleanup may defer this outcome.
#[derive(Debug, thiserror::Error)]
#[error("catalog pins changed during reclamation")]
struct CatalogPinsChanged;

#[derive(Clone, Copy)]
pub(super) enum PayloadRetirement<'a> {
    Standalone,
    Deferred,
    Emergency(&'a PayloadPinMark),
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CatalogReclaimStats {
    pub(crate) listed_objects: u64,
    pub(crate) retained_objects: u64,
    pub(crate) deleted_objects: u64,
    pub(crate) deleted_bytes: u64,
}

impl PackedChunks {
    pub(super) async fn mark_catalog_reclaim_due(&self) -> io::Result<()> {
        if self.uses_state_catalog() && self.local_durability.is_none() {
            return Ok(());
        }
        let marker = self.base.clone().join(INDEX_RECLAIM_MARKER_NAME);
        let bytes = Bytes::from_static(b"catalog garbage may be present\n");
        if let Some(local) = &self.local_durability {
            local.ensure_reclaim_marker(&marker, bytes).await?;
        } else {
            self.object_store
                .put(&marker, bytes.into())
                .await
                .map_err(io::Error::other)?;
        }
        Ok(())
    }

    pub(crate) async fn catalog_reclaim_due(&self) -> io::Result<bool> {
        let marker = self.base.clone().join(INDEX_RECLAIM_MARKER_NAME);
        match self.object_store.head(&marker).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(io::Error::other(error)),
        }
    }

    /// Remove immutable catalog objects unreachable from the installed root or
    /// any explicitly pinned historical root.
    ///
    /// The checkpoint lock fences publication in this handle. Callers must
    /// additionally exclude publishers and readers in every other process;
    /// [`Repository::vacuum`](crate::repository::Repository::vacuum) owns that
    /// admission boundary, including maintenance through publication or discard.
    /// Other callers must also protect unpublished maintenance candidates.
    #[tracing::instrument(name = "blob.pack_index.reclaim", skip_all, fields(pinned_catalogs = pinned_catalogs.len()))]
    pub(crate) async fn reclaim_catalog_objects(
        &self,
        pinned_catalogs: &[Bytes],
    ) -> io::Result<CatalogReclaimStats> {
        let catalogs = pinned_catalogs
            .iter()
            .map(Bytes::as_ref)
            .collect::<Vec<_>>();
        self.reclaim_catalog_objects_inner(&catalogs, None).await
    }

    /// Advisory cleanup can stop between settled batches when another writer
    /// admits new catalog protection. Keep the marker for a fresh mark later.
    pub(crate) async fn reclaim_catalog_metadata_pinned(
        &self,
        store: Arc<dyn PinStore>,
        owned_claims: BTreeSet<PinToken>,
    ) -> io::Result<()> {
        match self
            .reclaim_catalog_objects_pinned(store, owned_claims)
            .await
        {
            Err(error)
                if error
                    .get_ref()
                    .is_some_and(|error| error.is::<CatalogPinsChanged>()) =>
            {
                tracing::debug!("catalog cleanup deferred after catalog pins changed");
                Ok(())
            }
            result => result.map(|_| ()),
        }
    }

    pub(crate) async fn reclaim_catalog_objects_pinned(
        &self,
        store: Arc<dyn PinStore>,
        owned_claims: BTreeSet<PinToken>,
    ) -> io::Result<CatalogReclaimStats> {
        let mark = CatalogPinMark::capture(store, owned_claims).await?;
        let catalogs = mark.catalogs().into_iter().collect::<Vec<_>>();
        self.reclaim_catalog_objects_inner(&catalogs, Some(&mark))
            .await
    }

    async fn reclaim_catalog_objects_inner(
        &self,
        pinned_catalogs: &[&[u8]],
        pin_mark: Option<&CatalogPinMark>,
    ) -> io::Result<CatalogReclaimStats> {
        const DELETE_BATCH: usize = 1_000;

        let _checkpoint = self.checkpoint_lock.lock().await;
        if self.catalog_prepared.load(Ordering::Acquire) {
            return Err(io::Error::other(
                "cannot reclaim catalog objects while a state commit is prepared",
            ));
        }

        let current = {
            let witness = self.index_catalog.lock().unwrap();
            match witness.external {
                Some(reference) => Some(reference.encode()),
                None => witness
                    .root
                    .as_ref()
                    .map(encode_delta_catalog)
                    .transpose()?,
            }
        };
        let mut retained = HashSet::new();
        if let Some(current) = &current {
            self.mark_catalog_objects(current, &mut retained).await?;
        }
        for catalog in pinned_catalogs {
            self.mark_catalog_objects(catalog, &mut retained).await?;
        }

        let retained_paths: HashSet<_> = pin_mark
            .into_iter()
            .flat_map(|mark| mark.inventory.pins.values())
            .flat_map(|pin| &pin.resources)
            .filter_map(|resource| match resource {
                PinResource::StorageObject(path) => Some(path.as_str()),
                _ => None,
            })
            .collect();
        let prefix = kind_prefix(&self.base, INDEXES_KIND);
        let mut listed = self.object_store.list(Some(&prefix));
        let mut deletes = Vec::with_capacity(DELETE_BATCH);
        let mut delete_bytes = 0usize;
        let mut stats = CatalogReclaimStats::default();
        while let Some(object) = listed.next().await {
            let object = object.map_err(io::Error::other)?;
            stats.listed_objects = stats.listed_objects.saturating_add(1);
            let Ok(digest) = digest_from_location(&object.location) else {
                // Foreign or malformed objects in the namespace are not ours
                // to delete automatically.
                continue;
            };
            if retained.contains(&digest) || retained_paths.contains(object.location.as_ref()) {
                stats.retained_objects = stats.retained_objects.saturating_add(1);
                continue;
            }
            stats.deleted_objects = stats.deleted_objects.saturating_add(1);
            stats.deleted_bytes = stats.deleted_bytes.saturating_add(object.size);
            // Bound the durable claim by encoded size as well as object count;
            // long repository prefixes must still fit the local GC reserve.
            let resource_bytes = object.location.as_ref().len().saturating_add(9);
            if !deletes.is_empty() && delete_bytes.saturating_add(resource_bytes) > 32 * 1024 {
                self.delete_catalog_batch(std::mem::take(&mut deletes), pin_mark)
                    .await?;
                delete_bytes = 0;
            }
            delete_bytes = delete_bytes.saturating_add(resource_bytes);
            deletes.push(object.location);
            if deletes.len() == DELETE_BATCH {
                self.delete_catalog_batch(std::mem::take(&mut deletes), pin_mark)
                    .await?;
                delete_bytes = 0;
            }
        }
        if !deletes.is_empty() {
            self.delete_catalog_batch(deletes, pin_mark).await?;
        }
        if pinned_catalogs.is_empty() && pin_mark.is_none_or(|mark| mark.inventory.pins.is_empty())
        {
            let marker = self.base.clone().join(INDEX_RECLAIM_MARKER_NAME);
            self.delete_catalog_batch(vec![marker], pin_mark).await?;
        }
        tracing::info!(
            listed_objects = stats.listed_objects,
            retained_objects = stats.retained_objects,
            deleted_objects = stats.deleted_objects,
            deleted_bytes = stats.deleted_bytes,
            "pack catalog reclamation completed"
        );
        Ok(stats)
    }

    async fn mark_catalog_objects(
        &self,
        catalog: &[u8],
        retained: &mut HashSet<Digest>,
    ) -> io::Result<()> {
        let resolved = if let Some(reference) = external::ExternalCatalog::decode(catalog)? {
            retained.insert(reference.digest);
            Some(self.resolve_state_catalog(catalog).await?)
        } else {
            None
        };
        let root = decode_delta_catalog(resolved.as_deref().unwrap_or(catalog))?;
        for run in root.runs.values() {
            retained.insert(run.digest);
        }
        match root.base {
            CatalogBase::Inline(_) => Ok(()),
            CatalogBase::Checkpoint(digest) => {
                retained.insert(digest);
                Ok(())
            }
            CatalogBase::Sharded { root, shard_bits } => {
                retained.insert(root);
                let path = sharded_path(&self.base, INDEXES_KIND, &root);
                let bytes = self
                    .object_store
                    .get(&path)
                    .await
                    .map_err(io::Error::other)?
                    .bytes()
                    .await
                    .map_err(io::Error::other)?;
                if Digest::from(blake3::hash(&bytes)) != root {
                    return Err(io::Error::other("catalog shard-map identity mismatch"));
                }
                let map = decode_shard_map(&bytes)?;
                if map.shard_bits != shard_bits {
                    return Err(io::Error::other("catalog shard-map width mismatch"));
                }
                retained.extend(
                    map.chunks
                        .iter()
                        .chain(&map.manifests)
                        .chain(&map.packs)
                        .map(|reference| reference.digest),
                );
                Ok(())
            }
        }
    }

    pub(super) async fn delete_catalog_batch(
        &self,
        paths: Vec<Path>,
        mark: Option<&CatalogPinMark>,
    ) -> io::Result<()> {
        let local = self.local_durability.clone();
        let objects = self.object_store.clone();
        let mark = mark.cloned();
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::metadata::spawn_lease_task(async move {
            let result = async {
                let token = if let Some(mark) = &mark {
                    mark.claim(&paths).await?
                } else {
                    None
                };
                if let Some(local) = local {
                    if paths.len() == 1 {
                        local.delete(&paths[0]).await?;
                    } else {
                        local.delete_many(paths).await?;
                    }
                } else {
                    let locations =
                        futures::stream::iter(paths.into_iter().map(Ok::<_, object_store::Error>))
                            .boxed();
                    let mut deletes = objects.delete_stream(locations);
                    while let Some(result) = deletes.next().await {
                        match result {
                            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                            Err(error) => return Err(io::Error::other(error)),
                        }
                    }
                }
                if let (Some(mark), Some(token)) = (&mark, token) {
                    mark.store
                        .finish_deletions(&token)
                        .await
                        .map_err(io::Error::other)?;
                }
                Ok(())
            }
            .await;
            drop(send.send(result));
            Ok(())
        });
        receive.await.map_err(io::Error::other)?
    }
}
