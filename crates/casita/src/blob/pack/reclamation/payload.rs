//! Retire payload representations after publication and reclaim unreferenced paths.

use super::*;

/// Consume the captured queue once; only the current batch is copied for I/O.
/// Failed or cancelled cleanup restores both that batch and the unvisited tail.
struct RetirementCleanup<'a> {
    ready: &'a StdMutex<HashSet<Path>>,
    paths: std::collections::hash_set::IntoIter<Path>,
    pending: Vec<Path>,
}

impl<'a> RetirementCleanup<'a> {
    fn capture(ready: &'a StdMutex<HashSet<Path>>) -> Self {
        let paths = std::mem::take(&mut *ready.lock().unwrap()).into_iter();
        Self {
            ready,
            paths,
            pending: Vec::new(),
        }
    }

    fn next_batch(&mut self) -> bool {
        debug_assert!(self.pending.is_empty());
        self.pending
            .extend(self.paths.by_ref().take(PAYLOAD_DELETE_BATCH));
        !self.pending.is_empty()
    }

    fn finish_batch(&mut self, retained: Vec<Path>) {
        if !retained.is_empty() {
            self.ready.lock().unwrap().extend(retained);
        }
        self.pending.clear();
    }
}

impl Drop for RetirementCleanup<'_> {
    fn drop(&mut self) {
        self.ready
            .lock()
            .unwrap()
            .extend(self.pending.drain(..).chain(self.paths.by_ref()));
    }
}

impl PackedChunks {
    pub(crate) async fn finish_collection(&self, force_reclaim: bool) -> io::Result<()> {
        self.finish_collection_inner(force_reclaim, None).await
    }

    pub(crate) async fn finish_collection_pinned(
        &self,
        force_reclaim: bool,
        store: Arc<dyn crate::metadata::PinStore>,
        owned_claims: BTreeSet<crate::metadata::PinToken>,
    ) -> io::Result<()> {
        let mark = self.payload_pin_mark(store, owned_claims).await?;
        self.finish_collection_inner(force_reclaim, Some(&mark))
            .await
    }

    pub(in crate::blob::pack) async fn payload_pin_mark(
        &self,
        store: Arc<dyn crate::metadata::PinStore>,
        owned_claims: BTreeSet<crate::metadata::PinToken>,
    ) -> io::Result<PayloadPinMark> {
        let ledger = CatalogPinMark::capture(store, owned_claims).await?;
        let inventory = &ledger.inventory;
        if inventory.collector.is_none() {
            return Err(io::Error::other(
                "deferred payload cleanup requires collector ownership",
            ));
        }
        let mut retained = HashSet::new();
        for pin in inventory.pins.values() {
            for resource in &pin.resources {
                match resource {
                    crate::metadata::PinResource::StorageObject(path) => {
                        retained.insert(Path::from(path.as_str()));
                    }
                    crate::metadata::PinResource::Blob(blob) => {
                        self.mark_manifest_paths(*blob, &mut retained);
                    }
                    crate::metadata::PinResource::Chunk(chunk) => {
                        retained.insert(sharded_path(&self.base, "bao", chunk.as_digest()));
                    }
                    _ => {}
                }
            }
        }
        let mut shards = PayloadShardMarks::default();
        for catalog in ledger.catalogs() {
            self.mark_catalog_payloads(catalog, &mut retained, &mut shards)
                .await?;
        }
        Ok(PayloadPinMark { ledger, retained })
    }

    /// Emergency deletion may happen now. Otherwise return a candidate to
    /// record atomically with the catalog mutation; this never queues it alone.
    pub(in crate::blob::pack) async fn retire_collected_path(
        &self,
        path: Path,
        retirement: PayloadRetirement<'_>,
    ) -> io::Result<Option<Path>> {
        match retirement {
            PayloadRetirement::Standalone
                if self.local_durability.is_some() || !self.uses_state_catalog() =>
            {
                delete_object(&self.object_store, &path).await?;
                Ok(None)
            }
            PayloadRetirement::Emergency(mark) if self.local_durability.is_some() => {
                Ok((!self.delete_retired_payload(&path, Some(mark)).await?).then_some(path))
            }
            _ => Ok(Some(path)),
        }
    }

    pub(crate) async fn retire_manifests_pinned(
        &self,
        blobs: &[BlobId],
        store: Arc<dyn crate::metadata::PinStore>,
        owned_claims: BTreeSet<crate::metadata::PinToken>,
        before_prune: bool,
    ) -> io::Result<()> {
        let mark = if before_prune {
            Some(self.payload_pin_mark(store, owned_claims).await?)
        } else {
            None
        };
        let retirement = mark
            .as_ref()
            .map_or(PayloadRetirement::Deferred, PayloadRetirement::Emergency);
        self.retire_manifests(blobs, retirement).await
    }

    pub(crate) async fn retire_manifest(&self, blob: BlobId) -> io::Result<()> {
        self.retire_manifests(&[blob], PayloadRetirement::Standalone)
            .await
    }

    async fn retire_manifests(
        &self,
        blobs: &[BlobId],
        retirement: PayloadRetirement<'_>,
    ) -> io::Result<()> {
        if self.uses_state_catalog() {
            self.remove_sidecars(blobs.iter().copied())?;
        }
        for blob in blobs {
            let mut paths = HashSet::new();
            for kind in ["blobs", "bao"] {
                paths.extend(
                    self.retire_collected_path(
                        sharded_path(&self.base, kind, blob.as_digest()),
                        retirement,
                    )
                    .await?,
                );
            }
            self.unregister_manifest_retiring(*blob, paths);
        }
        Ok(())
    }

    fn mark_manifest_paths(&self, blob: BlobId, retained: &mut HashSet<Path>) {
        for kind in ["blobs", "bao"] {
            retained.insert(sharded_path(&self.base, kind, blob.as_digest()));
        }
    }

    fn mark_index_payloads(&self, index: &Index, retained: &mut HashSet<Path>) {
        for (pack, entries) in &index.packs {
            retained.insert(pack_path(&self.base, pack));
            for entry in entries {
                retained.insert(sharded_path(&self.base, "bao", entry.digest.as_digest()));
            }
        }
        for blob in index.manifests.iter() {
            self.mark_manifest_paths(*blob, retained);
        }
    }

    pub(in crate::blob::pack) async fn mark_catalog_payloads(
        &self,
        catalog: &[u8],
        retained: &mut HashSet<Path>,
        shards: &mut PayloadShardMarks,
    ) -> io::Result<()> {
        let loaded = self
            .decode_v1_index_catalog(
                catalog,
                UpdateVersion {
                    e_tag: None,
                    version: None,
                },
            )
            .await?;
        let index = loaded
            .index
            .ok_or_else(|| io::Error::other("invalid pinned payload catalog"))?;
        self.mark_sidecars(
            loaded.witness.root.as_ref().and_then(|root| root.sidecars),
            retained,
        )
        .await?;
        self.mark_index_payloads(&index, retained);
        // Retain base and run representations conservatively: a historical
        // catalog may still resolve them even after the current catalog has
        // compacted the corresponding chunks into a replacement pack.
        if let Some(base) = loaded.lazy.base {
            for reference in &base.map.packs {
                if shards.packs.contains(reference) {
                    continue;
                }
                let bytes = self.load_catalog_shard(*reference).await?;
                if bytes.len() as u64 != reference.encoded_bytes {
                    return Err(io::Error::other("catalog shard identity mismatch"));
                }
                let index = decode_pack_shard(&bytes, reference.prefix, reference.entries)?;
                self.mark_index_payloads(&index, retained);
                shards.packs.insert(*reference);
            }
            for reference in &base.map.manifests {
                if shards.manifests.contains(reference) {
                    continue;
                }
                let bytes = self.load_catalog_shard(*reference).await?;
                if bytes.len() as u64 != reference.encoded_bytes {
                    return Err(io::Error::other("catalog shard identity mismatch"));
                }
                for blob in list_manifest_shard(&bytes, reference.prefix)? {
                    self.mark_manifest_paths(blob, retained);
                }
                shards.manifests.insert(*reference);
            }
        }
        for reference in loaded.lazy.run_refs.values() {
            let run = self.load_catalog_run(reference.clone()).await?;
            self.mark_index_payloads(&decode_index_delta(&run.delta)?.patch, retained);
        }
        Ok(())
    }

    async fn delete_retired_payload(
        &self,
        path: &Path,
        mark: Option<&PayloadPinMark>,
    ) -> io::Result<bool> {
        if let Some(mark) = mark {
            if mark.retained.contains(path) {
                return Ok(false);
            }
            self.delete_catalog_batch(vec![path.clone()], Some(&mark.ledger))
                .await?;
        } else {
            delete_object(&self.object_store, path).await?;
        }
        Ok(true)
    }

    pub(in crate::blob::pack) async fn finish_collection_inner(
        &self,
        force_reclaim: bool,
        mark: Option<&PayloadPinMark>,
    ) -> io::Result<()> {
        if (self.index_dirty.load(Ordering::Acquire)
            || self.catalog_prepared.load(Ordering::Acquire))
            && mark.is_none_or(|mark| mark.ledger.inventory.logical_prune.is_some())
        {
            return Err(io::Error::other(
                "cannot delete retired representations before catalog publication",
            ));
        }
        match self.reclaim_payloads(force_reclaim, mark).await {
            Err(error)
                if error
                    .get_ref()
                    .is_some_and(|error| error.is::<CatalogPinsChanged>()) =>
            {
                // Earlier batches have settled. Keep the remaining paths for
                // a fresh mark next pass, allowing this collector to finish
                // and release retired pin history in the meantime.
                tracing::debug!("payload cleanup deferred after catalog pins changed");
                Ok(())
            }
            result => result,
        }
    }

    pub(in crate::blob::pack) async fn reclaim_payloads(
        &self,
        force_reclaim: bool,
        mark: Option<&PayloadPinMark>,
    ) -> io::Result<()> {
        let mut retired = RetirementCleanup::capture(&self.published_retirements);
        // Check authoritative membership, not the mutable overlay of a newer
        // writer. A content-addressed path may have become referenced again.
        let catalog = if retired.paths.len() == 0 {
            None
        } else {
            let root = self.index_catalog.lock().unwrap().root.clone();
            match root {
                Some(root) => {
                    let bytes = encode_delta_catalog(&root)?;
                    let view = PackedChunks::open_with_initial_catalog(
                        self.object_store.clone(),
                        self.base.clone(),
                        u64::MAX,
                        0,
                        Some(&bytes),
                        None,
                    )
                    .await?;
                    view.ensure_catalog_runs_loaded().await?;
                    Some(view)
                }
                None => None,
            }
        };
        let mut tombstones = None;
        // Use the same bounded, cancellation-safe deletion path as catalog
        // cleanup. One claim and durable directory sync group covers a batch;
        // repeating those steps for every retired file dominates small GCs.
        while retired.next_batch() {
            let mut deletes = Vec::new();
            let mut retained = Vec::new();
            for path in &retired.pending {
                if let Some(catalog) = &catalog
                    && catalog
                        .catalog_references_retirement(path, &mut tombstones)
                        .await?
                {
                    // A later committed catalog owns this path again. A future
                    // removal will publish its own retirement candidate.
                } else if mark.is_some_and(|mark| mark.retained.contains(path)) {
                    retained.push(path.clone());
                } else {
                    deletes.push(path.clone());
                }
            }
            if !deletes.is_empty() {
                self.delete_catalog_batch(deletes, mark.map(|mark| &mark.ledger))
                    .await?;
            }
            retired.finish_batch(retained);
        }
        drop(retired);
        // Orphan discovery still reads the mutable index. Unlike published
        // retirement batches, it must wait for pending publication to settle.
        if self.index_dirty.load(Ordering::Acquire) || self.catalog_prepared.load(Ordering::Acquire)
        {
            return Ok(());
        }
        if force_reclaim && self.uses_state_catalog() {
            self.reclaim_retired_packs(mark).await?;
        }
        if self.uses_state_catalog() && (force_reclaim || self.local_durability.is_some()) {
            self.reclaim_unpublished_payloads(mark).await?;
            self.reclaim_sidecars(mark).await?;
        }
        Ok(())
    }

    pub(in crate::blob::pack) async fn catalog_references_retirement(
        &self,
        path: &Path,
        tombstones: &mut Option<HashSet<Digest>>,
    ) -> io::Result<bool> {
        let relative = path
            .as_ref()
            .strip_prefix(self.base.as_ref())
            .unwrap_or(path.as_ref());
        let kind = relative
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("");
        let digest = digest_from_location(path)?;
        match kind {
            PACKS_KIND => self.catalog_contains_pack(PackId::new(digest)).await,
            "blobs" => self.catalog_contains_manifest(BlobId::new(digest)).await,
            "bao" => Ok(self.catalog_contains_manifest(BlobId::new(digest)).await?
                || self.location(&ChunkId::new(digest)).await?.is_some()),
            TOMBSTONES_KIND => {
                if tombstones.is_none() {
                    let (mut records, lazy) = self
                        .materialized_catalog(|index, lazy| {
                            let records: HashSet<_> = index
                                .tombstone_records
                                .values()
                                .flatten()
                                .copied()
                                .collect();
                            (records, lazy.clone())
                        })
                        .await?;
                    #[cfg(test)]
                    self.pause_catalog_read().await;
                    if let Some(base) = lazy.base {
                        for reference in &base.map.packs {
                            let bytes = self.load_catalog_shard(*reference).await?;
                            let index =
                                decode_pack_shard(&bytes, reference.prefix, reference.entries)?;
                            for (pack, references) in index.tombstone_records {
                                if !lazy.changed_packs.contains(&pack) {
                                    records.extend(references);
                                }
                            }
                        }
                    }
                    *tombstones = Some(records);
                }
                Ok(tombstones.as_ref().unwrap().contains(&digest))
            }
            _ => Err(io::Error::other("unknown retired payload kind")),
        }
    }

    /// Exclusive collection also removes uploads abandoned before any catalog
    /// commit. Never import those objects into the authoritative read catalog.
    pub(in crate::blob::pack) async fn reclaim_unpublished_payloads(
        &self,
        mark: Option<&PayloadPinMark>,
    ) -> io::Result<()> {
        self.ensure_catalog_runs_loaded().await?;
        let mut deletes = Vec::new();
        for kind in [PACKS_KIND, "blobs", "bao"] {
            let prefix = kind_prefix(&self.base, kind);
            self.read_counters
                .list_requests
                .fetch_add(1, Ordering::Relaxed);
            let mut objects = self.object_store.list(Some(&prefix));
            while let Some(object) = objects.try_next().await.map_err(io::Error::other)? {
                let Ok(digest) = digest_from_location(&object.location) else {
                    continue;
                };
                let retained = if kind == PACKS_KIND {
                    self.catalog_contains_pack(PackId::new(digest)).await?
                } else {
                    self.catalog_contains_manifest(BlobId::new(digest)).await?
                        || (kind == "bao" && self.location(&ChunkId::new(digest)).await?.is_some())
                };
                if !retained && mark.is_none_or(|mark| !mark.retained.contains(&object.location)) {
                    deletes.push(object.location);
                    if deletes.len() == PAYLOAD_DELETE_BATCH {
                        self.delete_catalog_batch(
                            std::mem::take(&mut deletes),
                            mark.map(|mark| &mark.ledger),
                        )
                        .await?;
                    }
                }
            }
        }
        if !deletes.is_empty() {
            self.delete_catalog_batch(deletes, mark.map(|mark| &mark.ledger))
                .await?;
        }
        Ok(())
    }

    pub(in crate::blob::pack) async fn catalog_contains_manifest(
        &self,
        digest: BlobId,
    ) -> io::Result<bool> {
        let lazy = self
            .materialized_catalog(|index, lazy| {
                (!index.manifests.contains(&digest)).then(|| lazy.clone())
            })
            .await?;
        let Some(lazy) = lazy else {
            return Ok(true);
        };
        #[cfg(test)]
        self.pause_catalog_read().await;
        if lazy.removed_manifests.contains(&digest) {
            return Ok(false);
        }
        let Some(base) = lazy.base else {
            return Ok(false);
        };
        let prefix = digest_prefix(digest.as_digest(), base.map.shard_bits)?;
        let Ok(at) = base
            .map
            .manifests
            .binary_search_by_key(&prefix, |shard| shard.prefix)
        else {
            return Ok(false);
        };
        let bytes = self.load_catalog_shard(base.map.manifests[at]).await?;
        manifest_shard_contains(&bytes, prefix, &digest)
    }

    /// Replay durable replacement records after a collector died between its
    /// catalog commit and deletion. Exact current catalog membership, not the
    /// existence of a replacement marker, determines whether deletion is safe.
    async fn reclaim_retired_packs(&self, mark: Option<&PayloadPinMark>) -> io::Result<()> {
        self.ensure_catalog_runs_loaded().await?;
        let mut deletes = Vec::new();
        let prefix = kind_prefix(&self.base, REPLACEMENTS_KIND);
        self.read_counters
            .list_requests
            .fetch_add(1, Ordering::Relaxed);
        let mut markers = self.object_store.list(Some(&prefix));
        while let Some(marker) = markers.try_next().await.map_err(io::Error::other)? {
            let expected = digest_from_location(&marker.location)?;
            let maximum = (8 + DIGEST_LEN * 2 + 1) as u64;
            if marker.size > maximum {
                return Err(io::Error::other("oversized pack replacement record"));
            }
            let bytes = self
                .object_store
                .get_range(&marker.location, 0..marker.size)
                .await
                .map_err(io::Error::other)?;
            if Digest::from(blake3::hash(&bytes)) != expected {
                return Err(io::Error::other("pack replacement identity mismatch"));
            }
            let (old, _) = decode_replacement(&bytes)?;
            if !self.catalog_contains_pack(old).await? {
                self.read_counters
                    .gc_pack_delete_requests
                    .fetch_add(1, Ordering::Relaxed);
                let path = pack_path(&self.base, &old);
                if mark.is_none_or(|mark| !mark.retained.contains(&path)) {
                    deletes.push(path);
                    if deletes.len() == PAYLOAD_DELETE_BATCH {
                        self.delete_catalog_batch(
                            std::mem::take(&mut deletes),
                            mark.map(|mark| &mark.ledger),
                        )
                        .await?;
                    }
                }
            }
        }
        if !deletes.is_empty() {
            self.delete_catalog_batch(deletes, mark.map(|mark| &mark.ledger))
                .await?;
        }
        Ok(())
    }

    pub(in crate::blob::pack) async fn catalog_contains_pack(
        &self,
        pack: PackId,
    ) -> io::Result<bool> {
        let lazy = self
            .materialized_catalog(|index, lazy| {
                (!index.packs.contains_key(&pack)).then(|| lazy.clone())
            })
            .await?;
        let Some(lazy) = lazy else {
            return Ok(true);
        };
        #[cfg(test)]
        self.pause_catalog_read().await;
        if lazy.changed_packs.contains(&pack) {
            return Ok(false);
        }
        let Some(base) = lazy.base else {
            return Ok(false);
        };
        let prefix = digest_prefix(pack.as_digest(), base.map.shard_bits)?;
        let Ok(at) = base
            .map
            .packs
            .binary_search_by_key(&prefix, |shard| shard.prefix)
        else {
            return Ok(false);
        };
        let reference = base.map.packs[at];
        let bytes = self.load_catalog_shard(reference).await?;
        Ok(decode_pack_shard(&bytes, prefix, reference.entries)?
            .packs
            .contains_key(&pack))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_queue_restores_pending_and_unvisited_paths_without_replaying_finished_batches() {
        let original: HashSet<_> = (0..2501)
            .map(|n| Path::from(format!("retired/{n}")))
            .collect();
        let ready = StdMutex::new(original.clone());
        let mut cleanup = RetirementCleanup::capture(&ready);
        assert!(cleanup.next_batch());
        assert_eq!(cleanup.pending.len(), 1000);
        let held = cleanup.pending[0].clone();
        let removed: HashSet<_> = cleanup.pending.iter().skip(1).cloned().collect();
        cleanup.finish_batch(vec![held.clone()]);
        let concurrent = Path::from("new/retirement");
        ready.lock().unwrap().insert(concurrent.clone());
        assert!(cleanup.next_batch());
        assert_eq!(cleanup.pending.len(), 1000);
        assert_eq!(cleanup.paths.len(), 501);
        drop(cleanup); // Cancellation/error during the second batch.
        let mut expected: HashSet<_> = original.difference(&removed).cloned().collect();
        expected.insert(concurrent);
        assert_eq!(*ready.lock().unwrap(), expected);
        assert!(ready.lock().unwrap().contains(&held));
    }
}
