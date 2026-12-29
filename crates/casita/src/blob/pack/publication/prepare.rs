//! Prepare and resolve catalogs committed alongside repository metadata.

use super::*;
use crate::blob::{CatalogMaintenance, CatalogOutcome, PreparedCatalog};

/// The index, overlay and mutation delta must all describe the same instant.
struct CapturedCatalog<'a> {
    previous: IndexCatalogWitness,
    candidate: Index,
    lazy: LazyCatalogOverlay,
    delta: Option<Bytes>,
    rebase: PreparedRebase,
    preparation: CatalogPreparation<'a>,
}

impl PackedChunks {
    /// Prepare an owned durable candidate. Its completion owns both the exact
    /// changes captured here and the staging leases active at preparation.
    pub(crate) async fn prepare_catalog(self: &Arc<Self>) -> io::Result<PreparedCatalog> {
        let pins = self.pins.capture();
        let prepared = match self.prepare_catalog_parts().await? {
            None => PreparedCatalog::unchanged(),
            Some((state, catalog)) => {
                let packed = self.clone();
                let parent = state.parent;
                let mut prepared = PreparedCatalog::new(Some(catalog), move |outcome| {
                    packed
                        .resolve_prepared_catalog(state, outcome)
                        .map_err(Into::into)
                });
                prepared.parent = parent;
                prepared
            }
        };
        Ok(prepared.with_protection(pins))
    }

    // Legacy test adapter for fixtures that explicitly exercise intermediate
    // preparation state. Production candidates own this state in their handle.
    #[cfg(test)]
    pub(crate) async fn prepare_state_catalog(self: &Arc<Self>) -> io::Result<Option<Vec<u8>>> {
        let Some((prepared, catalog)) = self.prepare_catalog_parts().await? else {
            return Ok(None);
        };
        *self.prepared_index_catalog.lock().unwrap() = Some(prepared);
        Ok(Some(catalog))
    }

    #[cfg(test)]
    pub(crate) fn finish_state_catalog(
        self: &Arc<Self>,
        outcome: CatalogOutcome,
    ) -> io::Result<()> {
        let Some(prepared) = self.prepared_index_catalog.lock().unwrap().take() else {
            return Ok(());
        };
        self.resolve_prepared_catalog(prepared, outcome)
    }

    fn resolve_prepared_catalog(
        self: &Arc<Self>,
        prepared: PreparedIndexCatalog,
        outcome: CatalogOutcome,
    ) -> io::Result<()> {
        let mut transition = self.catalog_transition.lock().unwrap();
        let install_state = transition
            .take()
            .map_or(PreparedCatalogInstallState::Eligible, |replay| {
                replay.install_state
            });
        let result = self.finish_prepared_catalog(prepared, outcome, install_state);
        self.catalog_prepared.store(false, Ordering::Release);
        result
    }

    #[tracing::instrument(name = "blob.pack_index.prepare", level = "debug", skip_all)]
    async fn prepare_catalog_parts(
        self: &Arc<Self>,
    ) -> io::Result<Option<(PreparedIndexCatalog, Vec<u8>)>> {
        let mut writer = self.staging.writer().await;
        #[cfg(test)]
        let timer = crate::repository::time_payload_phase("pack_flush");
        self.flush_locked(&mut writer).await?;
        #[cfg(test)]
        drop(timer);
        let _checkpoint = self.checkpoint_lock.lock().await;
        if self.catalog_prepared.load(Ordering::Acquire) {
            return Err(io::Error::other(
                "a pack catalog state commit is already prepared",
            ));
        }
        let retry = {
            let mut background = self.background_catalog_rebase.lock().unwrap();
            match &mut background.job {
                Some(job) => {
                    match std::mem::replace(&mut job.phase, CatalogBackgroundRebasePhase::Building)
                    {
                        CatalogBackgroundRebasePhase::Failed(snapshot) => Some(*snapshot),
                        phase => {
                            job.phase = phase;
                            None
                        }
                    }
                }
                None => None,
            }
        };
        let retry_started = retry.is_some();
        if let Some(retry) = retry {
            self.queue_catalog_rebase(retry);
        }
        let dirty = self.index_dirty.swap(false, Ordering::AcqRel);
        if !dirty {
            return Ok(None);
        }
        if retry_started
            && self.pending_catalog.lock().unwrap().is_empty()
            && !self.has_pending_sidecars()
        {
            return Ok(None);
        }
        let CapturedCatalog {
            previous,
            candidate,
            lazy,
            delta,
            mut rebase,
            preparation,
        } = loop {
            match self.capture_catalog() {
                Ok(Some(captured)) => break captured,
                Ok(None) => {
                    // Materialization replays all pending changes, including
                    // those made while it waits for immutable runs.
                    self.index_dirty.store(true, Ordering::Release);
                    self.ensure_catalog_runs_loaded().await?;
                }
                Err(error) => {
                    self.index_dirty.store(true, Ordering::Release);
                    return Err(error);
                }
            }
        };
        #[cfg(test)]
        {
            let hook = self.catalog_prepare_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                let _ = hook.reached.send(());
                let _ = hook.resume.await;
            }
        }
        #[cfg(test)]
        let build_started = Instant::now();
        #[cfg(test)]
        let timer = crate::repository::time_payload_phase("catalog_build");
        let built = match &mut rebase {
            PreparedRebase::Install(install) => {
                match self
                    .build_background_rebase_catalog(
                        &candidate,
                        &install.mutations,
                        &previous,
                        &install.base,
                    )
                    .await
                {
                    Ok((witness, catalog, installed)) => {
                        install.base = installed;
                        Ok((witness, catalog))
                    }
                    Err(error) => Err(error),
                }
            }
            PreparedRebase::None | PreparedRebase::Start(_) => {
                self.build_index_catalog(
                    &candidate,
                    delta.as_deref(),
                    false,
                    self.local_durability.is_some(),
                    &previous,
                    &lazy,
                )
                .await
            }
        };
        #[cfg(test)]
        self.record_index_build(build_started);
        #[cfg(test)]
        drop(timer);
        let (mut witness, _) = built.map_err(io::Error::other)?;
        #[cfg(test)]
        let timer = crate::repository::time_payload_phase("sidecar_prepare");
        let sidecars = self
            .prepare_sidecars(previous.root.as_ref().and_then(|root| root.sidecars))
            .await?;
        #[cfg(test)]
        drop(timer);
        let root = witness
            .root
            .as_mut()
            .ok_or_else(|| io::Error::other("missing prepared catalog root"))?;
        root.sidecars = sidecars.root;
        let catalog = encode_delta_catalog(root)?;
        witness.pointer_digest = Some(blake3::hash(&catalog).into());
        if let PreparedRebase::Start(start) = &mut rebase
            && let Some(root) = &witness.root
            && matches!(root.base, CatalogBase::Sharded { .. })
        {
            start.root = Some(root.clone());
            start.base = witness.prepared_map.clone().or_else(|| lazy.base.clone());
        }
        let catalog = if self.local_durability.is_some() {
            let descriptor = self.publish_external_root(&catalog, sidecars.nodes).await?;
            witness.external = external::ExternalCatalog::decode(&descriptor)?;
            Bytes::from(descriptor)
        } else {
            self.write_sidecar_indexes(sidecars.nodes).await?;
            catalog
        };
        witness.version = None;
        let prepared = PreparedIndexCatalog {
            parent: previous
                .external
                .map(|r| Digest::from(blake3::hash(&r.encode())))
                .or(previous.pointer_digest),
            sidecars: sidecars.captured,
            changes: preparation.into_changes(),
            witness,
            rebase,
        };
        self.catalog_prepared.store(true, Ordering::Release);
        Ok(Some((prepared, catalog.to_vec())))
    }

    /// Return None when the lazy view must first load its immutable runs.
    /// Lock the transition, index, pending changes and background job in that
    /// order. Only detach changes once capture can no longer fail.
    fn capture_catalog(&self) -> io::Result<Option<CapturedCatalog<'_>>> {
        let previous = self.index_catalog.lock().unwrap().clone();
        let mut transition = self.catalog_transition.lock().unwrap();
        let index = self.index.read().unwrap();
        let mut pending = self.pending_catalog.lock().unwrap();
        let lazy = self.lazy_catalog.read().unwrap().clone();
        let candidate = self.publication_snapshot(&index);
        let delta = if pending.is_empty() {
            None
        } else {
            Some(encode_index_mutations(&candidate, &pending)?)
        };

        let mut background = self.background_catalog_rebase.lock().unwrap();
        let ready = background.job.as_ref().and_then(|job| match &job.phase {
            CatalogBackgroundRebasePhase::Ready(base) => Some((job, base)),
            _ => None,
        });
        let rebase_due = background.job.is_none()
            && previous
                .root
                .as_ref()
                .zip(delta.as_deref())
                .is_some_and(|(root, delta)| self.catalog_rebase_due(root, delta));
        let local = self.local_durability.is_some();
        let sharded = previous
            .root
            .as_ref()
            .is_some_and(|root| matches!(root.base, CatalogBase::Sharded { .. }));
        if !lazy.run_refs.is_empty()
            && ready.is_none()
            && (delta.is_none() || previous.root.is_none() || (rebase_due && (local || !sharded)))
        {
            return Ok(None);
        }

        // Local rebases stay under the filesystem lease. Remote sharded
        // rebases can stream the exact committed root in the background.
        let rebase = if let Some((job, base)) = ready {
            PreparedRebase::Install(Box::new(PreparedCatalogRebaseInstall {
                id: job.id,
                base: base.clone(),
                candidate: candidate.clone(),
                mutations: job.followups.clone(),
            }))
        } else if !local && rebase_due {
            background.next_id = background.next_id.wrapping_add(1).max(1);
            let id = background.next_id;
            background.job = Some(CatalogBackgroundRebase {
                id,
                phase: CatalogBackgroundRebasePhase::Armed,
                followups: IndexMutations::default(),
            });
            PreparedRebase::Start(Box::new(CatalogRebaseSnapshot {
                id,
                candidate: candidate.clone(),
                lazy: lazy.clone(),
                root: None,
                base: None,
            }))
        } else {
            PreparedRebase::None
        };
        *transition = Some(PreparedCatalogReplay {
            generation: previous.generation.saturating_add(1),
            delta: delta.clone(),
            install_state: PreparedCatalogInstallState::Eligible,
        });
        let preparation = CatalogPreparation::new(
            self,
            std::mem::take(&mut *pending),
            rebase.armed_id(),
            ReplayCleanup::ClearOnRollback,
        );
        Ok(Some(CapturedCatalog {
            previous,
            candidate,
            lazy,
            delta,
            preparation,
            rebase,
        }))
    }

    fn finish_prepared_catalog(
        self: &Arc<Self>,
        prepared: PreparedIndexCatalog,
        outcome: CatalogOutcome,
        install_state: PreparedCatalogInstallState,
    ) -> io::Result<()> {
        let publication = CatalogPreparation::new(
            self,
            prepared.changes,
            prepared.rebase.armed_id(),
            ReplayCleanup::LeaveUntouched,
        );
        if outcome == CatalogOutcome::Aborted {
            // The same guard restores changes on cancellation and explicit abort.
            return Ok(());
        }
        if !matches!(install_state, PreparedCatalogInstallState::Eligible) {
            // Metadata acknowledged this batch. Never put its changes back
            // into pending, even when a reader observed the commit first.
            self.finish_sidecars(prepared.sidecars);
            publication.publish();
            if let PreparedCatalogInstallState::Successor(synchronized) = install_state {
                let (mut index, mut lazy) = *synchronized;
                let mut current = self.index.write().unwrap();
                let pending = self.pending_catalog.lock().unwrap();
                if !pending.is_empty() {
                    let delta = encode_index_mutations(&current, &pending)?;
                    let decoded = decode_index_delta(&delta)?;
                    lazy.apply(&decoded);
                    apply_decoded_index_delta(&mut index, decoded);
                }
                *current = index;
                *self.lazy_catalog.write().unwrap() = lazy;
            }
            return Ok(());
        }

        let mut witness = prepared.witness;
        let mut rebase = prepared.rebase;
        if let PreparedRebase::Install(install) = &mut rebase {
            self.install_rebased_base_with_overlay(
                install.base.clone(),
                &install.candidate,
                &install.mutations,
            )?;
            let mut background = self.background_catalog_rebase.lock().unwrap();
            if background
                .job
                .as_ref()
                .is_some_and(|job| job.id == install.id)
            {
                background.job = None;
            }
        } else if let Some(base) = witness.prepared_rebase.take() {
            self.install_rebased_base(base)?;
        } else if let Some(base) = witness.prepared_map.take()
            && let Some(current) = &mut self.lazy_catalog.write().unwrap().base
        {
            *current = base;
        }
        if let Some(root) = &witness.root {
            self.refresh_lazy_catalog_root(root)?;
        }
        *self.index_catalog.lock().unwrap() = witness;
        self.finish_sidecars(prepared.sidecars);
        publication.publish();
        if let PreparedRebase::Start(start) = rebase {
            let start_now = {
                let mut background = self.background_catalog_rebase.lock().unwrap();
                if let Some(job) = &mut background.job
                    && job.id == start.id
                    && matches!(job.phase, CatalogBackgroundRebasePhase::Armed)
                {
                    job.phase = CatalogBackgroundRebasePhase::Building;
                    true
                } else {
                    false
                }
            };
            if start_now {
                self.queue_catalog_rebase(*start);
            }
        }
        Ok(())
    }

    /// Make the in-process lazy overlay match a root that has just become
    /// authoritative. Sharded maps own the potentially large routing bytes;
    /// the root retains only authenticated references to them.
    fn refresh_lazy_catalog_root(&self, root: &DeltaCatalog) -> io::Result<()> {
        let mut lazy = self.lazy_catalog.write().unwrap();
        let Some(base) = &lazy.base else {
            lazy.run_refs.clear();
            lazy.root_deltas.clear();
            return Ok(());
        };
        let mut references = root.runs.clone();
        for reference in references.values_mut() {
            let Some(query) = reference.query.as_mut() else {
                continue;
            };
            if query.routing.is_empty() {
                query.routing = base
                    .map
                    .run_routing
                    .get(&reference.digest)
                    .cloned()
                    .ok_or_else(|| {
                        io::Error::other("sharded catalog map is missing run routing")
                    })?;
            }
            decode_catalog_run_routing(query)?;
        }
        lazy.run_refs = references;
        lazy.root_deltas = root.deltas.clone();
        Ok(())
    }

    fn queue_catalog_rebase(&self, start: CatalogRebaseSnapshot) {
        self.background_catalog_rebase.lock().unwrap().pending = Some(start);
    }

    pub(in crate::blob) fn take_catalog_maintenance(
        self: &Arc<Self>,
    ) -> Option<CatalogMaintenance> {
        let start = self
            .background_catalog_rebase
            .lock()
            .unwrap()
            .pending
            .take()?;
        let id = start.id;
        let packed = self.clone();
        let cleanup = self.clone();
        Some(CatalogMaintenance::new(
            async move {
                packed
                    .build_queued_catalog_rebase(start)
                    .await
                    .map_err(Into::into)
            },
            move || {
                let mut background = cleanup.background_catalog_rebase.lock().unwrap();
                if background.job.as_ref().is_some_and(|job| job.id == id) {
                    background.job = None;
                }
            },
        ))
    }

    async fn build_queued_catalog_rebase(&self, start: CatalogRebaseSnapshot) -> io::Result<()> {
        let result = match (&start.root, &start.base) {
            (Some(root), Some(base)) => self.rebase_catalog_shards_streaming(root, base).await,
            _ => {
                self.rebase_catalog_shards(&start.candidate, &start.lazy)
                    .await
            }
        };
        let mut background = self.background_catalog_rebase.lock().unwrap();
        let Some(job) = &mut background.job else {
            return Ok(());
        };
        if job.id != start.id || !matches!(job.phase, CatalogBackgroundRebasePhase::Building) {
            return Ok(());
        }
        match result {
            Ok(base) => job.phase = CatalogBackgroundRebasePhase::Ready(base),
            Err(error) => {
                job.phase = CatalogBackgroundRebasePhase::Failed(Box::new(start));
                self.index_dirty.store(true, Ordering::Release);
                return Err(io::Error::other(format!(
                    "background catalog rebase failed: {error}"
                )));
            }
        }
        self.index_dirty.store(true, Ordering::Release);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_catalog_rebase_run_bytes_for_test(&self, bytes: u64) {
        assert!(bytes > 0, "catalog rebase threshold must be non-zero");
        self.catalog_rebase_run_bytes
            .store(bytes, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(in crate::blob) async fn wait_for_background_catalog_rebase(&self) -> io::Result<()> {
        let pending = self
            .background_catalog_rebase
            .lock()
            .unwrap()
            .pending
            .take();
        if let Some(start) = pending {
            self.build_queued_catalog_rebase(start).await?;
        }
        let completed = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let status = {
                    let background = self.background_catalog_rebase.lock().unwrap();
                    background.job.as_ref().map(|job| match &job.phase {
                        CatalogBackgroundRebasePhase::Ready(_) => Ok(true),
                        CatalogBackgroundRebasePhase::Failed(_) => {
                            Err(io::Error::other("background catalog rebase failed"))
                        }
                        CatalogBackgroundRebasePhase::Armed
                        | CatalogBackgroundRebasePhase::Building => Ok(false),
                    })
                };
                match status {
                    Some(Ok(true)) => return Ok(()),
                    Some(Err(error)) => return Err(error),
                    Some(Ok(false)) => {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                    None => return Err(io::Error::other("no background catalog rebase")),
                }
            }
        })
        .await;
        completed.unwrap_or_else(|_| {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "background catalog rebase did not finish within 30 seconds",
            ))
        })
    }
}
