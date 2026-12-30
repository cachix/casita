//! Plan a logical publication once. Recheck its conditions on each attempt
//! while the session protects the verified graph.

use super::*;
use crate::metadata::PinResource;

/// Keep the original staging order for bottom-up verification and the overlay
/// for looking up a record by key. Identical records share an overlay entry.
pub(super) struct PublicationPlan<'hold> {
    staged: Vec<StagedObject<'hold>>,
    overlay: BTreeMap<ObjectKey, ObjectRecord>,
    expectations: BTreeMap<RootName, Option<ObjectKey>>,
    exact_revision: Option<crate::RepositoryRevision>,
    root_changes: Vec<RootChange>,
    closures: ClosurePublication,
    metadata: Option<MetadataMutation>,
}

impl<'hold> PublicationPlan<'hold> {
    pub(super) fn new<PS, SS>(
        repository: &Repository<PS, SS>,
        staged: Vec<StagedObject<'hold>>,
        expectations: Vec<RootExpectation>,
        root_changes: Vec<RootChange>,
        exact_revision: Option<crate::RepositoryRevision>,
        closures: ClosurePublication,
        metadata: Option<MetadataMutation>,
    ) -> Result<Self, RepositoryError> {
        let limits = &repository.limits;
        if staged.len() > limits.max_batch_objects {
            return Err(RepositoryError::LimitExceeded(format!(
                "mutation has {} objects, limit is {}",
                staged.len(),
                limits.max_batch_objects
            )));
        }
        if closures.requested.len() > limits.max_batch_objects {
            return Err(RepositoryError::LimitExceeded(format!(
                "mutation checks {} closures, limit is {}",
                closures.requested.len(),
                limits.max_batch_objects
            )));
        }
        if closures.proven.len() > limits.max_batch_objects {
            return Err(RepositoryError::LimitExceeded(format!(
                "mutation witnesses {} proven closures, limit is {}",
                closures.proven.len(),
                limits.max_batch_objects
            )));
        }
        if root_changes.len() > limits.max_root_changes {
            return Err(RepositoryError::LimitExceeded(format!(
                "mutation has {} root changes, limit is {}",
                root_changes.len(),
                limits.max_root_changes
            )));
        }
        if expectations.len() > limits.max_root_changes {
            return Err(RepositoryError::LimitExceeded(format!(
                "mutation has {} root expectations, limit is {}",
                expectations.len(),
                limits.max_root_changes
            )));
        }

        let mut by_name = BTreeMap::new();
        for RootExpectation { name, target } in expectations {
            if by_name.insert(name.clone(), target).is_some() {
                return Err(RepositoryError::InvalidInput(format!(
                    "mutation has duplicate root expectation for {name}"
                )));
            }
        }
        let mut overlay = BTreeMap::new();
        for object in &staged {
            let record = object.record();
            if !Arc::ptr_eq(&object.repository, &repository.staging_identity) {
                return Err(RepositoryError::ForeignStagedObject(record.key().clone()));
            }
            match overlay.get(record.key()) {
                Some(existing) if existing == record => {}
                Some(_) => {
                    return Err(RepositoryError::StagedConflict(record.key().clone()));
                }
                None => {
                    overlay.insert(record.key().clone(), record.clone());
                }
            }
        }
        Ok(Self {
            staged,
            overlay,
            expectations: by_name,
            exact_revision,
            root_changes,
            closures,
            metadata,
        })
    }

    /// The session already holds the closures it proved in earlier batches.
    pub(super) fn inputs(&self, retained: &RetainedClosures) -> BTreeSet<PinResource> {
        let mut inputs = BTreeSet::new();
        for record in self.overlay.values() {
            inputs.insert(PinResource::Object(record.key().clone()));
            inputs.extend(record.links().iter().cloned().map(PinResource::Object));
        }
        for change in &self.root_changes {
            if let RootChange::Set { target, .. } = change {
                inputs.insert(PinResource::Object(target.clone()));
            }
        }
        // Do not extend an explicit, one-publication hold to the lifetime
        // of the staging pin. Staged records and explicitly requested
        // closure witnesses keep their usual staging protection.
        for key in retained.keys() {
            if !self.overlay.contains_key(key) {
                inputs.remove(&PinResource::Object(key.clone()));
            }
        }
        inputs.extend(
            self.closures
                .requested
                .iter()
                .cloned()
                .map(PinResource::Object),
        );
        inputs
    }

    /// Recheck in canonical name order, even when reusing closure proofs.
    pub(super) async fn check(
        &self,
        snapshot: &dyn MetadataSnapshot,
    ) -> Result<Option<ConditionalPublishResult>, RepositoryError> {
        if let Some(expected) = self.exact_revision
            && snapshot.revision() != expected
        {
            return Err(MetadataError::StaleRevision {
                expected,
                actual: snapshot.revision(),
            }
            .into());
        }
        for (name, expected) in &self.expectations {
            let actual = closure_phase!("root", 1, snapshot.root(name).await?);
            if &actual != expected {
                return Ok(Some(ConditionalPublishResult::RootMismatch {
                    name: name.clone(),
                    expected: expected.clone(),
                    actual,
                }));
            }
        }
        Ok(None)
    }

    /// Only known refusals can be retried. A stale exact revision must go
    /// back to the caller, even if the repository has since advanced again.
    pub(super) fn can_retry(&self, error: &RepositoryError) -> bool {
        match error {
            RepositoryError::Metadata(MetadataError::StaleRevision { .. }) => {
                self.exact_revision.is_none()
            }
            RepositoryError::Metadata(MetadataError::MaintenanceFenced) => true,
            _ => false,
        }
    }

    pub(super) async fn verify<PS: BlobStore, SS>(
        &self,
        repository: &Repository<PS, SS>,
        snapshot: &dyn MetadataSnapshot,
        retained: &RetainedClosures,
    ) -> Result<VerifiedPublication<'_>, RepositoryError> {
        let overlay = &self.overlay;
        let closures = &self.closures;
        let constructed_closures = &closures.constructed;
        let formats = &repository.formats;
        let trust_construction = formats.is_builtin();
        // Proved under this registry's own rules by this session, which has
        // retained them since, so they need no walk.
        let mut newly_verified: Vec<_> = closures.proven.iter().cloned().collect();
        // Every walk is planned first and driven by one await: a debug build
        // reserves frame space per await point, and publication already runs
        // beneath deep import and command futures. `true` witnesses every
        // object the walk verifies; `false` only the target, planned below.
        let mut walks = Vec::new();
        if trust_construction {
            // A blob's record already proves its closure, so a witness
            // per file would only add metadata writes.
            newly_verified.extend(
                constructed_closures
                    .iter()
                    .filter(|key| {
                        !overlay
                            .get(*key)
                            .is_some_and(|record| formats.intrinsically_complete(record))
                    })
                    .cloned(),
            );
        } else {
            // Construction proves the built-in rules, not those a replacement
            // verifier adds under the same namespace. Staging order is
            // bottom-up, so parents stop at their already proven children.
            walks.extend(
                self.staged
                    .iter()
                    .map(|object| object.record().key())
                    .filter(|key| constructed_closures.contains(*key))
                    .map(|key| (key.clone(), true)),
            );
        }
        for change in &self.root_changes {
            if let RootChange::Set { target, .. } = change {
                // Named targets keep a stored witness even where completeness
                // is derived: fast application root changes accept only a
                // persisted one.
                newly_verified.push(target.clone());
                if trust_construction && constructed_closures.contains(target) {
                    // The target record is part of this exact overlay, and the
                    // private caller established its complete closure while
                    // constructing the filesystem graph bottom-up.
                    debug_assert!(overlay.contains_key(target));
                    continue;
                }
                walks.push((target.clone(), true));
            }
        }
        // Requested targets always pass normal format and link checks, but
        // only the targets themselves gain witnesses: recording every object
        // a walk visits would accumulate the transitive inventory.
        let requested: Vec<_> = closures.requested.iter().cloned().collect();
        let records = RecordSource::Overlay(snapshot, overlay, None)
            .batch(&requested)
            .await?;
        for (target, record) in requested.into_iter().zip(records) {
            let Some(record) = record else {
                return Err(RepositoryError::RootNotPublishable {
                    root: target.clone(),
                    status: ClosureStatus::Missing {
                        from: None,
                        missing: target,
                    },
                });
            };
            // A present built-in blob is complete; the pins keep its payload.
            if !formats.intrinsically_complete(&record) {
                newly_verified.push(target.clone());
                walks.push((target, false));
            }
        }
        // A retained key has already passed these same rules and its
        // immutable graph has been pinned continuously since verification.
        if !retained.is_empty() {
            walks.retain(|(key, _)| !retained.contains_key(key));
        }
        if !walks.is_empty() {
            verify_walks(
                repository,
                snapshot,
                overlay,
                &walks,
                &retained.keys().cloned().collect::<Vec<_>>(),
                &mut newly_verified,
            )
            .await?;
        }
        Ok(VerifiedPublication {
            plan: self,
            witnesses: newly_verified,
        })
    }
}

/// Share incremental proofs across a bounded batch. Only walks that request
/// witnesses collect the objects visited. Discard all proofs on failure.
pub(super) async fn verify_walks<PS: BlobStore, SS>(
    repository: &Repository<PS, SS>,
    snapshot: &dyn MetadataSnapshot,
    overlay: &BTreeMap<ObjectKey, ObjectRecord>,
    walks: &[(ObjectKey, bool)],
    retained: &[ObjectKey],
    newly_verified: &mut Vec<ObjectKey>,
) -> Result<(), RepositoryError> {
    let formats = &repository.formats;
    let mut proven = SpillSet::new(repository.spill_area(), "publication");
    proven.insert_batch(retained).await?;
    let mut visited = Vec::new();
    // Reserve room in a page for descendants as well as root records.
    // Narrow spill budgets and single-root publications use the original walk.
    let capacity = TRAVERSAL_PAGE.min(repository.spill_limits().max_memory_objects);
    for group in walks.chunks((capacity / closure::PublicationPage::LEVELS).max(1)) {
        let page = closure::PublicationPage::load(
            snapshot,
            overlay,
            formats,
            group,
            capacity,
            repository.limits.max_traversal_objects,
        )
        .await?;
        for (target, witness_visited) in group {
            let mut verifier = repository.closure_verifier().with_proofs(&mut proven);
            verifier.page = page.as_ref();
            let status = verify_closure_with(
                verifier,
                snapshot,
                overlay,
                target,
                None,
                ClosureAudit::Incremental,
                witness_visited.then_some(&mut visited),
            )
            .await?;
            #[cfg(test)]
            repository.record_witness_inventory(visited.len());
            match status {
                ClosureStatus::Complete { .. } => newly_verified.append(&mut visited),
                status => {
                    return Err(RepositoryError::RootNotPublishable {
                        root: target.clone(),
                        status,
                    });
                }
            }
        }
    }
    Ok(())
}

/// A commit must carry the witnesses for this exact set of staged records.
pub(super) struct VerifiedPublication<'a> {
    plan: &'a PublicationPlan<'a>,
    witnesses: Vec<ObjectKey>,
}

impl VerifiedPublication<'_> {
    pub(super) fn metadata_only(&self, retained: &RetainedClosures) -> bool {
        self.plan.staged.is_empty() && (!retained.is_empty() || self.plan.metadata.is_some())
    }

    /// The backend consumes one owned mutation per attempt. Clone staged
    /// seals directly into it, preserving the caller's order and multiplicity.
    pub(super) fn mutation(&self) -> MetadataMutation {
        let mut mutation = self.plan.metadata.clone().unwrap_or_default();
        mutation.add_objects(
            self.plan
                .staged
                .iter()
                .map(|object| object.verified.clone()),
        );
        closure_phase!(
            "witness",
            self.witnesses.len(),
            mutation.mark_validated_closures(self.witnesses.iter().cloned())
        );
        for change in &self.plan.root_changes {
            mutation.add_root_change(change.clone());
        }
        mutation
    }
}
