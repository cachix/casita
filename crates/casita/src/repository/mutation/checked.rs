//! Atomic application checks over existing records and roots.

use super::*;
use crate::metadata::records::RootCommit;
use crate::{MetadataChange, MetadataCheck, MetadataCommitResult};

impl<PS: BlobStore, SS: MetadataStore> Repository<PS, SS> {
    pub(crate) async fn commit_metadata(
        &self,
        checks: Vec<MetadataCheck>,
        changes: Vec<MetadataChange>,
    ) -> Result<MetadataCommitResult, RepositoryError> {
        let mutation = MetadataMutation::with_metadata(checks, changes)?;
        if !self.state.supports_metadata_records() {
            return self.commit_roots(mutation.into_root_commit()?).await;
        }
        match self.commit_records(mutation).await {
            Ok(result) => Ok(MetadataCommitResult::Committed {
                revision: result.revision,
            }),
            Err(RepositoryError::Metadata(MetadataError::CheckFailed { index })) => {
                Ok(MetadataCommitResult::Conflict { check_index: index })
            }
            Err(error) => Err(error),
        }
    }

    async fn commit_records(
        &self,
        mut mutation: MetadataMutation,
    ) -> Result<CommitResult, RepositoryError> {
        // Only a new target can require a second attempt. Keep the original
        // checks with the validated changes for the pinned publication.
        let fallback = mutation
            .root_changes()
            .any(|change| matches!(change, RootChange::Set { .. }))
            .then(|| mutation.clone());

        // The backend must see both a persisted witness and a current root
        // of the same target under its write lock. Emergency collection can
        // delete unrooted bytes before logical pruning removes their witness.
        mutation.require_validated_roots = true;
        match (self.state.commit_checked(mutation).await, fallback) {
            (Err(MetadataError::RootVerificationRequired), Some(original)) => {
                self.mutation_session()
                    .await?
                    .publish_metadata_mutation(Vec::new(), original)
                    .await
            }
            (result, _) => result.map_err(RepositoryError::Metadata),
        }
    }

    // Root-only backends publish at exactly the revision we checked. An
    // unrelated writer invalidates the snapshot, so repeat all comparisons
    // in caller order, including repeated names.
    async fn commit_roots(
        &self,
        commit: RootCommit,
    ) -> Result<MetadataCommitResult, RepositoryError> {
        let session = self.mutation_session().await?;
        loop {
            let revision = if commit.checks.is_empty() {
                self.state.snapshot().await?.revision()
            } else {
                // A retry can read different root shards from those protected
                // when the session opened. Pin this view through the last lookup.
                let (snapshot, _pin) = crate::metadata::read_snapshot(self.state.as_ref()).await?;
                for (check_index, (name, expected)) in commit.checks.iter().enumerate() {
                    if snapshot.root(name).await?.as_ref() != expected.as_ref() {
                        return Ok(MetadataCommitResult::Conflict { check_index });
                    }
                }
                snapshot.revision()
            };
            match session
                .publish_at_revision(revision, Vec::new(), commit.changes.clone())
                .await
            {
                Ok(result) => {
                    return Ok(MetadataCommitResult::Committed {
                        revision: result.revision,
                    });
                }
                Err(RepositoryError::Metadata(MetadataError::StaleRevision { .. })) => continue,
                Err(error) => return Err(error),
            }
        }
    }
}
