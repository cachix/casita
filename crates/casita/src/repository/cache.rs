//! Local application records that may be discarded under disk pressure.
use super::{MetadataError, MetadataMutation, MetadataStore, Repository, RepositoryError};
use crate::metadata::{MetadataChange, MetadataCheck, MetadataCommitResult, cache};

impl<PS, SS: MetadataStore> Repository<PS, SS> {
    /// Atomically write disposable application records. A batch may also
    /// delete records and remove superseded roots, but cannot create roots.
    /// Normal reads see the original bytes. An ordinary set makes a record
    /// permanent again. Only the local and in-memory stores support this.
    ///
    /// The local profile may first trim older entries under disk pressure
    /// for unconditional writes. Conditional writes skip maintenance so a
    /// failed check cannot evict anything.
    pub async fn commit_cache(
        &self,
        checks: Vec<MetadataCheck>,
        changes: Vec<MetadataChange>,
    ) -> Result<MetadataCommitResult, RepositoryError> {
        if !self.state.supports_record_retention() {
            return Err(MetadataError::UnsupportedMetadata.into());
        }
        let maintain = checks.is_empty()
            && changes
                .iter()
                .any(|change| matches!(change, MetadataChange::Set { .. }));
        let mutation = MetadataMutation::cache(checks, changes)?;
        if maintain && let Some(start) = self.profile.mutation_start() {
            start.before_cache_write().await?;
        }
        match self.state.commit_checked(mutation).await {
            Ok(result) => Ok(MetadataCommitResult::Committed {
                revision: result.revision,
            }),
            Err(MetadataError::CheckFailed { index }) => {
                Ok(MetadataCommitResult::Conflict { check_index: index })
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Remove up to `limit` cached records, oldest write first (at most
    /// 256). Equal generations use key order. Reads never write a touch.
    /// Skips entries changed after selection and trims the remaining entries.
    pub async fn trim_cache(&self, limit: usize) -> Result<usize, RepositoryError> {
        Ok(cache::trim(&self.state, limit).await?)
    }
}
