//! Payload durability, catalog publication, and deferred maintenance.

use async_trait::async_trait;

use super::{Catalog, CatalogRef, CommittedCatalog};
use crate::error::Error;

/// The durability contract a [`BlobStore`](super::BlobStore) offers repository publication.
#[derive(Clone, Copy)]
pub enum PayloadPublication<'a> {
    /// Every closed writer is durable and no physical catalog needs to be
    /// coordinated with logical state.
    Immediate,
    /// Writes are staged and must be sealed, and optionally catalogued,
    /// before logical state may reference them.
    Cataloged(&'a dyn CatalogPublication),
}

/// Sealing and catalog coordination for stores that stage writes.
///
/// No method has a default, so an adapter cannot silently lose one of them.
#[async_trait]
pub trait CatalogPublication: Send + Sync {
    /// Refresh mutable discovery metadata once before a repository mutation
    /// begins.
    #[doc(hidden)]
    async fn refresh_discovery(&self) -> Result<(), Error>;

    /// Make every payload staged by this process durable in the backing
    /// store, sealing any partial pack.
    async fn flush(&self) -> Result<(), Error>;

    /// Synchronize physical discovery metadata to one exact state snapshot.
    /// The repository skips this call for a permitted missing witness.
    /// An encoded empty catalog is a present, authoritative witness.
    #[doc(hidden)]
    async fn synchronize_catalog(&self, catalog: CommittedCatalog<'_>) -> Result<(), Error>;

    /// Select state-coordinated catalog publication for this store handle.
    /// Repository construction calls this before admitting payload writes;
    /// later reads and publications preserve that choice.
    #[doc(hidden)]
    fn enable_state_catalog(&self);

    /// Make payload bytes durable and return an owned catalog candidate.
    /// Keep the candidate until metadata acknowledges or rejects its commit;
    /// dropping it restores unpublished changes. Deferred work is retrieved
    /// through [`CatalogPublication::take_catalog_maintenance`] after completion.
    #[doc(hidden)]
    async fn prepare_state_commit(&self) -> Result<PreparedCatalog, Error>;

    /// Take deferred catalog work while publication still owns collection
    /// protection. The repository retains both the work and protection through
    /// a subsequent catalog commit, or discards the result before releasing it.
    #[doc(hidden)]
    fn take_catalog_maintenance(&self) -> Option<CatalogMaintenance>;
}

impl PayloadPublication<'_> {
    /// Whether writes must be sealed before publication.
    pub fn is_cataloged(self) -> bool {
        matches!(self, Self::Cataloged(_))
    }

    #[doc(hidden)]
    pub async fn refresh_discovery(self) -> Result<(), Error> {
        match self {
            Self::Immediate => Ok(()),
            Self::Cataloged(catalog) => catalog.refresh_discovery().await,
        }
    }

    /// Make every payload staged by this process durable.
    pub async fn flush(self) -> Result<(), Error> {
        match self {
            Self::Immediate => Ok(()),
            Self::Cataloged(catalog) => catalog.flush().await,
        }
    }

    #[doc(hidden)]
    pub async fn synchronize_catalog(self, catalog: CommittedCatalog<'_>) -> Result<(), Error> {
        match self {
            Self::Immediate => Ok(()),
            Self::Cataloged(store) => store.synchronize_catalog(catalog).await,
        }
    }

    #[doc(hidden)]
    pub fn enable_state_catalog(self) {
        if let Self::Cataloged(catalog) = self {
            catalog.enable_state_catalog();
        }
    }

    #[doc(hidden)]
    pub async fn prepare_state_commit(self) -> Result<PreparedCatalog, Error> {
        match self {
            Self::Immediate => Ok(PreparedCatalog::unchanged()),
            Self::Cataloged(catalog) => catalog.prepare_state_commit().await,
        }
    }

    #[doc(hidden)]
    pub fn take_catalog_maintenance(self) -> Option<CatalogMaintenance> {
        match self {
            Self::Immediate => None,
            Self::Cataloged(catalog) => catalog.take_catalog_maintenance(),
        }
    }
}

/// Deferred catalog construction and the lifetime of its unpublished result.
/// Dropping this value discards any result that has not been published. Backends
/// must scope cleanup to this job, leaving newer maintenance jobs untouched.
#[doc(hidden)]
pub struct CatalogMaintenance {
    work: Option<futures::future::BoxFuture<'static, Result<(), Error>>>,
    discard: Option<Box<dyn FnOnce() + Send>>,
}

impl CatalogMaintenance {
    /// Construct work whose unpublished output remains owned until this value
    /// is dropped, including after the construction future has completed.
    pub fn new(
        work: impl std::future::Future<Output = Result<(), Error>> + Send + 'static,
        discard: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            work: Some(Box::pin(work)),
            discard: Some(Box::new(discard)),
        }
    }

    pub(crate) async fn run(&mut self) -> Result<(), Error> {
        self.work.take().expect("maintenance runs once").await
    }
}

impl Drop for CatalogMaintenance {
    fn drop(&mut self) {
        drop(self.work.take());
        if let Some(discard) = self.discard.take() {
            discard();
        }
    }
}

/// The acknowledged metadata outcome for a prepared payload catalog.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogOutcome {
    Committed,
    Aborted,
}

type Completion = Box<dyn FnOnce(CatalogOutcome) -> Result<(), Error> + Send>;

/// Durable catalog bytes and the operation that accepts or restores their
/// unpublished changes. Dropping this value aborts preparation synchronously.
///
/// The caller must retain this value until the metadata commit outcome is
/// known, even if its own waiter is cancelled. Only call `commit` after metadata
/// has acknowledged the exact candidate returned by `catalog`.
#[doc(hidden)]
#[must_use = "a prepared catalog must remain owned until metadata commit resolves"]
pub struct PreparedCatalog {
    catalog: Option<Catalog>,
    // The metadata witness used to build a packed candidate, including the
    // external descriptor when the state store keeps the root out of line.
    pub(crate) parent: Option<crate::Digest>,
    completion: Option<Completion>,
}

impl PreparedCatalog {
    /// Create a candidate after all its physical dependencies are durable.
    /// Aborting must restore unpublished changes without asynchronous I/O.
    pub fn new(
        catalog: impl Into<Catalog>,
        completion: impl FnOnce(CatalogOutcome) -> Result<(), Error> + Send + 'static,
    ) -> Self {
        Self {
            catalog: Some(catalog.into()),
            parent: None,
            completion: Some(Box::new(completion)),
        }
    }

    /// A completed durability flush with no catalog change to publish.
    pub fn unchanged() -> Self {
        Self {
            catalog: None,
            parent: None,
            completion: None,
        }
    }

    /// Keep a completion callback for a flush that leaves the catalog unchanged.
    /// The callback still runs on commit, abort, or drop.
    pub fn unchanged_with_completion(
        completion: impl FnOnce(CatalogOutcome) -> Result<(), Error> + Send + 'static,
    ) -> Self {
        Self {
            catalog: None,
            parent: None,
            completion: Some(Box::new(completion)),
        }
    }

    /// The exact candidate to include in the atomic metadata mutation.
    pub fn catalog(&self) -> Option<CatalogRef<'_>> {
        self.catalog.as_ref().map(Catalog::as_catalog_ref)
    }

    /// Keep staging or adapter protection through completion, including abort.
    pub fn with_protection(mut self, protection: impl Send + 'static) -> Self {
        let completion = self.completion.take();
        self.completion = Some(Box::new(move |outcome| {
            let _protection = protection;
            match completion {
                Some(completion) => completion(outcome),
                None => Ok(()),
            }
        }));
        self
    }

    /// Accept the candidate after metadata acknowledges it. A completion error
    /// does not undo that durable metadata commit or trigger an abort callback.
    pub fn commit(mut self) -> Result<(), Error> {
        self.resolve(CatalogOutcome::Committed)
    }

    /// Restore the candidate's changes after metadata rejects the commit.
    pub fn abort(mut self) -> Result<(), Error> {
        self.resolve(CatalogOutcome::Aborted)
    }

    fn resolve(&mut self, outcome: CatalogOutcome) -> Result<(), Error> {
        match self.completion.take() {
            Some(completion) => completion(outcome),
            None => Ok(()),
        }
    }
}

impl Drop for PreparedCatalog {
    fn drop(&mut self) {
        if let Err(error) = self.resolve(CatalogOutcome::Aborted) {
            tracing::error!(%error, "prepared catalog abort failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    struct Protection(Arc<AtomicBool>);
    impl Drop for Protection {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }

    #[test]
    fn resolution_is_once_and_precedes_protection_release() {
        for outcome in [
            Some(CatalogOutcome::Committed),
            Some(CatalogOutcome::Aborted),
            None,
        ] {
            let held = Arc::new(AtomicBool::new(true));
            let observations = Arc::new(Mutex::new(Vec::new()));
            let observed = observations.clone();
            let protected = held.clone();
            let candidate = PreparedCatalog::new(vec![1], move |outcome| {
                assert!(protected.load(Ordering::SeqCst));
                observed.lock().unwrap().push(outcome);
                Ok(())
            })
            .with_protection(Protection(held.clone()));
            match outcome {
                Some(CatalogOutcome::Committed) => candidate.commit().unwrap(),
                Some(CatalogOutcome::Aborted) => candidate.abort().unwrap(),
                None => drop(candidate),
            }
            assert_eq!(
                *observations.lock().unwrap(),
                vec![outcome.unwrap_or(CatalogOutcome::Aborted)]
            );
            assert!(!held.load(Ordering::SeqCst));
        }
    }

    #[test]
    fn unchanged_flush_completes_without_replacing_the_catalog() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let flush = || {
            let calls = observed.clone();
            PreparedCatalog::unchanged_with_completion(move |outcome| {
                calls.lock().unwrap().push(outcome);
                Ok(())
            })
        };
        let prepared = flush();
        assert!(prepared.catalog().is_none());
        prepared.commit().unwrap();
        drop(flush());
        assert_eq!(
            *observed.lock().unwrap(),
            [CatalogOutcome::Committed, CatalogOutcome::Aborted]
        );
    }

    #[test]
    fn failed_commit_completion_does_not_abort_acknowledged_metadata() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let calls = observed.clone();
        let candidate = PreparedCatalog::new(vec![1], move |outcome| {
            calls.lock().unwrap().push(outcome);
            Err(std::io::Error::other("injected completion failure").into())
        });
        assert!(candidate.commit().is_err());
        assert_eq!(*observed.lock().unwrap(), vec![CatalogOutcome::Committed]);
    }
}
