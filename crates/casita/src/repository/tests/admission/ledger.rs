use crate::metadata::{DataPin, MetadataError, PinInventory, PinResource, PinStore, PinToken};
use async_trait::async_trait;
use std::collections::BTreeSet;
use std::mem;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Registration {
    Register,
    RegisterReader,
}

/// Record the method before delegation so refused registrations are visible too.
pub(super) struct RecordingLedger {
    inner: Arc<dyn PinStore>,
    registrations: Mutex<Vec<Registration>>,
    releases: AtomicUsize,
}

impl RecordingLedger {
    pub(super) fn new(inner: Arc<dyn PinStore>) -> Self {
        Self {
            inner,
            registrations: Mutex::default(),
            releases: AtomicUsize::new(0),
        }
    }

    pub(super) fn release_count(&self) -> usize {
        self.releases.load(Ordering::Relaxed)
    }

    pub(super) fn take_registrations(&self) -> Vec<Registration> {
        mem::take(&mut *self.registrations.lock().unwrap())
    }
}

#[async_trait]
impl PinStore for RecordingLedger {
    async fn begin_prune(&self, revision: u64) -> Result<Option<PinToken>, MetadataError> {
        self.inner.begin_prune(revision).await
    }

    async fn claim_deletions(
        &self,
        revision: u64,
        resources: BTreeSet<PinResource>,
    ) -> Result<Option<PinToken>, MetadataError> {
        self.inner.claim_deletions(revision, resources).await
    }

    async fn finish_deletions(&self, token: &PinToken) -> Result<(), MetadataError> {
        self.inner.finish_deletions(token).await
    }

    async fn finish_prune(&self, token: &PinToken) -> Result<(), MetadataError> {
        self.inner.finish_prune(token).await
    }

    async fn inventory(&self) -> Result<PinInventory, MetadataError> {
        self.inner.inventory().await
    }

    async fn protect(
        &self,
        token: &PinToken,
        resources: BTreeSet<PinResource>,
    ) -> Result<bool, MetadataError> {
        self.inner.protect(token, resources).await
    }

    async fn register(&self, pin: DataPin) -> Result<Option<PinToken>, MetadataError> {
        self.registrations
            .lock()
            .unwrap()
            .push(Registration::Register);
        self.inner.register(pin).await
    }

    async fn register_reader(&self, pin: DataPin) -> Result<Option<PinToken>, MetadataError> {
        self.registrations
            .lock()
            .unwrap()
            .push(Registration::RegisterReader);
        self.inner.register_reader(pin).await
    }

    async fn release(&self, token: &PinToken) -> Result<(), MetadataError> {
        self.inner.release(token).await?;
        self.releases.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}
