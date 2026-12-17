//! One batch stays readable from admission until its pack enters the index.
//! Writers serialize across upload. Readers only borrow the current batch,
//! so neither a failed PUT nor cancellation needs to restore a detached batch.

use super::{Batch, Bytes, ChunkId, ChunkMeta, SealedPack, seal};
use std::io;
use std::sync::RwLock;
use tokio::sync::{Mutex, MutexGuard};

#[derive(Default)]
pub(super) struct Staging {
    writer: Mutex<()>,
    batch: RwLock<Batch>,
}

impl Staging {
    pub(super) async fn writer(&self) -> Writer<'_> {
        Writer {
            _guard: self.writer.lock().await,
            batch: &self.batch,
        }
    }

    pub(super) fn contains(&self, digest: &ChunkId) -> bool {
        self.batch.read().unwrap().digests.contains(digest)
    }

    pub(super) fn get(&self, digest: &ChunkId) -> Option<(u64, Bytes)> {
        let batch = self.batch.read().unwrap();
        if !batch.digests.contains(digest) {
            return None;
        }
        batch.get(digest)
    }
}

/// Keep admission, sealing and catalog preparation in the same writer
/// critical section. No batch lock is held across an await.
pub(super) struct Writer<'a> {
    _guard: MutexGuard<'a, ()>,
    batch: &'a RwLock<Batch>,
}

impl Writer<'_> {
    pub(super) fn bytes(&self) -> u64 {
        self.batch.read().unwrap().bytes
    }

    pub(super) fn push(&mut self, meta: ChunkMeta, compressed: Bytes) -> u64 {
        let mut batch = self.batch.write().unwrap();
        debug_assert!(!batch.digests.contains(&meta.digest));
        batch.push(meta, compressed);
        batch.bytes
    }

    pub(super) fn seal(&self) -> io::Result<Option<SealedPack>> {
        let batch = self.batch.read().unwrap();
        if batch.is_empty() {
            return Ok(None);
        }
        seal(&batch).map(Some)
    }

    /// The index must already contain the pack before the batch disappears.
    pub(super) fn indexed(&mut self) {
        let published = std::mem::take(&mut *self.batch.write().unwrap());
        drop(published);
    }
}
