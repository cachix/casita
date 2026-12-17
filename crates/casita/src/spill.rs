//! Traversal state that stays in memory while it is small and spills to
//! bounded local storage when it is not.
//!
//! Closure verification, collection marking, and whole-repository planning all
//! keep two things while they run: the set of objects already visited, and the
//! work still queued. Holding both entirely in memory makes the largest usable
//! graph a function of process memory, which is not what the specifications
//! promise. [`SpillSet`] and [`TraversalQueue`] keep the same structures with
//! the same visit order, but move them into a temporary SQLite-format database
//! once they outgrow their memory budget.
//!
//! Three budgets apply independently:
//!
//! - `max_memory_objects` bounds how many entries a structure holds in memory
//!   before it spills, and thereafter bounds its read and write buffers;
//! - `max_spill_bytes` bounds the aggregate temporary bytes an operation may
//!   occupy, even when it uses several sets and queues;
//! - the caller's `max_traversal_objects` bounds total visited objects, whether
//!   or not anything spilled.
//!
//! Spill state is never repository state. It holds no roots, is never read as
//! authority, and is deleted when the traversal ends, whether it succeeded,
//! failed, or was cancelled. A traversal that dies with its process leaves its
//! files behind; [`SpillArea::sweep_stale`] removes those at repository open,
//! and it takes a lock so a live traversal in another process is never swept.

mod queue;
mod set;
mod storage;
#[cfg(test)]
mod test_support;

pub(crate) use queue::TraversalQueue;
pub(crate) use set::{FrozenSpillSet, MembershipCheck, SpillSet};
pub(crate) use storage::SpillArea;
#[cfg(test)]
pub(crate) use test_support::SpillOpenPauseHandle;

use crate::digest::{BlobId, ChunkId, Digest};
use crate::error::Error;
use crate::object::ObjectKey;

/// Directory name for spill files below a local repository root.
pub(crate) const SPILL_DIRECTORY: &str = "spill";

/// How many entries move between memory and storage per statement batch.
const BATCH: usize = 1024;

// Preserve the traversal log target across the set and queue modules.
const TRACE_TARGET: &str = module_path!();

/// Bounds for traversal state that may spill to local storage.
///
/// `max_memory_objects` applies per structure. `max_spill_bytes` applies to all
/// spilled structures created for one repository operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpillLimits {
    /// Entries per structure. A set spills on the next distinct key after
    /// reaching capacity. The traversal queue flushes when its tail fills.
    pub max_memory_objects: usize,
    /// Aggregate temporary bytes one operation may occupy.
    pub max_spill_bytes: u64,
}

/// Measured temporary-state use for one repository operation.
///
/// This is deliberately a summary rather than a live handle: callers can
/// record it with a benchmark result after temporary files have been removed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpillMetrics {
    /// Number of temporary spill databases opened by the operation.
    pub files_opened: u64,
    /// Greatest aggregate temporary footprint observed, including WAL files.
    pub peak_bytes: u64,
}

impl Default for SpillLimits {
    fn default() -> Self {
        Self {
            // Roughly 50 MB of keys before a traversal reaches for storage.
            max_memory_objects: 250_000,
            max_spill_bytes: 64 * 1024 * 1024 * 1024,
        }
    }
}

/// A key that can be stored in, and read back from, spilled state.
pub(crate) trait SpillKey: Ord + Clone + Send + Sync + 'static {
    /// Bytes that order exactly like the key itself.
    fn encode_spill(&self) -> Vec<u8>;
    fn decode_spill(bytes: &[u8]) -> Result<Self, Error>;
}

impl SpillKey for ObjectKey {
    fn encode_spill(&self) -> Vec<u8> {
        // The canonical encoding is namespace-then-native-id, which sorts the
        // same way `ObjectKey` does, so a spilled set enumerates in the order
        // an in-memory `BTreeSet` would.
        self.encode()
    }

    fn decode_spill(bytes: &[u8]) -> Result<Self, Error> {
        Self::decode(bytes)
            .map_err(|error| Error::from(format!("spilled object key is invalid: {error}")))
    }
}

impl SpillKey for BlobId {
    fn encode_spill(&self) -> Vec<u8> {
        self.digest().as_bytes().to_vec()
    }

    fn decode_spill(bytes: &[u8]) -> Result<Self, Error> {
        Ok(Self::new(digest_from(bytes)?))
    }
}

impl SpillKey for ChunkId {
    fn encode_spill(&self) -> Vec<u8> {
        self.digest().as_bytes().to_vec()
    }

    fn decode_spill(bytes: &[u8]) -> Result<Self, Error> {
        Ok(Self::new(digest_from(bytes)?))
    }
}

fn digest_from(bytes: &[u8]) -> Result<Digest, Error> {
    let bytes: [u8; 32] = bytes
        .try_into()
        .map_err(|_| Error::from("spilled digest is not 32 bytes"))?;
    Ok(Digest::from(bytes))
}
