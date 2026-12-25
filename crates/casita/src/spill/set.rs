//! Deduplicated keys, ordered scans and frozen sets for collection plans.

use std::borrow::Borrow;
use std::collections::BTreeSet;

use futures::StreamExt;
use turso::params;

use super::storage::{SpillDb, SpillOp};
use super::{BATCH, SpillArea, SpillKey, TRACE_TARGET};
use crate::error::Error;
use crate::object::ObjectKey;

const SET_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS entries (key BLOB PRIMARY KEY);";

/// A deduplicating set that spills to local storage.
///
/// Insertion order does not matter; enumeration is always in canonical key
/// order, in memory and spilled alike.
pub(crate) struct SpillSet<K: SpillKey> {
    area: SpillArea,
    kind: &'static str,
    /// Entries not yet written to storage. Before spilling this is the whole
    /// set; after spilling it is the write buffer.
    memory: BTreeSet<K>,
    storage: Option<SpillDb>,
    len: usize,
}

/// When to check set membership for a batch of pending insertions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MembershipCheck {
    /// Skip lookups for keys already in the set.
    BeforeLookup,
    /// Check each key only if its lookup succeeds.
    OnInsert,
}

/// Pending lookups in caller order. The exclusive borrow keeps membership
/// checks valid until the corresponding results have been consumed.
pub(crate) struct PendingInsertions<'a, K: SpillKey> {
    set: &'a mut SpillSet<K>,
    keys: std::vec::IntoIter<K>,
    membership: MembershipCheck,
}

impl<K: SpillKey> PendingInsertions<'_, K> {
    pub(crate) fn keys(&self) -> &[K] {
        self.keys.as_slice()
    }

    /// Consume one lookup result. Missing values leave the set unchanged.
    /// Return the value and new cardinality only on the first insertion.
    pub(crate) async fn insert_next<T>(
        &mut self,
        value: Option<T>,
    ) -> Result<Option<(T, usize)>, Error> {
        let key = self.keys.next().expect("one lookup result per key");
        let Some(value) = value else { return Ok(None) };
        let inserted = match self.membership {
            MembershipCheck::BeforeLookup => self.set.insert_buffered(key).await?,
            MembershipCheck::OnInsert => self.set.insert(key).await?,
        };
        Ok(inserted.then_some((value, self.set.len())))
    }
}

impl<K: SpillKey> SpillSet<K> {
    pub(crate) fn new(area: SpillArea, kind: &'static str) -> Self {
        Self {
            area,
            kind,
            memory: BTreeSet::new(),
            storage: None,
            len: 0,
        }
    }

    /// Number of distinct keys the set holds.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Whether the next distinct key would require a flush.
    pub(crate) fn next_insert_will_spill(&self) -> bool {
        let limit = self.area.max_memory_objects();
        self.memory.len() >= limit || (self.storage.is_some() && self.memory.len() + 1 >= limit)
    }

    /// Whether the set has moved to local storage.
    pub(crate) fn spilled(&self) -> bool {
        self.storage.is_some()
    }

    // Keep an exactly full set resident. Once it spills, keep flushing full
    // write buffers as before. A zero limit always requires storage.
    fn should_flush_buffer(&self) -> bool {
        let limit = self.area.max_memory_objects();
        self.memory.len() >= limit && (self.storage.is_some() || limit == 0)
    }

    /// Insert `key`, reporting whether it was new.
    pub(crate) async fn insert(&mut self, key: K) -> Result<bool, Error> {
        if self.contains(&key).await? {
            return Ok(false);
        }
        self.insert_buffered(key).await
    }

    /// Prepare a bounded batch of lookups whose successful results will be
    /// inserted. Checking before lookup is useful for frequently revisited keys.
    pub(crate) async fn pending_insertions(
        &mut self,
        mut keys: Vec<K>,
        membership: MembershipCheck,
    ) -> Result<PendingInsertions<'_, K>, Error> {
        // A cancelled insertion can leave a full buffer pending a flush.
        // Finish that write before reserving room for the next batch.
        if self.storage.is_some() && self.should_flush_buffer() {
            self.spill().await?;
        }
        if membership == MembershipCheck::BeforeLookup {
            keys.dedup();
            let mut present = self.contains_batch(&keys).await?.into_iter();
            keys.retain(|_| !present.next().expect("one membership flag per key"));

            // The buffer catches repeats until it flushes. If this batch
            // could cross a flush, keep only first occurrences up front so
            // no later insertion has to query storage again.
            let room = self
                .area
                .max_memory_objects()
                .saturating_sub(self.memory.len());
            if keys.len() > room {
                let mut seen = BTreeSet::new();
                keys.retain(|key| seen.insert(key.clone()));
            }
        }
        Ok(PendingInsertions {
            set: self,
            keys: keys.into_iter(),
            membership,
        })
    }

    async fn insert_buffered(&mut self, key: K) -> Result<bool, Error> {
        // A pending batch can repeat a key that just filled the buffer.
        // Check it before opening storage or spending spill budget.
        if self.memory.len() >= self.area.max_memory_objects() {
            if self.memory.contains(&key) {
                return Ok(false);
            }
            self.spill().await?;
        }
        if !self.memory.insert(key) {
            return Ok(false);
        }
        self.len += 1;
        if self.should_flush_buffer() {
            self.spill().await?;
        }
        Ok(true)
    }

    /// Insert keys in caller order, reporting only the first insertion of each
    /// key as new. Like `insert`, a failure may leave a partially updated set.
    pub(crate) async fn insert_batch(&mut self, mut keys: &[K]) -> Result<Vec<bool>, Error> {
        let limit = self.area.max_memory_objects().max(1);
        let mut inserted = Vec::with_capacity(keys.len());
        while !keys.is_empty() {
            if self.memory.len() >= limit {
                // At capacity, only a new key justifies opening the database.
                // A cancelled write can also leave a full buffer to retry.
                if self.storage.is_none() && self.memory.contains(&keys[0]) {
                    inserted.push(false);
                    keys = &keys[1..];
                    continue;
                }
                self.spill().await?;
            }
            let count = keys.len().min(BATCH).min(limit - self.memory.len());
            let (batch, rest) = keys.split_at(count);
            if self.spilled() {
                let present = self.contains_batch(batch).await?;
                // No flush occurs inside this loop, so the memory set also catches
                // duplicates first seen in this batch, even at the spill boundary.
                for (key, present) in batch.iter().zip(present) {
                    let new = !present && self.memory.insert(key.clone());
                    self.len += usize::from(new);
                    inserted.push(new);
                }
            } else {
                // Until the first spill, insertion alone reports membership.
                inserted.extend(batch.iter().map(|key| self.memory.insert(key.clone())));
                self.len = self.memory.len();
            }
            if self.should_flush_buffer() {
                self.spill().await?;
            }
            keys = rest;
        }
        Ok(inserted)
    }

    /// Whether `key` is present.
    pub(crate) async fn contains(&self, key: &K) -> Result<bool, Error> {
        if self.memory.contains(key) {
            return Ok(true);
        }
        let Some(storage) = &self.storage else {
            return Ok(false);
        };
        let encoded = key.encode_spill();
        storage
            .with_connection(SpillOp::Read, move |connection| {
                Box::pin(async move {
                    let mut rows = connection
                        .prepare_cached("SELECT 1 FROM entries WHERE key = ?1")
                        .await?
                        .query(params![encoded.as_slice()])
                        .await?;
                    Ok(rows.next().await?.is_some())
                })
            })
            .await
    }

    /// Test keys in input order, including duplicates, with bounded disk work.
    ///
    /// Each blocking job holds at most one memory buffer's worth of encoded
    /// keys, capped at `BATCH`. Only the returned flags grow with the input.
    pub(crate) async fn contains_batch<Q: Borrow<K> + Sync>(
        &self,
        keys: &[Q],
    ) -> Result<Vec<bool>, Error> {
        let mut keys = keys.iter();
        let Some(storage) = &self.storage else {
            return Ok(keys
                .map(|key| self.memory.contains(Q::borrow(key)))
                .collect());
        };
        let batch_size = self.area.max_memory_objects().clamp(1, BATCH);
        let mut present = Vec::new();
        loop {
            let start = present.len();
            let mut pending = Vec::new();
            for key in keys.by_ref().take(batch_size) {
                let key = Q::borrow(key);
                let found = self.memory.contains(key);
                if !found {
                    pending.push((present.len(), key.encode_spill()));
                }
                present.push(found);
            }
            if present.len() == start {
                return Ok(present);
            }
            if pending.is_empty() {
                continue;
            }
            let found = storage
                .with_connection(SpillOp::Read, move |connection| {
                    Box::pin(async move {
                        let mut statement = connection
                            .prepare_cached("SELECT 1 FROM entries WHERE key = ?1")
                            .await?;
                        let mut found = Vec::new();
                        for (index, key) in pending {
                            let mut rows = statement.query(params![key.as_slice()]).await?;
                            if rows.next().await?.is_some() {
                                found.push(index);
                            }
                        }
                        Ok(found)
                    })
                })
                .await?;
            for index in found {
                present[index] = true;
            }
        }
    }

    /// Visit every key in canonical order.
    #[cfg(test)]
    pub(crate) async fn for_each<F>(&mut self, mut visit: F) -> Result<(), Error>
    where
        F: FnMut(K) -> Result<(), Error>,
    {
        if self.storage.is_none() {
            for key in &self.memory {
                visit(key.clone())?;
            }
            return Ok(());
        }
        // Everything lives in storage once the write buffer is flushed, so one
        // ordered scan reads the whole set without materializing it.
        self.flush().await?;
        let mut after: Option<Vec<u8>> = None;
        loop {
            let batch = self.page(after.clone()).await?;
            if batch.is_empty() {
                return Ok(());
            }
            after = batch.last().cloned();
            for encoded in batch {
                visit(K::decode_spill(&encoded)?)?;
            }
        }
    }

    /// Stream every key in canonical order, consuming the set.
    ///
    /// This is the asynchronous companion to [`SpillSet::for_each`], for
    /// callers whose per-key work is itself asynchronous: deleting a physical
    /// blob, or handing a retained set to a state store row by row.
    pub(crate) fn into_stream(mut self) -> impl futures::Stream<Item = Result<K, Error>> {
        async_stream::try_stream! {
            if self.storage.is_none() {
                for key in std::mem::take(&mut self.memory) {
                    yield key;
                }
                return;
            }
            self.flush().await?;
            let mut after: Option<Vec<u8>> = None;
            loop {
                let batch = self.page(after.clone()).await?;
                if batch.is_empty() {
                    return;
                }
                after = batch.last().cloned();
                for encoded in batch {
                    yield K::decode_spill(&encoded)?;
                }
            }
        }
    }

    /// Stream keys in this set but not `other`, in canonical order.
    ///
    /// Both sets are finished: merge their ordered streams instead of doing
    /// a disk-backed membership lookup for each key. Each stream retains at
    /// most one page of spilled keys and one key is held as lookahead.
    pub(crate) fn into_difference(
        self,
        other: Self,
    ) -> impl futures::Stream<Item = Result<K, Error>> {
        async_stream::try_stream! {
            let mut left = std::pin::pin!(self.into_stream());
            let mut right = std::pin::pin!(other.into_stream());
            let mut next_right = None;
            let mut right_exhausted = false;
            while let Some(key) = left.next().await {
                let key = key?;
                while !right_exhausted
                    && next_right.as_ref().is_none_or(|other| other < &key)
                {
                    next_right = right.next().await.transpose()?;
                    right_exhausted = next_right.is_none();
                }
                if next_right.as_ref() != Some(&key) {
                    yield key;
                }
            }
        }
    }

    /// Stop accepting keys, so the set can be read in pages repeatedly.
    pub(crate) async fn freeze(mut self) -> Result<FrozenSpillSet<K>, Error> {
        self.flush().await?;
        Ok(FrozenSpillSet { inner: self })
    }

    /// One ordered page of spilled keys after `bound`.
    async fn page(&self, bound: Option<Vec<u8>>) -> Result<Vec<Vec<u8>>, Error> {
        self.page_limited(bound, BATCH).await
    }

    /// One ordered page of at most `limit` spilled keys after `bound`.
    async fn page_limited(
        &self,
        bound: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, Error> {
        let storage = self.storage.as_ref().expect("the set is spilled");
        let limit = limit as i64;
        storage
            .with_connection(SpillOp::Read, move |connection| {
                Box::pin(async move {
                    let mut rows =
                        match &bound {
                            Some(bound) => connection
                                .prepare_cached(
                                    "SELECT key FROM entries WHERE key > ?1 ORDER BY key LIMIT ?2",
                                )
                                .await?
                                .query(params![bound.as_slice(), limit])
                                .await?,
                            None => {
                                connection
                                    .prepare_cached("SELECT key FROM entries ORDER BY key LIMIT ?1")
                                    .await?
                                    .query(params![limit])
                                    .await?
                            }
                        };
                    let mut batch = Vec::new();
                    while let Some(row) = rows.next().await? {
                        let key: Vec<u8> = row.get(0)?;
                        batch.push(key);
                    }
                    Ok(batch)
                })
            })
            .await
    }

    /// Write the memory buffer out, but only once the set has spilled.
    ///
    /// A set that still fits in memory stays there: reading it back does not
    /// create local storage it never needed.
    async fn flush(&mut self) -> Result<(), Error> {
        if self.storage.is_none() {
            return Ok(());
        }
        self.spill().await
    }

    /// Move the memory buffer into storage, opening it on first use.
    async fn spill(&mut self) -> Result<(), Error> {
        if self.memory.is_empty() {
            return Ok(());
        }
        let pending_entries = self.memory.len();
        if self.storage.is_none() {
            self.storage = Some(SpillDb::open(&self.area, self.kind, SET_SCHEMA).await?);
            tracing::info!(target: TRACE_TARGET, kind = self.kind, "spill set moved to temporary storage");
        }
        let storage = self.storage.as_ref().expect("just opened");
        let pending: Vec<Vec<u8>> = self
            .memory
            .iter()
            .map(|key| key.encode_spill())
            .collect::<Vec<_>>();
        storage
            .with_connection(SpillOp::Write, move |connection| {
                Box::pin(async move {
                    let transaction = connection.transaction().await?;
                    let mut insert = transaction
                        .prepare_cached("INSERT OR IGNORE INTO entries (key) VALUES (?1)")
                        .await?;
                    for key in &pending {
                        insert.execute(params![key.as_slice()]).await?;
                    }
                    drop(insert);
                    transaction.commit().await?;
                    Ok(())
                })
            })
            .await?;
        self.memory.clear();
        tracing::debug!(target: TRACE_TARGET,
            kind = self.kind,
            pending_entries,
            "spill set batch persisted"
        );
        storage.check_size()
    }
}

/// A finished [`SpillSet`], readable in canonical-order pages as often as the
/// caller likes.
///
/// Collection needs exactly this: it counts the marked set, tests membership
/// while classifying stale data, and then hands the same set to a state store
/// that reads it page by page, possibly twice if a commit is retried.
pub(crate) struct FrozenSpillSet<K: SpillKey> {
    inner: SpillSet<K>,
}

impl<K: SpillKey> FrozenSpillSet<K> {
    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    /// Whether `key` belongs to this finished set.
    pub(crate) async fn contains(&self, key: &K) -> Result<bool, Error> {
        self.inner.contains(key).await
    }

    /// Membership in caller order, sharing connections across bounded batches.
    pub(crate) async fn contains_batch<Q: Borrow<K> + Sync>(
        &self,
        keys: &[Q],
    ) -> Result<Vec<bool>, Error> {
        self.inner.contains_batch(keys).await
    }

    /// At most `limit` keys strictly after `after`, in canonical order.
    pub(crate) async fn page(&self, after: Option<K>, limit: usize) -> Result<Vec<K>, Error> {
        if self.inner.storage.is_none() {
            let range: Box<dyn Iterator<Item = &K>> = match &after {
                Some(after) => Box::new(self.inner.memory.range((
                    std::ops::Bound::Excluded(after.clone()),
                    std::ops::Bound::Unbounded,
                ))),
                None => Box::new(self.inner.memory.iter()),
            };
            return Ok(range.take(limit).cloned().collect());
        }
        let bound = after.map(|key| key.encode_spill());
        self.inner
            .page_limited(bound, limit)
            .await?
            .iter()
            .map(|encoded| K::decode_spill(encoded))
            .collect()
    }
}

#[async_trait::async_trait]
impl crate::metadata::RetainedObjects for FrozenSpillSet<ObjectKey> {
    fn len(&self) -> usize {
        FrozenSpillSet::len(self)
    }

    async fn page(
        &self,
        after: Option<ObjectKey>,
        limit: usize,
    ) -> Result<Vec<ObjectKey>, crate::metadata::MetadataError> {
        FrozenSpillSet::page(self, after, limit)
            .await
            .map_err(|error| crate::metadata::MetadataError::Backend(error.to_string()))
    }

    async fn contains(&self, key: &ObjectKey) -> Result<bool, crate::metadata::MetadataError> {
        FrozenSpillSet::contains(self, key)
            .await
            .map_err(|error| crate::metadata::MetadataError::Backend(error.to_string()))
    }
}

impl<K: SpillKey> std::fmt::Debug for FrozenSpillSet<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrozenSpillSet")
            .field("len", &self.inner.len)
            .field("spilled", &self.inner.storage.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests;
