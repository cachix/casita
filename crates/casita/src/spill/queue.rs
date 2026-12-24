//! Breadth-first traversal queue with a disk-backed middle and FIFO order.

use std::collections::VecDeque;

use turso::params;

use super::storage::{SpillDb, SpillOp};
use super::{BATCH, SpillArea, SpillKey, TRACE_TARGET};
use crate::error::Error;
use crate::object::ObjectKey;

const QUEUE_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS queue (position INTEGER PRIMARY KEY, source BLOB, key BLOB NOT NULL);";

/// One breadth-first traversal step: the object that linked here, and the key
/// to visit.
pub(crate) type TraversalStep = (Option<ObjectKey>, ObjectKey);

/// A first-in first-out work queue that spills to local storage.
///
/// Order is exactly the order an in-memory queue would produce: the head
/// buffer holds the oldest items, storage the middle, and the tail buffer the
/// newest.
pub(crate) struct TraversalQueue {
    area: SpillArea,
    head: VecDeque<TraversalStep>,
    tail: VecDeque<TraversalStep>,
    storage: Option<SpillDb>,
    /// Positions already written, so storage stays strictly ordered.
    next_position: i64,
    /// Positions already read back.
    read_position: i64,
    len: usize,
}

impl TraversalQueue {
    pub(crate) fn new(area: SpillArea) -> Self {
        Self {
            area,
            head: VecDeque::new(),
            tail: VecDeque::new(),
            storage: None,
            next_position: 0,
            read_position: 0,
            len: 0,
        }
    }

    /// Steps still queued, in memory and storage together.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether the queue has moved to local storage.
    #[cfg(test)]
    pub(crate) fn spilled(&self) -> bool {
        self.storage.is_some()
    }

    pub(crate) async fn push(&mut self, step: TraversalStep) -> Result<(), Error> {
        self.tail.push_back(step);
        self.len += 1;
        if self.tail.len() >= self.area.max_memory_objects() {
            self.flush().await?;
        }
        Ok(())
    }

    /// Append a record's links in canonical order, retaining the source
    /// only when the caller needs it for diagnostics.
    pub(crate) async fn push_links(
        &mut self,
        from: Option<&ObjectKey>,
        links: &[ObjectKey],
    ) -> Result<(), Error> {
        for key in links {
            self.push((from.cloned(), key.clone())).await?;
        }
        Ok(())
    }

    pub(crate) async fn pop(&mut self) -> Result<Option<TraversalStep>, Error> {
        if let Some(step) = self.head.pop_front() {
            self.len -= 1;
            return Ok(Some(step));
        }
        if self.next_position > self.read_position {
            self.refill().await?;
            if let Some(step) = self.head.pop_front() {
                self.len -= 1;
                return Ok(Some(step));
            }
        }
        let step = self.tail.pop_front();
        if step.is_some() {
            self.len -= 1;
        }
        Ok(step)
    }

    async fn flush(&mut self) -> Result<(), Error> {
        if self.tail.is_empty() {
            return Ok(());
        }
        let pending_entries = self.tail.len();
        if self.storage.is_none() {
            self.storage = Some(SpillDb::open(&self.area, "queue", QUEUE_SCHEMA).await?);
            tracing::info!(target: TRACE_TARGET, "traversal queue moved to temporary storage");
        }
        let storage = self.storage.as_ref().expect("just opened");
        let mut position = self.next_position;
        let pending: Vec<(i64, Option<Vec<u8>>, Vec<u8>)> = self
            .tail
            .drain(..)
            .map(|(from, key)| {
                let row = (
                    position,
                    from.map(|from| from.encode_spill()),
                    key.encode_spill(),
                );
                position += 1;
                row
            })
            .collect();
        self.next_position = position;
        storage
            .with_connection(SpillOp::Write, move |connection| {
                Box::pin(async move {
                    let transaction = connection.transaction().await?;
                    for (position, from, key) in &pending {
                        match from {
                            Some(from) => {
                                transaction
                                    .execute(
                                        "INSERT INTO queue (position, source, key) \
                                         VALUES (?1, ?2, ?3)",
                                        params![*position, from.as_slice(), key.as_slice()],
                                    )
                                    .await?
                            }
                            None => {
                                transaction
                                    .execute(
                                        "INSERT INTO queue (position, source, key) \
                                         VALUES (?1, NULL, ?2)",
                                        params![*position, key.as_slice()],
                                    )
                                    .await?
                            }
                        };
                    }
                    transaction.commit().await?;
                    Ok(())
                })
            })
            .await?;
        tracing::debug!(target: TRACE_TARGET, pending_entries, "traversal queue batch persisted");
        storage.check_size()
    }

    /// Read the oldest stored steps back into the head buffer.
    async fn refill(&mut self) -> Result<(), Error> {
        let storage = self.storage.as_ref().expect("storage holds queued steps");
        let from_position = self.read_position;
        let rows = storage
            .with_connection(SpillOp::Read, move |connection| {
                Box::pin(async move {
                    let mut rows = connection
                        .query(
                            "SELECT position, source, key FROM queue WHERE position >= ?1 \
                             ORDER BY position LIMIT ?2",
                            params![from_position, BATCH as i64],
                        )
                        .await?;
                    let mut batch = Vec::new();
                    while let Some(row) = rows.next().await? {
                        let position: i64 = row.get(0)?;
                        let source: Option<Vec<u8>> = row.get(1)?;
                        let key: Vec<u8> = row.get(2)?;
                        batch.push((position, source, key));
                    }
                    Ok(batch)
                })
            })
            .await?;
        let Some((last, _, _)) = rows.last() else {
            self.read_position = self.next_position;
            return Ok(());
        };
        let last = *last;
        let loaded_entries = rows.len();
        for (_, source, key) in rows {
            let source = source
                .map(|bytes| ObjectKey::decode_spill(&bytes))
                .transpose()?;
            self.head
                .push_back((source, ObjectKey::decode_spill(&key)?));
        }
        self.read_position = last + 1;
        // Rows already served are dead weight; deleting them keeps the
        // temporary file proportional to the queue, not to the whole walk.
        storage
            .with_connection(SpillOp::Write, move |connection| {
                Box::pin(async move {
                    connection
                        .execute("DELETE FROM queue WHERE position <= ?1", params![last])
                        .await?;
                    Ok(())
                })
            })
            .await?;
        tracing::debug!(target: TRACE_TARGET, loaded_entries, "traversal queue batch refilled");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spill::test_support::{area, key};

    #[tokio::test]
    async fn a_queue_keeps_first_in_first_out_across_the_spill_boundary() {
        let temp = tempfile::tempdir().unwrap();
        let mut queue = TraversalQueue::new(area(&temp, 4));
        let expected: Vec<TraversalStep> = (0..32u8)
            .map(|byte| {
                let from = if byte == 0 { None } else { Some(key(byte - 1)) };
                (from, key(byte))
            })
            .collect();

        for step in &expected {
            queue.push(step.clone()).await.unwrap();
        }
        assert!(queue.spilled());
        assert_eq!(queue.len(), expected.len());

        let mut popped = Vec::new();
        while let Some(step) = queue.pop().await.unwrap() {
            popped.push(step);
        }
        assert_eq!(popped, expected);
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn interleaved_pushes_and_pops_keep_their_order() {
        let temp = tempfile::tempdir().unwrap();
        let mut queue = TraversalQueue::new(area(&temp, 4));
        let mut expected = VecDeque::new();
        let mut popped = Vec::new();

        for byte in 0..40u8 {
            let step = (None, key(byte));
            queue.push(step.clone()).await.unwrap();
            expected.push_back(step);
            if byte % 3 == 0 {
                assert_eq!(queue.pop().await.unwrap(), expected.pop_front());
                popped.push(byte);
            }
        }
        while let Some(step) = queue.pop().await.unwrap() {
            assert_eq!(Some(step), expected.pop_front());
        }
        assert!(expected.is_empty());
        assert!(!popped.is_empty());
    }
}
