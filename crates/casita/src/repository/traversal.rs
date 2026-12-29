//! Shared mechanics for breadth-first repository walks. Each caller decides
//! when a key counts as visited and how to handle a missing record.

use super::*;

/// Bound the working set of resolved records beside the spillable queue.
pub(super) const TRAVERSAL_PAGE: usize = 256;

/// Keep the queue's FIFO order and the parent of every occurrence, even for
/// repeated keys. Separate buffers let metadata borrow the keys as a slice
/// without copying them out of the steps on every page.
#[derive(Default)]
pub(super) struct Frontier {
    parents: Vec<Option<ObjectKey>>,
    keys: Vec<ObjectKey>,
}

impl Frontier {
    pub(super) async fn load(
        &mut self,
        queue: &mut TraversalQueue,
        limit: usize,
    ) -> Result<Option<&[ObjectKey]>, RepositoryError> {
        debug_assert!(self.keys.is_empty());
        debug_assert!((1..=TRAVERSAL_PAGE).contains(&limit));
        while self.keys.len() < limit {
            let Some((parent, key)) = queue.pop().await? else {
                break;
            };
            self.parents.push(parent);
            self.keys.push(key);
        }
        Ok((!self.keys.is_empty()).then_some(&self.keys))
    }

    pub(super) fn drain(&mut self) -> impl Iterator<Item = (Option<ObjectKey>, ObjectKey)> {
        self.parents.drain(..).zip(self.keys.drain(..))
    }
}

/// Only a complete cache can answer absence. Staged and prefetched
/// records can prove presence against the pinned snapshot, but every
/// other key still requires a lookup in that snapshot.
#[derive(Clone, Copy)]
pub(super) enum RecordSource<'a> {
    Snapshot(&'a dyn MetadataSnapshot),
    Overlay(
        &'a dyn MetadataSnapshot,
        &'a BTreeMap<ObjectKey, ObjectRecord>,
        Option<&'a HashMap<ObjectKey, ObjectRecord>>,
    ),
    Cached(&'a HashMap<ObjectKey, ObjectRecord>),
}

impl RecordSource<'_> {
    pub(super) async fn record(
        self,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRecord>, MetadataError> {
        match self {
            Self::Cached(records) => Ok(records.get(key).cloned()),
            Self::Overlay(snapshot, overlay, page) => {
                match overlay.get(key).or_else(|| page?.get(key)) {
                    Some(record) => Ok(Some(record.clone())),
                    None => closure_phase!("point", 1, snapshot.object(key).await),
                }
            }
            Self::Snapshot(snapshot) => snapshot.object(key).await,
        }
    }

    /// Scan links in canonical order. Verification stops at the first miss,
    /// while fsck consumes the stream to report every dangling link.
    pub(super) fn missing_links(
        self,
        links: &[ObjectKey],
    ) -> impl futures::Stream<Item = Result<&ObjectKey, MetadataError>> {
        async_stream::try_stream! {
            if let Self::Cached(records) = self {
                for key in links {
                    if !records.contains_key(key) {
                        yield key;
                    }
                }
            } else {
                for page in links.chunks(TRAVERSAL_PAGE) {
                    for (key, record) in page.iter().zip(self.batch(page).await?) {
                        if record.is_none() {
                            yield key;
                        }
                    }
                }
            }
        }
    }

    pub(super) async fn batch(
        self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRecord>>, MetadataError> {
        match self {
            Self::Cached(records) => Ok(keys.iter().map(|key| records.get(key).cloned()).collect()),
            Self::Overlay(snapshot, overlay, page) if !overlay.is_empty() || page.is_some() => {
                let mut resolved = Vec::with_capacity(keys.len());
                let mut wanted = Vec::new();
                for key in keys {
                    let known = overlay.get(key).or_else(|| page?.get(key));
                    if known.is_none() {
                        wanted.push(key.clone());
                    }
                    resolved.push(known.cloned());
                }
                let committed = snapshot_records(snapshot, &wanted).await?;
                for (slot, record) in resolved
                    .iter_mut()
                    .filter(|slot| slot.is_none())
                    .zip(committed)
                {
                    *slot = record;
                }
                Ok(resolved)
            }
            Self::Snapshot(snapshot) | Self::Overlay(snapshot, _, _) => {
                snapshot_records(snapshot, keys).await
            }
        }
    }
}

async fn snapshot_records(
    snapshot: &dyn MetadataSnapshot,
    keys: &[ObjectKey],
) -> Result<Vec<Option<ObjectRecord>>, MetadataError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let records = closure_phase!("records", keys.len(), snapshot.object_batch(keys).await?);
    validate_records(keys, &records)?;
    Ok(records)
}

fn validate_records(
    keys: &[ObjectKey],
    records: &[Option<ObjectRecord>],
) -> Result<(), MetadataError> {
    // Zipping a short response with the frontier would silently skip work,
    // potentially leaving a live subtree out of the collection mark.
    check_batch_len("object_batch", keys.len(), records.len())?;
    for (key, record) in keys.iter().zip(records) {
        if let Some(record) = record
            && record.key() != key
        {
            return Err(MetadataError::Backend(format!(
                "object_batch returned {} for {key}",
                record.key()
            )));
        }
    }
    Ok(())
}

pub(super) fn check_batch_len(
    operation: &str,
    expected: usize,
    actual: usize,
) -> Result<(), MetadataError> {
    if expected != actual {
        return Err(MetadataError::Backend(format!(
            "{operation} returned {actual} results for {expected} keys"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob(n: usize) -> ObjectRecord {
        let bytes = n.to_le_bytes();
        let id = BlobId::new(crate::Digest::hash(&bytes));
        ObjectRecord::new(ObjectKey::blob(id), id, bytes.len() as u64, Vec::new()).unwrap()
    }

    #[tokio::test]
    async fn repeated_keys_keep_their_parents_across_pages_and_spills() {
        let first = blob(1);
        let second = blob(2);
        let links = (3..TRAVERSAL_PAGE + 3)
            .map(|n| blob(n).key().clone())
            .collect::<Vec<_>>();
        for max_memory_objects in [17, TRAVERSAL_PAGE + 2] {
            let area = SpillArea::new(
                None,
                SpillLimits {
                    max_memory_objects,
                    ..SpillLimits::default()
                },
            );
            let mut queue = TraversalQueue::new(area);
            queue.push_links(Some(first.key()), &links).await.unwrap();
            queue
                .push_links(Some(second.key()), &links[..1])
                .await
                .unwrap();
            assert_eq!(queue.spilled(), max_memory_objects == 17);

            let mut frontier = Frontier::default();
            let keys = frontier
                .load(&mut queue, TRAVERSAL_PAGE)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(keys, links);
            assert!(
                frontier
                    .drain()
                    .all(|(from, _)| from.as_ref() == Some(first.key()))
            );
            // A child discovered while processing page one follows the
            // duplicate already waiting in the queue.
            queue
                .push_links(Some(second.key()), &links[1..2])
                .await
                .unwrap();
            let keys = frontier.load(&mut queue, 1).await.unwrap().unwrap();
            assert_eq!(keys, &links[..1]);
            assert_eq!(
                frontier.drain().next(),
                Some((Some(second.key().clone()), links[0].clone()))
            );
            frontier
                .load(&mut queue, TRAVERSAL_PAGE)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                frontier.drain().next(),
                Some((Some(second.key().clone()), links[1].clone()))
            );
            assert!(
                frontier
                    .load(&mut queue, TRAVERSAL_PAGE)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn staged_and_cached_lookups_agree_on_missing_links_across_pages() {
        let repository = Repository::new(
            crate::MemoryBlobStore::new(),
            crate::MemoryMetadataStore::new().unwrap(),
        );
        let session = repository.mutation_session().await.unwrap();
        let committed = session.stage_blob(b"committed").await.unwrap();
        let committed_record = committed.record().clone();
        session.publish_unrooted(vec![committed]).await.unwrap();
        let snapshot = repository.metadata().snapshot().await.unwrap();

        let mut overlay = (0..TRAVERSAL_PAGE + 3)
            .map(blob)
            .map(|record| (record.key().clone(), record))
            .collect::<BTreeMap<_, _>>();
        let mut links = overlay.keys().cloned().collect::<Vec<_>>();
        let missing = [
            overlay.pop_first().unwrap().0,
            overlay.pop_last().unwrap().0,
        ];
        links.push(committed_record.key().clone());
        links.sort();
        let cache = overlay.clone().into_iter().collect::<HashMap<_, _>>();
        // The partial page lacks the committed record and both missing
        // links. Only the snapshot can distinguish those three misses.
        let empty = BTreeMap::new();
        let partial = RecordSource::Overlay(snapshot.as_ref(), &empty, Some(&cache));
        let committed_key = committed_record.key();
        assert_eq!(
            partial.record(committed_key).await.unwrap().as_ref(),
            Some(&committed_record)
        );
        for key in &missing {
            assert!(partial.record(key).await.unwrap().is_none());
        }
        let mut complete = cache.clone();
        complete.insert(committed_key.clone(), committed_record);
        let staged = RecordSource::Overlay(snapshot.as_ref(), &overlay, None);
        let cached = RecordSource::Cached(&complete);
        for source in [staged, partial, cached] {
            let found = source
                .missing_links(&links)
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(found, missing.each_ref());
        }
    }

    #[test]
    fn malformed_batches_cannot_drop_or_substitute_reachable_records() {
        let record = blob(1);
        let keys = [record.key().clone(), blob(2).key().clone()];
        assert!(validate_records(&keys, &[None]).is_err());
        assert!(validate_records(&keys, &[None, None, None]).is_err());
        assert!(validate_records(&keys, &[None, Some(record.clone())]).is_err());
        validate_records(&keys, &[Some(record), None]).unwrap();
        assert!(check_batch_len("validated_closures", 2, 1).is_err());
    }
}
