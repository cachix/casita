//! Evictable inline values remain ordinary application records. Keep only a
//! small index of write generations in a reserved namespace, never payloads,
//! leases or roots. A reader does exactly the same work as for a durable key.
use super::{
    MetadataChange, MetadataCheck, MetadataError, MetadataKey, MetadataMutation, MetadataStore,
    records,
};
use crate::NamespaceId;
use bytes::Bytes;
use std::collections::BinaryHeap;

pub(crate) const POLICY_NAMESPACE: &str = "casita.record-retention.v1";
pub(crate) const MAX_TRIM: usize = 256;

fn policy(key: impl Into<Bytes>) -> MetadataKey {
    MetadataKey::new(
        POLICY_NAMESPACE.parse().expect("valid internal namespace"),
        key,
    )
}

fn eligible(key: &MetadataKey) -> bool {
    let namespace = key.namespace.as_str();
    !namespace.starts_with("casita.")
        && namespace.len() + 1 + key.key.len() <= records::MAX_KEY_BYTES
}

// Namespace IDs cannot contain NUL. The remaining bytes are uninterpreted,
// including an empty key, embedded NULs and invalid UTF-8.
fn policy_key(key: &MetadataKey) -> MetadataKey {
    policy(policy_bytes(key))
}

pub(super) fn policy_bytes(key: &MetadataKey) -> Vec<u8> {
    debug_assert!(eligible(key));
    let namespace = key.namespace.as_str();
    let mut bytes = Vec::with_capacity(namespace.len() + 1 + key.key.len());
    bytes.extend_from_slice(namespace.as_bytes());
    bytes.push(0);
    bytes.extend_from_slice(&key.key);
    bytes
}

pub(super) fn stamp(generation: u64, value: &[u8]) -> [u8; 40] {
    let mut stamp = [0; 40];
    stamp[..8].copy_from_slice(&generation.to_be_bytes());
    // An older writer can replace a record without clearing its marker.
    // Never authorize deletion of different bytes.
    stamp[8..].copy_from_slice(blake3::hash(value).as_bytes());
    stamp
}

impl MetadataMutation {
    pub(crate) fn cache(
        checks: Vec<MetadataCheck>,
        changes: Vec<MetadataChange>,
    ) -> Result<Self, MetadataError> {
        let mut mutation = Self::with_metadata(checks, changes)?;
        if mutation
            .roots
            .values()
            .any(|change| matches!(change, super::RootChange::Set { .. }))
        {
            return Err(records::invalid("a cache batch cannot set roots"));
        }
        if !mutation.records.keys().all(eligible) {
            return Err(records::invalid(
                "inline cache requires an application namespace and at most 4096 bytes for namespace, separator and key",
            ));
        }
        mutation.cache = true;
        Ok(mutation)
    }

    // Run after checking conditions, before preparing any root policies.
    // Replacing a value through the normal API makes it permanent, including
    // an identical replacement. Deletes cannot leave an active policy behind.
    pub(super) fn prepare_cache_policies(&mut self, generation: u64) {
        let policies: Vec<_> = self
            .records
            .iter()
            .filter(|(key, _)| eligible(key))
            .map(|(key, value)| {
                let stamp = value
                    .as_ref()
                    .filter(|_| self.cache)
                    .map(|value| Bytes::copy_from_slice(&stamp(generation, value)));
                (policy_key(key), stamp)
            })
            .collect();
        self.records.extend(policies);
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Candidate {
    generation: u64,
    key: MetadataKey,
    digest: [u8; 32],
}

fn candidate(index: &MetadataKey, stamp: &[u8]) -> Option<Candidate> {
    let split = index.key.iter().position(|&b| b == 0)?;
    let namespace: NamespaceId = std::str::from_utf8(&index.key[..split])
        .ok()?
        .parse()
        .ok()?;
    let key = MetadataKey::new(namespace, index.key.slice(split + 1..));
    if !eligible(&key) {
        return None;
    }
    let (generation, digest) = stamp.split_at_checked(8)?;
    Some(Candidate {
        generation: u64::from_be_bytes(generation.try_into().ok()?),
        key,
        digest: digest.try_into().ok()?,
    })
}

// Bound selection independently of repository size. Only read value bytes
// for selected records. A revision check covers both the value and the
// policy, including replacement with identical bytes or a permanent write.
pub(crate) async fn trim(store: &impl MetadataStore, limit: usize) -> Result<usize, MetadataError> {
    if !store.supports_record_retention() {
        return Err(MetadataError::UnsupportedMetadata);
    }
    if limit == 0 {
        return Ok(0);
    }
    if limit > MAX_TRIM {
        return Err(records::invalid("inline cache trim exceeds 256 records"));
    }
    trim_snapshot(store, store.snapshot().await?, limit).await
}

async fn trim_snapshot(
    store: &impl MetadataStore,
    snapshot: std::sync::Arc<dyn super::MetadataSnapshot>,
    limit: usize,
) -> Result<usize, MetadataError> {
    let prefix = policy(Bytes::new());
    let mut oldest = BinaryHeap::with_capacity(limit + 1);
    let mut after: Option<Bytes> = None;
    loop {
        let page = snapshot
            .scan(&prefix, after.as_deref(), records::MAX_PAGE - 1)
            .await?;
        let Some(last) = page.last() else { break };
        after = Some(last.key.key.clone());
        for record in page {
            if let Some(item) = candidate(&record.key, &record.value) {
                oldest.push(item);
                if oldest.len() > limit {
                    oldest.pop();
                }
            }
        }
    }
    let mut mutation = MetadataMutation::new();
    let mut removed = 0;
    for group in oldest
        .as_slice()
        .chunks(records::MAX_BATCH_BYTES / records::MAX_VALUE_BYTES)
    {
        let keys: Vec<_> = group.iter().map(|item| item.key.clone()).collect();
        let values = snapshot.get(&keys).await?;
        for (item, value) in group.iter().zip(values) {
            if value.is_some_and(|bytes| blake3::hash(&bytes).as_bytes() == &item.digest) {
                mutation.records.insert(item.key.clone(), None);
                removed += 1;
            } else {
                // A legacy overwrite or delete only invalidates the hint.
                mutation.records.insert(policy_key(&item.key), None);
            }
        }
    }
    if mutation.records.is_empty() {
        return Ok(0);
    }
    let revision = snapshot.revision();
    drop(snapshot);
    match store.commit(&revision, mutation).await {
        Ok(_) => Ok(removed),
        Err(MetadataError::StaleRevision { .. }) => Ok(0),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::MemoryMetadataStore;

    fn set(key: &MetadataKey, value: &'static str) -> MetadataChange {
        MetadataChange::Set {
            key: key.clone(),
            value: value.into(),
        }
    }

    #[tokio::test]
    async fn stale_selection_cannot_delete_an_identical_replacement() {
        let store = MemoryMetadataStore::new().unwrap();
        let key = MetadataKey::new("example.eval.v1".parse().unwrap(), "slot");
        let write = || MetadataMutation::cache(vec![], vec![set(&key, "same")]).unwrap();
        store.commit_checked(write()).await.unwrap();
        let old = store.snapshot().await.unwrap();
        store.commit_checked(write()).await.unwrap();
        assert_eq!(trim_snapshot(&store, old, 1).await.unwrap(), 0);
        assert_eq!(
            store.get_records(&[key]).await.unwrap(),
            [Some("same".into())]
        );
        assert_eq!(trim(&store, 1).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn legacy_overwrite_invalidates_only_the_marker() {
        let store = MemoryMetadataStore::new().unwrap();
        let key = MetadataKey::new("example.eval.v1".parse().unwrap(), "slot");
        let marker = policy_key(&key);
        let write = MetadataMutation::cache(vec![], vec![set(&key, "old")]).unwrap();
        store.commit_checked(write).await.unwrap();
        let stamp = store
            .get_records(std::slice::from_ref(&marker))
            .await
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        // Simulate a writer predating retention that left the old marker.
        let replace = MetadataMutation::with_metadata(vec![], vec![set(&key, "new")]).unwrap();
        store.commit_checked(replace).await.unwrap();
        let mut restore = MetadataMutation::new();
        restore.records.insert(marker.clone(), Some(stamp));
        store.commit_checked(restore).await.unwrap();
        assert_eq!(trim(&store, 1).await.unwrap(), 0);
        assert_eq!(
            store.get_records(&[key, marker]).await.unwrap(),
            [Some("new".into()), None]
        );
    }
}
