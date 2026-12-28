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
        let stamp = self
            .cache
            .then(|| Bytes::copy_from_slice(&generation.to_be_bytes()));
        let policies: Vec<_> = self
            .records
            .iter()
            .filter(|(key, _)| eligible(key))
            .map(|(key, value)| {
                let policy = value.as_ref().and(stamp.as_ref()).cloned();
                (policy_key(key), policy)
            })
            .collect();
        self.records.extend(policies);
    }
}

/// Group independent cache records by namespace and binary key to reduce
/// index page rewrites during bulk population and replacement.
///
/// Each item contains a record and optionally the old blob root to remove
/// with it. All input is validated before yielding the first batch. Duplicate
/// keys or root names are rejected even across batch boundaries.
///
/// Use the same grouping for subsequent full replacements. Scattering the
/// replacements across the index can outweigh the initial write savings.
///
/// Pass each batch separately to [`crate::Repository::commit_cache`]. Each
/// commit is atomic and independently visible, advances the generation and
/// determines eviction age. Earlier commits survive a later failure. Only
/// use this when publication order is flexible. Keep dependent changes and
/// their optimistic checks in one cache commit. Supply a root check if a
/// concurrent update must prevent removal. Planning takes no snapshot.
///
/// `max_records` counts sets (1 to 4096). `max_bytes` counts stored key
/// and value bytes (1 to 16 MiB), excluding namespaces and root names.
/// The 4096-change limit counts each root removal separately. Checks added
/// at commit time share the commit byte limit. Sorting retains the whole
/// input in memory. Payloads are moved without copying. No I/O is performed.
/// For values available on demand, use [`cache_population_batches_with`].
#[cfg(feature = "experimental")]
pub fn cache_population_batches(
    entries: Vec<(super::MetadataRecord, Option<crate::RootName>)>,
    max_records: usize,
    max_bytes: usize,
) -> Result<impl Iterator<Item = Vec<MetadataChange>>, MetadataError> {
    // Existing records never need a second allocation or a fallible load.
    let batches = population_batches(
        entries,
        max_records,
        max_bytes,
        |(record, root)| (&record.key, record.value.len(), root.as_ref()),
        Ok::<_, std::convert::Infallible>,
    )?;
    Ok(batches.map(Result::unwrap))
}

/// An independent cache record whose value can be produced on demand.
///
/// Keep `source` small, for example a file offset or a row number. The planner
/// retains the sources, keys and root names until it reaches their batches.
#[cfg(feature = "experimental")]
#[derive(Debug, Clone)]
pub struct CachePopulationSource<T> {
    /// Application key to publish.
    pub key: MetadataKey,
    /// Exact number of stored value bytes, after any application compression.
    pub value_len: usize,
    /// Optional old blob root to remove atomically with the set.
    pub old_root: Option<crate::RootName>,
    /// Passed to the loader once, in key order.
    pub source: T,
}

/// Plan the same ordered commits as [`cache_population_batches`], loading
/// only the values in the requested batch.
///
/// The same limits and independent publication rules apply. Keys, declared
/// lengths and root names are checked before any call to `load`. Consume and
/// commit one batch at a time to bound the live value bytes by `max_bytes`.
/// The keys, root names and sources for the whole population must fit in memory.
///
/// The synchronous loader receives the key and its source. Use a stable
/// source for the duration of iteration. A loader error or a length mismatch
/// discards the incomplete batch and ends iteration after returning the error.
/// Earlier commits remain visible. Add checks to [`crate::Repository::commit_cache`]
/// when a concurrent replacement should prevent publication or root removal.
#[cfg(feature = "experimental")]
pub fn cache_population_batches_with<T, E: From<MetadataError>>(
    entries: Vec<CachePopulationSource<T>>,
    max_records: usize,
    max_bytes: usize,
    mut load: impl FnMut(&MetadataKey, T) -> Result<Bytes, E>,
) -> Result<impl Iterator<Item = Result<Vec<MetadataChange>, E>>, MetadataError> {
    population_batches(
        entries,
        max_records,
        max_bytes,
        |entry| (&entry.key, entry.value_len, entry.old_root.as_ref()),
        move |entry| {
            let value = load(&entry.key, entry.source)?;
            if value.len() != entry.value_len {
                return Err(records::invalid("cache value length differs from plan").into());
            }
            Ok((
                super::MetadataRecord {
                    key: entry.key,
                    value,
                },
                entry.old_root,
            ))
        },
    )
}

#[cfg(feature = "experimental")]
fn population_batches<T, E>(
    mut entries: Vec<T>,
    max_records: usize,
    max_bytes: usize,
    describe: impl Fn(&T) -> (&MetadataKey, usize, Option<&crate::RootName>),
    mut materialize: impl FnMut(T) -> Result<(super::MetadataRecord, Option<crate::RootName>), E>,
) -> Result<impl Iterator<Item = Result<Vec<MetadataChange>, E>>, MetadataError> {
    if !(1..=records::MAX_BATCH).contains(&max_records)
        || !(1..=records::MAX_BATCH_BYTES).contains(&max_bytes)
    {
        return Err(records::invalid("invalid cache population batch limits"));
    }
    let mut names = std::collections::BTreeSet::new();
    for entry in &entries {
        let (key, value_len, root) = describe(entry);
        if !eligible(key) {
            return Err(records::invalid("invalid inline cache key"));
        }
        if value_len > records::MAX_VALUE_BYTES || key.key.len() + value_len > max_bytes {
            return Err(records::invalid(
                "cache record exceeds the batch or value limit",
            ));
        }
        if let Some(name) = root
            && !names.insert(name)
        {
            return Err(records::invalid("duplicate root change"));
        }
    }
    drop(names);
    entries.sort_unstable_by(|a, b| describe(a).0.cmp(describe(b).0));
    if entries
        .windows(2)
        .any(|pair| describe(&pair[0]).0 == describe(&pair[1]).0)
    {
        return Err(records::invalid("duplicate metadata change"));
    }

    let mut remaining = Some(entries.into_iter().peekable());
    Ok(std::iter::from_fn(move || {
        let entries = remaining.as_mut()?;
        entries.peek()?;
        let mut batch = Vec::new();
        let mut bytes = 0;
        for _ in 0..max_records {
            let Some(entry) = entries.peek() else {
                break;
            };
            let (key, value_len, root) = describe(entry);
            bytes += key.key.len() + value_len;
            if bytes > max_bytes
                || batch.len() + 1 + usize::from(root.is_some()) > records::MAX_BATCH
            {
                break;
            }
            let (record, root) = match materialize(entries.next().expect("peeked record")) {
                Ok(pair) => pair,
                Err(error) => {
                    remaining = None;
                    return Some(Err(error));
                }
            };
            batch.push(MetadataChange::Set {
                key: record.key,
                value: record.value,
            });
            if let Some(name) = root {
                batch.push(MetadataChange::RemoveRoot { name });
            }
        }
        Some(Ok(batch))
    }))
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Candidate {
    generation: u64,
    key: MetadataKey,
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
    Some(Candidate {
        generation: u64::from_be_bytes(stamp.try_into().ok()?),
        key,
    })
}

// Schema 7 writers clear or replace the policy in the same commit as the
// value. Checking the write generation protects identical replacements
// without reading payloads or conflicting with unrelated writes.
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
    drop(snapshot);
    let mut selected = oldest.into_vec();
    while !selected.is_empty() {
        let mut checks = Vec::with_capacity(selected.len());
        let mut changes = Vec::with_capacity(selected.len());
        for item in &selected {
            checks.push(MetadataCheck::Record {
                key: policy_key(&item.key),
                expected: Some(Bytes::copy_from_slice(&item.generation.to_be_bytes())),
            });
            changes.push(MetadataChange::Delete {
                key: item.key.clone(),
            });
        }
        let mutation = MetadataMutation::with_metadata(checks, changes)?;
        match store.commit_checked(mutation).await {
            Ok(_) => return Ok(selected.len()),
            Err(MetadataError::CheckFailed { index }) => {
                // Every conflict removes one candidate, bounding retries.
                selected.swap_remove(index);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(0)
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
    async fn trim_skips_changed_entries_and_ignores_unrelated_writes() {
        async fn check(store: &impl MetadataStore) {
            let key = |n: u8| MetadataKey::new("example.eval.v1".parse().unwrap(), vec![n]);
            let cache = |range: std::ops::Range<u8>| {
                let changes = range.map(|n| set(&key(n), "same")).collect();
                MetadataMutation::cache(vec![], changes).unwrap()
            };
            // Exercise the batched local path and the single-record path.
            store.commit_checked(cache(0..64)).await.unwrap();
            let old = store.snapshot().await.unwrap();
            store.commit_checked(cache(0..1)).await.unwrap();
            let permanent =
                MetadataMutation::with_metadata(vec![], vec![set(&key(1), "same")]).unwrap();
            store.commit_checked(permanent).await.unwrap();
            store.commit_checked(cache(64..65)).await.unwrap();
            assert_eq!(trim_snapshot(store, old, 64).await.unwrap(), 62);
            let keys = [key(0), key(1), key(2), key(64)];
            let same = Some(Bytes::from_static(b"same"));
            assert_eq!(
                store.get_records(&keys).await.unwrap(),
                [same.clone(), same.clone(), None, same.clone()]
            );

            let old = store.snapshot().await.unwrap();
            store.commit_checked(cache(65..66)).await.unwrap();
            assert_eq!(trim_snapshot(store, old, 2).await.unwrap(), 2);
            assert_eq!(
                store.get_records(&keys).await.unwrap(),
                [None, same, None, None]
            );
        }
        check(&MemoryMetadataStore::new().unwrap()).await;
        let dir = tempfile::tempdir().unwrap();
        let local = crate::metadata::TursoMetadataStore::open(dir.path().join("repo.sqlite"))
            .await
            .unwrap();
        check(&local).await;
    }
}
