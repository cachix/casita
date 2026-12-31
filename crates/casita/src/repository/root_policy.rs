//! Opt-in retention policy for local named roots.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::future::Future;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::TryStreamExt;

use crate::metadata::{MetadataChange, MetadataCheck, MetadataKey, MetadataMutation};
use crate::{NamespaceId, RootName};

use super::{
    BlobGc, BlobStore, CollectionPhase, ConditionalPublishResult, MetadataError, MetadataStore,
    ObjectKey, Repository, RepositoryError, RootBatch,
};

/// Whether disk-pressure collection may release a named root.
///
/// Every root is permanent unless explicitly marked evictable. Ordinary
/// collection preserves both kinds; only the local pressure policy releases
/// evictable roots before collecting their now-unreachable data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RootRetention {
    /// Keep the root until a caller removes it.
    Permanent,
    /// Permit local disk-pressure collection to remove the root.
    Evictable,
}

pub(crate) const POLICY_NAMESPACE: &str = "casita.root-retention.v1";
pub(crate) const PRESSURE_RECOVERY_USED_PERCENT: u8 = 75;

pub(crate) fn policy_key(name: &RootName) -> MetadataKey {
    MetadataKey::new(
        NamespaceId::try_from(POLICY_NAMESPACE).expect("valid internal namespace"),
        name.as_str().as_bytes().to_vec(),
    )
}

pub(crate) fn policy_change(name: &RootName, retention: RootRetention) -> MetadataChange {
    let key = policy_key(name);
    match retention {
        RootRetention::Permanent => MetadataChange::Delete { key },
        RootRetention::Evictable => MetadataChange::Set {
            key,
            value: policy_value(),
        },
    }
}

pub(crate) fn policy_value() -> Bytes {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            elapsed.as_nanos().min(u128::from(u64::MAX)) as u64
        });
    let mut bytes = Vec::with_capacity(9);
    bytes.push(1);
    bytes.extend_from_slice(&nanos.to_be_bytes());
    Bytes::from(bytes)
}

pub(crate) fn last_use(value: &[u8]) -> Option<u64> {
    if value.len() != 9 || value[0] != 1 {
        return None;
    }
    Some(u64::from_be_bytes(value[1..].try_into().ok()?))
}

impl<PS, SS> Repository<PS, SS>
where
    SS: MetadataStore,
{
    /// Read a root's retention policy. Missing roots return `None`.
    pub async fn root_retention(
        &self,
        name: &RootName,
    ) -> Result<Option<RootRetention>, RepositoryError> {
        let snapshot = self.state.snapshot().await?;
        if snapshot.root(name).await?.is_none() {
            return Ok(None);
        }
        if !self.state.supports_root_retention() {
            return Ok(Some(RootRetention::Permanent));
        }
        let policy = snapshot.get(&[policy_key(name)]).await?;
        Ok(Some(if policy[0].as_deref().and_then(last_use).is_some() {
            RootRetention::Evictable
        } else {
            RootRetention::Permanent
        }))
    }

    /// Change the retention policy of an existing local root.
    ///
    /// The update checks the root's current target and retries a changed
    /// revision. A removed root is never recreated by this operation.
    pub async fn set_root_retention(
        &self,
        name: &RootName,
        retention: RootRetention,
    ) -> Result<(), RepositoryError> {
        if !self.state.supports_root_retention() {
            return Err(RepositoryError::Metadata(
                MetadataError::UnsupportedMetadata,
            ));
        }
        loop {
            let snapshot = self.state.snapshot().await?;
            let target = snapshot
                .root(name)
                .await?
                .ok_or_else(|| RepositoryError::Absent(format!("root {name}")))?;
            let mutation = MetadataMutation::with_metadata(
                vec![MetadataCheck::Root {
                    name: name.clone(),
                    expected: Some(target),
                }],
                vec![policy_change(name, retention)],
            )?;
            match self.state.commit(&snapshot.revision(), mutation).await {
                Ok(_) => return Ok(()),
                Err(MetadataError::StaleRevision { .. }) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Record a successful use of an evictable root for pressure eviction order.
    pub async fn touch_root(
        &self,
        name: &RootName,
        target: &ObjectKey,
    ) -> Result<(), RepositoryError> {
        self.touch_roots(&[(name, target)]).await
    }

    /// Record successful uses in input order. Each bounded transaction checks
    /// both the target and the previous policy. A stale hit is skipped without
    /// losing the other updates. Earlier groups can commit before an error.
    pub async fn touch_roots(
        &self,
        mut roots: &[(&RootName, &ObjectKey)],
    ) -> Result<(), RepositoryError> {
        if !self.state.supports_root_retention() {
            return Ok(());
        }
        while !roots.is_empty() {
            // A mutation may change a policy only once. Start a new group at
            // a repeated name so even different targets retain request order.
            let mut seen = BTreeSet::new();
            let count = roots
                .iter()
                .take(64)
                .take_while(|(name, _)| seen.insert(*name))
                .count();
            let (group, rest) = roots.split_at(count);
            roots = rest;
            let keys: Vec<_> = group.iter().map(|(name, _)| policy_key(name)).collect();
            let current = self.state.get_records(&keys).await?;
            let mut pending = Vec::new();
            for ((&(name, target), key), value) in group.iter().zip(keys).zip(current) {
                if let Some(old) = value.filter(|v| last_use(v).is_some()) {
                    pending.push((name, target, key, old));
                }
            }
            while !pending.is_empty() {
                let mut checks = Vec::with_capacity(2 * pending.len());
                let mut changes = Vec::with_capacity(pending.len());
                for &(name, target, ref key, ref old) in &pending {
                    checks.push(MetadataCheck::Root {
                        name: name.clone(),
                        expected: Some(target.clone()),
                    });
                    checks.push(MetadataCheck::Record {
                        key: key.clone(),
                        expected: Some(old.clone()),
                    });
                    changes.push(MetadataChange::Set {
                        key: key.clone(),
                        value: policy_value(),
                    });
                }
                let mutation = MetadataMutation::with_metadata(checks, changes)?;
                match self.state.commit_checked(mutation).await {
                    Ok(_) => break,
                    Err(MetadataError::CheckFailed { index }) => {
                        // Each hit has two checks in the same order as pending.
                        // Preserve the newer policy and retry only unaffected hits.
                        pending.remove(index / 2);
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(())
    }
}

impl<PS, SS> Repository<PS, SS>
where
    PS: BlobStore,
    SS: MetadataStore + 'static,
{
    /// Set a root only while its target matches `expected`, including absence.
    ///
    /// A mismatch publishes nothing and returns the observed value. Unrelated
    /// revision changes are retried under the normal publication budget. The
    /// target closure is verified before publication. An optional retention
    /// policy changes in the same commit and requires a local metadata backend;
    /// omitting it preserves the existing policy.
    ///
    /// This compares the current target, not its history: removing and
    /// recreating a name with the same target can satisfy the expectation.
    pub async fn set_root_if_matches(
        &self,
        name: RootName,
        target: ObjectKey,
        expected: Option<ObjectKey>,
        retention: Option<RootRetention>,
    ) -> Result<ConditionalPublishResult, RepositoryError> {
        if retention.is_some() && !self.state.supports_root_retention() {
            return Err(MetadataError::UnsupportedMetadata.into());
        }
        let mut batch = RootBatch::new();
        batch.expect(name.clone(), expected);
        match retention {
            Some(retention) => batch.set_with_retention(name, target, retention),
            None => batch.set(name, target),
        };
        self.mutation_session()
            .await?
            .publish_root_batch(Vec::new(), batch)
            .await
    }

    /// Set a root and its retention policy in one local publication.
    pub async fn set_root_with_retention(
        &self,
        name: RootName,
        target: ObjectKey,
        retention: RootRetention,
    ) -> Result<(), RepositoryError> {
        if !self.state.supports_root_retention() {
            return Err(RepositoryError::Metadata(
                MetadataError::UnsupportedMetadata,
            ));
        }
        let _hold = self
            .retention_hold_for(&BTreeSet::from([target.clone()]))
            .await?;
        let mut batch = RootBatch::new();
        batch.set_with_retention(name, target, retention);
        self.mutation_session()
            .await?
            .publish_root_batch(Vec::new(), batch)
            .await?;
        Ok(())
    }
}

// Always give a single large artifact a chance to resolve pressure alone.
const MAX_EVICTION_BATCH: usize = 256;

// Order by last use, then canonical name. Keep the exact target and policy
// bytes from selection to guard against a concurrent repoint or touch.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Candidate {
    used: u64,
    name: RootName,
    target: ObjectKey,
    policy: Bytes,
}

impl<PS, SS> Repository<PS, SS>
where
    PS: BlobGc + 'static,
    SS: MetadataStore + 'static,
{
    /// Release least recently used evictable roots until disk pressure eases.
    /// The local profile calls this after collecting already-unreachable data.
    pub(crate) async fn evict_roots_under_pressure(
        &self,
        path: &Path,
    ) -> Result<usize, RepositoryError> {
        self.evict_roots_until(|| crate::collection::probe_disk_usage(path))
            .await
    }

    pub(crate) async fn evict_roots_until<F, Fut>(
        &self,
        mut probe: F,
    ) -> Result<usize, RepositoryError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<crate::DiskUsage, RepositoryError>>,
    {
        if !self.state.supports_root_retention() {
            return Ok(0);
        }
        let limit = MAX_EVICTION_BATCH.min(self.limits.max_root_changes);
        if limit == 0
            || !probe()
                .await?
                .used_percent_at_least(PRESSURE_RECOVERY_USED_PERCENT)
        {
            return Ok(0);
        }

        let scan = CollectionPhase::new("pressure_candidates");
        let mut candidates = self.eviction_candidates().await?;
        drop(scan);
        let mut step = 1;
        let mut batch_size = step;
        let mut released = 0;
        while !candidates.is_empty() {
            let release = CollectionPhase::new("pressure_release");
            let mut batch = Vec::with_capacity(batch_size);
            while batch.len() < batch_size
                && let Some(Reverse(candidate)) = candidates.pop()
            {
                batch.push(candidate);
            }
            let removed = self.evict_batch(batch).await?;
            drop(release);
            if removed == 0 {
                continue;
            }
            released += removed;
            tracing::info!(removed, released, "evicted roots under disk pressure");
            let vacuum = CollectionPhase::new("pressure_vacuum");
            self.try_vacuum().await?;
            drop(vacuum);
            let usage = probe().await?;
            if !usage.used_percent_at_least(PRESSURE_RECOVERY_USED_PERCENT) {
                break;
            }

            // At or above the collection threshold, combine consecutive
            // doubling steps if both fit. At the default cap this combines
            // 2+4, 8+16 and 32+64, then returns to 128 and 256. Keeping the
            // original boundaries lets a falling disk reading resume the
            // smaller steps immediately after any combined batch.
            step = (step * 2).min(limit);
            batch_size = step;
            if usage.used_percent_at_least(crate::collection::DEFAULT_DISK_PRESSURE_USED_PERCENT)
                && step * 3 <= limit
            {
                step *= 2;
                batch_size += step;
            }
        }
        Ok(released)
    }

    // Scan once per pressure pass. Heap construction is linear and only the
    // candidates we actually need pay for ordering. Release the read snapshot
    // before any writes or vacuum so it cannot hold back WAL reclamation.
    async fn eviction_candidates(&self) -> Result<BinaryHeap<Reverse<Candidate>>, RepositoryError> {
        let snapshot = self.state.snapshot().await?;
        let prefix = MetadataKey::new(
            NamespaceId::try_from(POLICY_NAMESPACE).expect("valid internal namespace"),
            Bytes::new(),
        );
        // Both indexes use canonical name byte order. Merge them without
        // point reads or a second in-memory index. With no policies the
        // lazy root stream is never polled.
        let mut roots = snapshot.roots();
        let mut root: Option<crate::RootRecord> = None;
        let mut after: Option<Bytes> = None;
        let mut candidates = Vec::new();
        loop {
            // scan returns one extra record for pagination. Consume it too.
            let page = snapshot
                .scan(
                    &prefix,
                    after.as_deref(),
                    crate::metadata::records::MAX_PAGE - 1,
                )
                .await?;
            let Some(last) = page.last() else { break };
            after = Some(last.key.key.clone());
            for record in page {
                let Some(used) = last_use(&record.value) else {
                    continue;
                };
                let name = record.key.key.as_ref();
                while root
                    .as_ref()
                    .is_none_or(|r| r.name().as_str().as_bytes() < name)
                {
                    root = roots.try_next().await?;
                    if root.is_none() {
                        return Ok(BinaryHeap::from(candidates));
                    }
                }
                if let Some(r) = &root
                    && r.name().as_str().as_bytes() == name
                {
                    candidates.push(Reverse(Candidate {
                        used,
                        name: r.name().clone(),
                        target: r.target().clone(),
                        policy: record.value,
                    }));
                }
            }
        }
        Ok(BinaryHeap::from(candidates))
    }

    async fn evict_batch(&self, mut batch: Vec<Candidate>) -> Result<usize, RepositoryError> {
        while !batch.is_empty() {
            let mut checks = Vec::with_capacity(batch.len() * 2);
            let mut changes = Vec::with_capacity(batch.len());
            for candidate in &batch {
                checks.push(MetadataCheck::Root {
                    name: candidate.name.clone(),
                    expected: Some(candidate.target.clone()),
                });
                checks.push(MetadataCheck::Record {
                    key: policy_key(&candidate.name),
                    expected: Some(candidate.policy.clone()),
                });
                // Retention-aware stores delete the policy with its root.
                changes.push(MetadataChange::RemoveRoot {
                    name: candidate.name.clone(),
                });
            }
            let mutation = MetadataMutation::with_metadata(checks, changes)?;
            match self.state.commit_checked(mutation).await {
                Ok(result) => return Ok(result.roots_changed),
                // Both checks refer to the same candidate. Leave a changed
                // name for the next pressure pass and retry the others.
                Err(MetadataError::CheckFailed { index }) if index / 2 < batch.len() => {
                    batch.swap_remove(index / 2);
                    // A writer may have touched an entire build at once.
                    // Discard all stale policies in one read instead of
                    // submitting a failing transaction per sibling. The
                    // remaining comparisons still run under the write lock.
                    if !batch.is_empty() {
                        let keys = batch
                            .iter()
                            .map(|c| policy_key(&c.name))
                            .collect::<Vec<_>>();
                        let current = self.state.get_records(&keys).await?;
                        if current.len() != batch.len() {
                            return Err(MetadataError::Backend(format!(
                                "get_records returned {} results for {} keys",
                                current.len(),
                                batch.len()
                            ))
                            .into());
                        }
                        let mut current = current.into_iter();
                        batch.retain(|c| current.next().flatten().as_ref() == Some(&c.policy));
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(0)
    }
}

// Replay an explicit schedule in the standalone benchmark only. Both arms
// use the same scan, conditional removal and vacuum. The fixture has no
// concurrent writers, so every candidate must still match at commit.
#[cfg(all(test, unix))]
impl Repository<crate::ChunkedBlobStore, crate::TursoMetadataStore> {
    pub(super) async fn measure_eviction_batches(&self, growth: &[usize]) -> Vec<(usize, u128)> {
        let start = std::time::Instant::now();
        let mut candidates = self.eviction_candidates().await.unwrap();
        let mut sizes = growth
            .iter()
            .copied()
            .chain(std::iter::repeat(MAX_EVICTION_BATCH));
        let mut released = 0;
        let mut checkpoints = Vec::new();
        while !candidates.is_empty() {
            let size = sizes.next().unwrap();
            assert!((1..=MAX_EVICTION_BATCH.min(self.limits.max_root_changes)).contains(&size));
            let count = size.min(candidates.len());
            let batch = (0..count).map(|_| candidates.pop().unwrap().0).collect();
            let removed = self.evict_batch(batch).await.unwrap();
            assert_eq!(removed, count);
            released += removed;
            self.try_vacuum().await.unwrap();
            checkpoints.push((released, start.elapsed().as_nanos()));
        }
        checkpoints
    }
}
