//! Bounded graph verification and format relation views.

use super::*;

/// Semantic result of checking one object's complete forward graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClosureStatus {
    /// Every reachable record and payload exists and all format relations hold.
    Complete {
        /// Distinct objects traversed, including the root itself.
        ///
        /// The traversal spills past its memory budget, so the set itself is
        /// deliberately not returned: a complete closure can be larger than
        /// the process that verified it.
        objects: usize,
    },
    /// One deterministic reachable boundary is absent.
    Missing {
        /// Object containing the missing link, or `None` for the requested
        /// root itself.
        from: Option<ObjectKey>,
        /// First missing key in breadth-first canonical traversal.
        missing: ObjectKey,
    },
    /// An object, payload, or intrinsic direct-link relation is invalid.
    Invalid {
        /// Object at which validation failed.
        object: ObjectKey,
        /// Stable human-readable reason; callers classify the variant rather
        /// than parsing this text.
        reason: String,
    },
    /// A reachable namespace has no registered verifier.
    Unsupported {
        /// Object that selected the unavailable namespace.
        object: ObjectKey,
    },
}

impl<PS, SS> Repository<PS, SS> {
    /// What one closure verification needs from this repository.
    pub(super) fn closure_verifier(&self) -> ClosureVerifier<'_, PS> {
        ClosureVerifier {
            payloads: &self.payloads,
            formats: &self.formats,
            limits: &self.limits,
            area: self.spill_area(),
            proven: None,
            page: None,
        }
    }
}

impl<PS, SS> Repository<PS, SS>
where
    PS: BlobStore,
    SS: MetadataStore,
{
    /// Verify a committed graph against one immutable state snapshot.
    #[tracing::instrument(name = "repository.verify_closure", skip_all)]
    pub async fn verify_closure(&self, root: &ObjectKey) -> Result<ClosureStatus, RepositoryError> {
        self.retention_hold_for(&BTreeSet::from([root.clone()]))
            .await?
            .verify_closure(root)
            .await
    }

    /// Check a committed graph is complete, trusting closures already verified.
    ///
    /// This is a fast precondition check rather than a fresh audit: closures
    /// already verified for the snapshot may be trusted, and a present
    /// built-in raw or Git blob is complete without reading its payload.
    pub async fn verify_closure_incremental(
        &self,
        root: &ObjectKey,
    ) -> Result<ClosureStatus, RepositoryError> {
        self.retention_hold_for(&BTreeSet::from([root.clone()]))
            .await?
            .verify_closure_incremental(root)
            .await
    }
}

/// What one closure verification needs from its repository.
pub(super) struct ClosureVerifier<'a, PS> {
    pub(super) payloads: &'a PS,
    pub(super) formats: &'a FormatRegistry,
    pub(super) limits: &'a FormatLimits,
    pub(super) area: SpillArea,
    /// Objects whose complete closures earlier walks proved against this same
    /// snapshot and overlay. An incremental walk stops at them and adds every
    /// object it verifies. A walk that does not complete may leave partial
    /// proofs behind, so callers must discard the set after any such status.
    pub(super) proven: Option<&'a mut SpillSet<ObjectKey>>,
    pub(super) page: Option<&'a PublicationPage>,
}

impl<'a, PS> ClosureVerifier<'a, PS> {
    /// Share proofs with the other walks of one publication attempt.
    pub(super) fn with_proofs(mut self, proven: &'a mut SpillSet<ObjectKey>) -> Self {
        self.proven = Some(proven);
        self
    }
}

/// Bounded read-ahead for several walks over one pinned snapshot and
/// staging overlay. Only metadata is shared here. The original per-root
/// walks still own validation order, traversal limits and witness policy.
#[derive(Default)]
pub(super) struct PublicationPage {
    records: HashMap<ObjectKey, ObjectRecord>,
    validated: BTreeSet<ObjectKey>,
}

impl PublicationPage {
    // Cover a binding, manifest, directory and child without speculatively
    // following long chains when only a few roots remain.
    pub(super) const LEVELS: usize = 4;

    pub(super) async fn load(
        snapshot: &dyn MetadataSnapshot,
        overlay: &BTreeMap<ObjectKey, ObjectRecord>,
        formats: &FormatRegistry,
        walks: &[(ObjectKey, bool)],
        capacity: usize,
        traversal_limit: usize,
    ) -> Result<Option<Self>, RepositoryError> {
        #[cfg(test)]
        if bulk_closure::per_root() {
            return Ok(None);
        }
        if walks.len() < 2 || traversal_limit < 2 {
            return Ok(None);
        }
        let source = RecordSource::Overlay(snapshot, overlay, None);
        let mut page = Self::default();
        let mut pending = walks
            .iter()
            .map(|(key, _)| key.clone())
            .collect::<BTreeSet<_>>();
        let mut remaining = capacity;
        for _ in 0..Self::LEVELS.min(traversal_limit) {
            if pending.is_empty() {
                break;
            }
            let keys = std::mem::take(&mut pending).into_iter().collect::<Vec<_>>();
            remaining -= keys.len();
            let found = source.batch(&keys).await?;
            let mut check = Vec::new();
            for record in found.into_iter().flatten() {
                if !formats.intrinsically_complete(&record) {
                    check.push(record.key().clone());
                }
                page.records.insert(record.key().clone(), record);
            }
            if check.is_empty() {
                break;
            }
            let flags = validated_closures(snapshot, &check).await?;
            for (key, valid) in check.into_iter().zip(flags) {
                if valid {
                    page.validated.insert(key);
                } else if pending.len() < remaining {
                    for link in page.records[&key].links() {
                        if !page.records.contains_key(link) {
                            pending.insert(link.clone());
                            if pending.len() == remaining {
                                break;
                            }
                        }
                    }
                }
            }
        }
        Ok(Some(page))
    }

    // A fully covered batch can skip snapshot reads entirely. Other
    // batches still reuse individual hits through the overlay.
    fn covers(&self, keys: &[ObjectKey]) -> bool {
        keys.len() <= self.records.len() && keys.iter().all(|key| self.records.contains_key(key))
    }
}

async fn validated_closures(
    snapshot: &dyn MetadataSnapshot,
    keys: &[ObjectKey],
) -> Result<Vec<bool>, MetadataError> {
    let validated = closure_phase!(
        "validated",
        keys.len(),
        snapshot.validated_closures(keys).await?
    );
    traversal::check_batch_len("validated_closures", keys.len(), validated.len())?;
    Ok(validated)
}

/// Verify one closure, optionally recording every verified key in `union`.
///
/// The visited set and work queue spill to local storage past their memory
/// budget, so the largest verifiable graph is bounded by the traversal limits
/// rather than by process memory. Visit order, and therefore the exact
/// [`ClosureStatus`] reported for a broken graph, is the same either way.
pub(super) async fn verify_closure_against<PS: BlobStore>(
    verifier: ClosureVerifier<'_, PS>,
    snapshot: &dyn MetadataSnapshot,
    overlay: &BTreeMap<ObjectKey, ObjectRecord>,
    root: &ObjectKey,
    union: Option<&mut SpillSet<ObjectKey>>,
) -> Result<ClosureStatus, RepositoryError> {
    verify_closure_with(
        verifier,
        snapshot,
        overlay,
        root,
        union,
        ClosureAudit::Exhaustive,
        None,
    )
    .await
}

/// How much of a closure a verification re-reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClosureAudit {
    /// Read and re-verify every reachable object.
    ///
    /// This is what `fsck` owes its caller: only reading the bytes back can
    /// find storage that decayed under a graph that is still well formed.
    Exhaustive,
    /// Stop at objects whose closure the repository already verified, or
    /// whose record alone proves it, as for a built-in raw or Git blob.
    ///
    /// Records are immutable and only collection removes them, so a verified
    /// closure stays verified and re-reading it proves nothing new. This is
    /// what a precondition check wants: mutation, checkout and transfer ask
    /// "is this graph complete", not "has storage decayed".
    Incremental,
}

/// Verify one closure, cutting the walk short where the audit allows.
///
/// `newly_verified` collects the keys this walk proved, which is what a caller
/// records so a later incremental walk can stop at them.
pub(super) async fn verify_closure_with<PS: BlobStore>(
    verifier: ClosureVerifier<'_, PS>,
    snapshot: &dyn MetadataSnapshot,
    overlay: &BTreeMap<ObjectKey, ObjectRecord>,
    root: &ObjectKey,
    mut union: Option<&mut SpillSet<ObjectKey>>,
    audit: ClosureAudit,
    mut newly_verified: Option<&mut Vec<ObjectKey>>,
) -> Result<ClosureStatus, RepositoryError> {
    let ClosureVerifier {
        payloads,
        formats,
        limits,
        area,
        mut proven,
        page,
    } = verifier;
    // An incremental walk stops at verified objects, so it cannot also produce
    // the complete union a transfer or archive plan needs.
    debug_assert!(
        !(matches!(audit, ClosureAudit::Incremental) && union.is_some()),
        "an incremental closure walk cannot collect a complete union"
    );
    // Shared proofs are shortcuts; an exhaustive audit must reread everything.
    debug_assert!(
        !(matches!(audit, ClosureAudit::Exhaustive) && proven.is_some()),
        "an exhaustive closure audit cannot trust earlier walks"
    );
    // Objects read in the current frontier, published to `proven` after it.
    let mut proved = Vec::new();
    let mut reachable = SpillSet::new(area.clone(), "closure");
    let mut queue = TraversalQueue::new(area.clone());
    closure_phase!("queue", 1, queue.push((None, root.clone())).await?);
    let records = RecordSource::Overlay(snapshot, overlay, page.map(|p| &p.records));
    let mut frontier = Frontier::default();
    while let Some(keys) =
        closure_phase!("queue", 1, frontier.load(&mut queue, TRAVERSAL_PAGE).await?)
    {
        // An already-verified object stands in for everything beneath it, so
        // the walk neither reads it nor descends into it.
        let cached = page.filter(|page| page.covers(keys));
        let found = match cached {
            Some(page) => RecordSource::Cached(&page.records).batch(keys).await?,
            None => records.batch(keys).await?,
        };
        // An entire frontier of present built-in blobs needs neither
        // witness reads nor shared proofs. Still visit each key below to
        // charge traversal limits and deduplicate it in the usual order.
        let intrinsic = matches!(audit, ClosureAudit::Incremental)
            && cached.is_none()
            && found.iter().all(|record| {
                record
                    .as_ref()
                    .is_some_and(|r| formats.intrinsically_complete(r))
            });
        let mut settled = match (audit, cached) {
            (ClosureAudit::Exhaustive, _) => vec![false; keys.len()],
            (ClosureAudit::Incremental, Some(page)) => keys
                .iter()
                .map(|key| page.validated.contains(key))
                .collect(),
            (ClosureAudit::Incremental, None) if intrinsic => vec![true; keys.len()],
            (ClosureAudit::Incremental, None) => validated_closures(snapshot, keys).await?,
        };
        if !intrinsic && let Some(proven) = proven.as_deref() {
            for (settled, proven) in settled.iter_mut().zip(closure_phase!(
                "proof_lookup",
                keys.len(),
                proven.contains_batch(keys).await?
            )) {
                *settled |= proven;
            }
        }
        for (((from, key), record), settled) in frontier.drain().zip(found).zip(settled) {
            if !closure_phase!("reachable", 1, reachable.insert(key.clone()).await?) {
                continue;
            }
            if reachable.len() > limits.max_traversal_objects {
                return Err(RepositoryError::LimitExceeded(format!(
                    "closure traversal exceeded {} objects",
                    limits.max_traversal_objects
                )));
            }
            if let Some(union) = union.as_deref_mut() {
                union.insert(key.clone()).await?;
            }
            let Some(record) = record else {
                return Ok(ClosureStatus::Missing { from, missing: key });
            };
            // Only after the record is known to be present: collection prunes
            // these marks with the objects they vouch for, and a walk that
            // trusted a mark without looking would be unable to notice if one
            // ever outlived its object.
            // A built-in blob's record is its own completeness proof.
            if settled
                || (matches!(audit, ClosureAudit::Incremental)
                    && formats.intrinsically_complete(&record))
            {
                continue;
            }
            let Some(format) = formats.get(key.namespace()) else {
                return Ok(ClosureStatus::Unsupported { object: key });
            };
            let Some(mut payload) =
                closure_phase!("open", 1, payloads.open_read(&record.payload()).await?)
            else {
                return Ok(ClosureStatus::Invalid {
                    object: key,
                    reason: format!("physical payload {} is absent", record.payload()),
                });
            };
            let mut payload = BlobPayloadReader::new(payload.as_mut(), record.payload_size());

            let records = match page.filter(|page| page.covers(record.links())) {
                Some(page) => RecordSource::Cached(&page.records),
                None => records,
            };
            if let Some(target) = std::pin::pin!(records.missing_links(record.links()))
                .try_next()
                .await?
            {
                return Ok(ClosureStatus::Missing {
                    from: Some(key),
                    missing: target.clone(),
                });
            }

            let view = RepositoryDirectLinkView {
                payloads,
                records,
                allowed: record.links(),
            };
            if let Err(error) = closure_phase!(
                "format",
                1,
                format
                    .verify_links(
                        VerificationContext::new(&key, &mut payload),
                        &record,
                        &view,
                        limits,
                    )
                    .await
            ) {
                return Ok(ClosureStatus::Invalid {
                    object: key,
                    reason: error.to_string(),
                });
            }
            closure_phase!(
                "queue",
                record.links().len(),
                queue.push_links(Some(&key), record.links()).await?
            );
            if proven.is_some() {
                proved.push(key.clone());
            }
            if let Some(newly_verified) = newly_verified.as_deref_mut() {
                newly_verified.push(key);
            }
        }
        // Once this walk completes, every object it read has a complete
        // closure: each link was queued and then verified, settled, or already
        // proven. Publishing per frontier keeps memory bounded; this walk never
        // revisits a key, and a failing walk's caller discards the set.
        if let Some(proven) = proven.as_deref_mut() {
            closure_phase!(
                "proof_update",
                proved.len(),
                proven.insert_batch(&proved).await?
            );
            proved.clear();
        }
    }
    Ok(ClosureStatus::Complete {
        objects: reachable.len(),
    })
}

pub(super) struct RepositoryDirectLinkView<'a, PS> {
    pub(super) payloads: &'a PS,
    pub(super) records: RecordSource<'a>,
    // ObjectRecord guarantees strictly sorted, unique links.
    pub(super) allowed: &'a [ObjectKey],
}

#[async_trait]
impl<PS: BlobStore> DirectLinkView for RepositoryDirectLinkView<'_, PS> {
    async fn record(&self, key: &ObjectKey) -> Result<Option<ObjectRecord>, FormatError> {
        if self.allowed.binary_search(key).is_err() {
            return Ok(None);
        }
        self.records
            .record(key)
            .await
            .map_err(|error| FormatError::InvalidDirectLink {
                object: key.clone(),
                target: key.clone(),
                message: error.to_string(),
            })
    }

    async fn record_batch(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRecord>>, FormatError> {
        let mut records = Vec::with_capacity(keys.len());
        for page in keys.chunks(TRAVERSAL_PAGE) {
            // A custom verifier can request arbitrary keys. Never ask the
            // backend about undeclared targets, including in a mixed batch.
            let restricted = page
                .iter()
                .any(|key| self.allowed.binary_search(key).is_err());
            #[cfg(test)]
            let restricted = restricted || bulk_closure::point_links();
            if restricted {
                for key in page {
                    records.push(self.record(key).await?);
                }
            } else {
                let batch = self
                    .records
                    .batch(page)
                    .await
                    .map_err(std::io::Error::other)?;
                records.extend(batch);
            }
        }
        Ok(records)
    }

    async fn open_payload(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<Box<dyn PayloadReader>>, FormatError> {
        let Some(record) = self.record(key).await? else {
            return Ok(None);
        };
        let reader = self
            .payloads
            .open_read(&record.payload())
            .await
            .map_err(|error| FormatError::InvalidDirectLink {
                object: key.clone(),
                target: key.clone(),
                message: error.to_string(),
            })?;
        Ok(reader.map(|reader| {
            Box::new(BlobPayloadReader::new(reader, record.payload_size()))
                as Box<dyn PayloadReader>
        }))
    }
}

pub(super) struct BlobPayloadReader<R> {
    pub(super) inner: R,
    pub(super) exact_len: u64,
}

impl<R> BlobPayloadReader<R> {
    pub(super) fn new(inner: R, exact_len: u64) -> Self {
        Self { inner, exact_len }
    }
}

#[async_trait]
impl<R> PayloadReader for BlobPayloadReader<R>
where
    R: AsyncRead + Unpin + Send,
{
    fn exact_len(&self) -> Option<u64> {
        Some(self.exact_len)
    }

    async fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let n = tokio::io::AsyncReadExt::read(&mut self.inner, buffer).await?;
        #[cfg(test)]
        bulk_closure::count_bytes(n);
        Ok(n)
    }
}
