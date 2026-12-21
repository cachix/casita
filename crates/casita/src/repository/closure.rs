//! Bounded graph verification and format relation views.

mod targets;

use super::*;
use crate::metadata::check_batch_length;
use crate::spill::MembershipCheck;
use targets::TargetGroup;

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

/// Logical ownership counts, excluding temporary backend and wide-slice
/// buffers. Only tests that install a collector record these peaks.
#[cfg(test)]
#[derive(Default)]
pub(super) struct TraversalPeaks {
    pub(super) carried_records: usize,
    pub(super) carried_keys: usize,
    pub(super) queued: usize,
    pub(super) target_slots: usize,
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
            #[cfg(test)]
            peaks: None,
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

/// Objects a closure traversal resolves per state call.
///
/// Wide enough that the per-call cost stops mattering, small enough that the
/// resolved records stay a bounded working set beside the spilling queue.
pub(super) const CLOSURE_FRONTIER: usize = 256;

/// Direct targets a closure traversal resolves per state call.
///
/// The targets of consecutive frontier objects share a lookup up to this many
/// keys, and their records stay available to each object's format. An object
/// with more links has them checked a bounded slice at a time, and its format
/// gets the first slice's records and looks the others up.
pub(super) const CLOSURE_TARGETS: usize = 4096;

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
    #[cfg(test)]
    pub(super) peaks: Option<&'a mut TraversalPeaks>,
}

impl<'a, PS> ClosureVerifier<'a, PS> {
    /// Share proofs with the other walks of one publication attempt.
    pub(super) fn with_proofs(mut self, proven: &'a mut SpillSet<ObjectKey>) -> Self {
        self.proven = Some(proven);
        self
    }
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
    union: Option<&mut SpillSet<ObjectKey>>,
    audit: ClosureAudit,
    newly_verified: Option<&mut Vec<ObjectKey>>,
) -> Result<ClosureStatus, RepositoryError> {
    walk_closures(
        verifier,
        snapshot,
        overlay,
        std::slice::from_ref(root),
        union,
        audit,
        newly_verified,
    )
    .await
}

/// What one traversal of several closures can decide about them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JointWalk {
    /// Every closure is complete.
    Complete,
    /// The union exceeded the limit. A smaller group might fit.
    OverLimit,
    /// Only separate walks can attribute the failure.
    Undecided,
}

/// Verify several closures incrementally in one traversal, which reads each
/// object once however many of the closures reach it.
///
/// Separate walks that share their proofs, in `roots` order, read the same
/// objects between them: a later walk stops wherever an earlier one went. So
/// one traversal proves them all complete exactly when every separate walk
/// would. It cannot attribute a failure to the walk that would report it
/// first, and its object count is that of the union, so an oversized union
/// can be retried in smaller groups. The traversal's partial
/// proofs then go with it: `proven` must be discarded, and nothing is left
/// in `newly_verified`.
pub(super) async fn verify_closures_together<PS: BlobStore>(
    verifier: ClosureVerifier<'_, PS>,
    snapshot: &dyn MetadataSnapshot,
    overlay: &BTreeMap<ObjectKey, ObjectRecord>,
    roots: &[ObjectKey],
    mut newly_verified: Option<&mut Vec<ObjectKey>>,
) -> JointWalk {
    let collected = newly_verified.as_deref().map_or(0, Vec::len);
    let outcome = walk_closures(
        verifier,
        snapshot,
        overlay,
        roots,
        None,
        ClosureAudit::Incremental,
        newly_verified.as_deref_mut(),
    )
    .await;
    match outcome {
        Ok(ClosureStatus::Complete { .. }) => JointWalk::Complete,
        outcome => {
            let decision = match outcome {
                Err(RepositoryError::LimitExceeded(_)) => JointWalk::OverLimit,
                Ok(status) => {
                    tracing::debug!(?status, "joint closure walk is undecided");
                    JointWalk::Undecided
                }
                Err(error) => {
                    tracing::debug!(%error, "joint closure walk is undecided");
                    JointWalk::Undecided
                }
            };
            if let Some(newly_verified) = newly_verified {
                newly_verified.truncate(collected);
            }
            decision
        }
    }
}

/// Both indexed lookup and ordered iteration require one slot per key.
pub(super) async fn checked_object_batch(
    snapshot: &dyn MetadataSnapshot,
    keys: &[ObjectKey],
) -> Result<Vec<Option<ObjectRecord>>, MetadataError> {
    let records = snapshot.object_batch(keys).await?;
    check_batch_length(keys.len(), records.len())?;
    Ok(records)
}

async fn overlay_record(
    snapshot: &dyn MetadataSnapshot,
    overlay: &BTreeMap<ObjectKey, ObjectRecord>,
    key: &ObjectKey,
) -> Result<Option<ObjectRecord>, MetadataError> {
    match overlay.get(key) {
        Some(record) => Ok(Some(record.clone())),
        None => snapshot.object(key).await,
    }
}

/// Resolve many keys at once, answered in input order.
///
/// Staged records still win over committed ones; only the keys the overlay
/// cannot answer reach the state backend, and they reach it in one call.
pub(super) async fn overlay_records(
    snapshot: &dyn MetadataSnapshot,
    overlay: &BTreeMap<ObjectKey, ObjectRecord>,
    keys: &[ObjectKey],
) -> Result<Vec<Option<ObjectRecord>>, MetadataError> {
    let mut wanted = Vec::new();
    for key in keys {
        if !overlay.contains_key(key) {
            wanted.push(key.clone());
        }
    }
    let committed = checked_object_batch(snapshot, &wanted).await?;
    let mut committed = committed.into_iter();
    let mut resolved = Vec::with_capacity(keys.len());
    for key in keys {
        resolved.push(match overlay.get(key) {
            Some(record) => Some(record.clone()),
            None => committed.next().flatten(),
        });
    }
    Ok(resolved)
}

/// Resolve the keys of one traversal frontier, answered in input order.
///
/// Staged records win over committed ones. An incremental walk reads each
/// object's stored closure witness in the same lookup as its record, staged
/// keys included, since an identical record may already be committed with a
/// witness. An exhaustive audit never trusts a witness, so it reads records
/// alone and every witness it reports is absent.
async fn resolve_frontier(
    snapshot: &dyn MetadataSnapshot,
    overlay: &BTreeMap<ObjectKey, ObjectRecord>,
    keys: &[ObjectKey],
    audit: ClosureAudit,
) -> Result<Vec<Option<WitnessedClosureRecord>>, MetadataError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let unwitnessed = |record| WitnessedClosureRecord::new(record, ClosureWitness::Absent);
    match audit {
        ClosureAudit::Exhaustive => Ok(overlay_records(snapshot, overlay, keys)
            .await?
            .into_iter()
            .map(|record| record.map(unwitnessed))
            .collect()),
        ClosureAudit::Incremental => {
            let committed = snapshot.witnessed_object_batch(keys).await?;
            check_batch_length(keys.len(), committed.len())?;
            Ok(keys
                .iter()
                .zip(committed)
                .map(|(key, committed)| match overlay.get(key) {
                    Some(staged) => Some(WitnessedClosureRecord::new(
                        staged.clone(),
                        committed.map_or(ClosureWitness::Absent, |committed| committed.witness()),
                    )),
                    None => committed,
                })
                .collect())
        }
    }
}

/// Walk the closures of `roots` breadth-first as one graph, in root order.
async fn walk_closures<PS: BlobStore>(
    verifier: ClosureVerifier<'_, PS>,
    snapshot: &dyn MetadataSnapshot,
    overlay: &BTreeMap<ObjectKey, ObjectRecord>,
    roots: &[ObjectKey],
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
        #[cfg(test)]
        mut peaks,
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
    let mut carried = CarriedRecords::new(area.memory_objects());
    // Probe the carry set during target resolution only after seeing
    // shared links in the queue. Independent siblings avoid a second hash.
    let mut sharing = false;
    for root in roots {
        queue.push((None, root.clone())).await?;
    }
    loop {
        // The walk pops before enqueuing, so both structures are at
        // their largest between frontiers.
        #[cfg(test)]
        if let Some(peaks) = peaks.as_deref_mut() {
            peaks.carried_records = peaks.carried_records.max(carried.records.len());
            peaks.carried_keys = peaks.carried_keys.max(carried.keys);
            peaks.queued = peaks.queued.max(queue.len());
        }
        // Resolve a whole frontier per state call. Asking for one record at a
        // time cost a blocking-task handoff and a connection lock per object,
        // which dominated the walk; the queue is breadth-first, so draining a
        // prefix of it visits exactly the same objects in exactly the same
        // order as popping one at a time.
        let mut frontier = Vec::new();
        while frontier.len() < CLOSURE_FRONTIER {
            let Some(step) = queue.pop().await? else {
                break;
            };
            frontier.push(step);
        }
        if frontier.is_empty() {
            break;
        }
        let keys: Vec<_> = frontier.iter().map(|(_, key)| key.clone()).collect();
        // Mark the frontier together when all its keys fit. A later
        // sibling's flush could otherwise spend the queue's spill budget
        // before an earlier sibling gets to enqueue its children.
        let mut reached = reachable.len();
        let mut pending = None;
        let fresh = if reachable.can_buffer(keys.len()) {
            reachable.insert_batch(&keys).await?
        } else {
            let insertions = reachable
                .pending_insertions(keys.clone(), MembershipCheck::BeforeLookup)
                .await?;
            // The pending keys form an ordered subsequence. Match each
            // to its first parent, keeping carried records aligned.
            let mut next = insertions.keys().iter().peekable();
            let fresh = keys
                .iter()
                .map(|key| next.next_if_eq(&key).is_some())
                .collect();
            pending = Some(insertions);
            fresh
        };
        // Keys whose records arrived with their parents' targets are not
        // read again.
        let mut found = Vec::with_capacity(keys.len());
        let mut unread = Vec::new();
        for (position, key) in keys.iter().enumerate() {
            let held = carried.remove(key);
            if fresh[position] && held.is_none() {
                unread.push(key.clone());
            }
            found.push(held);
        }
        // A failed read may belong to a later sibling. Keep the successful
        // batch path intact and isolate the failing slot only on error.
        let mut resolution = Ok(());
        let mut read = match resolve_frontier(snapshot, overlay, &unread, audit).await {
            Ok(records) => records,
            Err(error) if unread.len() == 1 => {
                resolution = Err(RepositoryError::from(error));
                Vec::new()
            }
            Err(_) => {
                let mut prefix = Vec::new();
                for key in &unread {
                    match resolve_frontier(snapshot, overlay, std::slice::from_ref(key), audit)
                        .await
                    {
                        Ok(mut record) => prefix.append(&mut record),
                        Err(error) => {
                            resolution = Err(RepositoryError::from(error));
                            break;
                        }
                    }
                }
                prefix
            }
        }
        .into_iter();
        // Failed proof reads are retried in frontier order. Even a local
        // spill error may belong to a later sibling.
        let mut proofs = if let Some(proven) = proven.as_deref() {
            let unreached = keys
                .iter()
                .zip(&fresh)
                .filter_map(|(key, fresh)| fresh.then_some(key))
                .collect::<Vec<_>>();
            proven
                .contains_batch(&unreached)
                .await
                .ok()
                .map(Vec::into_iter)
        } else {
            None
        };
        let mut records = Vec::with_capacity(keys.len());
        let mut settled = Vec::with_capacity(keys.len());
        for ((found, fresh), key) in found.into_iter().zip(&fresh).zip(&keys) {
            if !fresh {
                records.push(None);
                settled.push(false);
                continue;
            }
            let found = match found {
                Some(held) => Some(held),
                None => {
                    let Some(record) = read.next() else {
                        debug_assert!(resolution.is_err());
                        break;
                    };
                    record
                }
            };
            let proved = match (&mut proofs, proven.as_deref()) {
                (Some(proofs), _) => proofs.next().expect("one proof per fresh key"),
                (None, Some(proven)) if found.is_some() => match proven.contains(key).await {
                    Ok(proved) => proved,
                    Err(error) => {
                        resolution = Err(RepositoryError::from(error));
                        break;
                    }
                },
                _ => false,
            };
            // A present, verified record settles its entire subtree.
            settled.push(
                proved
                    || found
                        .as_ref()
                        .is_some_and(|found| found.witness().is_recorded()),
            );
            records.push(found.map(WitnessedClosureRecord::into_record));
        }
        frontier.truncate(records.len());
        // Whether the walk stops at a present record without verifying it.
        // Only after the record is known to be present: collection prunes
        // these marks with the objects they vouch for, and a walk that
        // trusted a mark without looking would be unable to notice if one
        // ever outlived its object.
        // A built-in blob's record is its own completeness proof.
        let stops_at = |position: usize, record: &ObjectRecord| {
            settled[position]
                || (matches!(audit, ClosureAudit::Incremental)
                    && formats.intrinsically_complete(record))
        };
        let mut targets = TargetGroup::default();

        for (position, (from, key)) in frontier.into_iter().enumerate() {
            if !fresh[position] {
                continue;
            }
            if let Some(pending) = &mut pending
                && pending.insert_next(Some(())).await?.is_none()
            {
                continue;
            }
            reached += 1;
            if reached > limits.max_traversal_objects {
                return Err(RepositoryError::LimitExceeded(format!(
                    "closure traversal exceeded {} objects",
                    limits.max_traversal_objects
                )));
            }
            if let Some(union) = union.as_deref_mut() {
                union.insert(key.clone()).await?;
            }
            let Some(record) = &records[position] else {
                return Ok(ClosureStatus::Missing { from, missing: key });
            };
            if stops_at(position, record) {
                records[position] = None;
                continue;
            }
            let Some(format) = formats.get(key.namespace()) else {
                return Ok(ClosureStatus::Unsupported { object: key });
            };
            let Some(mut payload) = payloads.open_read(&record.payload()).await? else {
                return Ok(ClosureStatus::Invalid {
                    object: key,
                    reason: format!("physical payload {} is absent", record.payload()),
                });
            };
            let mut payload = BlobPayloadReader::new(payload.as_mut(), record.payload_size());

            if !targets.covers(position) {
                // Assignment would retain the old group's decoded links
                // throughout the next lookup. Queued records have their own
                // references in the carry set.
                drop(targets);
                // Which frontier objects will have their direct targets read, so that
                // consecutive ones share a lookup. A position the walk ends up
                // skipping costs only its keys in one bounded read.
                let reads_targets = |position: usize| {
                    records[position].as_ref().is_some_and(|record| {
                        !stops_at(position, record)
                            && formats.get(record.key().namespace()).is_some()
                    })
                };
                targets = TargetGroup::read(
                    snapshot,
                    overlay,
                    audit,
                    &records,
                    position,
                    reads_targets,
                    sharing.then_some(&carried),
                )
                .await?;
                #[cfg(test)]
                if let Some(peaks) = peaks.as_deref_mut() {
                    peaks.target_slots = peaks.target_slots.max(targets.slots());
                }
            }
            let leading = match targets.leading(position) {
                Ok(leading) => leading,
                Err(missing) => {
                    return Ok(ClosureStatus::Missing {
                        from: Some(key),
                        missing: missing.clone(),
                    });
                }
            };
            let view = RepositoryDirectLinkView {
                payloads,
                snapshot,
                overlay,
                links: record.links(),
                records: TargetRecords::Grouped(leading),
            };
            if let Err(error) = format
                .verify_links(
                    VerificationContext::new(&key, &mut payload),
                    record,
                    &view,
                    limits,
                )
                .await
            {
                return Ok(ClosureStatus::Invalid {
                    object: key,
                    reason: error.to_string(),
                });
            }
            for (position, target) in record.links().iter().enumerate() {
                // A held record already has an earlier position in the
                // queue. Keep that parent for deterministic diagnostics.
                if carried.records.contains_key(target) {
                    sharing = true;
                    continue;
                }
                queue
                    .push((Some(record.key().clone()), target.clone()))
                    .await?;
                if let Some(found) = leading.get(position) {
                    carried.offer(target, found.record(), found.witness());
                }
            }
            // Later lookups only inspect the unprocessed suffix.
            records[position] = None;
            if proven.is_some() {
                proved.push(key.clone());
            }
            if let Some(newly_verified) = newly_verified.as_deref_mut() {
                newly_verified.push(key);
            }
        }
        resolution?;
        // Once this walk completes, every object it read has a complete
        // closure: each link was queued and then verified, settled, or already
        // proven. Publishing per frontier keeps memory bounded; this walk never
        // revisits a key, and a failing walk's caller discards the set.
        if let Some(proven) = proven.as_deref_mut() {
            proven.insert_batch(&proved).await?;
            proved.clear();
        }
    }
    Ok(ClosureStatus::Complete {
        objects: reachable.len(),
    })
}

/// Records the walk read with their parents' targets, held until a frontier
/// pops their keys.
///
/// Each held record counts its own key and its links against a budget of
/// `SpillLimits::max_memory_objects`, the bound each of the walk's spilling
/// structures keeps in memory. Past it, a target is read again when its key
/// is popped.
struct CarriedRecords {
    records: HashMap<ObjectKey, WitnessedClosureRecord>,
    /// Keys the held records occupy, each record's own and its links.
    keys: usize,
    budget: usize,
}

impl CarriedRecords {
    fn new(budget: usize) -> Self {
        Self {
            records: HashMap::new(),
            keys: 0,
            budget,
        }
    }

    /// Hold a queued target's record, if it fits the budget.
    fn offer(&mut self, key: &ObjectKey, record: &ObjectRecord, witness: ClosureWitness) {
        let keys = 1 + record.links().len();
        if self.keys + keys <= self.budget {
            self.records.insert(
                key.clone(),
                WitnessedClosureRecord::new(record.clone(), witness),
            );
            self.keys += keys;
        }
    }

    /// Take the record held for a popped key. Every queued key is popped, so
    /// nothing outlives its walk's queue.
    fn remove(&mut self, key: &ObjectKey) -> Option<WitnessedClosureRecord> {
        let held = self.records.remove(key)?;
        self.keys -= 1 + held.record().links().len();
        Some(held)
    }

    /// Carried targets have already been resolved against this walk's
    /// snapshot, overlay and audit mode. Fill gaps in canonical order.
    async fn resolve_targets(
        &self,
        snapshot: &dyn MetadataSnapshot,
        overlay: &BTreeMap<ObjectKey, ObjectRecord>,
        keys: &[ObjectKey],
        audit: ClosureAudit,
    ) -> Result<Vec<Option<WitnessedClosureRecord>>, MetadataError> {
        let mut unread = Vec::new();
        let mut held = Vec::with_capacity(keys.len());
        for key in keys {
            let record = self.records.get(key);
            if record.is_none() {
                unread.push(key.clone());
            }
            held.push(record);
        }
        let mut read = resolve_frontier(snapshot, overlay, &unread, audit)
            .await?
            .into_iter();
        Ok(held
            .into_iter()
            .map(|record| match record {
                Some(record) => Some(record.clone()),
                None => read.next().expect("one result per unread target"),
            })
            .collect())
    }
}

pub(super) struct RepositoryDirectLinkView<'a, PS> {
    pub(super) payloads: &'a PS,
    pub(super) snapshot: &'a dyn MetadataSnapshot,
    pub(super) overlay: &'a BTreeMap<ObjectKey, ObjectRecord>,
    /// The verified object's links, strictly ascending: the only keys the
    /// view answers for.
    pub(super) links: &'a [ObjectKey],
    pub(super) records: TargetRecords<'a>,
}

/// A parent's leading links mapped into the group's distinct records.
#[derive(Clone, Copy)]
pub(super) struct LeadingTargets<'a> {
    indices: &'a [usize],
    records: &'a [Option<WitnessedClosureRecord>],
}

impl LeadingTargets<'_> {
    fn get(&self, position: usize) -> Option<&WitnessedClosureRecord> {
        let &index = self.indices.get(position)?;
        self.records[index].as_ref()
    }
}

/// Records a direct link view already holds for its object's targets.
pub(super) enum TargetRecords<'a> {
    /// Every committed record, keyed by object. Staged records still win.
    All(&'a HashMap<ObjectKey, ObjectRecord>),
    /// A resolved prefix sharing records with sibling objects.
    Grouped(LeadingTargets<'a>),
    /// Records aligned with the object's leading links, already resolved
    /// against the overlay. Links past the prefix are looked up when asked
    /// for, so a short prefix never makes an existing target look absent;
    /// an empty one looks every target up.
    Leading(&'a [Option<ObjectRecord>]),
}

#[async_trait]
impl<PS: BlobStore> DirectLinkView for RepositoryDirectLinkView<'_, PS> {
    async fn record(&self, key: &ObjectKey) -> Result<Option<ObjectRecord>, FormatError> {
        let Ok(position) = self.links.binary_search(key) else {
            return Ok(None);
        };
        match self.records {
            TargetRecords::All(records) => {
                if !self.overlay.contains_key(key) {
                    return Ok(records.get(key).cloned());
                }
            }
            TargetRecords::Grouped(leading) => {
                if let Some(found) = leading.get(position) {
                    return Ok(Some(found.record().clone()));
                }
            }
            TargetRecords::Leading(leading) => {
                if let Some(record) = leading.get(position) {
                    return Ok(record.clone());
                }
            }
        }
        overlay_record(self.snapshot, self.overlay, key)
            .await
            .map_err(|error| FormatError::InvalidDirectLink {
                object: key.clone(),
                target: key.clone(),
                message: error.to_string(),
            })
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
        tokio::io::AsyncReadExt::read(&mut self.inner, buffer).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BlobId, Digest, MemoryBlobStore, MemoryMetadataStore};

    #[tokio::test]
    async fn missing_root_and_failed_proof_read_follow_input_order() {
        let repository =
            Repository::new(MemoryBlobStore::new(), MemoryMetadataStore::new().unwrap());
        let mutation = repository.mutation_session().await.unwrap();
        let present = mutation.stage_blob(b"present").await.unwrap();
        let key = present.record().key().clone();
        let missing = ObjectKey::blob(BlobId::new(Digest::hash(b"absent")));
        let snapshot = repository.metadata().snapshot().await.unwrap();
        let overlay = BTreeMap::from([(key.clone(), present.record().clone())]);
        let mut proofs = SpillSet::new(
            SpillArea::new(
                None,
                SpillLimits {
                    max_memory_objects: 1,
                    ..SpillLimits::default()
                },
            ),
            "proofs",
        );
        proofs.insert(key.clone()).await.unwrap();
        proofs.damage_storage().await;
        for roots in [
            [missing.clone(), key.clone()],
            [key.clone(), missing.clone()],
        ] {
            let result = walk_closures(
                repository.closure_verifier().with_proofs(&mut proofs),
                snapshot.as_ref(),
                &overlay,
                &roots,
                None,
                ClosureAudit::Incremental,
                None,
            )
            .await;
            if roots[0] == missing {
                assert_eq!(
                    result.unwrap(),
                    ClosureStatus::Missing {
                        from: None,
                        missing: missing.clone()
                    }
                );
            } else {
                assert!(
                    matches!(result, Err(RepositoryError::Payload(_))),
                    "{result:?}"
                );
            }
        }
    }
}
