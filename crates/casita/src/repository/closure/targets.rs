//! Resolve direct targets in bounded groups for one closure frontier.

use std::ops::Range;

use super::*;

/// The direct-target records of consecutive frontier objects, read together.
#[derive(Default)]
pub(super) struct TargetGroup {
    /// The first frontier position the group covers.
    first: usize,
    /// What each covered position's targets resolved to, in frontier order.
    spans: Vec<TargetSpan>,
    /// Map each link in a span to its distinct target, in link order.
    indices: Vec<usize>,
    records: Vec<Option<WitnessedClosureRecord>>,
}

/// What one frontier object's direct targets resolved to.
enum TargetSpan {
    /// Every target exists; these records align with its leading links.
    Present(Range<usize>),
    /// The first target, in link order, without a record.
    Missing(ObjectKey),
    /// The walk was not expected to verify this object, so its targets were
    /// not read.
    Unread,
}

impl TargetGroup {
    /// Whether the group read this frontier position's targets.
    pub(super) fn covers(&self, position: usize) -> bool {
        position
            .checked_sub(self.first)
            .and_then(|offset| self.spans.get(offset))
            .is_some_and(|span| !matches!(span, TargetSpan::Unread))
    }

    /// The records of a covered position's leading links, or its first
    /// missing target.
    pub(super) fn leading(&self, position: usize) -> Result<LeadingTargets<'_>, &ObjectKey> {
        match &self.spans[position - self.first] {
            TargetSpan::Present(span) => Ok(LeadingTargets {
                indices: &self.indices[span.clone()],
                records: &self.records,
            }),
            TargetSpan::Missing(missing) => Err(missing),
            TargetSpan::Unread => unreachable!("only covered positions have records"),
        }
    }

    /// Read the targets of the object at `first`, and of the objects after it
    /// that `reads_targets` expects the walk to verify, in one lookup of at
    /// most [`CLOSURE_TARGETS`] keys. Targets resolve as the walk would
    /// resolve them in a frontier, witnesses included.
    pub(super) async fn read(
        snapshot: &dyn MetadataSnapshot,
        overlay: &BTreeMap<ObjectKey, ObjectRecord>,
        audit: ClosureAudit,
        frontier: &[Option<ObjectRecord>],
        first: usize,
        reads_targets: impl Fn(usize) -> bool,
        carried: Option<&CarriedRecords>,
    ) -> Result<Self, MetadataError> {
        let links = |position: usize| {
            frontier[position]
                .as_ref()
                .map_or(&[][..], ObjectRecord::links)
        };
        if first + 1 == frontier.len() || links(first).len() > CLOSURE_TARGETS {
            return Self::read_one(snapshot, overlay, audit, first, links(first)).await;
        }
        let mut keys = Vec::new();
        let mut positions = HashMap::new();
        let mut indices = Vec::new();
        let mut covered = Vec::new();
        // Siblings often share the same canonical links. Reuse their slice
        // without cloning the records or expanding a key per incoming edge.
        let mut shared = HashMap::<&[ObjectKey], Range<usize>>::new();
        for position in first..frontier.len() {
            if position != first && !reads_targets(position) {
                covered.push(None);
                continue;
            }
            let targets = links(position);
            let span = match shared.entry(targets) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.get().clone(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    // Bound the index array even for heavily overlapping lists.
                    // Ask the backend to decode each key once, in first-use order.
                    if indices.len() + targets.len() > CLOSURE_TARGETS {
                        break;
                    }
                    let start = indices.len();
                    for target in targets {
                        let index = positions.entry(target).or_insert_with(|| {
                            keys.push(target.clone());
                            keys.len() - 1
                        });
                        indices.push(*index);
                    }
                    entry.insert(start..indices.len()).clone()
                }
            };
            covered.push(Some(span));
        }
        let result = match carried {
            Some(carried) if shared.len() > 1 => {
                carried
                    .resolve_targets(snapshot, overlay, &keys, audit)
                    .await
            }
            _ => resolve_frontier(snapshot, overlay, &keys, audit).await,
        };
        let found = match result {
            Ok(found) => found,
            // Speculative reads for later siblings cannot decide this
            // object's status. Retry just its links in canonical order.
            Err(_) => {
                return Self::read_ordered(snapshot, overlay, first, links(first), Vec::new())
                    .await;
            }
        };
        let spans = covered
            .into_iter()
            .map(|span| match span {
                None => TargetSpan::Unread,
                Some(span) => match indices[span.clone()].iter().find(|&&i| found[i].is_none()) {
                    Some(&i) => TargetSpan::Missing(keys[i].clone()),
                    None => TargetSpan::Present(span),
                },
            })
            .collect();
        Ok(Self {
            first,
            spans,
            indices,
            records: found,
        })
    }

    /// Check a single object's links in bounded slices, retaining the first.
    async fn read_one(
        snapshot: &dyn MetadataSnapshot,
        overlay: &BTreeMap<ObjectKey, ObjectRecord>,
        audit: ClosureAudit,
        first: usize,
        links: &[ObjectKey],
    ) -> Result<Self, MetadataError> {
        let mut leading = Vec::new();
        for (index, slice) in links.chunks(CLOSURE_TARGETS).enumerate() {
            let found = match resolve_frontier(snapshot, overlay, slice, audit).await {
                Ok(found) => found,
                Err(_) => {
                    let remaining = &links[index * CLOSURE_TARGETS..];
                    return Self::read_ordered(snapshot, overlay, first, remaining, leading).await;
                }
            };
            if let Some(offset) = found.iter().position(Option::is_none) {
                let spans = vec![TargetSpan::Missing(slice[offset].clone())];
                return Ok(Self::single(first, spans, Vec::new()));
            }
            if leading.is_empty() {
                leading = found;
            }
        }
        let spans = vec![TargetSpan::Present(0..leading.len())];
        Ok(Self::single(first, spans, leading))
    }

    /// Direct-link checks need only the records. After a speculative
    /// failure, check the remaining records in order. Retain only an
    /// already verified prefix so every target without a witness result
    /// gets a fresh lookup when the walk reaches it.
    async fn read_ordered(
        snapshot: &dyn MetadataSnapshot,
        overlay: &BTreeMap<ObjectKey, ObjectRecord>,
        first: usize,
        links: &[ObjectKey],
        leading: Vec<Option<WitnessedClosureRecord>>,
    ) -> Result<Self, MetadataError> {
        for link in links {
            if overlay_record(snapshot, overlay, link).await?.is_none() {
                let spans = vec![TargetSpan::Missing(link.clone())];
                return Ok(Self::single(first, spans, Vec::new()));
            }
        }
        Ok(Self::single(
            first,
            vec![TargetSpan::Present(0..leading.len())],
            leading,
        ))
    }

    /// A single object's canonical links are already distinct.
    fn single(
        first: usize,
        spans: Vec<TargetSpan>,
        records: Vec<Option<WitnessedClosureRecord>>,
    ) -> Self {
        Self {
            first,
            spans,
            indices: (0..records.len()).collect(),
            records,
        }
    }

    #[cfg(test)]
    pub(super) fn slots(&self) -> usize {
        self.records.len()
    }
}
