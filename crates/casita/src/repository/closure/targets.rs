//! Resolve direct targets in bounded groups for one closure frontier.

use std::ops::Range;

use super::*;

/// Position in the group's distinct records, independent of link order.
#[derive(Clone, Copy)]
struct TargetIndex(usize);

/// A verified prefix of one parent's links. Only the group that checked the
/// links can construct this view.
#[derive(Clone, Copy)]
pub(in crate::repository) struct LeadingTargets<'a>(Prefix<'a>);

#[derive(Clone, Copy)]
enum Prefix<'a> {
    Direct(&'a [WitnessedClosureRecord]),
    Indexed {
        indices: &'a [TargetIndex],
        records: &'a [Option<WitnessedClosureRecord>],
    },
}

impl LeadingTargets<'_> {
    /// Only links beyond the retained prefix need a fresh lookup.
    pub(super) fn get(&self, position: usize) -> Option<&WitnessedClosureRecord> {
        match self.0 {
            Prefix::Direct(records) => records.get(position),
            Prefix::Indexed { indices, records } => {
                let &TargetIndex(index) = indices.get(position)?;
                Some(
                    records[index]
                        .as_ref()
                        .expect("present target span contains a missing record"),
                )
            }
        }
    }
}

/// The direct-target records of consecutive frontier objects, read together.
#[derive(Default)]
pub(super) struct TargetGroup {
    /// The first frontier position the group covers.
    first: usize,
    targets: Targets,
}

#[derive(Default)]
enum Targets {
    #[default]
    Empty,
    /// One object's canonical links are already distinct.
    Single(Result<Vec<WitnessedClosureRecord>, ObjectKey>),
    /// Each span maps a parent's links to the group's distinct records.
    Batch {
        spans: Vec<TargetSpan>,
        indices: Vec<TargetIndex>,
        records: Vec<Option<WitnessedClosureRecord>>,
    },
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
        match &self.targets {
            Targets::Empty => false,
            Targets::Single(_) => position == self.first,
            Targets::Batch { spans, .. } => position
                .checked_sub(self.first)
                .and_then(|offset| spans.get(offset))
                .is_some_and(|span| !matches!(span, TargetSpan::Unread)),
        }
    }

    /// The records of a covered position's leading links, or its first
    /// missing target.
    pub(super) fn leading(&self, position: usize) -> Result<LeadingTargets<'_>, &ObjectKey> {
        debug_assert!(self.covers(position));
        match &self.targets {
            Targets::Empty => unreachable!("an empty group covers no positions"),
            Targets::Single(result) => Ok(LeadingTargets(Prefix::Direct(result.as_deref()?))),
            Targets::Batch {
                spans,
                indices,
                records,
            } => match &spans[position - self.first] {
                TargetSpan::Present(span) => Ok(LeadingTargets(Prefix::Indexed {
                    indices: &indices[span.clone()],
                    records,
                })),
                TargetSpan::Missing(missing) => Err(missing),
                TargetSpan::Unread => unreachable!("only covered positions have records"),
            },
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
        // Only build the index if a second parent can join this group.
        // Identical lists share a span even when the first fills the budget.
        let initial = links(first);
        let mut siblings = (first + 1..frontier.len())
            .filter(|&position| reads_targets(position))
            .peekable();
        if initial.len() > CLOSURE_TARGETS
            || siblings.peek().is_none_or(|&position| {
                let next = links(position);
                initial.len() + next.len() > CLOSURE_TARGETS && initial != next
            })
        {
            return Self::read_one(snapshot, overlay, audit, first, initial).await;
        }
        let mut keys = Vec::new();
        let mut positions = HashMap::<&ObjectKey, TargetIndex>::new();
        let mut indices = Vec::new();
        let mut covered = Vec::new();
        // Siblings often share the same canonical links. Reuse their slice
        // without cloning the records or expanding a key per incoming edge.
        let mut shared = HashMap::<&[ObjectKey], Range<usize>>::new();
        for position in std::iter::once(first).chain(siblings) {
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
                            let index = TargetIndex(keys.len());
                            keys.push(target.clone());
                            index
                        });
                        indices.push(*index);
                    }
                    entry.insert(start..indices.len()).clone()
                }
            };
            // Preserve the frontier offsets of skipped siblings.
            covered.resize(position - first, None);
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
                return Self::read_ordered(snapshot, overlay, first, initial, Vec::new()).await;
            }
        };
        let spans = covered
            .into_iter()
            .map(|span| match span {
                None => TargetSpan::Unread,
                Some(span) => match indices[span.clone()].iter().find(|i| found[i.0].is_none()) {
                    Some(&TargetIndex(i)) => TargetSpan::Missing(keys[i].clone()),
                    None => TargetSpan::Present(span),
                },
            })
            .collect();
        Ok(Self {
            first,
            targets: Targets::Batch {
                spans,
                indices,
                records: found,
            },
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
                return Ok(Self::missing(first, slice[offset].clone()));
            }
            if index == 0 {
                leading = found
                    .into_iter()
                    .map(|record| record.expect("checked every target in the slice"))
                    .collect();
            }
        }
        Ok(Self::present(first, leading))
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
        leading: Vec<WitnessedClosureRecord>,
    ) -> Result<Self, MetadataError> {
        for link in links {
            if overlay_record(snapshot, overlay, link).await?.is_none() {
                return Ok(Self::missing(first, link.clone()));
            }
        }
        Ok(Self::present(first, leading))
    }

    fn missing(first: usize, missing: ObjectKey) -> Self {
        Self {
            first,
            targets: Targets::Single(Err(missing)),
        }
    }

    fn present(first: usize, records: Vec<WitnessedClosureRecord>) -> Self {
        Self {
            first,
            targets: Targets::Single(Ok(records)),
        }
    }

    #[cfg(test)]
    pub(super) fn index_count(&self) -> usize {
        match &self.targets {
            Targets::Batch { indices, .. } => indices.len(),
            _ => 0,
        }
    }

    #[cfg(test)]
    pub(super) fn record_count(&self) -> usize {
        match &self.targets {
            Targets::Empty | Targets::Single(Err(_)) => 0,
            Targets::Single(Ok(records)) => records.len(),
            Targets::Batch { records, .. } => records.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "present target span contains a missing record")]
    fn missing_record_inside_a_present_prefix_is_an_invariant_violation() {
        let leading = LeadingTargets(Prefix::Indexed {
            indices: &[TargetIndex(0)],
            records: &[None],
        });
        let _ = leading.get(0);
    }
}
