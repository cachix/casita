//! The root-closure walk every metadata backend runs before naming a graph.
//!
//! Backends differ only in how they look a record up (an in-memory map, a SQL
//! transaction, sharded object storage), so they drive this state machine
//! with their own lookup instead of each carrying a copy of the traversal.

use std::collections::{BTreeSet, HashSet, VecDeque};

use super::MetadataError;
use crate::object::{ObjectKey, ObjectRecord};

/// Evidence that a present object's entire closure was validated.
///
/// A witness is meaningful only beside its present record: collection removes
/// both together, and a closure check must find the record before it trusts
/// the witness.
#[cfg_attr(
    not(feature = "experimental"),
    expect(
        unnameable_types,
        reason = "only `experimental` names it, but `From<ClosureWitness> for i64` reaches it"
    )
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClosureWitness {
    /// No validation of the object's closure is recorded.
    Absent,
    /// The object's closure was validated against an earlier revision.
    Recorded,
}

impl ClosureWitness {
    pub(crate) fn is_recorded(self) -> bool {
        self == Self::Recorded
    }

    #[cfg(feature = "s3")]
    pub(super) fn merge(self, other: Self) -> Self {
        match self {
            Self::Recorded => Self::Recorded,
            Self::Absent => other,
        }
    }
}

impl TryFrom<i64> for ClosureWitness {
    type Error = MetadataError;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Absent),
            1 => Ok(Self::Recorded),
            _ => Err(MetadataError::Corruption(format!(
                "invalid closure witness {value}"
            ))),
        }
    }
}

impl From<ClosureWitness> for i64 {
    fn from(witness: ClosureWitness) -> Self {
        match witness {
            ClosureWitness::Absent => 0,
            ClosureWitness::Recorded => 1,
        }
    }
}

/// A present object's record with its stored closure witness: the fields a
/// closure check needs to decide whether to follow the record's links.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WitnessedClosureRecord {
    record: ObjectRecord,
    witness: ClosureWitness,
}

impl WitnessedClosureRecord {
    /// Pair a present record with the witness stored for its closure.
    pub fn new(record: ObjectRecord, witness: ClosureWitness) -> Self {
        Self { record, witness }
    }

    /// The record without its witness.
    pub fn into_record(self) -> ObjectRecord {
        self.record
    }

    /// The immutable object record.
    pub fn record(&self) -> &ObjectRecord {
        &self.record
    }

    pub(super) fn visit(&self) -> ClosureVisit<'_> {
        ClosureVisit {
            links: self.record.links(),
            witness: self.witness,
        }
    }

    /// Whether the record's closure carries a stored validation witness.
    pub fn witness(&self) -> ClosureWitness {
        self.witness
    }
}

/// Breadth-first validation of the closures of newly named targets.
///
/// Scoped to names this commit points somewhere new: records are immutable,
/// only collection removes them, and unnaming cannot break another name, so a
/// name that survives a commit unchanged is still complete. A key already
/// validated, or validated by this commit, settles its whole subgraph.
pub(crate) struct ClosureWalk<'a> {
    queue: VecDeque<PendingClosureVisit>,
    seen: HashSet<ObjectKey>,
    newly_validated: &'a BTreeSet<ObjectKey>,
}

struct PendingClosureVisit {
    from: Option<ObjectKey>,
    key: ObjectKey,
}

/// What the lookup of a walked key found.
pub(crate) struct ClosureVisit<'a> {
    /// The record's links, in order.
    pub(crate) links: &'a [ObjectKey],
    /// A stored witness already validated the record's closure.
    pub(super) witness: ClosureWitness,
}

impl<'a> ClosureWalk<'a> {
    pub(crate) fn new(named: &[ObjectKey], newly_validated: &'a BTreeSet<ObjectKey>) -> Self {
        let mut walk = Self {
            queue: VecDeque::new(),
            seen: HashSet::new(),
            newly_validated,
        };
        walk.enqueue(None, named);
        walk
    }

    fn enqueue(&mut self, from: Option<&ObjectKey>, targets: &[ObjectKey]) {
        // The first occurrence in FIFO order determines the parent of a
        // missing key. Deduplicate here so pending batches never overlap.
        for target in targets {
            if self.seen.contains(target) {
                continue;
            }
            self.seen.insert(target.clone());
            self.queue.push_back(PendingClosureVisit {
                from: from.cloned(),
                key: target.clone(),
            });
        }
    }

    /// The next key to look up, or `None` once every closure is complete.
    pub(crate) fn next_key(&self) -> Option<ObjectKey> {
        self.queue.front().map(|visit| visit.key.clone())
    }

    /// Visiting a prefix in order can only append keys behind that prefix.
    #[cfg(any(feature = "s3", test))]
    pub(crate) fn queued(&self) -> impl Iterator<Item = &ObjectKey> {
        self.queue.iter().map(|visit| &visit.key)
    }

    /// For groups decoded out of order, keep only each unseen child's
    /// earliest parent until the whole queue prefix can be visited in order.
    #[cfg(feature = "s3")]
    pub(super) fn stage_children(
        &self,
        parents: &mut std::collections::BTreeMap<ObjectKey, usize>,
        slot: usize,
        visit: ClosureVisit<'_>,
    ) {
        if visit.witness.is_recorded() || self.newly_validated.contains(&self.queue[slot].key) {
            return;
        }
        for link in visit.links {
            if let Some(first) = parents.get_mut(link) {
                *first = (*first).min(slot);
            } else if !self.seen.contains(link) {
                parents.insert(link.clone(), slot);
            }
        }
    }

    /// Consume the front key with its lookup result, or `None` if missing.
    pub(crate) fn visit(&mut self, found: Option<ClosureVisit<'_>>) -> Result<(), MetadataError> {
        let PendingClosureVisit { from, key } =
            self.queue.pop_front().expect("visit requires a queued key");
        let Some(ClosureVisit { links, witness }) = found else {
            return Err(MetadataError::MissingObject { missing: key, from });
        };
        // A validation witness is meaningful only beside a present record;
        // collection removes both together, so no deeper traversal can prove
        // more than the witness already does.
        if witness.is_recorded() || self.newly_validated.contains(&key) {
            return Ok(());
        }
        self.enqueue(Some(&key), links);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn closure_witness_accepts_only_zero_and_one() {
        for (value, witness) in [
            (0_i64, ClosureWitness::Absent),
            (1, ClosureWitness::Recorded),
        ] {
            assert_eq!(ClosureWitness::try_from(value).unwrap(), witness);
            assert_eq!(i64::from(witness), value);
        }
        for value in [-1_i64, 2] {
            assert!(matches!(
                ClosureWitness::try_from(value),
                Err(MetadataError::Corruption(_))
            ));
        }
    }

    fn key(name: &str) -> ObjectKey {
        ObjectKey::blob(crate::BlobId::new(blake3::hash(name.as_bytes()).into()))
    }

    fn walk(
        graph: &BTreeMap<ObjectKey, (Vec<ObjectKey>, ClosureWitness)>,
        named: &[ObjectKey],
        newly_validated: &BTreeSet<ObjectKey>,
    ) -> Result<Vec<ObjectKey>, MetadataError> {
        let mut walk = ClosureWalk::new(named, newly_validated);
        let mut visited = Vec::new();
        while let Some(key) = walk.next_key() {
            visited.push(key.clone());
            walk.visit(graph.get(&key).map(|(links, witness)| ClosureVisit {
                links,
                witness: *witness,
            }))?;
        }
        Ok(visited)
    }

    #[test]
    fn reports_the_missing_link_and_its_parent() {
        let (root, child, missing) = (key("root"), key("child"), key("missing"));
        let graph = BTreeMap::from([
            (root.clone(), (vec![child.clone()], ClosureWitness::Absent)),
            (
                child.clone(),
                (vec![missing.clone()], ClosureWitness::Absent),
            ),
        ]);
        match walk(&graph, &[root], &BTreeSet::new()) {
            Err(MetadataError::MissingObject {
                missing: reported,
                from,
            }) => {
                assert_eq!(reported, missing);
                assert_eq!(from, Some(child));
            }
            other => panic!("expected a missing object, got {other:?}"),
        }
    }

    #[test]
    fn a_missing_named_target_has_no_parent() {
        let target = key("target");
        match walk(
            &BTreeMap::new(),
            std::slice::from_ref(&target),
            &BTreeSet::new(),
        ) {
            Err(MetadataError::MissingObject { missing, from }) => {
                assert_eq!(missing, target);
                assert_eq!(from, None);
            }
            other => panic!("expected a missing object, got {other:?}"),
        }
    }

    #[test]
    fn validated_witnesses_settle_their_subgraph() {
        let (root, stored, fresh, missing) =
            (key("root"), key("stored"), key("fresh"), key("missing"));
        let graph = BTreeMap::from([
            (
                root.clone(),
                (vec![stored.clone(), fresh.clone()], ClosureWitness::Absent),
            ),
            (
                stored.clone(),
                (vec![missing.clone()], ClosureWitness::Recorded),
            ),
            (fresh.clone(), (vec![missing], ClosureWitness::Absent)),
        ]);
        let newly_validated = BTreeSet::from([fresh.clone()]);
        let visited = walk(&graph, std::slice::from_ref(&root), &newly_validated).unwrap();
        assert_eq!(visited, vec![root, stored, fresh]);
    }

    #[test]
    fn queued_keys_are_the_unvisited_keys_the_walk_reaches_next() {
        let (a, b, c, d) = (key("a"), key("b"), key("c"), key("d"));
        let newly_validated = BTreeSet::new();
        let mut walk = ClosureWalk::new(&[a.clone(), b.clone(), a.clone()], &newly_validated);
        assert_eq!(walk.next_key(), Some(a.clone()));
        assert_eq!(walk.queued().collect::<Vec<_>>(), [&a, &b]);
        walk.visit(Some(ClosureVisit {
            links: &[c.clone(), d.clone()],
            witness: ClosureWitness::Absent,
        }))
        .unwrap();
        assert_eq!(walk.queued().collect::<Vec<_>>(), [&b, &c, &d]);
        assert_eq!(walk.next_key(), Some(b.clone()));
        // Links to visited or already queued keys stay in the queue once
        // each; the walk visits every queued key exactly once.
        walk.visit(Some(ClosureVisit {
            links: &[a.clone(), c.clone()],
            witness: ClosureWitness::Absent,
        }))
        .unwrap();
        assert_eq!(walk.queued().collect::<Vec<_>>(), [&c, &d]);
        let mut rest = Vec::new();
        while let Some(key) = walk.next_key() {
            walk.visit(Some(ClosureVisit {
                links: &[],
                witness: ClosureWitness::Absent,
            }))
            .unwrap();
            rest.push(key);
        }
        assert_eq!(rest, [c, d]);
    }

    #[test]
    fn shared_descendants_are_visited_once() {
        let (a, b, shared) = (key("a"), key("b"), key("shared"));
        let graph = BTreeMap::from([
            (a.clone(), (vec![shared.clone()], ClosureWitness::Absent)),
            (b.clone(), (vec![shared.clone()], ClosureWitness::Absent)),
            (shared.clone(), (vec![], ClosureWitness::Absent)),
        ]);
        let visited = walk(&graph, &[a.clone(), b.clone(), a.clone()], &BTreeSet::new()).unwrap();
        assert_eq!(visited, vec![a, b, shared]);
    }
}
