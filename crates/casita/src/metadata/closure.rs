//! The root-closure walk every metadata backend runs before naming a graph.
//!
//! Backends differ only in how they look a record up (an in-memory map, a SQL
//! transaction, sharded object storage), so they drive this state machine
//! with their own lookup instead of each carrying a copy of the traversal.

use std::collections::{BTreeSet, VecDeque};

use super::MetadataError;
use crate::object::{ObjectKey, ObjectRecord};

/// Evidence that a present object's entire closure was validated.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ClosureWitness {
    Absent,
    Recorded,
}

impl ClosureWitness {
    pub(super) fn is_recorded(self) -> bool {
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

/// The fields needed to decide whether to follow a record's links.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct WitnessedClosureRecord {
    pub(super) record: ObjectRecord,
    pub(super) witness: ClosureWitness,
}

impl WitnessedClosureRecord {
    pub(super) fn visit(&self) -> ClosureVisit<'_> {
        ClosureVisit {
            links: self.record.links(),
            witness: self.witness,
        }
    }
}

/// Breadth-first validation of the closures of newly named targets.
///
/// Scoped to names this commit points somewhere new: records are immutable,
/// only collection removes them, and unnaming cannot break another name, so a
/// name that survives a commit unchanged is still complete. A key already
/// validated, or validated by this commit, settles its whole subgraph.
pub(crate) struct ClosureWalk<'a> {
    queue: VecDeque<(Option<ObjectKey>, ObjectKey)>,
    seen: BTreeSet<ObjectKey>,
    newly_validated: &'a BTreeSet<ObjectKey>,
    current: Option<(Option<ObjectKey>, ObjectKey)>,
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
        Self {
            queue: named.iter().cloned().map(|target| (None, target)).collect(),
            seen: BTreeSet::new(),
            newly_validated,
            current: None,
        }
    }

    /// The next key to look up, or `None` once every closure is complete.
    pub(crate) fn next_key(&mut self) -> Option<ObjectKey> {
        while let Some((from, key)) = self.queue.pop_front() {
            if self.seen.insert(key.clone()) {
                self.current = Some((from, key.clone()));
                return Some(key);
            }
        }
        self.current = None;
        None
    }

    /// Record the lookup of the key last returned by [`Self::next_key`], or
    /// `None` when its record is missing.
    pub(crate) fn visit(&mut self, found: Option<ClosureVisit<'_>>) -> Result<(), MetadataError> {
        let (from, key) = self
            .current
            .take()
            .expect("visit follows a key returned by next_key");
        let Some(ClosureVisit { links, witness }) = found else {
            return Err(MetadataError::MissingObject { missing: key, from });
        };
        // A validation witness is meaningful only beside a present record;
        // collection removes both together, so no deeper traversal can prove
        // more than the witness already does.
        if witness.is_recorded() || self.newly_validated.contains(&key) {
            return Ok(());
        }
        self.queue.extend(
            links
                .iter()
                .filter(|target| !self.seen.contains(*target))
                .cloned()
                .map(|target| (Some(key.clone()), target)),
        );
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
