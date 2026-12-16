//! Packed catalog changes, prepared state, and background rebases.

use super::*;

/// Only standalone stores may discover a catalog from storage.
#[derive(Clone, Copy)]
pub(crate) enum CatalogSource<'a> {
    Standalone,
    Metadata(CatalogRef<'a>),
}

impl CatalogSource<'_> {
    pub(super) fn is_metadata(self) -> bool {
        matches!(self, Self::Metadata(_))
    }
}

/// One publication owns both its delta and the paths that delta retires.
#[derive(Default)]
pub(super) struct CatalogChanges {
    pub(super) mutations: IndexMutations,
    pub(super) retirements: HashSet<Path>,
}

impl std::ops::Deref for CatalogChanges {
    type Target = IndexMutations;
    fn deref(&self) -> &Self::Target {
        &self.mutations
    }
}

impl std::ops::DerefMut for CatalogChanges {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.mutations
    }
}

impl CatalogChanges {
    pub(super) fn is_empty(&self) -> bool {
        self.mutations.is_empty() && self.retirements.is_empty()
    }

    pub(super) fn prepend(&mut self, older: Self) {
        self.mutations.prepend(older.mutations);
        self.retirements.extend(older.retirements);
    }
}

pub(super) struct CatalogCandidate {
    pub(super) catalog: Catalog,
    pub(super) state: PreparedIndexCatalog,
}

pub(super) struct PreparedIndexCatalog {
    pub(super) parent: Option<Digest>,
    pub(super) sidecars: BTreeMap<BlobId, u64>,
    pub(super) changes: CatalogChanges,
    pub(super) witness: IndexCatalogWitness,
    pub(super) background_start: Option<CatalogRebaseSnapshot>,
    pub(super) background_install: Option<PreparedCatalogRebaseInstall>,
}

pub(super) enum PreparedCatalogInstallState {
    Eligible,
    Superseded,
    // Preserve the synchronized root before speculative replay. If the
    // candidate committed, a later generation already incorporates it and
    // may have reversed individual operations. Only newer local writes
    // should survive on top of that root.
    Successor(Box<(Index, LazyCatalogOverlay)>),
}

/// The prepared delta is visible until metadata acknowledges the candidate.
pub(super) struct PreparedCatalogReplay {
    pub(super) generation: u64,
    pub(super) delta: Option<Bytes>,
    pub(super) install_state: PreparedCatalogInstallState,
}

pub(super) struct CatalogRebaseSnapshot {
    pub(super) id: u64,
    pub(super) candidate: Index,
    pub(super) lazy: LazyCatalogOverlay,
    /// Frozen root and hydrated map installed by the triggering commit. When
    /// present, background rebase streams this exact epoch from scratch files.
    pub(super) root: Option<DeltaCatalog>,
    pub(super) base: Option<ShardedIndexBase>,
}

pub(super) struct PreparedCatalogRebaseInstall {
    pub(super) id: u64,
    pub(super) base: ShardedIndexBase,
    pub(super) candidate: Index,
    pub(super) mutations: IndexMutations,
}

pub(super) enum CatalogBackgroundRebasePhase {
    Armed,
    Building,
    Ready(ShardedIndexBase),
    Failed(Box<CatalogRebaseSnapshot>),
}

pub(super) struct CatalogBackgroundRebase {
    pub(super) id: u64,
    pub(super) phase: CatalogBackgroundRebasePhase,
    pub(super) followups: IndexMutations,
}

#[derive(Default)]
pub(super) struct CatalogBackgroundRebaseState {
    pub(super) pending: Option<CatalogRebaseSnapshot>,
    pub(super) next_id: u64,
    pub(super) job: Option<CatalogBackgroundRebase>,
}
