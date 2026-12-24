//! Shared fixtures and the deterministic spill-open pause for cancellation tests.

use std::path::{Path, PathBuf};

use super::{SpillArea, SpillLimits};
use crate::coordination::LocalDirectory;
use crate::digest::{BlobId, Digest};
use crate::object::ObjectKey;

pub(super) fn area(temp: &tempfile::TempDir, max_memory_objects: usize) -> SpillArea {
    SpillArea::new(
        Some(LocalDirectory::resolve(temp.path())),
        SpillLimits {
            max_memory_objects,
            max_spill_bytes: SpillLimits::default().max_spill_bytes,
        },
    )
}

pub(super) fn key(byte: u8) -> ObjectKey {
    ObjectKey::blob(BlobId::new(Digest::from([byte; 32])))
}

/// Every spill file the area currently holds.
pub(super) fn files(temp: &tempfile::TempDir) -> Vec<PathBuf> {
    let mut paths: Vec<_> = std::fs::read_dir(temp.path())
        .map(|entries| entries.flatten().map(|entry| entry.path()).collect())
        .unwrap_or_default();
    paths.sort();
    paths
}

struct SpillOpenPause {
    directory: PathBuf,
    opened: std::sync::mpsc::SyncSender<PathBuf>,
    resume: std::sync::mpsc::Receiver<()>,
}

static SPILL_OPEN_PAUSE: std::sync::OnceLock<std::sync::Mutex<Option<SpillOpenPause>>> =
    std::sync::OnceLock::new();

/// Pause exactly the next successful spill open below one selected directory.
/// Scoping matters because Rust tests run concurrently and an unrelated spill
/// must not consume the hook. Repository tests use this to cancel a traversal
/// after it owns a real temporary database, rather than merely after an
/// unrelated asynchronous snapshot read.
pub(crate) struct SpillOpenPauseHandle {
    opened: std::sync::mpsc::Receiver<PathBuf>,
    resume: Option<std::sync::mpsc::SyncSender<()>>,
}

impl SpillOpenPauseHandle {
    pub(crate) fn install(directory: impl Into<PathBuf>) -> Self {
        let (opened_tx, opened) = std::sync::mpsc::sync_channel(1);
        let (resume, resume_rx) = std::sync::mpsc::sync_channel(1);
        let slot = SPILL_OPEN_PAUSE.get_or_init(|| std::sync::Mutex::new(None));
        let mut slot = slot.lock().expect("spill pause mutex is not poisoned");
        assert!(slot.is_none(), "only one spill-open pause may be active");
        *slot = Some(SpillOpenPause {
            directory: directory.into(),
            opened: opened_tx,
            resume: resume_rx,
        });
        Self {
            opened,
            resume: Some(resume),
        }
    }

    pub(crate) fn wait_until_open(&self) -> PathBuf {
        self.opened
            .recv()
            .expect("the traversal must report its opened spill database")
    }

    pub(crate) fn resume(mut self) {
        if let Some(resume) = self.resume.take() {
            let _ = resume.send(());
        }
    }
}

impl Drop for SpillOpenPauseHandle {
    fn drop(&mut self) {
        if let Some(resume) = self.resume.take() {
            let slot = SPILL_OPEN_PAUSE.get_or_init(|| std::sync::Mutex::new(None));
            if let Some(pause) = slot
                .lock()
                .expect("spill pause mutex is not poisoned")
                .take()
            {
                drop(pause);
            } else {
                let _ = resume.send(());
            }
        }
    }
}

pub(super) fn pause_after_spill_open(path: &Path) {
    let Some(slot) = SPILL_OPEN_PAUSE.get() else {
        return;
    };
    let pause = {
        let mut slot = slot.lock().expect("spill pause mutex is not poisoned");
        if slot.as_ref().is_some_and(|pause| {
            path.parent()
                .is_some_and(|parent| parent == pause.directory)
        }) {
            slot.take()
        } else {
            None
        }
    };
    if let Some(pause) = pause {
        let _ = pause.opened.send(path.to_path_buf());
        let _ = pause.resume.recv();
    }
}
