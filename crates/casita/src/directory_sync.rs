//! Shared privately by the native library and the CLI on Unix.

use std::io;
use std::path::Path;

/// Hold the directory open across publication so the flush never has to
/// resolve its path again, even if the directory moves in the meantime.
pub(crate) struct DirectorySync {
    handle: std::fs::File,
    #[cfg(test)]
    path: std::path::PathBuf,
}

impl DirectorySync {
    pub(crate) fn open(directory: &Path) -> io::Result<Self> {
        Ok(Self {
            handle: std::fs::File::open(directory)?,
            #[cfg(test)]
            path: directory.to_owned(),
        })
    }

    pub(crate) fn sync(self) -> io::Result<()> {
        #[cfg(test)]
        if FAIL_SYNC.lock().unwrap().remove(&self.path) {
            return Err(io::Error::other("injected directory sync failure"));
        }
        self.handle.sync_all()
    }
}

// Match by path so parallel tests and Tokio's blocking workers can share the hook.
#[cfg(test)]
static FAIL_SYNC: std::sync::Mutex<std::collections::BTreeSet<std::path::PathBuf>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

#[cfg(test)]
pub(crate) fn fail_next_sync(directory: &Path) {
    FAIL_SYNC.lock().unwrap().insert(directory.to_owned());
}
