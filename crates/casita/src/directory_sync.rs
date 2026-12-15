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

impl std::os::fd::AsFd for DirectorySync {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.handle.as_fd()
    }
}

impl DirectorySync {
    pub(crate) fn open(directory: &Path) -> io::Result<Self> {
        Ok(Self {
            handle: rustix::fs::open(
                directory,
                rustix::fs::OFlags::RDONLY
                    | rustix::fs::OFlags::DIRECTORY
                    | rustix::fs::OFlags::CLOEXEC,
                rustix::fs::Mode::empty(),
            )?
            .into(),
            #[cfg(test)]
            path: directory.to_owned(),
        })
    }

    pub(crate) fn sync(self) -> io::Result<()> {
        #[cfg(test)]
        {
            // Release the lock before the callback allows another sync.
            let before_failure = FAIL_SYNC.lock().unwrap().remove(&self.path);
            if let Some(callback) = before_failure {
                callback();
                return Err(io::Error::other("injected directory sync failure"));
            }
        }
        self.handle.sync_all()
    }
}

// Match by path so parallel tests and Tokio's blocking workers can share the hook.
#[cfg(test)]
type SyncFailures = std::collections::BTreeMap<std::path::PathBuf, Box<dyn FnOnce() + Send>>;

#[cfg(test)]
static FAIL_SYNC: std::sync::Mutex<SyncFailures> = std::sync::Mutex::new(SyncFailures::new());

#[cfg(test)]
pub(crate) fn fail_next_sync(directory: &Path) {
    fail_next_sync_after(directory, || {});
}

#[cfg(test)]
pub(crate) fn fail_next_sync_after(directory: &Path, callback: impl FnOnce() + Send + 'static) {
    FAIL_SYNC
        .lock()
        .unwrap()
        .insert(directory.to_owned(), Box::new(callback));
}
