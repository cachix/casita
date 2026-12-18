//! Synchronization for Linux tests that kill a Turso reader.
//!
//! Keep this Linux-only. Closing the probe releases process-scoped locks on
//! this file. Turso uses open-file-description locks on Linux, so its locks
//! survive the close. On macOS Turso uses process-scoped locks.

use std::path::Path;
use std::time::{Duration, Instant};

use rustix::fs::{FlockOperation, fcntl_lock};
use rustix::io::Errno;

/// Reaping the child can precede the last kernel reference to its shared
/// WAL mapping. Turso holds an exclusive open-file-description lock on
/// each active reader slot. A shared lock across the file conflicts with
/// those slots but allows the parent's shared database attachment.
///
/// Call only with the parent idle. Drop the probe before resuming database
/// operations so the checkpoint itself still has to succeed on its first try.
pub fn wait_for_reader_exit(repository: &Path) {
    let file = std::fs::File::open(repository.join("casita.sqlite-tshm")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match fcntl_lock(&file, FlockOperation::NonBlockingLockShared) {
            Ok(()) => return,
            Err(Errno::AGAIN | Errno::ACCESS | Errno::INTR) => {
                assert!(Instant::now() < deadline, "WAL lock survived reader exit");
                std::thread::yield_now();
            }
            Err(error) => panic!("probe WAL reader locks: {error}"),
        }
    }
}
