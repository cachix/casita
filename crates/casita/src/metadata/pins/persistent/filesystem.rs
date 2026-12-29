//! Filesystem requirements of the shared Linux/macOS checkpoint protocol.
use super::*;

/// Reserve space for later checkpoint edits, including on a full disk.
/// The caller syncs the slot before publishing the new inventory.
pub(super) fn grow_slot(file: &mut std::fs::File, capacity: usize) -> std::io::Result<bool> {
    let size = file.metadata()?.len();
    let mut remaining = (capacity as u64).saturating_sub(size);
    if remaining == 0 {
        return Ok(false);
    }

    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{FallocateFlags, fallocate};
        use rustix::io::Errno;

        match fallocate(&*file, FallocateFlags::empty(), size, remaining) {
            Ok(()) => return Ok(true),
            Err(Errno::NOSYS | Errno::OPNOTSUPP | Errno::INVAL) => {}
            Err(error) => return Err(error.into()),
        }
    }

    // macOS and filesystems without fallocate still need real storage.
    // Extending the length alone could leave a sparse tail.
    file.seek(SeekFrom::Start(size))?;
    let zeros = [0; 8192];
    while remaining > 0 {
        let count = remaining.min(zeros.len() as u64) as usize;
        file.write_all(&zeros[..count])?;
        remaining -= count as u64;
    }
    Ok(true)
}

impl FilePinStore {
    /// Rustix maps EXCHANGE to Linux RENAME_EXCHANGE and macOS RENAME_SWAP.
    /// Never emulate this with two renames: a crash could remove the active name.
    pub(super) fn exchange_checkpoint(&self, spare: &std::path::Path) -> std::io::Result<()> {
        #[cfg(test)]
        if self
            .local()
            .map_err(std::io::Error::other)?
            .deny_exchange
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(unsupported_exchange());
        }
        rustix::fs::renameat_with(
            rustix::fs::CWD,
            &self.path,
            rustix::fs::CWD,
            spare,
            rustix::fs::RenameFlags::EXCHANGE,
        )
        .map_err(|error| match error {
            rustix::io::Errno::NOSYS | rustix::io::Errno::OPNOTSUPP | rustix::io::Errno::INVAL => {
                unsupported_exchange()
            }
            error => error.into(),
        })
    }
}

fn unsupported_exchange() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "local pin checkpoints require filesystem atomic exchange (RENAME_EXCHANGE/RENAME_SWAP)",
    )
}
