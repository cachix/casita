//! The files a [`TursoDb`](super::TursoDb) commits through, and the locks that
//! keep an ordinary SQLite client from removing them.
//!
//! An ordinary SQLite client does not see Turso's multi-process WAL
//! coordination, which uses its own `-tshm` file and takes no lock on the
//! database file. Such a client builds its own WAL index from the frames it
//! finds and, when its last connection closes, takes the database file's
//! exclusive lock, checkpoints the frames it knew into the database file and
//! unlinks the WAL. A live casita process keeps committing to the unlinked
//! file; the next process to open the repository creates a new WAL and starts
//! from the checkpointed database file. Those commits are lost, and so is
//! anything a deletion justified by them removed. A client that writes or
//! checkpoints while casita is running damages the WAL the same way.
//!
//! On Unix, a process with the database open holds SQLite's own locks
//! against that, shared by all its handles of the database and taken before
//! the engine first touches its files:
//!
//! - a read lock on the database file's pending and reserved bytes and the
//!   first byte of its shared range, so no SQLite client can take a reserved,
//!   pending or exclusive lock: none can checkpoint and unlink the WAL on its
//!   last close, use exclusive locking mode, change the journal mode or write
//!   in rollback mode;
//! - a read lock on the write, checkpoint and recovery bytes of the WAL index
//!   (`-shm`), which Turso never uses, so no SQLite client can rebuild its
//!   index from the WAL, append to it or checkpoint it.
//!
//! The database lock comes first. A client removes the WAL index only on its
//! last close, under the exclusive lock that refuses, so the index locked is
//! the one at its path, the one a client would attach to. Each later write or
//! deletion confirms that, and locks the current index if something else
//! removed it.
//!
//! A SQLite reader already attached when we open has an index that does
//! not track Turso's commits. It could checkpoint stale state and unlink the
//! WAL after the last Casita process exits. Every attached SQLite connection
//! holds a shared lock on the entire shared range, even between transactions.
//! Each Casita process therefore also write-locks one distinct byte in that
//! range before opening Turso. Keep it until the engine closes, even with a
//! locked WAL index. This also works if a full disk prevents creating it.
//! There are 509 such bytes. If none is available, opening fails as busy.
//!
//! Linux takes open-file-description locks, which only their own descriptor
//! releases. Other unix platforms have only process-scoped locks, which
//! closing any descriptor of the file in the process releases. So the handles
//! of one database in a process share one fence and one engine, and none
//! opens a descriptor of the database file only to close it while another is
//! open. The fence, the engine and every descriptor of the file close
//! together with the last handle, under the lock that registers fences, so a
//! handle opening the database again meanwhile does not have its new locks
//! released by the old descriptors' close.
//!
//! Windows keeps the database and WAL open without delete sharing. This
//! blocks removal and renaming while those handles are live. It does not
//! exclude SQLite readers, writers or checkpoints.
//!
//! Opening, writes and payload deletions also check that the database and WAL
//! at their paths are the files the engine opened, so a commit that reached
//! files a new process would not read is never acknowledged, and nothing is
//! deleted on its strength. That covers what the locks cannot: a removal by
//! some other means; Windows, where they are not taken; and on platforms with
//! only process-scoped locks, a window after something else in this process
//! closed a descriptor of the file, until the next check takes them again.
//!
//! Both conditions are for the user to resolve, so they surface as typed
//! state errors: [`MetadataError::ForeignSqliteLock`] clears once the client
//! closes, and [`MetadataError::DatabaseReplaced`] is permanent. Once a
//! handle detects replacement, every handle using that engine refuses further
//! writes, deletions and queries. Retained snapshots also check for this
//! condition before returning a generation or yielding a buffered row.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use turso::{Connection, Database};

use super::DatabasePath;
use crate::error::Error;
use crate::metadata::MetadataError;

/// Why a handle cannot vouch that what it commits or reads is durable.
#[derive(Debug)]
pub(crate) enum DurabilityError {
    /// A condition for the user to resolve:
    /// [`MetadataError::ForeignSqliteLock`],
    /// [`MetadataError::DatabaseReplaced`], or
    /// [`MetadataError::InvalidMetadata`] for a second filename of a
    /// database this process already has open or a path Turso cannot represent.
    Condition(MetadataError),
    /// The check itself failed.
    Io(io::Error),
}

impl From<MetadataError> for DurabilityError {
    fn from(error: MetadataError) -> Self {
        Self::Condition(error)
    }
}

impl From<io::Error> for DurabilityError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<DurabilityError> for crate::error::Error {
    fn from(error: DurabilityError) -> Self {
        match error {
            // The metadata store and `RepositoryError` recover the condition
            // from the box.
            DurabilityError::Condition(error) => Self::Backend(Box::new(error)),
            DurabilityError::Io(error) => Self::Io(error),
        }
    }
}

/// For payload deletions, which fail with I/O errors. The condition stays
/// recoverable through `get_ref`, and a lock held by a client is also
/// retryable by its kind alone.
impl From<DurabilityError> for io::Error {
    fn from(error: DurabilityError) -> Self {
        match error {
            DurabilityError::Condition(error) => {
                let kind = match error {
                    MetadataError::ForeignSqliteLock { .. } => io::ErrorKind::WouldBlock,
                    _ => io::ErrorKind::Other,
                };
                Self::new(kind, error)
            }
            DurabilityError::Io(error) => error,
        }
    }
}

/// SQLite's database-file lock bytes (`os.h`): the pending byte, the reserved
/// byte, then the shared range, all of which a client's shared lock reads.
#[cfg(unix)]
const PENDING_BYTE: u64 = 0x4000_0000;
#[cfg(unix)]
const SHARED_RANGE: (u64, u64) = (PENDING_BYTE + 2, 510);
/// The pending byte, the reserved byte and the first shared byte. Every lock
/// beyond shared writes one of them, so a read lock here refuses them all and
/// leaves the rest of the shared range free.
#[cfg(unix)]
const DATABASE_LOCKS: (u64, u64) = (PENDING_BYTE, 3);
/// The rest of the shared range. A write lock on any one of these bytes keeps
/// every client from taking a shared lock.
#[cfg(unix)]
const CLAIMABLE: (u64, u64) = (SHARED_RANGE.0 + 1, SHARED_RANGE.1 - 1);
/// SQLite's WAL-index write, checkpoint and recovery locks (`wal.c`).
#[cfg(unix)]
const LOG_INDEX_LOCKS: (u64, u64) = (120, 3);

/// One file as this handle opened it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

impl FileIdentity {
    #[cfg(unix)]
    fn of_file(file: &std::fs::File) -> io::Result<Self> {
        use std::os::unix::fs::MetadataExt as _;

        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    #[cfg(windows)]
    fn of_file(file: &std::fs::File) -> io::Result<Self> {
        let information = winapi_util::file::information(file)?;
        Ok(Self {
            device: information.volume_serial_number(),
            inode: information.file_index(),
        })
    }

    /// The file at `path`, if there is one.
    #[cfg(unix)]
    fn of(path: &Path) -> io::Result<Option<Self>> {
        use std::os::unix::fs::MetadataExt as _;

        match std::fs::metadata(path) {
            Ok(metadata) => Ok(Some(Self {
                device: metadata.dev(),
                inode: metadata.ino(),
            })),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    #[cfg(windows)]
    fn of(path: &Path) -> io::Result<Option<Self>> {
        use std::os::windows::fs::OpenOptionsExt as _;

        // Attribute access only, which no other open's sharing mode refuses.
        const FILE_READ_ATTRIBUTES: u32 = 0x80;
        match std::fs::OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES)
            .open(path)
        {
            Ok(file) => Ok(Some(Self::of_file(&file)?)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// Where a database's files live.
#[derive(Debug, Clone)]
struct Paths {
    database: PathBuf,
    log: PathBuf,
    /// SQLite's WAL index, which only the unix fence locks.
    #[cfg(unix)]
    log_index: PathBuf,
}

impl Paths {
    fn of(database: &Path) -> Self {
        let sibling = |suffix: &str| {
            let mut path = database.as_os_str().to_owned();
            path.push(suffix);
            PathBuf::from(path)
        };
        Self {
            database: database.to_owned(),
            log: sibling("-wal"),
            #[cfg(unix)]
            log_index: sibling("-shm"),
        }
    }
}

/// Pin the database or WAL before Turso opens it, creating missing files
/// without truncating existing ones.
fn open_live_file(path: &Path) -> io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;

        // Share reads and writes with Turso and other processes. Omitting
        // FILE_SHARE_DELETE prevents DeleteFileW from leaving a live file
        // delete-pending, where reopening it looks like an ACL failure.
        const SHARE_READ_WRITE: u32 = 0x1 | 0x2;
        options.share_mode(SHARE_READ_WRITE);
    }
    options.open(path)
}

/// The engine and the WAL it actually opened. A later open must never
/// substitute the identity of whatever file happens to be at the path.
#[derive(Debug)]
struct SharedEngine {
    database: Database,
    log: FileIdentity,
    // Keep delete protection through the engine's shutdown checkpoint.
    #[cfg(windows)]
    _log_guard: std::fs::File,
}

/// One handle's paths and its share of the engine and locks. Release the
/// engine reference before the fence, which closes the last one under the
/// registry lock.
#[derive(Debug)]
pub(crate) struct DatabaseFiles {
    paths: Paths,
    engine: Arc<SharedEngine>,
    fence: Share,
}

impl DatabaseFiles {
    /// Protect both files before building the engine and publish it only
    /// after verifying that the first writer still uses the files at these paths.
    pub(super) fn open(
        path: &DatabasePath,
        build: impl Fn() -> Result<Database, turso::Error>,
        connect: impl FnOnce(&Database) -> Result<Connection, Error>,
    ) -> Result<(Self, Connection), Error> {
        let paths = Paths::of(path.as_path());
        let fence = Fence::shared(&paths)?;
        Self::attach(paths, fence, build, connect)
    }

    fn attach(
        paths: Paths,
        fence: Share,
        build: impl Fn() -> Result<Database, turso::Error>,
        connect: impl FnOnce(&Database) -> Result<Connection, Error>,
    ) -> Result<(Self, Connection), Error> {
        let mut slot = fence
            .engine
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(engine) = slot.as_ref().cloned() {
            drop(slot);
            let files = Self {
                paths,
                engine,
                fence,
            };
            // Setup may itself write. Check both before and after it.
            files.before_change()?;
            let writer = connect(files.database())?;
            files.verify()?;
            return Ok((files, writer));
        }

        // A failed first opener can invalidate this fence or close a Turso
        // descriptor, releasing the process's locks. Start protection only
        // after acquiring its engine slot, even if we had to wait for it.
        fence.protect_database(&paths)?;
        let mut log_file = open_live_file(&paths.log)?;
        if fence.database.metadata()?.len() == 0 && log_file.metadata()?.len() > 0 {
            // Only Turso can decide whether these frames are an orphan.
            // Let it discard them without a Windows delete guard or a writer.
            // Closing that temporary engine can release process-scoped locks.
            drop(log_file);
            drop(build()?);
            fence.protect_database(&paths)?;
            log_file = open_live_file(&paths.log)?;
        }

        // Pin even a newly created WAL across construction. Looking it up
        // after connecting could adopt a copy while Turso writes the original.
        let log = FileIdentity::of_file(&log_file)?;
        let database = build()?;
        fence.verify(&paths, log)?;
        let writer = connect(&database)?;
        fence.verify(&paths, log)?;
        let engine = Arc::new(SharedEngine {
            database,
            log,
            #[cfg(windows)]
            _log_guard: log_file,
        });
        *slot = Some(engine.clone());
        drop(slot);
        Ok((
            Self {
                paths,
                engine,
                fence,
            },
            writer,
        ))
    }

    pub(super) fn path(&self) -> &Path {
        &self.paths.database
    }

    pub(super) fn database(&self) -> &Database {
        &self.engine.database
    }

    /// Check before touching the index at this path. Check again even on
    /// lock failure so a concurrent replacement takes precedence over busy.
    pub(crate) fn before_change(&self) -> Result<(), DurabilityError> {
        self.verify()?;
        #[cfg(unix)]
        {
            let held = self.fence.hold(&self.paths);
            self.verify()?;
            held?;
        }
        Ok(())
    }

    /// Check again after committing. A new process cannot read a commit
    /// that reached a file no longer at its path.
    pub(super) fn verify(&self) -> Result<(), DurabilityError> {
        self.fence.verify(&self.paths, self.engine.log)
    }

    /// Check even retained snapshots without filesystem access.
    pub(crate) fn before_read(&self) -> Result<(), MetadataError> {
        self.fence.check_replacement()
    }
}

fn replaced(path: &Path) -> MetadataError {
    MetadataError::DatabaseReplaced {
        path: path.to_owned(),
    }
}

/// A handle's share of the fence on its database.
///
/// Where locks are process-scoped, closing any descriptor of the database
/// file releases every lock this process holds on it. So the last share
/// closes the fence, its descriptors and the engine under the registry lock:
/// a handle opening the database again meanwhile would otherwise take the
/// locks of a new fence, only for the old descriptors' close to release them.
#[derive(Debug, Clone)]
struct Share(Option<Arc<Fence>>);

impl std::ops::Deref for Share {
    type Target = Fence;

    fn deref(&self) -> &Fence {
        self.0.as_ref().expect("a live share")
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        let _registry = FENCES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(self.0.take());
    }
}

/// State shared by every handle to one database file in this process.
/// Windows uses file sharing modes in place of Unix SQLite locks.
#[derive(Debug)]
struct Fence {
    /// Turso also owns the coordination path for the lifetime of the
    /// engine. A new inode at the same path cannot start another engine.
    location: PathBuf,
    /// The database file, as opened.
    identity: FileIdentity,
    /// Open for writing so we can claim a byte of the shared range.
    database: std::fs::File,
    /// Descriptors of the database file opened while the fence was already
    /// held, kept until it closes, since closing one would release its
    /// process-scoped locks.
    spare: Mutex<Vec<std::fs::File>>,
    #[cfg(unix)]
    locks: Mutex<SqliteLocks>,
    /// The engine every handle of this process opens the database with.
    engine: Mutex<Option<Arc<SharedEngine>>>,
    /// The first missing or replaced file permanently invalidates the engine.
    replaced: OnceLock<PathBuf>,
}

#[cfg(unix)]
#[derive(Default, Debug)]
struct SqliteLocks {
    claimed: Option<u64>,
    log_index: Option<std::fs::File>,
}

/// Keep both the original file identity and its location registered until
/// the last handle closes. Never take the engine mutex under this lock.
static FENCES: Mutex<Vec<Weak<Fence>>> = Mutex::new(Vec::new());

impl Fence {
    /// Look up the coordination path before creating a missing database.
    /// The caller verifies the inode under the engine mutex before use.
    fn shared(paths: &Paths) -> Result<Share, DurabilityError> {
        let mut fences = FENCES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        fences.retain(|fence| fence.strong_count() > 0);
        // Resolve directory aliases even when the database itself has gone.
        let database = &paths.database;
        let location = match (database.parent(), database.file_name()) {
            (Some(parent), Some(name)) => parent.canonicalize()?.join(name),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "missing database filename",
                )
                .into());
            }
        };
        let fence = match fences
            .iter()
            .filter_map(Weak::upgrade)
            .find(|f| f.location == location)
        {
            Some(fence) => fence,
            None => {
                let found = FileIdentity::of(&paths.database)?;
                Self::find_or_open(&mut fences, paths, location, found)?
            }
        };
        Ok(Share(Some(fence)))
    }

    /// A database alias can name the same inode but a different WAL.
    /// Reject it before checking its sidecars against the live engine.
    fn reuse_at(self: Arc<Self>, location: &Path) -> Result<Arc<Self>, DurabilityError> {
        if self.location != location {
            return Err(MetadataError::InvalidMetadata(format!(
                "cannot open {} through a second name. Use the database already open at {}",
                location.display(),
                self.location.display(),
            ))
            .into());
        }
        Ok(self)
    }

    /// Preserve process-scoped locks even when rejecting a file alias.
    fn find_or_open(
        fences: &mut Vec<Weak<Self>>,
        paths: &Paths,
        location: PathBuf,
        found: Option<FileIdentity>,
    ) -> Result<Arc<Self>, DurabilityError> {
        let find = |identity| {
            fences
                .iter()
                .filter_map(Weak::upgrade)
                .find(|f| f.identity == identity)
        };
        if let Some(fence) = found.and_then(find) {
            return fence.reuse_at(&location);
        }
        let database = open_live_file(&paths.database)?;
        let identity = FileIdentity::of_file(&database)?;
        if let Some(fence) = find(identity) {
            // The path now names a fenced file. Even if this open fails,
            // closing the descriptor would release process-scoped locks.
            fence
                .spare
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(database);
            return fence.reuse_at(&location);
        }
        let fence = Arc::new(Self {
            location,
            identity,
            database,
            spare: Mutex::new(Vec::new()),
            #[cfg(unix)]
            locks: Mutex::default(),
            engine: Mutex::new(None),
            replaced: OnceLock::new(),
        });
        fences.push(Arc::downgrade(&fence));
        Ok(fence)
    }

    fn protect_database(&self, paths: &Paths) -> Result<(), DurabilityError> {
        self.verify_database(paths)?;
        #[cfg(unix)]
        self.hold(paths)?;
        Ok(())
    }

    fn check_replacement(&self) -> Result<(), MetadataError> {
        match self.replaced.get() {
            Some(path) => Err(replaced(path)),
            None => Ok(()),
        }
    }

    fn record_replacement(&self, changed: &Path) -> DurabilityError {
        let path = self.replaced.get_or_init(|| {
            tracing::error!(
                path = %changed.display(),
                "the database or write-ahead log was removed or replaced. \
                 Commits since are not durable. Restart every process using this repository"
            );
            changed.to_owned()
        });
        replaced(path).into()
    }

    fn verify_database(&self, paths: &Paths) -> Result<(), DurabilityError> {
        self.check_replacement()?;
        if FileIdentity::of(&paths.database)? != Some(self.identity) {
            return Err(self.record_replacement(&paths.database));
        }
        Ok(())
    }

    fn verify(&self, paths: &Paths, expected_log: FileIdentity) -> Result<(), DurabilityError> {
        self.verify_database(paths)?;
        if FileIdentity::of(&paths.log)? != Some(expected_log) {
            return Err(self.record_replacement(&paths.log));
        }
        Ok(())
    }

    /// Take the locks, or take them again: process-scoped locks are released
    /// when the process closes any descriptor of the file.
    ///
    /// The database file comes first. A client unlinks the WAL index only on
    /// its last close, under the exclusive lock this refuses, so from here on
    /// the index at its path is the one a client would attach to. Locking an
    /// index opened before could protect a file a client has just unlinked.
    #[cfg(unix)]
    fn hold(&self, paths: &Paths) -> Result<(), DurabilityError> {
        if !set_lock(&self.database, libc::F_RDLCK, DATABASE_LOCKS)? {
            return Err(locked(&paths.database));
        }
        let mut locks = self
            .locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let byte = claim(&self.database, locks.claimed)?.ok_or_else(|| locked(&paths.database))?;
        locks.claimed = Some(byte);
        if let Some(file) = &locks.log_index {
            if FileIdentity::of(&paths.log_index)? == Some(FileIdentity::of_file(file)?) {
                if !set_lock(file, libc::F_RDLCK, LOG_INDEX_LOCKS)? {
                    return Err(locked(&paths.log_index));
                }
                return Ok(());
            }
            // Removed by other means, or by a client while process-scoped
            // locks had lapsed: lock what a client would attach to now.
            tracing::warn!(
                path = %paths.log_index.display(),
                "the SQLite WAL index was removed or replaced; locking the current one"
            );
            locks.log_index = None;
        }
        if let Some(file) = open_log_index(paths, &self.database)? {
            if !set_lock(&file, libc::F_RDLCK, LOG_INDEX_LOCKS)? {
                return Err(locked(&paths.log_index));
            }
            locks.log_index = Some(file);
        }
        Ok(())
    }
}

impl Drop for Fence {
    fn drop(&mut self) {
        // Close the cached database before unlocking, under the registry lock.
        drop(
            self.engine
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take(),
        );
        #[cfg(unix)]
        self.unlock();
    }
}

#[cfg(unix)]
impl Fence {
    /// A child process can inherit the open file description until exec.
    /// Release locks explicitly so that child cannot extend their lifetime.
    fn unlock(&mut self) {
        let whole_file = (0, 0);
        let _ = set_lock(&self.database, libc::F_UNLCK, whole_file);
        if let Some(file) = &self
            .locks
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .log_index
        {
            let _ = set_lock(file, libc::F_UNLCK, whole_file);
        }
    }
}

#[cfg(unix)]
fn locked(path: &Path) -> DurabilityError {
    MetadataError::ForeignSqliteLock {
        path: path.to_owned(),
    }
    .into()
}

/// Open the WAL index, creating it if missing, or `None` if it neither exists
/// nor can be created. Only with the database file locked.
#[cfg(unix)]
fn open_log_index(paths: &Paths, database: &std::fs::File) -> io::Result<Option<std::fs::File>> {
    use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};

    // Like SQLite, give the WAL index the database file's permissions, so
    // another user who may open the database may also open it.
    let mode = database.metadata()?.permissions().mode() & 0o777;
    match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(mode)
        .open(&paths.log_index)
    {
        Ok(file) => Ok(Some(file)),
        // Opening an existing repository must not need space or write access
        // (collection runs on a full filesystem): lock the WAL index if it
        // exists.
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::PermissionDenied
                    | io::ErrorKind::StorageFull
                    | io::ErrorKind::QuotaExceeded
                    | io::ErrorKind::ReadOnlyFilesystem
            ) =>
        {
            match std::fs::File::open(&paths.log_index) {
                Ok(file) => Ok(Some(file)),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error),
            }
        }
        Err(error) => Err(error),
    }
}

/// Write-lock one claimable byte of the database file, trying `previous`
/// first. Return `None` if a reader or other processes hold them all.
#[cfg(unix)]
fn claim(database: &std::fs::File, previous: Option<u64>) -> io::Result<Option<u64>> {
    let (first, count) = CLAIMABLE;
    // Processes start at different bytes, so they seldom try each other's.
    let start = u64::from(std::process::id()) % count;
    let bytes = (0..count).map(|offset| first + (start + offset) % count);
    for byte in previous.into_iter().chain(bytes) {
        if set_lock(database, libc::F_WRLCK, (byte, 1))? {
            return Ok(Some(byte));
        }
    }
    Ok(None)
}

/// Take a lock of `kind` on `length` bytes from `start` without waiting, or
/// release it. Returns whether it is held. Linux uses open-file-description
/// locks, which belong to this descriptor, so neither closing another
/// descriptor of the file nor another handle in this process releases them.
#[cfg(unix)]
fn set_lock(
    file: &std::fs::File,
    kind: impl Into<libc::c_int>,
    range: (u64, u64),
) -> io::Result<bool> {
    use nix::fcntl::FcntlArg;

    let lock = byte_range(kind.into(), range)?;
    #[cfg(target_os = "linux")]
    let request = FcntlArg::F_OFD_SETLK(&lock);
    #[cfg(not(target_os = "linux"))]
    let request = FcntlArg::F_SETLK(&lock);
    match nix::fcntl::fcntl(file, request) {
        Ok(_) => Ok(true),
        Err(nix::errno::Errno::EAGAIN | nix::errno::Errno::EACCES) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// An `fcntl` lock description of `length` bytes from `start`.
#[cfg(unix)]
fn byte_range(kind: libc::c_int, (start, length): (u64, u64)) -> io::Result<libc::flock> {
    Ok(libc::flock {
        l_type: kind.try_into().map_err(io::Error::other)?,
        l_whence: libc::SEEK_SET.try_into().map_err(io::Error::other)?,
        l_start: start.try_into().map_err(io::Error::other)?,
        l_len: length.try_into().map_err(io::Error::other)?,
        l_pid: 0,
        #[cfg(target_os = "freebsd")]
        l_sysid: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::super::TursoDb;
    use super::*;
    use crate::RetryDisposition;
    use crate::repository::{RepositoryError, RepositoryErrorCategory};

    /// The condition behind a check's failure.
    fn condition<T: std::fmt::Debug>(result: Result<T, DurabilityError>) -> MetadataError {
        match result {
            Err(DurabilityError::Condition(error)) => error,
            other => panic!("expected a condition, got {other:?}"),
        }
    }

    /// The condition behind a `TursoDb` operation's failure, recovered
    /// the way the metadata store recovers it.
    fn engine_condition<T: std::fmt::Debug>(
        result: Result<T, crate::error::Error>,
    ) -> MetadataError {
        match result {
            Err(crate::error::Error::Backend(error)) => *error
                .downcast::<MetadataError>()
                .expect("a typed condition"),
            other => panic!("expected a typed condition, got {other:?}"),
        }
    }

    #[cfg(windows)]
    #[test]
    fn live_files_refuse_deletion_until_the_last_handle_closes() {
        use std::os::windows::fs::OpenOptionsExt as _;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let log = Paths::of(&path).log;
        // Exercise first open with an existing, non-empty database and WAL.
        drop(TursoDb::open(&path).unwrap());
        assert!(path.metadata().unwrap().len() > 0);
        assert!(log.exists());
        let db = TursoDb::open(&path).unwrap();
        let sibling = TursoDb::open(&path).unwrap();
        drop(db);
        for file in [&path, &log] {
            // A classic delete requires DELETE access. The sharing check
            // fails before the file can become delete-pending.
            const DELETE: u32 = 0x0001_0000;
            const ERROR_SHARING_VIOLATION: i32 = 32;
            let error = std::fs::OpenOptions::new()
                .access_mode(DELETE)
                .open(file)
                .unwrap_err();
            assert_eq!(error.raw_os_error(), Some(ERROR_SHARING_VIOLATION));
            assert!(std::fs::remove_file(file).is_err());
            sibling.files().before_change().unwrap();
        }
        drop(sibling);
        std::fs::remove_file(&log).unwrap();
        std::fs::remove_file(&path).unwrap();
    }

    #[tokio::test]
    async fn a_replaced_write_ahead_log_invalidates_the_shared_engine_for_good() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let log = directory.path().join("casita.sqlite-wal");
        let db = TursoDb::open(&path).unwrap();
        let sibling = TursoDb::open(&path).unwrap();
        db.files().before_change().unwrap();
        // Reads find nothing wrong until a check sees the files.
        #[cfg(unix)]
        std::fs::remove_file(&log).unwrap();
        db.files().before_read().unwrap();

        #[cfg(unix)]
        let error = condition(db.files().verify());
        // Windows refuses actual removal. Exercise the same identity
        // mismatch using a different file as the expected WAL.
        #[cfg(windows)]
        let error = {
            let files = db.files();
            condition(files.fence.verify(&files.paths, files.fence.identity))
        };
        assert!(matches!(&error, MetadataError::DatabaseReplaced { path } if *path == log));
        assert_eq!(error.retry_disposition(), RetryDisposition::Never);
        // Creating a different log cannot make the engine usable again.
        #[cfg(unix)]
        std::fs::write(&log, b"").unwrap();
        assert!(matches!(
            engine_condition(TursoDb::open(&path)),
            MetadataError::DatabaseReplaced { path } if path == log
        ));
        for check in [
            sibling.files().before_read().map_err(DurabilityError::from),
            sibling.files().before_change(),
            db.files().before_change(),
            db.files().verify(),
            db.files().before_read().map_err(DurabilityError::from),
        ] {
            assert!(matches!(
                condition(check),
                MetadataError::DatabaseReplaced { .. }
            ));
        }
        let read = db.read(|_| Box::pin(async { Ok(()) })).await;
        assert!(matches!(
            engine_condition(read),
            MetadataError::DatabaseReplaced { .. }
        ));
        let write = db.write(|_| Box::pin(async { Ok(()) })).await;
        assert!(matches!(
            engine_condition(write),
            MetadataError::DatabaseReplaced { .. }
        ));
    }

    #[cfg(unix)]
    fn replace_with_copy(file: &Path) {
        let copy = file.with_extension("copy");
        std::fs::copy(file, &copy).unwrap();
        std::fs::rename(copy, file).unwrap();
    }

    /// The engine opens whatever is at the paths once the locks are held, so
    /// a file replaced in between fails the open rather than going unchecked.
    #[cfg(unix)]
    #[test]
    fn opening_confirms_the_files_locked_and_found_before() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        drop(TursoDb::open(&path).unwrap());
        let paths = Paths::of(&path);
        fn remove(file: &Path) {
            std::fs::remove_file(file).unwrap();
        }

        let fence = Fence::shared(&paths).unwrap();
        fence
            .verify(&paths, FileIdentity::of(&paths.log).unwrap().unwrap())
            .unwrap();
        drop(fence);
        for (changed, change) in [
            (&paths.database, replace_with_copy as fn(&Path)),
            (&paths.log, replace_with_copy),
            (&paths.log, remove),
        ] {
            let fence = Fence::shared(&paths).unwrap();
            let log = FileIdentity::of(&paths.log).unwrap().unwrap();
            change(changed);
            let error = condition(fence.verify(&paths, log));
            drop(fence);
            assert!(
                matches!(&error, MetadataError::DatabaseReplaced { path } if path == changed),
                "{error}"
            );
            drop(TursoDb::open(&path).unwrap());
        }
    }

    #[cfg(unix)]
    #[test]
    fn first_open_rejects_a_replaced_wal_before_writer_setup() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let resolved = DatabasePath::resolve(&path).unwrap();
        let log = Paths::of(&path).log;
        let result = DatabaseFiles::open(
            &resolved,
            || {
                let database = super::super::build_database(&resolved)?;
                replace_with_copy(&log);
                Ok(database)
            },
            |_| panic!("writer setup could modify the detached WAL"),
        );
        assert!(matches!(
            engine_condition(result),
            MetadataError::DatabaseReplaced { path } if path == log
        ));
    }

    /// A newly created WAL can be replaced between Turso opening it and
    /// the first writer returning. A valid copy must not pass verification.
    #[cfg(unix)]
    #[test]
    fn first_open_rejects_a_copy_of_the_new_wal() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let resolved = DatabasePath::resolve(&path).unwrap();
        let paths = Paths::of(&path);
        let result = DatabaseFiles::open(
            &resolved,
            || super::super::build_database(&resolved),
            |database| {
                let writer =
                    futures::executor::block_on(super::super::open_writer(database, &path))?;
                replace_with_copy(&paths.log);
                Ok(writer)
            },
        );
        assert!(matches!(
            engine_condition(result),
            MetadataError::DatabaseReplaced { path } if path == paths.log
        ));
    }

    /// The engine replaces a WAL it finds next to an empty database file,
    /// left by a removed database. That is not a replacement to refuse.
    #[tokio::test]
    async fn the_log_of_a_removed_database_is_discarded_not_refused() {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt as _;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let log = directory.path().join("casita.sqlite-wal");
        let db = TursoDb::open(&path).unwrap();
        let frames = std::fs::read(&log).unwrap();
        // More than the 32-byte header: the schema is still in the log.
        assert!(frames.len() > 32, "{} bytes", frames.len());
        drop(db);
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&log, &frames).unwrap();
        // Keep the old inode allocated so a newly created WAL cannot reuse it.
        #[cfg(unix)]
        let orphan = std::fs::File::open(&log).unwrap();

        let db = TursoDb::open(&path).unwrap();
        #[cfg(unix)]
        {
            let old = orphan.metadata().unwrap();
            assert_eq!(old.nlink(), 0);
            assert_ne!(std::fs::metadata(&log).unwrap().ino(), old.ino());
            assert_locked(&path);
        }
        db.write(|_| Box::pin(async { Ok(()) })).await.unwrap();
    }

    /// Deletions fail with I/O errors inside payload errors; the repository
    /// still classifies them by the condition underneath.
    #[test]
    fn conditions_keep_their_meaning_through_payload_deletions() {
        let cases = [
            (
                MetadataError::ForeignSqliteLock {
                    path: "casita.sqlite".into(),
                },
                RepositoryErrorCategory::Busy,
                RetryDisposition::Retry,
            ),
            (
                MetadataError::DatabaseReplaced {
                    path: "casita.sqlite-wal".into(),
                },
                RepositoryErrorCategory::RestartRequired,
                RetryDisposition::Never,
            ),
        ];
        for (condition, category, retry) in cases {
            let message = condition.to_string();
            let deletion = io::Error::from(DurabilityError::Condition(condition));
            let error = RepositoryError::Payload(crate::error::Error::Io(deletion));
            assert_eq!(error.category(), category, "{message}");
            assert_eq!(error.retry_disposition(), retry, "{message}");
            assert_eq!(error.to_string(), message);
        }
    }

    /// A SQLite client holding the locks the fence needs, from its own open
    /// file description: an exclusive-mode client on the database file, or
    /// one in the middle of writing on the WAL index.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_client_holding_a_conflicting_lock_is_a_typed_retryable_condition() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        drop(TursoDb::open(&path).unwrap());
        let paths = Paths::of(&path);
        for (locked, range) in [
            (&paths.database, EXCLUSIVE),
            (&paths.log_index, LOG_INDEX_LOCKS),
        ] {
            let client = lock(locked, libc::F_WRLCK, range);
            assert_busy(&path, locked);
            drop(client);
            drop(TursoDb::open(&path).unwrap());
        }
    }

    /// The locks come before the engine opens or initializes anything.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_engine_touches_nothing_while_a_client_holds_the_database() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let paths = Paths::of(&path);
        std::fs::write(&path, b"").unwrap();
        let client = lock(&path, libc::F_WRLCK, EXCLUSIVE);
        assert_busy(&path, &path);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
        assert!(!paths.log.exists());
        drop(client);
        drop(TursoDb::open(&path).unwrap());
        assert!(paths.log.exists());
    }

    /// Handles of one database share its fence and engine, so opening and
    /// closing one never closes a descriptor of the database file while
    /// another is open: where locks are process-scoped, that would release
    /// the locks of all of them until the next change. Another process sees
    /// the locks held throughout.
    #[cfg(unix)]
    #[tokio::test]
    async fn handles_share_the_locks_and_keep_them_when_another_closes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let first = TursoDb::open(&path).unwrap();
        assert_locked(&path);
        let second = TursoDb::open(&path).unwrap();
        assert!(Arc::ptr_eq(
            first.files().fence.0.as_ref().unwrap(),
            second.files().fence.0.as_ref().unwrap()
        ));
        assert_locked(&path);
        second.read(|_| Box::pin(async { Ok(()) })).await.unwrap();
        second.write(|_| Box::pin(async { Ok(()) })).await.unwrap();
        drop(second);
        assert_locked(&path);

        // Probe between lookup and hold. Reasserting the locks first would
        // hide a brief unlock caused by closing a redundant descriptor.
        let fence = Fence::shared(&Paths::of(&path)).unwrap();
        assert!(fence.spare.lock().unwrap().is_empty());
        drop(fence);
        assert_locked(&path);
        let snapshot = first.begin_read_snapshot().await.unwrap();
        drop(first);
        // A retained snapshot keeps the database open, and so the locks.
        assert_locked(&path);
        drop(snapshot);
        assert_unlocked(&path);
    }

    /// A second name for the same file can also appear between lookup
    /// and open. Closing the extra descriptor would release process locks.
    #[test]
    fn rejecting_a_database_alias_keeps_the_original_locks() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let alias = directory.path().join("alias.sqlite");
        std::fs::write(&path, b"").unwrap();
        std::fs::hard_link(&path, &alias).unwrap();
        let db = TursoDb::open(&path).unwrap();
        let fence = &db.files().fence;
        assert!(matches!(
            engine_condition(TursoDb::open(&alias)),
            MetadataError::InvalidMetadata(_)
        ));
        assert!(fence.spare.lock().unwrap().is_empty());

        // Simulate a lookup that missed the link just before open.
        let result = Fence::find_or_open(
            &mut FENCES.lock().unwrap(),
            &Paths::of(&alias),
            directory
                .path()
                .canonicalize()
                .unwrap()
                .join("alias.sqlite"),
            None,
        );
        assert!(matches!(
            condition(result),
            MetadataError::InvalidMetadata(_)
        ));
        assert_eq!(fence.spare.lock().unwrap().len(), 1);
        #[cfg(unix)]
        assert_locked(&path);
        db.files().verify().unwrap();
    }

    /// Simulate the path changing back between the registry lookup and open.
    /// Closing the extra descriptor here would release process-scoped locks.
    #[cfg(unix)]
    #[test]
    fn a_renamed_back_database_keeps_its_original_fence() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let moved = directory.path().join("moved");
        let paths = Paths::of(&path);
        let db = TursoDb::open(&path).unwrap();
        {
            let mut fences = FENCES.lock().unwrap();
            std::fs::rename(&path, &moved).unwrap();
            let found = FileIdentity::of(&path).unwrap();
            std::fs::rename(&moved, &path).unwrap();
            let fence = Fence::find_or_open(
                &mut fences,
                &paths,
                db.files().fence.location.clone(),
                found,
            )
            .unwrap();
            assert!(Arc::ptr_eq(&fence, db.files().fence.0.as_ref().unwrap()));
            assert_eq!(fence.spare.lock().unwrap().len(), 1);
        }
        assert_locked(&path);
        drop(db);
        assert_unlocked(&path);
    }

    /// A descriptor of the database file closed elsewhere in this process
    /// releases process-scoped locks, but not for good: the next change
    /// holds them again before it commits or deletes anything.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_next_change_holds_locks_another_descriptor_released() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let db = TursoDb::open(&path).unwrap();
        drop(std::fs::File::open(&path).unwrap());
        drop(std::fs::File::open(Paths::of(&path).log_index).unwrap());
        #[cfg(target_os = "linux")]
        assert_locked(&path);
        db.write(|_| Box::pin(async { Ok(()) })).await.unwrap();
        assert_locked(&path);
    }

    /// A waiter has already looked up its share when the first opener
    /// fails. Simulate the handoff at the engine mutex without a timing race.
    #[cfg(unix)]
    #[test]
    fn waiting_opener_reclaims_locks_after_a_failed_first_connection() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let resolved = DatabasePath::resolve(&path).unwrap();
        let paths = Paths::of(&path);
        let build = || super::super::build_database(&resolved);
        let mut waiting = None;
        let failure = DatabaseFiles::open(&resolved, build, |database| {
            let _connection = database.connect()?;
            waiting = Some(Fence::shared(&paths)?);
            Err(Error::Io(io::Error::other("connection setup failed")))
        });
        assert!(matches!(failure, Err(Error::Io(_))));
        // Closing the failed engine releases process locks on macOS. An
        // independent probe must see them held before the next build starts.
        let (files, writer) = DatabaseFiles::attach(
            paths,
            waiting.unwrap(),
            || {
                assert_locked(&path);
                build()
            },
            |db| futures::executor::block_on(super::super::open_writer(db, &path)),
        )
        .unwrap();
        drop(writer);
        drop(files);
        assert_unlocked(&path);
    }

    #[cfg(unix)]
    #[test]
    fn waiting_opener_never_builds_on_an_invalidated_fence() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let resolved = DatabasePath::resolve(&path).unwrap();
        let paths = Paths::of(&path);
        let mut waiting = None;
        let failure = DatabaseFiles::open(
            &resolved,
            || super::super::build_database(&resolved),
            |database| {
                let writer =
                    futures::executor::block_on(super::super::open_writer(database, &path))?;
                waiting = Some(Fence::shared(&paths)?);
                std::fs::remove_file(&paths.log)?;
                Ok(writer)
            },
        );
        let second = DatabaseFiles::attach(
            paths.clone(),
            waiting.unwrap(),
            || panic!("built a new engine on a replaced WAL"),
            |_| panic!("connected to a replaced WAL"),
        );
        for result in [failure, second] {
            assert!(matches!(
                engine_condition(result),
                MetadataError::DatabaseReplaced { path } if path == paths.log
            ));
        }
    }

    /// A client holds the replacement index before the first detection.
    /// Neither a change nor a sibling open may report this as retryable.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_replaced_wal_outranks_a_busy_index_on_first_detection() {
        enum Detect {
            Write,
            Reopen,
        }
        for detect in [Detect::Write, Detect::Reopen] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("casita.sqlite");
            let paths = Paths::of(&path);
            let db = TursoDb::open(&path).unwrap();
            std::fs::remove_file(&paths.log).unwrap();
            std::fs::remove_file(&paths.log_index).unwrap();
            std::fs::write(&paths.log_index, b"").unwrap();
            let client = lock(&paths.log_index, libc::F_WRLCK, LOG_INDEX_LOCKS);
            let error = match detect {
                Detect::Write => condition(db.files().before_change()),
                Detect::Reopen => engine_condition(TursoDb::open(&path)),
            };
            assert!(
                matches!(&error, MetadataError::DatabaseReplaced { path } if *path == paths.log),
                "{error:?}"
            );
            drop(client);
            assert!(matches!(
                db.files().before_read(),
                Err(MetadataError::DatabaseReplaced { .. })
            ));
        }
    }

    /// Once a handle has found its files replaced, every change fails that
    /// way, never as a lock a client holds: that would tell the caller to
    /// retry what can only succeed after a restart.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_found_replacement_outranks_a_lock_a_client_holds() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let paths = Paths::of(&path);
        let db = TursoDb::open(&path).unwrap();
        std::fs::remove_file(&paths.log).unwrap();
        assert!(matches!(
            condition(db.files().verify()),
            MetadataError::DatabaseReplaced { .. }
        ));
        // A client attached to a new WAL index, mid-write, so taking the
        // locks again would fail.
        std::fs::remove_file(&paths.log_index).unwrap();
        std::fs::write(&paths.log_index, b"").unwrap();
        let client = lock(&paths.log_index, libc::F_WRLCK, LOG_INDEX_LOCKS);
        assert!(matches!(
            engine_condition(TursoDb::open(&path)),
            MetadataError::DatabaseReplaced { path } if path == paths.log
        ));
        let error = condition(db.files().before_change());
        assert!(
            matches!(&error, MetadataError::DatabaseReplaced { path } if *path == paths.log),
            "{error}"
        );
        let deletion = io::Error::from(DurabilityError::Condition(error));
        assert_ne!(deletion.kind(), io::ErrorKind::WouldBlock);
        drop(client);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_shared_reader_blocks_open_before_creating_the_wal_index() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let paths = Paths::of(&path);
        drop(TursoDb::open(&path).unwrap());
        std::fs::remove_file(&paths.log_index).unwrap();
        let reader = lock(&path, libc::F_RDLCK, SHARED_RANGE);
        assert_busy(&path, &path);
        assert!(!paths.log_index.exists());
        drop(reader);
        let db = TursoDb::open(&path).unwrap();
        assert_locked(&path);
        drop(db);
        assert_unlocked(&path);
    }

    /// The index at its path is what a client attaches to, so a removed one
    /// is replaced and locked at the next change.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_next_change_locks_a_replacement_for_a_removed_wal_index() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let paths = Paths::of(&path);
        let db = TursoDb::open(&path).unwrap();
        std::fs::remove_file(&paths.log_index).unwrap();
        db.files().before_change().unwrap();
        assert!(paths.log_index.exists());
        assert_locked(&path);
    }

    /// A client stays excluded before and after we create the WAL index.
    /// The client runs in this process: its POSIX locks still conflict with
    /// the fence's open-file-description locks.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_claim_keeps_clients_out_before_and_after_creating_the_wal_index() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let paths = Paths::of(&path);
        let Some(full) = Full::of(directory.path(), &paths) else {
            return;
        };
        let db = TursoDb::open(&path).unwrap();
        assert_client_refused(&path);
        assert!(!paths.log_index.exists());

        drop(full);
        assert_client_refused(&path);
        assert!(!paths.log_index.exists());
        let shared = || lock_possible(&path, libc::F_RDLCK, SHARED_RANGE);
        assert!(!shared(), "a client could take a shared lock");
        // Other casita processes are not kept out.
        assert!(lock_possible(&path, libc::F_RDLCK, DATABASE_LOCKS));

        db.write(|_| Box::pin(async { Ok(()) })).await.unwrap();
        assert!(paths.log_index.exists());
        assert!(!shared(), "the claim was released when the index appeared");
        assert_client_refused(&path);
        assert_locked(&path);
    }

    /// Each process claims a distinct byte. A SQLite reader locks them all.
    #[cfg(target_os = "linux")]
    #[test]
    fn claims_avoid_each_other_and_yield_to_clients() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("casita.sqlite");
        let paths = Paths::of(&path);
        drop(TursoDb::open(&path).unwrap());
        let (first, count) = CLAIMABLE;
        let last = (first + count - 1, 1);
        let others = lock(&path, libc::F_WRLCK, (first, count - 1));
        let db = TursoDb::open(&path).unwrap();
        assert!(!lock_possible(&path, libc::F_WRLCK, last));
        drop(db);
        assert!(lock_possible(&path, libc::F_WRLCK, last));

        let all = lock(&path, libc::F_WRLCK, last);
        assert_busy(&path, &paths.database);
        drop((others, all));
        let client = lock(&path, libc::F_RDLCK, SHARED_RANGE);
        assert_busy(&path, &paths.database);
        drop(client);
        drop(TursoDb::open(&path).unwrap());
    }

    /// What an exclusive lock writes.
    #[cfg(unix)]
    const EXCLUSIVE: (u64, u64) = (PENDING_BYTE, 2 + SHARED_RANGE.1);

    /// A repository without a WAL index on a filesystem where none can be
    /// created, until dropped; `None` where permissions do not stop this
    /// process creating files, as for root.
    #[cfg(target_os = "linux")]
    struct Full<'a>(&'a Path);

    #[cfg(target_os = "linux")]
    impl<'a> Full<'a> {
        fn of(directory: &'a Path, paths: &Paths) -> Option<Self> {
            use std::os::unix::fs::PermissionsExt as _;

            drop(TursoDb::open(&paths.database).unwrap());
            std::fs::remove_file(&paths.log_index).unwrap();
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o555)).unwrap();
            let full = Self(directory);
            std::fs::File::create(directory.join("probe"))
                .is_err()
                .then_some(full)
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for Full<'_> {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt as _;

            std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    /// Opening `database` fails as busy on the lock a client holds on
    /// `locked`.
    #[cfg(target_os = "linux")]
    fn assert_busy(database: &Path, locked: &Path) {
        let error = TursoDb::open(database).unwrap_err();
        assert_eq!(error.retry_disposition(), RetryDisposition::Retry);
        let error = engine_condition::<()>(Err(error));
        assert!(
            matches!(&error, MetadataError::ForeignSqliteLock { path } if path == locked),
            "{error}"
        );
    }

    /// A SQLite client can neither read nor write the database.
    #[cfg(target_os = "linux")]
    fn assert_client_refused(path: &Path) {
        let client = rusqlite::Connection::open(path).unwrap();
        client.busy_timeout(std::time::Duration::ZERO).unwrap();
        let read = client.query_row("SELECT count(*) FROM sqlite_schema", (), |row| {
            row.get::<_, i64>(0)
        });
        assert!(read.is_err(), "a client read the database: {read:?}");
        let write = client.execute_batch("CREATE TABLE client(value)");
        assert!(write.is_err(), "a client wrote the database");
    }

    /// Another process could take none of what a SQLite client needs.
    #[cfg(unix)]
    #[track_caller]
    fn assert_locked(path: &Path) {
        assert!(
            !free_elsewhere(path, EXCLUSIVE),
            "another process could lock the database exclusively"
        );
        assert!(
            !free_elsewhere(path, CLAIMABLE),
            "the database has no shared-range claim"
        );
        assert!(
            !free_elsewhere(&Paths::of(path).log_index, LOG_INDEX_LOCKS),
            "another process could write the WAL index"
        );
    }

    /// This process holds no lock on the database or its WAL index.
    #[cfg(unix)]
    #[track_caller]
    fn assert_unlocked(path: &Path) {
        let whole_file = (0, 0);
        assert!(free_elsewhere(path, whole_file), "the database is locked");
        assert!(
            free_elsewhere(&Paths::of(path).log_index, whole_file),
            "the WAL index is locked"
        );
    }

    /// Tells [`lock_probe`] what to look at.
    #[cfg(unix)]
    const PROBE: &str = "CASITA_TEST_LOCK_PROBE";

    /// Whether another process could write-lock `range` of `path`. Asks a
    /// child process, since a lock query never reports the asking process's
    /// own process-scoped locks.
    #[cfg(unix)]
    fn free_elsewhere(path: &Path, (start, length): (u64, u64)) -> bool {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "sqlite::files::tests::lock_probe",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(PROBE, format!("{start}\n{length}\n{}", path.display()))
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "the lock probe failed: {stdout}");
        match (
            stdout.contains("lock probe: free"),
            stdout.contains("lock probe: held"),
        ) {
            (true, false) => true,
            (false, true) => false,
            _ => panic!("the lock probe did not answer: {stdout}"),
        }
    }

    /// Run by [`free_elsewhere`] in a child process; does nothing otherwise.
    #[cfg(unix)]
    #[test]
    fn lock_probe() {
        let Ok(request) = std::env::var(PROBE) else {
            return;
        };
        let mut request = request.splitn(3, '\n');
        let mut number = || request.next().unwrap().parse::<u64>().unwrap();
        let range = (number(), number());
        let path = request.next().unwrap();
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        // Darwin defines the lock constants as c_short, Linux as c_int.
        fn kind(value: impl Into<libc::c_int>) -> libc::c_int {
            value.into()
        }
        let mut lock = byte_range(kind(libc::F_WRLCK), range).unwrap();
        nix::fcntl::fcntl(&file, nix::fcntl::FcntlArg::F_GETLK(&mut lock)).unwrap();
        let free = kind(lock.l_type) == kind(libc::F_UNLCK);
        println!("lock probe: {}", if free { "free" } else { "held" });
    }

    /// A lock another lock owner holds until dropped.
    #[cfg(target_os = "linux")]
    #[track_caller]
    fn lock(path: &Path, kind: libc::c_int, range: (u64, u64)) -> Held {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let lock = byte_range(kind, range).unwrap();
        nix::fcntl::fcntl(&file, nix::fcntl::FcntlArg::F_OFD_SETLK(&lock)).unwrap();
        Held(file)
    }

    /// A lock that ends when dropped, even while a child process another
    /// test is spawning still shares its open file description.
    #[cfg(target_os = "linux")]
    struct Held(std::fs::File);

    #[cfg(target_os = "linux")]
    impl Drop for Held {
        fn drop(&mut self) {
            assert!(set_lock(&self.0, libc::F_UNLCK, (0, 0)).unwrap());
        }
    }

    /// Whether another lock owner could take a lock of `kind` on `range`.
    #[cfg(target_os = "linux")]
    fn lock_possible(path: &Path, kind: libc::c_int, range: (u64, u64)) -> bool {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut lock = byte_range(kind, range).unwrap();
        nix::fcntl::fcntl(&file, nix::fcntl::FcntlArg::F_OFD_GETLK(&mut lock)).unwrap();
        i32::from(lock.l_type) == libc::F_UNLCK
    }
}
