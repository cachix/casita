//! Temporary databases, file ownership and the shared byte budget for one traversal.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use futures::future::BoxFuture;
use turso::{Builder, Connection, Database};

use super::{SpillLimits, SpillMetrics};
use crate::coordination::LocalDirectory;
use crate::error::Error;

/// Where spilled traversal state lives, and how large it may grow.
#[derive(Debug, Clone)]
pub(crate) struct SpillArea {
    /// Directory for spill files, or the platform temporary directory.
    directory: Option<LocalDirectory>,
    limits: SpillLimits,
    budget: Arc<SpillBudget>,
}

/// The shared, operation-wide accounting for temporary traversal files.
#[derive(Debug)]
struct SpillBudget {
    limit: u64,
    used: AtomicU64,
    peak: AtomicU64,
    files_opened: AtomicU64,
}

impl SpillBudget {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            files_opened: AtomicU64::new(0),
        }
    }

    fn replace_usage(&self, previous: &AtomicU64, next: u64) -> Result<(), Error> {
        loop {
            let old_file = previous.load(Ordering::Acquire);
            let old_total = self.used.load(Ordering::Acquire);
            let next_total = old_total.saturating_sub(old_file).saturating_add(next);
            self.peak.fetch_max(next_total, Ordering::AcqRel);
            if next_total > self.limit {
                return Err(Error::LimitExceeded(format!(
                    "spilled traversal state reached {next_total} bytes across this operation, \
                     limit is {}",
                    self.limit
                )));
            }
            if self
                .used
                .compare_exchange(old_total, next_total, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                previous.store(next, Ordering::Release);
                return Ok(());
            }
        }
    }

    fn release(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }

    fn metrics(&self) -> SpillMetrics {
        SpillMetrics {
            files_opened: self.files_opened.load(Ordering::Acquire),
            peak_bytes: self.peak.load(Ordering::Acquire),
        }
    }
}

/// Distinguishes concurrent spills within one process.
static SPILL_SEQUENCE: AtomicU64 = AtomicU64::new(0);

impl SpillArea {
    pub(crate) fn new(directory: Option<LocalDirectory>, limits: SpillLimits) -> Self {
        Self {
            directory,
            limits,
            budget: Arc::new(SpillBudget::new(limits.max_spill_bytes)),
        }
    }

    pub(super) fn max_memory_objects(&self) -> usize {
        self.limits.max_memory_objects
    }

    pub(crate) fn metrics(&self) -> SpillMetrics {
        self.budget.metrics()
    }

    /// Reserve one spill file name, with its lock held for the caller.
    fn reserve(&self, kind: &str) -> Result<(PathBuf, std::fs::File), Error> {
        let directory = match &self.directory {
            Some(directory) => directory.path()?.to_owned(),
            None => std::env::temp_dir(),
        };
        std::fs::create_dir_all(&directory)?;
        let sequence = SPILL_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let stem = format!("{kind}-{}-{sequence}", std::process::id());
        let path = directory.join(format!("{stem}.sqlite"));
        let lock_path = directory.join(format!("{stem}.lock"));
        let lock = std::fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        // Held for the traversal's lifetime, so a sweeper in another process
        // can tell a live spill from an abandoned one.
        lock.try_lock().map_err(|error| {
            Error::from(format!(
                "spill lock {} is busy: {error}",
                lock_path.display()
            ))
        })?;
        Ok((path, lock))
    }

    /// Remove spill files left behind by processes that are gone.
    ///
    /// A file whose lock is still held belongs to a live traversal, possibly in
    /// another process, and is left alone. This is best effort: a sweep failure
    /// is not a reason to refuse to open a repository.
    pub(crate) fn sweep_stale(directory: impl AsRef<Path>) {
        let Ok(entries) = std::fs::read_dir(directory.as_ref()) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|extension| extension.to_str()) != Some("lock") {
                continue;
            }
            let Ok(lock) = std::fs::File::options().read(true).write(true).open(&path) else {
                continue;
            };
            if lock.try_lock().is_err() {
                continue;
            }
            let _ = lock.unlock();
            drop(lock);
            let _ = std::fs::remove_file(path.with_extension("sqlite"));
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// One temporary SQLite-format database holding spilled traversal state.
///
/// Fields drop in declaration order, which is exactly the order the files need:
/// the connection closes, then the database, and only then does [`SpillFiles`]
/// unlink anything. Windows refuses to remove a file that is still open.
pub(super) struct SpillDb {
    connection: Arc<tokio::sync::Mutex<Connection>>,
    _database: Database,
    files: SpillFiles,
    accounting: SpillAccounting,
}

/// Releases this file's contribution to an operation-wide spill budget.
#[derive(Debug)]
struct SpillAccounting {
    budget: Arc<SpillBudget>,
    bytes: AtomicU64,
}

impl SpillAccounting {
    fn new(budget: Arc<SpillBudget>) -> Self {
        Self {
            budget,
            bytes: AtomicU64::new(0),
        }
    }

    fn replace_usage(&self, bytes: u64) -> Result<(), Error> {
        self.budget.replace_usage(&self.bytes, bytes)
    }
}

impl Drop for SpillAccounting {
    fn drop(&mut self) {
        self.budget.release(self.bytes.load(Ordering::Acquire));
    }
}

/// The temporary files one spill owns, removed when the spill ends for any
/// reason: success, error, cancellation, or an unwinding panic.
struct SpillFiles {
    path: PathBuf,
    lock_path: PathBuf,
    lock: Option<std::fs::File>,
}

/// Optional wall times for the database calls, including lock and pool waits.
/// Keep timing outside the blocking task so it uses the caller's subscriber.
pub(super) enum SpillOp {
    Open,
    Read,
    Write,
}

impl SpillOp {
    fn start() -> Option<Instant> {
        tracing::enabled!(target: "casita::spill_timing", tracing::Level::DEBUG).then(Instant::now)
    }

    fn finish(self, start: Option<Instant>) {
        let Some(start) = start else { return };
        let ns = start.elapsed().as_nanos() as u64;
        match self {
            Self::Open => tracing::debug!(target: "casita::spill_timing", open_ns = ns),
            Self::Read => tracing::debug!(target: "casita::spill_timing", read_ns = ns),
            Self::Write => tracing::debug!(target: "casita::spill_timing", write_ns = ns),
        }
    }
}

impl SpillDb {
    /// Create the temporary database on the blocking pool.
    ///
    /// Turso parses and performs file I/O synchronously inside `poll`, so
    /// opening follows the same rule as every statement: off the executor and
    /// off the caller's stack, which a deep traversal may have mostly spent.
    pub(super) async fn open(
        area: &SpillArea,
        kind: &'static str,
        schema: &str,
    ) -> Result<Self, Error> {
        let start = SpillOp::start();
        let (path, lock) = area.reserve(kind)?;
        // The guard is built before the database, so an open that fails part
        // way (a full filesystem is the obvious way) still removes what it
        // created. It travels with the open: if the caller is cancelled, the
        // finished open drops it after the database, not before.
        let files = SpillFiles {
            lock_path: path.with_extension("lock"),
            path: path.clone(),
            lock: Some(lock),
        };
        let path_str = path
            .to_str()
            .ok_or_else(|| Error::from(format!("spill path {} is not UTF-8", path.display())))?
            .to_owned();
        let schema = schema.to_owned();
        let (connection, database, files) = tokio::task::spawn_blocking(move || {
            futures::executor::block_on(async move {
                let database = Builder::new_local(&path_str).build().await?;
                let connection = database.connect()?;
                // Spill state is rebuilt from scratch after any interruption,
                // so durability buys nothing and costs an fsync per batch.
                connection
                    .execute_batch("PRAGMA synchronous = OFF;")
                    .await?;
                connection.execute_batch(&schema).await?;
                Ok::<_, Error>((connection, database, files))
            })
        })
        .await??;
        SpillOp::Open.finish(start);
        area.budget.files_opened.fetch_add(1, Ordering::AcqRel);
        #[cfg(test)]
        super::test_support::pause_after_spill_open(&path);
        Ok(Self {
            connection: Arc::new(tokio::sync::Mutex::new(connection)),
            _database: database,
            files,
            accounting: SpillAccounting::new(area.budget.clone()),
        })
    }

    #[cfg(test)]
    pub(super) async fn lock_connection(&self) -> tokio::sync::OwnedMutexGuard<Connection> {
        self.connection.clone().lock_owned().await
    }

    /// Run one statement batch on the blocking pool.
    ///
    /// Turso performs its file I/O synchronously inside `poll`, so spilled
    /// operations follow the same rule as repository state: off the executor,
    /// and run to completion even if the caller is cancelled.
    pub(super) async fn with_connection<T, F>(&self, op: SpillOp, f: F) -> Result<T, Error>
    where
        F: for<'a> FnOnce(&'a mut Connection) -> BoxFuture<'a, Result<T, Error>> + Send + 'static,
        T: Send + 'static,
    {
        let start = SpillOp::start();
        let mut guard = self.connection.clone().lock_owned().await;
        let result = tokio::task::spawn_blocking(move || {
            futures::executor::block_on(async move {
                // Cached preparation skips Turso's dangling-transaction
                // cleanup. An empty batch performs that cleanup without
                // compiling a query, preserving reads after an errored or
                // panicking write on this connection.
                guard.execute_batch("").await?;
                f(&mut guard).await
            })
        })
        .await?;
        op.finish(start);
        result
    }

    /// Fail once the temporary file outgrows its budget.
    pub(super) fn check_size(&self) -> Result<(), Error> {
        let mut bytes = std::fs::metadata(&self.files.path)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        // The write-ahead log is part of the temporary footprint.
        if let Ok(wal) = std::fs::metadata(wal_path(&self.files.path)) {
            bytes = bytes.saturating_add(wal.len());
        }
        self.accounting.replace_usage(bytes)
    }
}

fn wal_path(path: &Path) -> PathBuf {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    PathBuf::from(wal)
}

impl Drop for SpillFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        let _ = std::fs::remove_file(wal_path(&self.path));
        if let Some(lock) = self.lock.take() {
            // Unlock explicitly: a forked child may hold a copy of the
            // descriptor, and closing it there would not release the lock.
            let _ = lock.unlock();
            drop(lock);
            let _ = std::fs::remove_file(&self.lock_path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spill::SpillSet;
    use crate::spill::test_support::{area, files, key};

    #[test]
    fn one_operation_shares_its_spill_budget_and_releases_it_on_drop() {
        let budget = Arc::new(SpillBudget::new(10));
        let first = SpillAccounting::new(budget.clone());
        let second = SpillAccounting::new(budget.clone());

        first.replace_usage(6).unwrap();
        let error = second
            .replace_usage(5)
            .expect_err("two spill files cannot exceed one operation budget");
        assert!(error.to_string().contains("across this operation"));
        assert_eq!(budget.used.load(Ordering::Acquire), 6);

        drop(first);
        second.replace_usage(5).unwrap();
        assert_eq!(budget.used.load(Ordering::Acquire), 5);
    }

    #[tokio::test]
    async fn spill_files_disappear_with_the_traversal() {
        let temp = tempfile::tempdir().unwrap();
        let mut set = SpillSet::new(area(&temp, 2), "visited");
        for byte in 0..8u8 {
            set.insert(key(byte)).await.unwrap();
        }
        assert!(!files(&temp).is_empty());

        drop(set);
        assert!(
            files(&temp).is_empty(),
            "spill state outlived its traversal: {:?}",
            files(&temp)
        );
    }

    #[tokio::test]
    async fn sweeping_removes_abandoned_state_and_spares_live_state() {
        let temp = tempfile::tempdir().unwrap();
        // What a killed process leaves behind: an unlocked pair of files.
        std::fs::write(temp.path().join("visited-1-0.sqlite"), b"stale").unwrap();
        std::fs::write(temp.path().join("visited-1-0.lock"), b"").unwrap();

        let mut live = SpillSet::new(area(&temp, 2), "visited");
        for byte in 0..8u8 {
            live.insert(key(byte)).await.unwrap();
        }
        let live_files = files(&temp);

        SpillArea::sweep_stale(temp.path());

        let remaining = files(&temp);
        assert!(!remaining.contains(&temp.path().join("visited-1-0.sqlite")));
        assert!(!remaining.contains(&temp.path().join("visited-1-0.lock")));
        for path in live_files {
            if path
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("visited-1-0")
            {
                continue;
            }
            assert!(
                remaining.contains(&path),
                "swept a live spill file: {path:?}"
            );
        }
        // The live set still answers from storage the sweeper left alone.
        assert!(live.contains(&key(3)).await.unwrap());
    }
}
