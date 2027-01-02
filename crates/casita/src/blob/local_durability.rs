//! Power-loss-safe publication for the filesystem-backed packed catalog.

use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use tokio::sync::Semaphore;

#[cfg(test)]
thread_local! {
    static SYNCED_DIRECTORIES: std::cell::RefCell<Option<Vec<PathBuf>>> = const { std::cell::RefCell::new(None) };
}

const LARGE_BATCH_WRITES: usize = 32;
static BTRFS_WRITES: OnceLock<(usize, Semaphore)> = OnceLock::new();
static TEMPORARY_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// The concrete filesystem handle retained alongside the erased object store.
///
/// `object_store::local::LocalFileSystem` already publishes through a sibling
/// temporary file, but does not flush that file or the containing directory.
/// Catalog publication needs the stronger ordering supplied here so an
/// installed root cannot survive a power loss without all immutable catalog
/// objects it names.
#[derive(Clone, Debug)]
pub(crate) struct LocalDurability {
    filesystem: LocalFileSystem,
    root: Arc<PathBuf>,
    btrfs: bool,
    pins: crate::metadata::PinBindings,
    deletions: super::deletion_barrier::DeletionBarrier,
}

/// Held from catalog snapshot selection through durable pointer publication.
/// Clones keep a cancelled caller's blocking write protected until it finishes.
#[derive(Clone, Debug)]
pub(crate) struct LocalCatalogLock {
    durability: LocalDurability,
    _file: Arc<LockedCatalogFile>,
}

#[derive(Debug)]
struct LockedCatalogFile(File);

impl Drop for LockedCatalogFile {
    fn drop(&mut self) {
        // A concurrent fork can inherit a descriptor until the child execs.
        // Closing our copy alone would leave the lock held by that duplicate.
        // Unlock only when the last writer guard finishes, including a blocking
        // publication that outlives its cancelled caller. Close is the fallback
        // if unlocking fails, since Drop cannot report an error.
        let _ = self.0.unlock();
    }
}

#[derive(Debug)]
pub(crate) struct PreparedLocalPut {
    temporary: PathBuf,
    destination: PathBuf,
    pins: crate::metadata::WritePins,
}

impl Drop for PreparedLocalPut {
    fn drop(&mut self) {
        // A committed temporary path no longer exists. On preparation or
        // publication failure this removes the unpublished sibling instead.
        let _ = std::fs::remove_file(&self.temporary);
    }
}

impl LocalCatalogLock {
    /// Compare and durably replace a catalog pointer under a process-shared
    /// lock. The lock inode is separate from the pointer's renamed inode.
    pub(crate) async fn compare_and_put(
        &self,
        location: &Path,
        bytes: Bytes,
        expected: Option<[u8; 32]>,
    ) -> io::Result<bool> {
        let destination = self
            .durability
            .filesystem
            .path_to_filesystem(location)
            .map_err(io::Error::other)?;
        let guard = self.clone();
        self.durability
            .pins
            .capture()
            .write(pin_path(location), async move {
                tokio::task::spawn_blocking(move || {
                    let held = guard;
                    let current = match std::fs::read(&destination) {
                        Ok(bytes) => Some(*blake3::hash(&bytes).as_bytes()),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                        Err(error) => return Err(error),
                    };
                    if current != expected {
                        return Ok(false);
                    }
                    durable_put(&held.durability.root, &destination, &bytes)?;
                    Ok(true)
                })
                .await
                .map_err(io::Error::other)?
            })
            .await
    }
}

impl LocalDurability {
    pub(crate) fn with_pins(mut self, pins: crate::metadata::PinBindings) -> Self {
        self.pins = pins;
        self
    }

    /// Order deletions after the metadata commits that allow them.
    pub(crate) fn with_deletion_barrier(
        mut self,
        deletions: super::deletion_barrier::DeletionBarrier,
    ) -> Self {
        self.deletions = deletions;
        self
    }

    pub(crate) async fn lock_catalog(&self) -> io::Result<LocalCatalogLock> {
        let durability = self.clone();
        tokio::task::spawn_blocking(move || {
            let file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(durability.root.join("pack-catalog.lock"))?;
            file.lock()?;
            #[cfg(test)]
            super::crash_tests::checkpoint("catalog-lock-acquired");
            Ok(LocalCatalogLock {
                durability,
                _file: Arc::new(LockedCatalogFile(file)),
            })
        })
        .await
        .map_err(io::Error::other)?
    }

    #[cfg(test)]
    async fn compare_and_put(
        &self,
        location: &Path,
        bytes: Bytes,
        expected: Option<[u8; 32]>,
    ) -> io::Result<bool> {
        self.lock_catalog()
            .await?
            .compare_and_put(location, bytes, expected)
            .await
    }

    pub(crate) fn new(filesystem: LocalFileSystem, root: impl AsRef<FsPath>) -> io::Result<Self> {
        // LocalFileSystem round-trips its canonical root through a file URL.
        // On Windows that removes the verbatim prefix (\\?\), so retain the
        // same spelling it uses for every destination, after verifying identity.
        let backend_root = filesystem
            .path_to_filesystem(&Path::from("pack-catalog.lock"))
            .map_err(io::Error::other)?
            .parent()
            .ok_or_else(|| io::Error::other("catalog lock path has no parent"))?
            .to_path_buf();
        if std::fs::canonicalize(&backend_root)? != std::fs::canonicalize(root)? {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "durability root differs from object-store root",
            ));
        }
        // This is a scheduling hint only. A failed filesystem query must
        // never prevent opening the repository or change durability.
        #[cfg(target_os = "linux")]
        let btrfs = rustix::fs::statfs(&backend_root)
            .is_ok_and(|fs| fs.f_type as u32 == libc::BTRFS_SUPER_MAGIC as u32);
        #[cfg(not(target_os = "linux"))]
        let btrfs = false;
        Ok(Self {
            filesystem,
            btrfs,
            root: Arc::new(backend_root),
            pins: Default::default(),
            deletions: Default::default(),
        })
    }

    #[tracing::instrument(
        name = "blob.local_durability.put",
        level = "debug",
        skip_all,
        fields(bytes = bytes.len())
    )]
    pub(crate) async fn put(&self, location: &Path, bytes: Bytes) -> io::Result<()> {
        self.put_with_pins(location, bytes, self.pins.capture())
            .await
    }

    /// Publish immutable objects one shard below a common prefix. For large
    /// batches, sync each shard once after all its renames. In either case
    /// sync the shared ancestors last, still under the same pins.
    pub(super) async fn put_shards(
        &self,
        prefix: &Path,
        entries: impl Iterator<Item = (Path, Bytes)>,
        concurrency: usize,
    ) -> io::Result<()> {
        use futures::{StreamExt, TryStreamExt};

        let prefix = self
            .filesystem
            .path_to_filesystem(prefix)
            .map_err(io::Error::other)?;
        let pins = self.pins.capture();
        // A single window can sync all its directories in the write workers.
        // On Windows durable_rename flushes each replacement itself.
        let files = entries.size_hint().0;
        let defer = cfg!(unix) && files > concurrency;
        let budget = if large_btrfs_batch(self.btrfs, files, concurrency) {
            shard_write_budget(&BTRFS_WRITES, descriptor_limit())
        } else {
            None
        };
        let file_concurrency = if budget.is_some() {
            LARGE_BATCH_WRITES
        } else {
            concurrency
        };
        #[cfg(test)]
        let (file_concurrency, budget) = tests::benchmark_file_limit(file_concurrency, budget);
        let shards = futures::stream::iter(entries)
            .map(|(path, bytes)| {
                let destination = self.filesystem.path_to_filesystem(&path);
                let pins = pins.clone();
                let prefix = &prefix;
                async move {
                    #[cfg(test)]
                    let _timer = crate::repository::time_payload_phase("bao_index_put");
                    let destination = destination.map_err(io::Error::other)?;
                    if destination.parent().and_then(FsPath::parent) != Some(prefix.as_path()) {
                        return Err(io::Error::other("unexpected shard directory"));
                    }
                    pins.write(pin_path(&path), async move {
                        let permit = match budget {
                            Some(pool) => {
                                Some(pool.acquire().await.expect("static semaphore stays open"))
                            }
                            None => None,
                        };
                        tokio::task::spawn_blocking(move || {
                            // A cancelled caller can leave a blocking write running.
                            let _permit = permit;
                            if defer {
                                rename_prepared(&prepare_put(destination, &bytes)?).map(Some)
                            } else {
                                let shard = destination.parent().expect("checked shard");
                                durable_put(shard, &destination, &bytes)?;
                                Ok(None)
                            }
                        })
                        .await
                        .map_err(io::Error::other)?
                    })
                    .await
                }
            })
            .buffer_unordered(file_concurrency)
            .try_filter_map(|parent| std::future::ready(Ok(parent)))
            .try_collect::<std::collections::BTreeSet<_>>()
            .await?;
        // Distribute at most 256 directories across the original worker budget.
        let chunk = shards.len().div_ceil(concurrency).max(1);
        futures::stream::iter(shards)
            .chunks(chunk)
            .map(|group| {
                let pins = pins.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        let _pins = pins;
                        group
                            .into_iter()
                            .try_for_each(|shard| sync_directory_chain(&shard, &shard))
                    })
                    .await
                    .map_err(io::Error::other)?
                }
            })
            .buffer_unordered(concurrency)
            .try_for_each(|()| std::future::ready(Ok(())))
            .await?;
        let root = self.root.clone();
        #[cfg(test)]
        let _timer = crate::repository::time_payload_phase("bao_index_ancestors");
        tokio::task::spawn_blocking(move || {
            let _pins = pins;
            sync_directory_chain(&root, &prefix)
        })
        .await
        .map_err(io::Error::other)?
    }

    /// The reclaim marker has one meaning for its entire lifetime. Only
    /// reuse our own completed durable write while its exact path is still
    /// protected against deletion. Empty or new pin sets must write it.
    pub(crate) async fn ensure_reclaim_marker(
        &self,
        location: &Path,
        bytes: Bytes,
    ) -> io::Result<()> {
        let pins = self.pins.capture();
        let marker = crate::metadata::PinResource::StorageObject(location.to_string());
        if pins.known_present(&marker) {
            return Ok(());
        }
        #[cfg(test)]
        let _timer = crate::repository::time_payload_phase("catalog_marker");
        self.put_with_pins(location, bytes, pins.clone()).await?;
        pins.remember_present(marker);
        Ok(())
    }

    async fn put_with_pins(
        &self,
        location: &Path,
        bytes: Bytes,
        pins: crate::metadata::WritePins,
    ) -> io::Result<()> {
        let destination = self
            .filesystem
            .path_to_filesystem(location)
            .map_err(io::Error::other)?;
        let root = Arc::clone(&self.root);
        // Durable filesystem operations have no portable non-blocking API.
        // Keep their write and fsync latency off Tokio's async worker threads.
        pins.write(pin_path(location), async move {
            tokio::task::spawn_blocking(move || durable_put(&root, &destination, &bytes))
                .await
                .map_err(io::Error::other)?
        })
        .await
    }

    /// Durably publish a potentially large object without first materializing
    /// it as one contiguous byte allocation.
    #[tracing::instrument(name = "blob.local_durability.put_file", level = "debug", skip_all)]
    pub(crate) async fn put_file(&self, location: &Path, source: File) -> io::Result<()> {
        let destination = self
            .filesystem
            .path_to_filesystem(location)
            .map_err(io::Error::other)?;
        let root = Arc::clone(&self.root);
        self.pins
            .capture()
            .write(pin_path(location), async move {
                tokio::task::spawn_blocking(move || durable_put_file(&root, &destination, source))
                    .await
                    .map_err(io::Error::other)?
            })
            .await
    }

    #[tracing::instrument(
        name = "blob.local_durability.prepare",
        level = "debug",
        skip_all,
        fields(bytes = bytes.len())
    )]
    pub(crate) async fn prepare(
        &self,
        location: &Path,
        bytes: Bytes,
    ) -> io::Result<PreparedLocalPut> {
        let destination = self
            .filesystem
            .path_to_filesystem(location)
            .map_err(io::Error::other)?;
        let pins = self.pins.capture();
        let mut prepared = pins
            .clone()
            .write(pin_path(location), async move {
                tokio::task::spawn_blocking(move || prepare_put(destination, &bytes))
                    .await
                    .map_err(io::Error::other)?
            })
            .await?;
        prepared.pins = pins;
        Ok(prepared)
    }

    #[tracing::instrument(
        name = "blob.local_durability.commit",
        level = "debug",
        skip_all,
        fields(objects = prepared.len())
    )]
    pub(crate) async fn commit(&self, prepared: Vec<PreparedLocalPut>) -> io::Result<()> {
        let root = Arc::clone(&self.root);
        tokio::task::spawn_blocking(move || commit_prepared(&root, prepared))
            .await
            .map_err(io::Error::other)?
    }

    #[tracing::instrument(name = "blob.local_durability.delete", level = "debug", skip_all)]
    pub(crate) async fn delete(&self, location: &Path) -> io::Result<()> {
        let destination = self
            .filesystem
            .path_to_filesystem(location)
            .map_err(io::Error::other)?;
        let root = Arc::clone(&self.root);
        self.deletions.before_deletion().await?;
        tokio::task::spawn_blocking(move || durable_delete(&root, &destination))
            .await
            .map_err(io::Error::other)?
    }

    #[tracing::instrument(
        name = "blob.local_durability.delete_many",
        level = "debug",
        skip_all,
        fields(objects = locations.len())
    )]
    pub(crate) async fn delete_many(&self, locations: Vec<Path>) -> io::Result<()> {
        let destinations = locations
            .iter()
            .map(|location| {
                self.filesystem
                    .path_to_filesystem(location)
                    .map_err(io::Error::other)
            })
            .collect::<io::Result<Vec<_>>>()?;
        let root = Arc::clone(&self.root);
        self.deletions.before_deletion().await?;
        #[cfg(unix)]
        if self.btrfs && destinations.len() > 1 {
            let directories = tokio::task::spawn_blocking(move || {
                directory_chains(&root, remove_many(&root, destinations)?)
            })
            .await
            .map_err(io::Error::other)??;
            return sync_deleted_directories(directories).await;
        }
        tokio::task::spawn_blocking(move || durable_delete_many(&root, destinations))
            .await
            .map_err(io::Error::other)?
    }
}

fn large_btrfs_batch(btrfs: bool, files: usize, concurrency: usize) -> bool {
    btrfs && files >= 128 && concurrency == 16
}

// Allow large Btrfs batches to overlap more file syncs, but budget at
// most half the process soft limit for their temporary files. Use one
// pool across handles and runtimes. If the limit is subsequently lowered
// below the pool's requirement, stay at the original per-batch limit.
fn shard_write_budget(
    pool: &OnceLock<(usize, Semaphore)>,
    nofile: Option<u64>,
) -> Option<&Semaphore> {
    let capacity = (nofile.unwrap_or(u64::MAX) / 2).min(Semaphore::MAX_PERMITS as u64) as usize;
    if capacity < LARGE_BATCH_WRITES {
        return None;
    }
    let (initial, permits) = pool.get_or_init(|| (capacity, Semaphore::new(capacity)));
    (*initial <= capacity).then_some(permits)
}

fn descriptor_limit() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{Resource, getrlimit};
        getrlimit(Resource::Nofile).current
    }
    #[cfg(not(target_os = "linux"))]
    None
}

fn durable_put(root: &FsPath, destination: &FsPath, bytes: &[u8]) -> io::Result<()> {
    let prepared = prepare_put(destination.to_path_buf(), bytes)?;
    commit_prepared(root, vec![prepared])
}

fn durable_put_file(root: &FsPath, destination: &FsPath, source: File) -> io::Result<()> {
    let parent = destination
        .parent()
        .ok_or_else(|| io::Error::other("durable object path has no parent"))?;
    std::fs::create_dir_all(parent)?;
    let (temporary, mut output) = create_temporary(destination)?;
    #[cfg(test)]
    super::crash_tests::file_checkpoint("temporary-created", destination);
    let copied = (|| {
        let mut input = BufReader::new(source);
        let mut buffer = vec![0_u8; 1024 * 1024];
        loop {
            let read = input.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            output.write_all(&buffer[..read])?;
            #[cfg(test)]
            super::crash_tests::file_checkpoint("stream-block-written", destination);
        }
        #[cfg(test)]
        super::crash_tests::file_checkpoint("before-file-sync", destination);
        output.sync_all()?;
        #[cfg(test)]
        super::crash_tests::file_checkpoint("after-file-sync", destination);
        Ok::<_, io::Error>(())
    })();
    if let Err(error) = copied {
        drop(output);
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    drop(output);
    commit_prepared(
        root,
        vec![PreparedLocalPut {
            temporary,
            destination: destination.to_path_buf(),
            pins: Default::default(),
        }],
    )
}

#[cfg(test)]
fn is_index_shard(directory: &FsPath) -> bool {
    directory
        .parent()
        .is_some_and(|parent| parent.ends_with("bao-indexes/b3"))
}

fn prepare_put(destination: PathBuf, bytes: &[u8]) -> io::Result<PreparedLocalPut> {
    let parent = destination
        .parent()
        .ok_or_else(|| io::Error::other("durable object path has no parent"))?;
    #[cfg(test)]
    let shard = is_index_shard(parent);
    #[cfg(test)]
    let create = shard.then(|| crate::repository::time_payload_phase("bao_shard_create"));
    std::fs::create_dir_all(parent)?;
    let (temporary, mut file) = create_temporary(&destination)?;
    #[cfg(test)]
    drop(create);
    #[cfg(test)]
    super::crash_tests::file_checkpoint("temporary-created", &destination);
    #[cfg(test)]
    let write = shard.then(|| {
        let mut timer = crate::repository::time_payload_phase("bao_shard_write");
        if let Some(timer) = &mut timer {
            timer.record_bytes(bytes.len());
        }
        timer
    });
    if let Err(error) = file.write_all(bytes).and_then(|()| {
        #[cfg(test)]
        drop(write);
        #[cfg(test)]
        super::crash_tests::file_checkpoint("before-file-sync", &destination);
        #[cfg(test)]
        let _timer = crate::repository::time_payload_phase("catalog_file_sync");
        #[cfg(test)]
        let _shard = shard.then(|| crate::repository::time_payload_phase("bao_shard_file_sync"));
        file.sync_all()
    }) {
        drop(file);
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    #[cfg(test)]
    super::crash_tests::file_checkpoint("after-file-sync", &destination);
    drop(file);
    Ok(PreparedLocalPut {
        temporary,
        destination,
        pins: Default::default(),
    })
}

fn pin_path(location: &Path) -> std::collections::BTreeSet<crate::metadata::PinResource> {
    std::collections::BTreeSet::from([crate::metadata::PinResource::StorageObject(
        location.to_string(),
    )])
}

fn rename_prepared(object: &PreparedLocalPut) -> io::Result<PathBuf> {
    let parent = object
        .destination
        .parent()
        .ok_or_else(|| io::Error::other("durable object path has no parent"))?;
    #[cfg(test)]
    super::crash_tests::file_checkpoint("before-rename", &object.destination);
    #[cfg(test)]
    let _rename =
        is_index_shard(parent).then(|| crate::repository::time_payload_phase("bao_shard_rename"));
    crate::durable_rename::replace(&object.temporary, &object.destination)?;
    #[cfg(test)]
    super::crash_tests::file_checkpoint("after-rename", &object.destination);
    Ok(parent.to_path_buf())
}

fn commit_prepared(root: &FsPath, prepared: Vec<PreparedLocalPut>) -> io::Result<()> {
    let parents = prepared
        .iter()
        .map(rename_prepared)
        .collect::<io::Result<Vec<_>>>()?;
    #[cfg(test)]
    super::crash_tests::checkpoint("before-directory-sync");
    sync_directory_chains(root, parents)?;
    #[cfg(test)]
    super::crash_tests::checkpoint("after-directory-sync");
    Ok(())
}

fn durable_delete(root: &FsPath, destination: &FsPath) -> io::Result<()> {
    sync_directory_chain(root, &remove_file_for_sync(root, destination)?)
}

fn durable_delete_many(root: &FsPath, destinations: Vec<PathBuf>) -> io::Result<()> {
    sync_directory_chains(root, remove_many(root, destinations)?)
}

fn remove_many(root: &FsPath, destinations: Vec<PathBuf>) -> io::Result<Vec<PathBuf>> {
    destinations
        .into_iter()
        .map(|destination| remove_file_for_sync(root, &destination))
        .collect()
}

fn remove_file_for_sync(root: &FsPath, destination: &FsPath) -> io::Result<PathBuf> {
    if !destination.starts_with(root) {
        return Err(io::Error::other(
            "durable object path escaped its filesystem root",
        ));
    }
    let missing = match std::fs::remove_file(destination) {
        Ok(()) => false,
        Err(error) if error.kind() == io::ErrorKind::NotFound => true,
        Err(error) => return Err(error),
    };
    let mut parent = destination
        .parent()
        .ok_or_else(|| io::Error::other("durable object path has no parent"))?;
    // A previous attempt may have unlinked the file before failing its sync
    // or another deletion. Absence alone does not establish durability.
    // Missing directory trees still require syncing their surviving ancestor.
    while missing && parent != root && !parent.try_exists()? {
        parent = parent
            .parent()
            .ok_or_else(|| io::Error::other("durable object path has no parent"))?;
    }
    Ok(parent.to_path_buf())
}

fn create_temporary(destination: &FsPath) -> io::Result<(PathBuf, File)> {
    for _ in 0..16 {
        // object_store reserves a trailing `#<digits>` suffix for staged local
        // uploads and excludes such files from listings after a process crash.
        let sequence = TEMPORARY_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let unique = (u64::from(std::process::id()) << 32) | sequence;
        let mut name: OsString = destination.as_os_str().to_owned();
        name.push(format!("#{unique}"));
        let path = PathBuf::from(name);
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate a durable object temporary file",
    ))
}

#[cfg(unix)]
fn sync_directory_chain(root: &FsPath, parent: &FsPath) -> io::Result<()> {
    sync_directory_chains(root, [parent.to_path_buf()])
}

#[cfg(unix)]
fn sync_directory_chains(
    root: &FsPath,
    parents: impl IntoIterator<Item = PathBuf>,
) -> io::Result<()> {
    sync_directories(directory_chains(root, parents)?)
}

#[cfg(unix)]
fn directory_chains(
    root: &FsPath,
    parents: impl IntoIterator<Item = PathBuf>,
) -> io::Result<Vec<PathBuf>> {
    let mut directories = std::collections::BTreeSet::new();
    for parent in parents {
        if !parent.starts_with(root) {
            return Err(io::Error::other(
                "durable object path escaped its filesystem root",
            ));
        }
        let mut current = Some(parent.as_path());
        while let Some(directory) = current {
            directories.insert(directory.to_path_buf());
            if directory == root {
                break;
            }
            current = directory.parent();
        }
        if !directories.contains(root) {
            return Err(io::Error::other(
                "durable object path did not reach its filesystem root",
            ));
        }
    }
    let mut directories = directories.into_iter().collect::<Vec<_>>();
    directories.sort_unstable_by_key(|path| std::cmp::Reverse(path.components().count()));
    Ok(directories)
}

// Catalog batches normally have many shard directories and one shared
// ancestor chain. Overlap the deepest syncs on Btrfs, then flush the rest
// in child-before-parent order. Join every worker even on a sync error.
#[cfg(unix)]
async fn sync_deleted_directories(mut directories: Vec<PathBuf>) -> io::Result<()> {
    const WORKERS: usize = 8;
    let depth = directories[0].components().count();
    let leaves = directories.partition_point(|path| path.components().count() == depth);
    if leaves > 1 {
        let ancestors = directories.split_off(leaves);
        let workers = directories.chunks(leaves.div_ceil(WORKERS)).map(|chunk| {
            let paths = chunk.to_vec();
            tokio::task::spawn_blocking(move || sync_directories(paths))
        });
        for result in futures::future::join_all(workers).await {
            result.map_err(io::Error::other)??;
        }
        directories = ancestors;
    }
    tokio::task::spawn_blocking(move || sync_directories(directories))
        .await
        .map_err(io::Error::other)?
}

#[cfg(unix)]
fn sync_directories(directories: Vec<PathBuf>) -> io::Result<()> {
    for directory in directories {
        #[cfg(test)]
        super::crash_tests::checkpoint("before-directory-component-sync");
        #[cfg(test)]
        let timer = crate::repository::time_payload_phase("catalog_directory_sync");
        #[cfg(test)]
        let shard = is_index_shard(&directory)
            .then(|| crate::repository::time_payload_phase("bao_shard_directory_sync"));
        crate::directory_sync::DirectorySync::open(&directory)?.sync()?;
        #[cfg(test)]
        drop(shard);
        #[cfg(test)]
        drop(timer);
        #[cfg(test)]
        SYNCED_DIRECTORIES.with_borrow_mut(|record| {
            if let Some(paths) = record {
                paths.push(directory);
            }
        });
        #[cfg(test)]
        super::crash_tests::checkpoint("after-directory-component-sync");
    }
    Ok(())
}

#[cfg(not(unix))]
fn sync_directory_chain(root: &FsPath, parent: &FsPath) -> io::Result<()> {
    sync_directory_chains(root, [parent.to_path_buf()])
}

#[cfg(not(unix))]
fn sync_directory_chains(
    root: &FsPath,
    parents: impl IntoIterator<Item = PathBuf>,
) -> io::Result<()> {
    for parent in parents {
        if !parent.starts_with(root) {
            return Err(io::Error::other(
                "durable object path escaped its filesystem root",
            ));
        }
    }
    // Windows cannot open directories to flush them. Each renamed file is
    // flushed instead, and every data file is flushed before its rename.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_btrfs_batches_only_expand_file_admission() {
        for files in [0, 16, 17, 127, 128, 129, 512] {
            assert!(!large_btrfs_batch(false, files, 16));
            assert_eq!(large_btrfs_batch(true, files, 16), files >= 128);
            assert!(!large_btrfs_batch(true, files, 1));
        }
    }

    #[test]
    fn file_budget_is_shared_and_respects_a_lower_soft_limit() {
        let pool = OnceLock::new();
        assert!(shard_write_budget(&pool, Some(63)).is_none());
        let first = shard_write_budget(&pool, Some(96)).unwrap();
        assert_eq!(first.available_permits(), 48);
        let batch = first.try_acquire_many(32).unwrap();
        let other = shard_write_budget(&pool, None).unwrap();
        assert_eq!(other.available_permits(), 16);
        assert!(shard_write_budget(&pool, Some(95)).is_none());
        drop(batch);
        assert_eq!(other.available_permits(), 48);
        for limit in [64, 65] {
            let pool = OnceLock::new();
            assert_eq!(
                shard_write_budget(&pool, Some(limit))
                    .unwrap()
                    .available_permits(),
                32
            );
        }
    }

    pub(super) fn benchmark_file_limit(
        default: usize,
        budget: Option<&Semaphore>,
    ) -> (usize, Option<&Semaphore>) {
        if std::env::var_os("CASITA_BULK_CASE").is_none() {
            return (default, budget);
        }
        let (limit, budget) = match std::env::var("CASITA_BULK_FILE_WORKERS") {
            Ok(value) => (value.parse().unwrap(), None),
            Err(_) => {
                drop(crate::repository::time_payload_phase(
                    "bao_shard_workers_default",
                ));
                (default, budget)
            }
        };
        let label = match limit {
            1 => "bao_shard_workers_1",
            4 => "bao_shard_workers_4",
            8 => "bao_shard_workers_8",
            16 => "bao_shard_workers_16",
            32 => "bao_shard_workers_32",
            _ => panic!("unsupported file worker count"),
        };
        drop(crate::repository::time_payload_phase(label));
        (limit, budget)
    }

    // Isolate file publication from index planning. Cycle through the shard
    // directories to exercise repeats both within and across worker windows.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "run through benchmark run bulk-closure"]
    async fn benchmark_index_shards() {
        let (writers, case) = crate::repository::writer_case();
        let mut fields = case.strip_prefix("shards-").unwrap().split('-');
        let files = fields.next().unwrap().parse::<usize>().unwrap();
        let shards = fields.next().unwrap().parse::<usize>().unwrap();
        let length = fields.next().map(|n| n.parse::<usize>().unwrap());
        assert!(fields.next().is_none() && length.is_none_or(|n| (1..=16384).contains(&n)));
        assert!((1..=256).contains(&shards) && (shards..=512).contains(&files));
        let directory = tempfile::tempdir().unwrap();
        let fs = LocalFileSystem::new_with_prefix(directory.path()).unwrap();
        let local = LocalDurability::new(fs.clone(), directory.path()).unwrap();
        let prefix = Path::from("bao-indexes/b3");
        let entries: Vec<_> = (0..files * writers)
            .map(|i| {
                let path = prefix
                    .clone()
                    .join(format!("{:02x}", (i % files) % shards))
                    .join(format!("{i:064x}"));
                let seed = (i as u64).to_le_bytes();
                let data = if let Some(length) = length {
                    // Exercise different write sizes without relying on filesystem compression.
                    let mut data = vec![0; length];
                    blake3::Hasher::new()
                        .update(&seed)
                        .finalize_xof()
                        .fill(&mut data);
                    Bytes::from(data)
                } else {
                    Bytes::from(seed.repeat(128))
                };
                (path, data)
            })
            .collect();
        let jobs = entries
            .chunks_exact(files)
            .map(|batch| local.put_shards(&prefix, batch.iter().cloned(), 16));
        for result in crate::repository::measure_writers(jobs).await {
            result.unwrap();
        }
        for (path, bytes) in entries {
            let file = fs.path_to_filesystem(&path).unwrap();
            assert_eq!(std::fs::read(file).unwrap(), bytes);
        }
    }

    #[cfg(unix)]
    #[test]
    fn directory_sync_rejects_files_and_propagates_sync_failures() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("file");
        File::create(&file).unwrap();
        let error = sync_directory_chain(temp.path(), &file).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotADirectory);

        crate::directory_sync::fail_next_sync(temp.path());
        let error = sync_directory_chain(temp.path(), temp.path()).unwrap_err();
        assert_eq!(error.to_string(), "injected directory sync failure");
        sync_directory_chain(temp.path(), temp.path()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn deletion_retry_syncs_previously_removed_files_and_missing_parents() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let left = root.join("left/object");
        let right = root.join("right/object");
        std::fs::create_dir_all(left.parent().unwrap()).unwrap();
        std::fs::create_dir_all(&right).unwrap(); // Fail after deleting left.
        std::fs::write(&left, b"left").unwrap();
        assert!(durable_delete_many(root, vec![left.clone(), right.clone()]).is_err());
        assert!(!left.exists());
        std::fs::remove_dir(&right).unwrap();
        std::fs::write(&right, b"right").unwrap();
        SYNCED_DIRECTORIES.with_borrow_mut(|record| *record = Some(Vec::new()));
        durable_delete_many(root, vec![left.clone(), right.clone()]).unwrap();
        let synced = SYNCED_DIRECTORIES.with_borrow_mut(|record| record.take().unwrap());
        assert!(
            synced.contains(&left.parent().unwrap().to_path_buf()),
            "retry must flush the earlier unlink even when the file is already absent"
        );
        assert!(synced.contains(&right.parent().unwrap().to_path_buf()));
        assert_eq!(synced.iter().filter(|path| *path == root).count(), 1);
        SYNCED_DIRECTORIES.with_borrow_mut(|record| *record = Some(Vec::new()));
        durable_delete(root, &left).unwrap();
        durable_delete_many(root, vec![root.join("never/created/object")]).unwrap();
        let synced = SYNCED_DIRECTORIES.with_borrow_mut(|record| record.take().unwrap());
        assert!(synced.contains(&left.parent().unwrap().to_path_buf()));
        assert!(synced.contains(&root.to_path_buf()));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn catalog_deletion_waits_for_both_shards_before_syncing_ancestors() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let filesystem = LocalFileSystem::new_with_prefix(root).unwrap();
        let mut durability = LocalDurability::new(filesystem, root).unwrap();
        durability.btrfs = true;
        let paths = vec![Path::from("index/aa/object"), Path::from("index/bb/object")];
        for path in &paths {
            let file = root.join(path.as_ref());
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, b"index").unwrap();
        }
        // Both shard failures must be consumed before returning the error.
        // On retry the unlinks are already complete, but the parent still
        // needs its own sync.
        for directory in ["index/aa", "index/bb", "index"] {
            crate::directory_sync::fail_next_sync(&durability.root.join(directory));
        }
        assert!(durability.delete_many(paths.clone()).await.is_err());
        assert!(paths.iter().all(|path| !root.join(path.as_ref()).exists()));
        assert!(durability.delete_many(paths.clone()).await.is_err());
        durability.delete_many(paths).await.unwrap();
    }

    #[tokio::test]
    async fn only_successful_reclaim_writes_are_reusable_by_their_pins() {
        use crate::metadata::{
            DataPin, DataPinLease, MemoryPinStore, PinBindings, PinResource, PinScope, PinStore,
            flush_repository_leases,
        };

        let directory = tempfile::tempdir().unwrap();
        let ledger = Arc::new(MemoryPinStore::default());
        let bindings = PinBindings::default();
        let durability = LocalDurability::new(
            LocalFileSystem::new_with_prefix(directory.path()).unwrap(),
            directory.path(),
        )
        .unwrap()
        .with_pins(bindings.clone());
        let acquire = async || {
            DataPinLease::acquire(
                ledger.clone(),
                DataPin {
                    scope: PinScope::Staging,
                    catalog: None,
                    resources: Default::default(),
                },
            )
            .await
            .unwrap()
        };
        let path = Path::from("pack-index-reclaim-needed");
        let resource = PinResource::StorageObject(path.to_string());
        let marker = directory.path().join(path.as_ref());
        let write = || durability.ensure_reclaim_marker(&path, Bytes::from_static(b"pending"));

        let first = acquire().await;
        bindings.attach(&first);
        // Admission succeeds, but renaming the file over a directory fails.
        std::fs::create_dir(&marker).unwrap();
        assert!(write().await.is_err());
        assert!(!bindings.capture().known_present(&resource));
        std::fs::remove_dir(&marker).unwrap();
        write().await.unwrap();
        assert!(bindings.capture().known_present(&resource));
        assert_eq!(std::fs::read(&marker).unwrap(), b"pending");
        let protected = ledger.inventory().await.unwrap();
        assert!(
            ledger
                .claim_deletions(protected.revision, pin_path(&path))
                .await
                .unwrap()
                .is_none()
        );

        // A newly attached owner cannot inherit the first owner's proof.
        let second = acquire().await;
        bindings.attach(&second);
        assert!(!bindings.capture().known_present(&resource));
        write().await.unwrap();
        drop(first);
        assert!(bindings.capture().known_present(&resource));
        assert!(
            ledger.inventory().await.unwrap().pins[second.token()]
                .resources
                .contains(&resource)
        );
        drop(second);
        flush_repository_leases().await.unwrap();
        assert!(ledger.inventory().await.unwrap().pins.is_empty());
        assert!(!bindings.capture().known_present(&resource));

        // Unpinned maintenance cannot reuse a proof from a released owner.
        durability.delete(&path).await.unwrap();
        write().await.unwrap();
        assert_eq!(std::fs::read(&marker).unwrap(), b"pending");
        assert!(!bindings.capture().known_present(&resource));
    }

    async fn pinned_local(
        directory: &tempfile::TempDir,
    ) -> (
        LocalDurability,
        Arc<crate::metadata::MemoryPinStore>,
        crate::metadata::DataPinLease,
    ) {
        use crate::metadata::{DataPin, DataPinLease, MemoryPinStore, PinBindings, PinScope};

        let ledger = Arc::new(MemoryPinStore::default());
        let pin = DataPinLease::acquire(
            ledger.clone(),
            DataPin {
                scope: PinScope::Staging,
                catalog: None,
                resources: Default::default(),
            },
        )
        .await
        .unwrap();
        let bindings = PinBindings::default();
        bindings.attach(&pin);
        let durability = LocalDurability::new(
            LocalFileSystem::new_with_prefix(directory.path()).unwrap(),
            directory.path(),
        )
        .unwrap()
        .with_pins(bindings);
        (durability, ledger, pin)
    }

    #[tokio::test]
    async fn retry_after_a_late_rename_failure_in_the_same_shard() {
        use crate::metadata::{PinStore, flush_repository_leases};

        let directory = tempfile::tempdir().unwrap();
        let (local, ledger, pin) = pinned_local(&directory).await;
        let prefix = Path::from("index/b3");
        let entries = [
            (
                Path::from("index/b3/aa/first"),
                Bytes::from_static(b"first"),
            ),
            (Path::from("index/b3/aa/last"), Bytes::from_static(b"last")),
        ];
        let obstacle = directory.path().join(entries[1].0.as_ref());
        std::fs::create_dir_all(&obstacle).unwrap();
        // Force the first rename to complete before the second fails.
        local
            .put_shards(&prefix, entries.iter().cloned(), 1)
            .await
            .unwrap_err();
        assert!(directory.path().join(entries[0].0.as_ref()).is_file());
        std::fs::remove_dir(obstacle).unwrap();
        local
            .put_shards(&prefix, entries.iter().cloned(), 2)
            .await
            .unwrap();
        for (path, expected) in entries {
            let revision = ledger.inventory().await.unwrap().revision;
            assert!(
                ledger
                    .claim_deletions(revision, pin_path(&path))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                std::fs::read(directory.path().join(path.as_ref())).unwrap(),
                expected
            );
        }
        drop(pin);
        flush_repository_leases().await.unwrap();
        assert!(ledger.inventory().await.unwrap().pins.is_empty());
    }

    #[tokio::test]
    async fn cancelling_shards_waiting_on_a_deletion_keeps_their_pins() {
        use crate::metadata::{PinStore, flush_repository_leases};
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let (local, ledger, pin) = pinned_local(&directory).await;
        let prefix = Path::from("index/b3");
        let blocked = Path::from("index/b3/aa/first");
        let sibling = Path::from("index/b3/bb/second");
        let revision = ledger.inventory().await.unwrap().revision;
        let claim = ledger
            .claim_deletions(revision, pin_path(&blocked))
            .await
            .unwrap()
            .unwrap();
        let entries = [blocked.clone(), sibling.clone()]
            .into_iter()
            .map(|path| (path, Bytes::from_static(b"content")));
        let mut write = Box::pin(local.put_shards(&prefix, entries, 2));
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut write => panic!("write bypassed deletion: {result:?}"),
                () = async {
                    while !directory.path().join(sibling.as_ref()).exists() {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                } => {}
            }
        })
        .await
        .unwrap();
        drop(write);
        drop(pin);
        assert!(!directory.path().join(blocked.as_ref()).exists());
        assert_eq!(ledger.inventory().await.unwrap().pins.len(), 1);
        ledger.finish_deletions(&claim).await.unwrap();
        flush_repository_leases().await.unwrap();
        assert!(ledger.inventory().await.unwrap().pins.is_empty());
        assert_eq!(
            std::fs::read(directory.path().join(blocked.as_ref())).unwrap(),
            b"content"
        );
    }

    #[tokio::test]
    async fn prepared_publication_owns_its_pin_until_commit_finishes() {
        use crate::metadata::{PinStore, flush_repository_leases};

        let directory = tempfile::tempdir().unwrap();
        let (durability, ledger, pin) = pinned_local(&directory).await;
        let path = Path::from("catalog/shard");
        let prepared = durability
            .prepare(&path, Bytes::from_static(b"catalog contents"))
            .await
            .unwrap();
        drop(pin);
        let inventory = ledger.inventory().await.unwrap();
        assert!(
            ledger
                .claim_deletions(inventory.revision, pin_path(&path))
                .await
                .unwrap()
                .is_none()
        );
        durability.commit(vec![prepared]).await.unwrap();
        assert_eq!(
            std::fs::read(directory.path().join("catalog/shard")).unwrap(),
            b"catalog contents"
        );
        flush_repository_leases().await.unwrap();
        assert!(ledger.inventory().await.unwrap().pins.is_empty());
    }

    #[test]
    fn rejects_a_durability_root_from_another_store() {
        let left = tempfile::tempdir().unwrap();
        let right = tempfile::tempdir().unwrap();
        let filesystem = LocalFileSystem::new_with_prefix(left.path()).unwrap();
        assert_eq!(
            LocalDurability::new(filesystem, right.path())
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[tokio::test]
    async fn catalog_lock_stays_held_until_the_last_writer_clone_finishes() {
        let directory = tempfile::tempdir().unwrap();
        let durability = LocalDurability::new(
            LocalFileSystem::new_with_prefix(directory.path()).unwrap(),
            directory.path(),
        )
        .unwrap();
        let guard = durability.lock_catalog().await.unwrap();
        // Like a descriptor inherited between fork and exec, this duplicate
        // must not prolong the lock after the last writer guard is gone.
        #[cfg(unix)]
        let duplicate = guard._file.0.try_clone().unwrap();
        let writing = guard.clone();
        drop(guard);
        let probe = File::options()
            .read(true)
            .write(true)
            .open(directory.path().join("pack-catalog.lock"))
            .unwrap();
        assert!(matches!(
            probe.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(writing);
        probe.try_lock().unwrap();
        #[cfg(unix)]
        drop(duplicate);
    }

    #[tokio::test]
    async fn competing_catalog_updates_have_one_winner() {
        let directory = tempfile::tempdir().unwrap();
        let open = || {
            LocalDurability::new(
                LocalFileSystem::new_with_prefix(directory.path()).unwrap(),
                directory.path(),
            )
            .unwrap()
        };
        let left = open();
        let right = open();
        let location = Path::from("pack-index-current");
        assert!(
            left.compare_and_put(&location, Bytes::from_static(b"base"), None)
                .await
                .unwrap()
        );
        let expected = Some(*blake3::hash(b"base").as_bytes());
        let (a, b) = tokio::join!(
            left.compare_and_put(&location, Bytes::from_static(b"left"), expected),
            right.compare_and_put(&location, Bytes::from_static(b"right"), expected),
        );
        assert_ne!(a.unwrap(), b.unwrap());
        let bytes = std::fs::read(directory.path().join("pack-index-current")).unwrap();
        assert!(bytes == b"left" || bytes == b"right");
        assert!(
            !left
                .compare_and_put(&location, Bytes::from_static(b"stale"), None)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn durable_publication_overwrites_atomically_and_deletes_cleanly() {
        let temporary = tempfile::tempdir().unwrap();
        let filesystem = LocalFileSystem::new_with_prefix(temporary.path()).unwrap();
        let durability = LocalDurability::new(filesystem, temporary.path()).unwrap();
        let location = Path::from("pack-index-current");

        durability
            .put(&location, Bytes::from_static(b"old root"))
            .await
            .unwrap();
        durability
            .put(&location, Bytes::from_static(b"complete new root"))
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(temporary.path().join("pack-index-current")).unwrap(),
            b"complete new root"
        );
        assert!(
            std::fs::read_dir(temporary.path())
                .unwrap()
                .all(|entry| !entry.unwrap().file_name().to_string_lossy().contains('#'))
        );

        durability.delete(&location).await.unwrap();
        durability.delete(&location).await.unwrap();
        assert!(!temporary.path().join("pack-index-current").exists());
    }

    #[tokio::test]
    async fn durable_publication_flushes_new_directory_chains() {
        let temporary = tempfile::tempdir().unwrap();
        let filesystem = LocalFileSystem::new_with_prefix(temporary.path()).unwrap();
        let durability = LocalDurability::new(filesystem, temporary.path()).unwrap();
        let location = Path::from("pack-indexes/b3/ab/object");

        durability
            .put(&location, Bytes::from_static(b"catalog shard"))
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(temporary.path().join("pack-indexes/b3/ab/object")).unwrap(),
            b"catalog shard"
        );
    }

    #[tokio::test]
    async fn prepared_group_is_invisible_until_commit_and_cleans_abandoned_temps() {
        let temporary = tempfile::tempdir().unwrap();
        let filesystem = LocalFileSystem::new_with_prefix(temporary.path()).unwrap();
        let durability = LocalDurability::new(filesystem, temporary.path()).unwrap();
        let left = Path::from("pack-indexes/b3/aa/left");
        let right = Path::from("pack-indexes/b3/bb/right");

        let (left_prepared, right_prepared) = tokio::join!(
            durability.prepare(&left, Bytes::from_static(b"left shard")),
            durability.prepare(&right, Bytes::from_static(b"right shard")),
        );
        let left_prepared = left_prepared.unwrap();
        let right_prepared = right_prepared.unwrap();
        assert!(!left_prepared.destination.exists());
        assert!(!right_prepared.destination.exists());
        assert!(left_prepared.temporary.exists());
        assert!(right_prepared.temporary.exists());

        durability
            .commit(vec![left_prepared, right_prepared])
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(temporary.path().join("pack-indexes/b3/aa/left")).unwrap(),
            b"left shard"
        );
        assert_eq!(
            std::fs::read(temporary.path().join("pack-indexes/b3/bb/right")).unwrap(),
            b"right shard"
        );

        let abandoned = durability
            .prepare(
                &Path::from("pack-indexes/b3/cc/abandoned"),
                Bytes::from_static(b"abandoned shard"),
            )
            .await
            .unwrap();
        let abandoned_path = abandoned.temporary.clone();
        drop(abandoned);
        assert!(!abandoned_path.exists());

        durability.delete_many(vec![left, right]).await.unwrap();
        assert!(!temporary.path().join("pack-indexes/b3/aa/left").exists());
        assert!(!temporary.path().join("pack-indexes/b3/bb/right").exists());
    }
}
