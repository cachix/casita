//! Bounded asynchronous import of POSIX tar archives into canonical filesystem
//! graphs.
//!
//! Regular file bodies stream directly from `tar-codec` into the
//! repository blob store; no extraction directory or whole-file buffer is
//! created. A bounded pipeline finalizes earlier files while the next body is
//! read. The decoder accepts POSIX ustar/pax and GNU archives with UTF-8
//! paths and link targets. Legacy v7, mixed-format streams, and sparse files
//! are rejected by the decoder.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::StreamExt;
use tar_codec::{Archive as _, Member, MemberPayload as _, SpecialKind, TarArchive};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::directory::Directory;
use crate::node::Node;
use crate::object::{ObjectKey, RootName};
use crate::path::{PathComponent, SymlinkTarget};
use crate::repository::{Repository, RepositoryError, RepositoryErrorCategory};
use crate::{BlobStore, BlobWriter, MetadataStore};

/// Deployment bounds for one tar import.
///
/// The input is an already-decompressed tar stream. Apply a separate bound to
/// compressed transport bytes before passing a decoder here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TarImportLimits {
    /// Maximum raw tar bytes, including headers, extension records, payloads,
    /// and padding.
    pub max_archive_bytes: u64,
    /// Maximum logical entries, excluding tar extension records.
    pub max_entries: usize,
    /// Maximum files being copied, queued, finalized, or verified at once.
    /// One preserves serial file processing. The importer adds no whole-file
    /// buffer; each open writer retains its backend-specific streaming buffers.
    pub max_in_flight_files: usize,
    /// Maximum byte length of one archive pathname.
    pub max_path_bytes: usize,
    /// Maximum bytes in one regular file.
    pub max_file_bytes: u64,
    /// Maximum aggregate logical regular-file bytes.
    pub max_total_file_bytes: u64,
    /// Reserved sparse expansion bound. Sparse archives are rejected.
    pub max_sparse_expansion_bytes: u64,
}

impl Default for TarImportLimits {
    fn default() -> Self {
        Self {
            max_archive_bytes: 1 << 40,
            max_entries: 1_000_000,
            max_in_flight_files: 16,
            max_path_bytes: 4096,
            max_file_bytes: 1 << 38,
            max_total_file_bytes: 1 << 40,
            max_sparse_expansion_bytes: 1 << 38,
        }
    }
}

/// Successful tar import summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TarImportReport {
    /// The canonical root directory created from the archive.
    pub root: ObjectKey,
    /// Raw bytes consumed from the tar stream.
    pub archive_bytes: u64,
    /// Logical archive entries accepted.
    pub entries: usize,
    /// Regular-file entries accepted.
    pub files: usize,
    /// Directory entries accepted (implicit directories are not counted).
    pub directories: usize,
    /// Symlink entries accepted.
    pub symlinks: usize,
    /// Hard-link entries resolved to regular files.
    pub hardlinks: usize,
    /// Aggregate logical regular-file bytes.
    pub file_bytes: u64,
    /// Sparse expansion bytes, always zero because sparse archives are rejected.
    pub sparse_expansion_bytes: u64,
}

/// Failure while importing an untrusted tar stream.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TarImportError {
    /// The tar parser rejected malformed or truncated input.
    #[error("invalid tar stream: {0}")]
    Tar(#[source] io::Error),
    /// The input or blob-store I/O path failed.
    #[error("tar import I/O failed: {0}")]
    Io(#[source] io::Error),
    /// The caller's selected limits are internally inconsistent.
    #[error("invalid tar import limits: {0}")]
    InvalidLimits(&'static str),
    /// A tar pathname is absolute, empty, has unsafe components, or is too
    /// long for the selected model.
    #[error("tar entry path is invalid")]
    InvalidPath,
    /// A symlink or hard-link target is absent, unsafe, or invalid.
    #[error("tar link target is invalid")]
    InvalidLink,
    /// Two entries claim the same canonical path.
    #[error("tar archive contains a duplicate path")]
    DuplicatePath,
    /// A non-directory entry conflicts with a descendant path.
    #[error("tar archive contains conflicting paths")]
    ConflictingPath,
    /// A hard link does not ultimately name a regular file.
    #[error("tar hard link does not resolve to a regular file")]
    InvalidHardlink,
    /// GNU PAX sparse metadata is unsupported by the decoder.
    #[error("PAX GNU sparse files are not supported")]
    UnsupportedPaxSparse,
    /// The archive declares an unsupported filesystem object.
    #[error("tar entry type is unsupported: {0:?}")]
    UnsupportedEntry(SpecialKind),
    /// A configured resource limit was exceeded.
    #[error("tar import {field} {actual} exceeds limit {limit}")]
    LimitExceeded {
        /// Bounded field.
        field: &'static str,
        /// Observed value.
        actual: u64,
        /// Configured maximum.
        limit: u64,
    },
    /// Repository staging or publication failed.
    #[error(transparent)]
    Repository(#[from] RepositoryError),
}

impl TarImportError {
    /// Stable category shared with other repository-facing workflows.
    pub fn category(&self) -> RepositoryErrorCategory {
        match self {
            Self::Repository(error) => error.category(),
            Self::Io(_) => RepositoryErrorCategory::Backend,
            Self::Tar(error) => match error.kind() {
                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => {
                    RepositoryErrorCategory::InvalidData
                }
                _ => RepositoryErrorCategory::Backend,
            },
            Self::InvalidLimits(_)
            | Self::InvalidPath
            | Self::InvalidLink
            | Self::DuplicatePath
            | Self::ConflictingPath
            | Self::InvalidHardlink
            | Self::LimitExceeded { .. } => RepositoryErrorCategory::InvalidInput,
            Self::UnsupportedPaxSparse | Self::UnsupportedEntry(_) => {
                RepositoryErrorCategory::Unsupported
            }
        }
    }
}

#[derive(Debug, Clone)]
enum SourceEntry {
    File,
    Symlink(Node),
    Hardlink(PathKey),
    Directory,
}

type PathKey = Vec<PathComponent>;

/// A fully consumed tar body whose owned writer can finish independently of
/// the archive reader. Admission covers the producer and queue as well as the
/// finalizers, rather than giving each stage a separate concurrency allowance.
struct FileUpload {
    path: PathKey,
    writer: Box<dyn BlobWriter>,
    size: u64,
    executable: bool,
    _permit: OwnedSemaphorePermit,
}

/// Enforce the archive byte limit before the tar parser can retain extension
/// data. An extra probe at the boundary distinguishes a clean EOF from input
/// that exceeds the selected limit.
struct LimitedReader<R> {
    inner: R,
    max: u64,
    seen: u64,
    observed: Arc<AtomicU64>,
}

impl<R: AsyncRead + Unpin> AsyncRead for LimitedReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.seen == this.max {
            let mut probe = [0_u8; 1];
            let mut probe = ReadBuf::new(&mut probe);
            return match Pin::new(&mut this.inner).poll_read(cx, &mut probe) {
                Poll::Ready(Ok(())) if probe.filled().is_empty() => Poll::Ready(Ok(())),
                Poll::Ready(Ok(())) => Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "tar archive exceeds configured byte limit",
                ))),
                Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                Poll::Pending => Poll::Pending,
            };
        }

        let remaining = usize::try_from(this.max - this.seen).unwrap_or(usize::MAX);
        let capacity = buf.remaining().min(remaining);
        let mut inner_buf = ReadBuf::new(buf.initialize_unfilled_to(capacity));
        match Pin::new(&mut this.inner).poll_read(cx, &mut inner_buf) {
            Poll::Ready(Ok(())) => {
                let read = inner_buf.filled().len();
                buf.advance(read);
                this.seen += read as u64;
                this.observed.fetch_add(read as u64, Ordering::Relaxed);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<PS, SS> Repository<PS, SS>
where
    PS: BlobStore,
    SS: MetadataStore,
{
    /// Stream a decompressed tar archive into the canonical filesystem graph.
    ///
    /// Accepts regular files, directories, symlinks, and hard links in
    /// POSIX ustar/pax or GNU archives with UTF-8 paths and link targets.
    /// Legacy v7, mixed-format streams, and sparse files are rejected.
    #[tracing::instrument(name = "tar.import", skip_all)]
    pub(crate) async fn import_tar<R>(
        &self,
        reader: R,
        name: RootName,
        limits: TarImportLimits,
    ) -> Result<TarImportReport, TarImportError>
    where
        R: AsyncRead + Unpin + Send,
    {
        self.import_tar_with_retention(reader, name, limits, None)
            .await
    }

    pub(crate) async fn import_tar_with_retention<R>(
        &self,
        reader: R,
        name: RootName,
        limits: TarImportLimits,
        retention: Option<crate::RootRetention>,
    ) -> Result<TarImportReport, TarImportError>
    where
        R: AsyncRead + Unpin + Send,
    {
        validate_limits(limits)?;
        if retention.is_some() && !self.metadata_capabilities().root_retention {
            return Err(
                RepositoryError::Metadata(crate::MetadataError::UnsupportedMetadata).into(),
            );
        }
        let observed = Arc::new(AtomicU64::new(0));
        let mut reader = LimitedReader {
            inner: reader,
            max: limits.max_archive_bytes,
            seen: 0,
            observed: observed.clone(),
        };
        let mut archive = TarArchive::new(&mut reader);
        let mutation = self.mutation_session().await?;
        let batch = self.limits().max_batch_objects;
        if batch == 0 {
            return Err(RepositoryError::LimitExceeded(
                "tar import requires a nonzero mutation batch limit".to_owned(),
            )
            .into());
        }

        let mut pending = Vec::new();
        let mut tree = BTreeMap::<PathKey, SourceEntry>::new();
        let mut directory_paths = BTreeSet::<PathKey>::new();
        directory_paths.insert(Vec::new());
        let mut report = TarImportReport {
            root: ObjectKey::directory(crate::DirectoryId::new(crate::Digest::from([0; 32]))),
            archive_bytes: 0,
            entries: 0,
            files: 0,
            directories: 0,
            symlinks: 0,
            hardlinks: 0,
            file_bytes: 0,
            sparse_expansion_bytes: 0,
        };

        let concurrency = limits.max_in_flight_files.min(limits.max_entries);
        let admission = Arc::new(Semaphore::new(concurrency));
        let (sender, receiver) = mpsc::channel(concurrency);
        let produce = async {
            while let Some(entry) = archive.next_member().await.map_err(decode_error)? {
                increment_limit("entry count", &mut report.entries, limits.max_entries)?;
                let path = canonical_path(entry.metadata().path.as_bytes(), limits.max_path_bytes)?;
                // A dot-only path denotes the archive root. Keep its explicit
                // directory entry in the tree for counting and duplicate checks.
                if path.is_empty() && !matches!(entry, Member::Directory { .. }) {
                    return Err(TarImportError::InvalidPath);
                }
                insert_parent_directories(&mut directory_paths, &path);
                ensure_no_conflict(
                    &tree,
                    &directory_paths,
                    &path,
                    matches!(entry, Member::Directory { .. }),
                )?;

                let source = match entry {
                    Member::File {
                        size,
                        executable,
                        mut payload,
                        ..
                    } => {
                        check_limit("file bytes", size, limits.max_file_bytes)?;
                        add_limit(
                            "total file bytes",
                            &mut report.file_bytes,
                            size,
                            limits.max_total_file_bytes,
                        )?;
                        let permit = admission
                            .clone()
                            .acquire_owned()
                            .await
                            .expect("tar admission stays open");
                        let mut writer = mutation.repository().payloads().open_write().await;
                        let mut copied = 0;
                        let mut buffer = Vec::new();
                        while payload
                            .next_chunk(&mut buffer, 64 * 1024)
                            .await
                            .map_err(decode_error)?
                        {
                            tokio::io::AsyncWriteExt::write_all(&mut writer, &buffer)
                                .await
                                .map_err(TarImportError::Io)?;
                            copied += buffer.len() as u64;
                        }
                        if copied != size {
                            return Err(TarImportError::Tar(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "tar entry size does not match streamed data",
                            )));
                        }
                        sender
                            .send(FileUpload {
                                path: path.clone(),
                                writer,
                                size,
                                executable,
                                _permit: permit,
                            })
                            .await
                            .map_err(|_| {
                                TarImportError::Io(io::Error::new(
                                    io::ErrorKind::BrokenPipe,
                                    "tar file finalizer stopped",
                                ))
                            })?;
                        report.files += 1;
                        SourceEntry::File
                    }
                    Member::Directory { .. } => {
                        directory_paths.insert(path.clone());
                        report.directories += 1;
                        SourceEntry::Directory
                    }
                    Member::SymbolicLink { target, .. } => {
                        let target = target.as_bytes();
                        validate_symlink_target(&path, target)?;
                        report.symlinks += 1;
                        SourceEntry::Symlink(Node::Symlink {
                            target: SymlinkTarget::try_from(Bytes::copy_from_slice(target))
                                .map_err(|_| TarImportError::InvalidLink)?,
                        })
                    }
                    Member::HardLink {
                        target,
                        size,
                        payload,
                        ..
                    } => {
                        if size != 0 {
                            return Err(TarImportError::Tar(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "tar hard link has data",
                            )));
                        }
                        payload.skip().await.map_err(decode_error)?;
                        let target = target.as_bytes();
                        let target = canonical_path(target, limits.max_path_bytes)
                            .map_err(|_| TarImportError::InvalidLink)?;
                        if target.is_empty() {
                            return Err(TarImportError::InvalidLink);
                        }
                        report.hardlinks += 1;
                        SourceEntry::Hardlink(target)
                    }
                    Member::Special { kind, .. } => {
                        return Err(TarImportError::UnsupportedEntry(kind));
                    }
                };

                if tree.insert(path, source).is_some() {
                    return Err(TarImportError::DuplicatePath);
                }
            }
            drop(sender);
            Ok::<_, TarImportError>(())
        };
        let consume = async {
            let mut uploads = ReceiverStream::new(receiver)
                .map(|file: FileUpload| {
                    let mutation = &mutation;
                    async move {
                        let FileUpload {
                            path,
                            mut writer,
                            size,
                            executable,
                            _permit,
                        } = file;
                        let (digest, actual_size) = writer.close().await.map_err(|error| {
                            TarImportError::Repository(RepositoryError::Payload(error))
                        })?;
                        if actual_size != size {
                            return Err(TarImportError::Tar(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "tar entry size does not match streamed data",
                            )));
                        }
                        let object = mutation
                            .stage_existing(ObjectKey::blob(digest), digest)
                            .await?;
                        Ok((
                            path,
                            Node::File {
                                digest,
                                size,
                                executable,
                            },
                            object,
                        ))
                    }
                })
                .buffer_unordered(concurrency);
            let mut files = BTreeMap::new();
            while let Some(result) = uploads.next().await {
                let (path, node, object) = result?;
                files.insert(path, node);
                pending.push(object);
                if pending.len() == batch {
                    mutation
                        .publish_unrooted(std::mem::take(&mut pending))
                        .await?;
                }
            }
            Ok::<_, TarImportError>(files)
        };
        // Co-poll both halves: a writer copying a large body may need memory
        // permits held by an earlier finalizer. Both pipeline halves remain
        // owned by this import future. Scope every raw write to this mutation.
        let (_, files) = mutation
            .write_scope()
            .run(async { tokio::try_join!(produce, consume) })
            .await?;
        // Release the archive borrow, then validate transport trailers and limits.
        drop(archive);
        tokio::io::copy(&mut reader, &mut tokio::io::sink())
            .await
            .map_err(TarImportError::Tar)?;

        let leaves = resolve_links(&tree, files)?;
        let mut directories: BTreeMap<PathKey, Directory> = directory_paths
            .into_iter()
            .map(|path| (path, Directory::new()))
            .collect();
        for (path, node) in leaves {
            add_to_parent(&mut directories, &path, node)?;
        }

        let mut paths: Vec<_> = directories.keys().cloned().collect();
        paths.sort_by(|left, right| right.len().cmp(&left.len()).then_with(|| right.cmp(left)));
        let mut root = None;
        for path in paths {
            let directory = directories.remove(&path).expect("listed directory exists");
            let size = directory.size();
            let digest = directory.digest();
            let object = mutation.stage_directory(&directory).await?;
            let node = Node::Directory { digest, size };
            if path.is_empty() {
                root = Some(ObjectKey::directory(digest));
            } else {
                add_to_parent(&mut directories, &path, node)?;
            }
            pending.push(object);
            if pending.len() == batch {
                mutation
                    .publish_unrooted(std::mem::take(&mut pending))
                    .await?;
            }
        }
        let root = root.expect("the importer always creates a root directory");
        if let Some(retention) = retention {
            mutation
                .publish_with_metadata(
                    pending,
                    Vec::new(),
                    vec![
                        crate::MetadataChange::SetRoot {
                            name: name.clone(),
                            target: root.clone(),
                        },
                        crate::repository::root_policy::policy_change(&name, retention),
                    ],
                )
                .await?;
        } else {
            mutation.publish_rooted(pending, name, root.clone()).await?;
        }
        report.root = root;
        report.archive_bytes = observed.load(Ordering::Relaxed);
        tracing::info!(
            archive_bytes = report.archive_bytes,
            entries = report.entries,
            files = report.files,
            directories = report.directories,
            symlinks = report.symlinks,
            hardlinks = report.hardlinks,
            file_bytes = report.file_bytes,
            sparse_expansion_bytes = report.sparse_expansion_bytes,
            "tar import completed"
        );
        Ok(report)
    }
}

pub(crate) fn decode_error(error: tar_codec::DecodeError) -> TarImportError {
    if matches!(&error, tar_codec::DecodeError::PolicyViolation {
        violation: tar_codec::DecodePolicyViolation::PaxVendorExtension { vendor, name }, ..
    } if vendor == "GNU" && name.starts_with("sparse."))
    {
        return TarImportError::UnsupportedPaxSparse;
    }
    // Keep transport failures distinct from malformed archives.
    let mut cause: &dyn std::error::Error = &error;
    let mut kind = io::ErrorKind::InvalidData;
    loop {
        if let Some(io) = cause.downcast_ref::<io::Error>() {
            kind = io.kind();
            break;
        }
        match cause.source() {
            Some(source) => cause = source,
            None => break,
        }
    }
    TarImportError::Tar(io::Error::new(kind, error))
}

fn validate_limits(limits: TarImportLimits) -> Result<(), TarImportError> {
    if limits.max_in_flight_files == 0 || limits.max_in_flight_files > Semaphore::MAX_PERMITS {
        return Err(TarImportError::InvalidLimits(
            "max_in_flight_files is outside the supported range",
        ));
    }
    if limits.max_entries == 0 {
        return Err(TarImportError::InvalidLimits("max_entries must be nonzero"));
    }
    if limits.max_path_bytes == 0 {
        return Err(TarImportError::InvalidLimits(
            "max_path_bytes must be nonzero",
        ));
    }
    Ok(())
}

fn increment_limit(
    field: &'static str,
    value: &mut usize,
    limit: usize,
) -> Result<(), TarImportError> {
    *value = value.checked_add(1).ok_or(TarImportError::LimitExceeded {
        field,
        actual: u64::MAX,
        limit: limit as u64,
    })?;
    if *value > limit {
        return Err(TarImportError::LimitExceeded {
            field,
            actual: *value as u64,
            limit: limit as u64,
        });
    }
    Ok(())
}

fn check_limit(field: &'static str, actual: u64, limit: u64) -> Result<(), TarImportError> {
    if actual > limit {
        return Err(TarImportError::LimitExceeded {
            field,
            actual,
            limit,
        });
    }
    Ok(())
}

fn add_limit(
    field: &'static str,
    total: &mut u64,
    amount: u64,
    limit: u64,
) -> Result<(), TarImportError> {
    *total = total
        .checked_add(amount)
        .ok_or(TarImportError::LimitExceeded {
            field,
            actual: u64::MAX,
            limit,
        })?;
    check_limit(field, *total, limit)
}

fn canonical_path(path: &[u8], max_bytes: usize) -> Result<PathKey, TarImportError> {
    if path.is_empty() || path.starts_with(b"/") || path.len() > max_bytes {
        return Err(TarImportError::InvalidPath);
    }
    let path = path.strip_suffix(b"/").unwrap_or(path);
    if path.is_empty() {
        return Err(TarImportError::InvalidPath);
    }
    path.split(|byte| *byte == b'/')
        .filter(|component| *component != b".")
        .map(|component| {
            PathComponent::try_from(Bytes::copy_from_slice(component))
                .map_err(|_| TarImportError::InvalidPath)
        })
        .collect()
}

fn validate_symlink_target(path: &[PathComponent], target: &[u8]) -> Result<(), TarImportError> {
    if target.is_empty() || target.starts_with(b"/") {
        return Err(TarImportError::InvalidLink);
    }
    let mut depth = path
        .len()
        .checked_sub(1)
        .ok_or(TarImportError::InvalidLink)?;
    for component in target.split(|byte| *byte == b'/') {
        match component {
            b"" | b"." => {}
            b".." => {
                depth = depth.checked_sub(1).ok_or(TarImportError::InvalidLink)?;
            }
            _ => depth = depth.checked_add(1).ok_or(TarImportError::InvalidLink)?,
        }
    }
    Ok(())
}

fn insert_parent_directories(directories: &mut BTreeSet<PathKey>, path: &[PathComponent]) {
    for depth in 0..path.len() {
        directories.insert(path[..depth].to_vec());
    }
}

fn ensure_no_conflict(
    tree: &BTreeMap<PathKey, SourceEntry>,
    directories: &BTreeSet<PathKey>,
    path: &[PathComponent],
    directory: bool,
) -> Result<(), TarImportError> {
    if tree.contains_key(path) {
        return Err(TarImportError::DuplicatePath);
    }
    for depth in 1..path.len() {
        if tree
            .get(&path[..depth])
            .is_some_and(|entry| !matches!(entry, SourceEntry::Directory))
        {
            return Err(TarImportError::ConflictingPath);
        }
    }
    // Every earlier entry registered its ancestors, even implicit directories.
    if !directory && directories.contains(path) {
        return Err(TarImportError::ConflictingPath);
    }
    Ok(())
}

fn resolve_links(
    tree: &BTreeMap<PathKey, SourceEntry>,
    mut leaves: BTreeMap<PathKey, Node>,
) -> Result<BTreeMap<PathKey, Node>, TarImportError> {
    for (path, entry) in tree {
        match entry {
            SourceEntry::Symlink(node) => {
                leaves.insert(path.clone(), node.clone());
            }
            SourceEntry::Hardlink(_) => {
                // Follow forward references iteratively. Cache the whole chain so
                // each hardlink is expanded once, regardless of archive order.
                let mut current = path;
                let mut chain = BTreeSet::new();
                let file = loop {
                    if let Some(node @ Node::File { .. }) = leaves.get(current) {
                        break node.clone();
                    }
                    let Some(SourceEntry::Hardlink(target)) = tree.get(current) else {
                        return Err(TarImportError::InvalidHardlink);
                    };
                    if !chain.insert(current) {
                        return Err(TarImportError::InvalidHardlink);
                    }
                    current = target;
                };
                for link in chain {
                    leaves.insert(link.clone(), file.clone());
                }
            }
            SourceEntry::File | SourceEntry::Directory => {}
        }
    }
    Ok(leaves)
}

fn add_to_parent(
    directories: &mut BTreeMap<PathKey, Directory>,
    path: &[PathComponent],
    node: Node,
) -> Result<(), TarImportError> {
    let (name, parent) = path.split_last().ok_or(TarImportError::ConflictingPath)?;
    let directory = directories
        .get_mut(parent)
        .ok_or(TarImportError::ConflictingPath)?;
    directory
        .add(name.clone(), node)
        .map_err(|_| TarImportError::ConflictingPath)
}

#[cfg(test)]
mod pipeline_tests;

#[cfg(test)]
mod tests;
