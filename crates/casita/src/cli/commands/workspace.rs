//! Portable attachment of one working tree to the user's global repository.

use std::io::Write;
use std::path::{Path, PathBuf};

use casita::experimental::RootName;
use casita::import::FilesystemImport;

use super::{Error, run::RunConfig};

#[cfg(unix)]
use crate::directory_sync::DirectorySync as MarkerDir;
#[cfg(not(unix))]
type MarkerDir = PathBuf;

#[cfg(unix)]
const STAGING_PREFIX: &str = ".casita-tmp-";
const MARKER: &str = ".casita";
const HEADER: &str = "casita-workspace-v1";

/// A project-local identity whose objects and roots live in the global store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Workspace {
    root: PathBuf,
    id: String,
    pub(super) run: RunConfig,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkerConfig {
    workspace: String,
    #[serde(default)]
    run: RunConfig,
}

impl Workspace {
    fn read(root: PathBuf) -> Result<Self, Error> {
        let contents = std::fs::read_to_string(root.join(MARKER))?;
        Self::parse(root, &contents)
    }

    fn parse(root: PathBuf, contents: &str) -> Result<Self, Error> {
        let marker = root.join(MARKER);
        let Some((header, body)) = contents.split_once('\n') else {
            return Err(invalid_marker(&marker, "unknown format"));
        };
        if header.trim_end_matches('\r') != HEADER {
            return Err(invalid_marker(&marker, "unknown format"));
        }
        let config: MarkerConfig =
            toml::from_str(body).map_err(|error| invalid_marker(&marker, &error.to_string()))?;
        if !is_uuid(&config.workspace) {
            return Err(invalid_marker(&marker, "missing or invalid workspace UUID"));
        }
        config.run.validate()?;
        Ok(Self {
            root,
            id: config.workspace,
            run: config.run,
        })
    }

    /// Directory carrying this portable workspace attachment.
    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    /// Stable UUID stored in the marker.
    pub(super) fn id(&self) -> &str {
        &self.id
    }

    /// Translate a user-visible root name into this workspace's global scope.
    pub(super) fn root_name(&self, name: &str) -> Result<RootName, Error> {
        Ok(RootName::try_from(format!(
            "workspaces/{}/{name}",
            self.id
        ))?)
    }

    /// Global prefix containing every root owned by this workspace.
    pub(super) fn root_prefix(&self) -> Result<RootName, Error> {
        Ok(RootName::try_from(format!("workspaces/{}", self.id))?)
    }

    /// Translate an optional user prefix, with an empty prefix selecting all
    /// roots in this workspace.
    pub(super) fn scoped_prefix(&self, prefix: &str) -> Result<RootName, Error> {
        if prefix.is_empty() {
            self.root_prefix()
        } else {
            self.root_name(prefix)
        }
    }

    /// Return the user-visible part of a root known to be inside this workspace.
    pub(super) fn display_name<'a>(&self, name: &'a RootName) -> Option<&'a str> {
        let prefix = format!("workspaces/{}/", self.id);
        name.as_str().strip_prefix(&prefix)
    }

    /// Make a workspace marker in `root`, or return the existing marker there.
    pub(super) fn create_at(root: impl AsRef<Path>) -> Result<Self, Error> {
        #[cfg(unix)]
        let directory = MarkerDir::open(root.as_ref())?;
        let root = std::fs::canonicalize(root)?;
        #[cfg(not(unix))]
        let directory = root.clone();
        Self::create_in(directory, root)
    }

    fn create_in(directory: MarkerDir, root: PathBuf) -> Result<Self, Error> {
        let workspace = Self::open_or_create(&directory, root)?;

        // Another process may already be using this UUID. Never unlink the
        // published marker. Sync on reuse too, so a retry can finish the job.
        #[cfg(unix)]
        directory.sync().map_err(|error| {
            std::io::Error::new(
                error.kind(),
                format!("workspace marker is in place but directory sync failed: {error}"),
            )
        })?;
        Ok(workspace)
    }

    fn open_or_create(directory: &MarkerDir, root: PathBuf) -> Result<Self, Error> {
        match read_marker(directory) {
            Ok(contents) => return Self::parse(root, &contents),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }

        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes)?;
        // A conventional UUID makes the marker convenient to inspect and copy
        // into bug reports, while the random bytes remain the identity source.
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let hex = data_encoding::HEXLOWER.encode(&bytes);
        let id = format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        );
        let contents = format!("{HEADER}\nworkspace = \"{id}\"\n");

        match publish_marker(directory, &id, contents.as_bytes()) {
            Ok(()) => Ok(Self {
                root,
                id,
                run: RunConfig::default(),
            }),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                Self::parse(root, &read_marker(directory)?)
            }
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(unix)]
fn read_marker(directory: &MarkerDir) -> std::io::Result<String> {
    use rustix::fs::{Mode, OFlags, openat};

    let fd = openat(
        directory,
        MARKER,
        OFlags::RDONLY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    std::io::read_to_string(std::fs::File::from(fd))
}

#[cfg(unix)]
fn is_staging_file(name: &std::ffi::OsStr, regular: bool) -> bool {
    regular
        && name
            .to_str()
            .and_then(|name| name.strip_prefix(STAGING_PREFIX))
            .is_some_and(|id| {
                is_uuid(id)
                    && id.as_bytes()[14] == b'4'
                    && matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
                    && !id.bytes().any(|b| b.is_ascii_uppercase())
            })
}

/// Only a discovered workspace owns its marker, which may itself be a symlink.
pub(super) fn exclude_control_files(
    input: FilesystemImport,
    workspace: Option<&Workspace>,
    path: &Path,
) -> FilesystemImport {
    let Ok(path) = std::fs::canonicalize(path) else {
        return input;
    };
    if workspace.is_some_and(|workspace| path == workspace.root()) {
        #[cfg(unix)]
        return input.exclude_root_entries(|name, regular| {
            name == MARKER || is_staging_file(name, regular)
        });
        #[cfg(not(unix))]
        return input.exclude(MARKER);
    }

    // A first init in the current directory can overlap the walk or leave a
    // staging file behind, even when discovery found an enclosing workspace.
    // It only creates regular files, so preserve dangling .casita symlinks.
    #[cfg(unix)]
    if std::env::current_dir().is_ok_and(|cwd| path == cwd) {
        return input.exclude_root_entries(|name, regular| {
            (regular && name == MARKER) || is_staging_file(name, regular)
        });
    }
    input
}

#[cfg(unix)]
fn publish_marker(directory: &MarkerDir, id: &str, contents: &[u8]) -> std::io::Result<()> {
    use rustix::fs::{AtFlags, Mode, OFlags, openat, unlinkat};

    // Every operation uses the same open directory, even if its path moves.
    // The UUID makes the temporary name unique to this attempt.
    let staged = format!("{STAGING_PREFIX}{id}");
    let fd = openat(
        directory,
        staged.as_str(),
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
        Mode::from_raw_mode(0o666),
    )?;
    let mut file = std::fs::File::from(fd);
    let result = (|| {
        file.write_all(contents)?;
        file.sync_all()?;
        // Never replace a concurrent winner. A successful rename consumes
        // the staging name. Other Unix filesystems can publish by hard link.
        #[cfg(any(
            target_os = "linux",
            target_os = "android",
            target_vendor = "apple",
            target_os = "redox"
        ))]
        match rustix::fs::renameat_with(
            directory,
            staged.as_str(),
            directory,
            MARKER,
            rustix::fs::RenameFlags::NOREPLACE,
        ) {
            Ok(()) => return Ok(true),
            Err(
                rustix::io::Errno::NOSYS | rustix::io::Errno::INVAL | rustix::io::Errno::OPNOTSUPP,
            ) => {}
            Err(error) => return Err(std::io::Error::from(error)),
        }
        rustix::fs::linkat(
            directory,
            staged.as_str(),
            directory,
            MARKER,
            AtFlags::empty(),
        )?;
        Ok(false)
    })();
    if !matches!(result, Ok(true)) {
        let _ = unlinkat(directory, staged.as_str(), AtFlags::empty());
    }
    result.map(|_| ())
}

#[cfg(not(unix))]
fn read_marker(directory: &MarkerDir) -> std::io::Result<String> {
    std::fs::read_to_string(directory.join(MARKER))
}

#[cfg(not(unix))]
fn publish_marker(directory: &MarkerDir, _id: &str, contents: &[u8]) -> std::io::Result<()> {
    let marker = directory.join(MARKER);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)?;
    if let Err(error) = file.write_all(contents).and_then(|()| file.sync_all()) {
        let _ = std::fs::remove_file(marker);
        return Err(error);
    }
    Ok(())
}

/// Find the closest enclosing workspace marker, starting at `directory`.
pub(super) fn discover_from(directory: impl AsRef<Path>) -> Result<Option<Workspace>, Error> {
    let mut current = std::fs::canonicalize(directory)?;
    loop {
        let marker = current.join(MARKER);
        if marker.exists() {
            return Workspace::read(current).map(Some);
        }
        if !current.pop() {
            return Ok(None);
        }
    }
}

/// Find the workspace enclosing the command's current directory.
pub(super) fn discover() -> Result<Option<Workspace>, Error> {
    discover_from(std::env::current_dir()?)
}

fn invalid_marker(path: &Path, reason: &str) -> Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!(
            "invalid Casita workspace marker {}: {reason}",
            path.display()
        ),
    )
    .into()
}

fn is_uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_is_discovered_from_a_descendant_and_scopes_roots() {
        let temporary = tempfile::tempdir().unwrap();
        let project = temporary.path().join("project");
        let nested = project.join("src/nested");
        std::fs::create_dir_all(&nested).unwrap();
        let created = Workspace::create_at(&project).unwrap();
        let found = discover_from(&nested).unwrap().unwrap();

        assert_eq!(created, found);
        assert_eq!(
            found.root_name("main").unwrap().as_str(),
            format!("workspaces/{}/main", found.id())
        );
        assert_eq!(
            found.display_name(&found.root_name("main").unwrap()),
            Some("main")
        );
    }

    #[test]
    fn creation_reuses_an_existing_workspace_identity() {
        let temporary = tempfile::tempdir().unwrap();
        let first = Workspace::create_at(temporary.path()).unwrap();
        let second = Workspace::create_at(temporary.path()).unwrap();
        assert_eq!(first, second);
    }

    #[cfg(unix)]
    #[test]
    fn init_follows_the_open_directory_when_its_path_is_replaced() {
        let temporary = tempfile::tempdir().unwrap();
        let original = temporary.path().join("work");
        let moved = temporary.path().join("moved");
        std::fs::create_dir(&original).unwrap();
        let directory = MarkerDir::open(&original).unwrap();
        let reuse = MarkerDir::open(&original).unwrap();
        std::fs::rename(&original, &moved).unwrap();
        std::fs::create_dir(&original).unwrap();

        // The old path is deliberately stale. Neither publication nor reuse
        // should resolve it again after opening the directory.
        let created = Workspace::create_in(directory, original.clone()).unwrap();
        assert_eq!(Workspace::read(moved).unwrap().id(), created.id());
        assert_eq!(
            Workspace::create_in(reuse, original.clone()).unwrap(),
            created
        );
        assert!(std::fs::read_dir(original).unwrap().next().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn losing_publisher_discards_its_staged_marker_without_replacing_the_winner() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path();
        let winner = Workspace::create_at(root).unwrap();
        let directory = MarkerDir::open(root).unwrap();
        let error = publish_marker(&directory, winner.id(), b"losing marker").unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(Workspace::read(winner.root.clone()).unwrap(), winner);
        assert_eq!(std::fs::read_dir(root).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn directory_sync_failure_preserves_the_marker_and_retry_syncs_again() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap();
        let init_with_sync_failure = || {
            crate::directory_sync::fail_next_sync(&root);
            let error = Workspace::create_at(&root).unwrap_err();
            assert!(error.to_string().contains("directory sync failed"));
            Workspace::read(root.clone()).unwrap()
        };

        let created = init_with_sync_failure();
        assert_eq!(init_with_sync_failure(), created);
        assert_eq!(Workspace::create_at(&root).unwrap(), created);
    }

    #[cfg(unix)]
    #[test]
    fn failed_creator_keeps_the_identity_returned_by_a_concurrent_init() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap();
        let other_root = root.clone();
        let (sender, receiver) = std::sync::mpsc::channel();
        crate::directory_sync::fail_next_sync_after(&root, move || {
            // Complete another init while the creator's sync is outstanding.
            let other = std::thread::spawn(move || Workspace::create_at(other_root).unwrap());
            sender.send(other.join().unwrap()).unwrap();
        });

        let error = Workspace::create_at(&root).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("injected directory sync failure")
        );
        let observed = receiver.try_recv().unwrap();
        assert_eq!(Workspace::read(root.clone()).unwrap(), observed);
        assert_eq!(Workspace::create_at(&root).unwrap(), observed);
    }

    #[test]
    fn malformed_marker_is_rejected() {
        let temporary = tempfile::tempdir().unwrap();
        std::fs::write(temporary.path().join(MARKER), "not casita\n").unwrap();
        assert!(discover_from(temporary.path()).is_err());
    }
}
