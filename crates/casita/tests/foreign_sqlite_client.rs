#![cfg(all(feature = "experimental", feature = "native", unix))]

//! A live repository survives an ordinary SQLite client.
//!
//! A stock SQLite connection does not see Turso's multi-process coordination.
//! Left alone, it builds its own WAL index from the frames it finds, and when
//! its last connection closes it checkpoints the frames it knew into the
//! database file and unlinks the WAL. A live casita process keeps writing to
//! the unlinked file, the next process to open the repository starts from the
//! checkpointed database file, and payload deletions justified by the lost
//! commits leave the surviving state referencing payloads that no longer
//! exist. Writing, checkpointing or changing the journal mode damage the WAL
//! the same way.
//!
//! Each test checks the outcome the way that surfaced: a separate process opens
//! the repository and reads the published root's payload, after enough
//! mutations for online catalog collection to reclaim what later commits
//! superseded. Clients run in their own processes, like a database browser.

use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use casita::experimental::{
    MetadataError, MetadataStore as _, Repository, RepositoryError, RepositoryErrorCategory,
    RetryDisposition, RootName,
};
use tokio::io::AsyncReadExt as _;

const READER_TEST: &str = "child_reads_the_durable_root";
const REPOSITORY_ENV: &str = "CASITA_FOREIGN_SQLITE_REPOSITORY";
const CLIENT_TEST: &str = "child_sqlite_client";
const CLIENT_DATABASE_ENV: &str = "CASITA_FOREIGN_SQLITE_DATABASE";
const CLIENT_ACTION_ENV: &str = "CASITA_FOREIGN_SQLITE_ACTION";
const CLIENT_HOLD_ENV: &str = "CASITA_FOREIGN_SQLITE_HOLD";

const FIRST: &[u8] = b"published before a SQLite client opened the database";
const SECOND: &[u8] = b"published after a SQLite client opened the database";

/// Mutations between online catalog collections (`METADATA_RECLAIM_INTERVAL`).
const METADATA_RECLAIM_INTERVAL: usize = 16;

type LocalRepository =
    Repository<casita::experimental::ChunkedBlobStore, casita::experimental::TursoMetadataStore>;

fn root() -> RootName {
    RootName::try_from("foreign-sqlite/root").unwrap()
}

async fn publish(
    repository: &LocalRepository,
    bytes: &[u8],
) -> Result<(), Box<casita::experimental::RepositoryError>> {
    let mutation = repository.mutation_session().await?;
    let staged = mutation.stage_blob(bytes).await?;
    let key = staged.record().key().clone();
    mutation.publish_rooted(vec![staged], root(), key).await?;
    Ok(())
}

/// Run enough mutations for the online catalog collector to reclaim what the
/// latest commit superseded, as a busy server does.
async fn mutate_until_reclaimed(repository: &LocalRepository) {
    for _ in 0..=METADATA_RECLAIM_INTERVAL {
        drop(repository.mutation_session().await.unwrap());
    }
}

async fn close(repository: LocalRepository) {
    drop(repository);
    casita::experimental::flush_repository_leases()
        .await
        .unwrap();
}

fn wal(directory: &Path) -> PathBuf {
    directory.join("casita.sqlite-wal")
}

fn inode(path: &Path) -> Option<u64> {
    std::fs::metadata(path).ok().map(|metadata| metadata.ino())
}

/// What a newly started process sees as the root's payload.
fn read_in_new_process(repository: &Path) -> Result<Vec<u8>, String> {
    let output = Command::new(std::env::current_exe().unwrap())
        .args([READER_TEST, "--exact", "--nocapture", "--test-threads=1"])
        .env(REPOSITORY_ENV, repository)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    match stdout
        .lines()
        .find_map(|line| line.strip_prefix("payload="))
    {
        Some(hex) if output.status.success() => Ok((0..hex.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).unwrap())
            .collect()),
        _ => Err(String::from_utf8_lossy(&output.stderr).into_owned()),
    }
}

/// The reader half: open the repository afresh and read the root's payload.
/// Without the environment variable this is an ordinary no-op test.
#[test]
fn child_reads_the_durable_root() {
    let Ok(path) = std::env::var(REPOSITORY_ENV) else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let repository = Repository::local(&path).await.unwrap();
        let snapshot = repository.metadata().snapshot().await.unwrap();
        let key = snapshot
            .root(&root())
            .await
            .unwrap()
            .expect("a durable root");
        drop(snapshot);
        let hold = repository.retention_hold().await.unwrap();
        let (_, mut reader) = hold.open_payload(&key).await.unwrap().unwrap();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        // Single-threaded libtest writes the test name without a newline.
        println!("\npayload={hex}");
        drop(reader);
        drop(hold);
        close(repository).await;
    });
}

/// What a stock SQLite client does to the database.
#[derive(Clone, Copy, Debug)]
enum Action {
    /// Read the committed state, as a database browser does on opening.
    Read,
    /// Read through a read-only connection.
    ReadOnly,
    /// Change a table.
    Write,
    /// Checkpoint the WAL and truncate it.
    Checkpoint,
    /// Read in exclusive locking mode, which keeps the WAL index in memory.
    ExclusiveRead,
    /// Leave WAL mode.
    LeaveWal,
}

impl Action {
    fn name(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::ReadOnly => "read-only",
            Self::Write => "write",
            Self::Checkpoint => "checkpoint",
            Self::ExclusiveRead => "exclusive-read",
            Self::LeaveWal => "leave-wal",
        }
    }

    fn parse(name: &str) -> Self {
        [
            Self::Read,
            Self::ReadOnly,
            Self::Write,
            Self::Checkpoint,
            Self::ExclusiveRead,
            Self::LeaveWal,
        ]
        .into_iter()
        .find(|action| action.name() == name)
        .unwrap()
    }

    fn run(self, database: &Path) -> rusqlite::Result<rusqlite::Connection> {
        use rusqlite::OpenFlags;

        let flags = match self {
            Self::ReadOnly => OpenFlags::SQLITE_OPEN_READ_ONLY,
            _ => OpenFlags::default(),
        };
        let connection = rusqlite::Connection::open_with_flags(database, flags)?;
        connection.busy_timeout(std::time::Duration::ZERO)?;
        let generation = |connection: &rusqlite::Connection| {
            connection.query_row("SELECT generation FROM repository_state", [], |row| {
                row.get::<_, i64>(0)
            })
        };
        match self {
            Self::Read | Self::ReadOnly => {
                generation(&connection)?;
            }
            Self::Write => connection.execute_batch(
                "CREATE TABLE IF NOT EXISTS foreign_client (value); \
                 INSERT INTO foreign_client VALUES (1);",
            )?,
            Self::Checkpoint => {
                connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?
            }
            Self::ExclusiveRead => {
                connection.query_row("PRAGMA locking_mode = EXCLUSIVE", [], |_| Ok(()))?;
                generation(&connection)?;
            }
            Self::LeaveWal => {
                connection.query_row("PRAGMA journal_mode = DELETE", [], |_| Ok(()))?
            }
        }
        Ok(connection)
    }
}

/// The client half: a stock SQLite connection in its own process. It acts,
/// reports, optionally waits to be released, and closes.
#[test]
fn child_sqlite_client() {
    let Ok(database) = std::env::var(CLIENT_DATABASE_ENV) else {
        return;
    };
    let database = PathBuf::from(database);
    let action = Action::parse(&std::env::var(CLIENT_ACTION_ENV).unwrap());
    let connection = action.run(&database);
    println!(
        "\nclient={}",
        match &connection {
            Ok(_) => "ok".to_owned(),
            Err(error) => format!("error:{error}"),
        }
    );
    if let Ok(release) = std::env::var(CLIENT_HOLD_ENV) {
        let release = PathBuf::from(release);
        std::fs::write(release.with_extension("ready"), b"").unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while !release.exists() {
            assert!(std::time::Instant::now() < deadline, "never released");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }
    drop(connection);
}

fn client_command(database: &Path, action: Action) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([CLIENT_TEST, "--exact", "--nocapture", "--test-threads=1"])
        .env(CLIENT_DATABASE_ENV, database)
        .env(CLIENT_ACTION_ENV, action.name());
    command
}

fn client_outcome(stdout: &[u8]) -> Result<(), String> {
    let stdout = String::from_utf8_lossy(stdout);
    match stdout.lines().find_map(|line| line.strip_prefix("client=")) {
        Some("ok") => Ok(()),
        Some(error) => Err(error.to_owned()),
        None => panic!("the SQLite client did not run: {stdout}"),
    }
}

/// Run a client to completion, closing it.
fn run_client(database: &Path, action: Action) -> Result<(), String> {
    let output = client_command(database, action).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    client_outcome(&output.stdout)
}

/// A client that stays open until released.
struct HeldClient {
    child: Option<std::process::Child>,
    release: PathBuf,
}

impl HeldClient {
    fn start(database: &Path, action: Action) -> Self {
        let release = database.with_file_name("client-release");
        let child = client_command(database, action)
            .env(CLIENT_HOLD_ENV, &release)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut client = Self {
            child: Some(child),
            release,
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while !client.release.with_extension("ready").exists() {
            if let Some(status) = client.child.as_mut().unwrap().try_wait().unwrap() {
                panic!("the SQLite client exited before signalling readiness with {status}");
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the SQLite client did not start"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        client
    }

    /// Let the client close, and return what its action reported.
    fn close(mut self) -> Result<(), String> {
        std::fs::write(&self.release, b"").unwrap();
        let output = self.child.take().unwrap().wait_with_output().unwrap();
        assert!(output.status.success(), "{output:?}");
        client_outcome(&output.stdout)
    }
}

impl Drop for HeldClient {
    fn drop(&mut self) {
        // A failed test can unwind even while waiting for readiness.
        if let Some(child) = &mut self.child {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// A client that runs while casita has the repository open fails without
/// touching the WAL, and casita's commits stay durable.
async fn client_cannot_damage_a_live_repository(action: Action) {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("casita.sqlite");
    let repository = Repository::local(directory.path()).await.unwrap();
    publish(&repository, FIRST).await.unwrap();
    let log = inode(&wal(directory.path()));

    let client = run_client(&database, action);
    publish(&repository, SECOND).await.unwrap();
    mutate_until_reclaimed(&repository).await;

    assert_eq!(
        read_in_new_process(directory.path()),
        Ok(SECOND.to_vec()),
        "after a SQLite client ({action:?}) ran: {client:?}"
    );
    assert_eq!(
        inode(&wal(directory.path())),
        log,
        "a SQLite client ({action:?}) removed or replaced the live WAL"
    );
    assert!(
        client.is_err(),
        "a SQLite client ({action:?}) opened a live repository"
    );
    close(repository).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reading_client_cannot_remove_the_live_wal() {
    client_cannot_damage_a_live_repository(Action::Read).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_only_client_cannot_open_a_live_repository() {
    client_cannot_damage_a_live_repository(Action::ReadOnly).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writing_client_cannot_damage_the_live_wal() {
    client_cannot_damage_a_live_repository(Action::Write).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpointing_client_cannot_truncate_the_live_wal() {
    client_cannot_damage_a_live_repository(Action::Checkpoint).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exclusive_mode_client_cannot_remove_the_live_wal() {
    client_cannot_damage_a_live_repository(Action::ExclusiveRead).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_cannot_take_a_live_repository_out_of_wal_mode() {
    client_cannot_damage_a_live_repository(Action::LeaveWal).await;
}

/// A repository with FIRST published and no process left holding it open.
async fn closed_repository() -> tempfile::TempDir {
    let directory = tempfile::tempdir().unwrap();
    let repository = Repository::local(directory.path()).await.unwrap();
    publish(&repository, FIRST).await.unwrap();
    close(repository).await;
    directory
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_preexisting_client_blocks_open_until_it_closes() {
    for action in [Action::Read, Action::ReadOnly, Action::ExclusiveRead] {
        let directory = closed_repository().await;
        let path = directory.path();
        let database = path.join("casita.sqlite");
        let client = HeldClient::start(&database, action);
        let log = inode(&wal(path));
        let attempt = Repository::local(path).await;
        let after_open = inode(&wal(path));
        client.close().unwrap();
        assert_foreign_lock(attempt, &database);
        assert_eq!(
            after_open, log,
            "opening changed the WAL with {action:?} attached"
        );
        assert_eq!(read_in_new_process(path), Ok(FIRST.to_vec()));

        let repository = Repository::local(path).await.unwrap();
        publish(&repository, SECOND).await.unwrap();
        mutate_until_reclaimed(&repository).await;
        close(repository).await;
        assert_eq!(read_in_new_process(path), Ok(SECOND.to_vec()));
    }
}

fn assert_foreign_lock(attempt: Result<LocalRepository, RepositoryError>, database: &Path) {
    let error = match attempt {
        Ok(_) => panic!("opened while a SQLite client was attached"),
        Err(error) => error,
    };
    assert!(
        matches!(&error, RepositoryError::Metadata(MetadataError::ForeignSqliteLock { path }) if path == database),
        "{error:?}"
    );
    assert_eq!(error.category(), RepositoryErrorCategory::Busy);
    assert_eq!(error.retry_disposition(), RetryDisposition::Retry);
}

/// Reverse the shutdown order. Even process teardown must not give an older
/// reader the chance to delete a WAL containing newer acknowledged commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_outliving_the_publisher_cannot_roll_back_the_repository() {
    const CHILD: &str = "CASITA_PREATTACHED_READER_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = PathBuf::from(path);
        let attempt = Repository::local(&path).await;
        if let Ok(repository) = &attempt {
            publish(repository, SECOND).await.unwrap();
            mutate_until_reclaimed(repository).await;
        }
        assert_foreign_lock(attempt, &path.join("casita.sqlite"));
        println!("publisher=busy");
        return;
    }
    let directory = closed_repository().await;
    let path = directory.path();
    let client = HeldClient::start(&path.join("casita.sqlite"), Action::Read);
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "a_reader_outliving_the_publisher_cannot_roll_back_the_repository",
            "--exact",
            "--nocapture",
        ])
        .env(CHILD, path)
        .output()
        .unwrap();
    client.close().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("publisher=busy"));
    assert_eq!(read_in_new_process(path), Ok(FIRST.to_vec()));
}

fn replace_wal(directory: &Path) {
    let copy = directory.join("wal-copy");
    std::fs::copy(wal(directory), &copy).unwrap();
    std::fs::rename(copy, wal(directory)).unwrap();
}

/// The locks cannot stop every removal: a copy put in the WAL's place, as a
/// file tool or restore might, leaves this process writing to a file no new
/// process reads. Nothing committed there may be acknowledged, nothing may be
/// deleted on its strength, and the process must not go on serving it: the
/// user has to restart it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_deletions_and_reads_stop_once_the_wal_is_replaced() {
    let directory = tempfile::tempdir().unwrap();
    let repository = Repository::local(directory.path()).await.unwrap();
    publish(&repository, FIRST).await.unwrap();
    let retained = repository.metadata().snapshot().await.unwrap();
    let published = retained.root(&root()).await.unwrap();
    assert!(published.is_some());
    replace_wal(directory.path());

    let second = publish(&repository, SECOND).await;
    let error = second.expect_err("a commit to a replaced WAL was acknowledged");
    assert_replaced(&error, directory.path());
    match repository.metadata().snapshot().await {
        Ok(_) => panic!("read the state of a replaced WAL"),
        Err(error) => assert_replaced(&RepositoryError::Metadata(error), directory.path()),
    }
    // Nor through a snapshot taken before the replacement was found.
    match retained.root(&root()).await {
        Ok(_) => panic!("a retained snapshot read the state of a replaced WAL"),
        Err(error) => assert_replaced(&RepositoryError::Metadata(error), directory.path()),
    }
    assert_eq!(read_in_new_process(directory.path()), Ok(FIRST.to_vec()));
    close(repository).await;
}

/// The first operation to notice the replacement can be another open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reopening_cannot_adopt_a_replaced_wal_for_a_live_engine() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let first = Repository::local(path).await.unwrap();
    publish(&first, FIRST).await.unwrap();
    let retained = first.metadata().snapshot().await.unwrap();
    replace_wal(path);

    let error = match Repository::local(path).await {
        Ok(_) => panic!("a new handle adopted the replacement WAL"),
        Err(error) => error,
    };
    assert_replaced(&error, path);
    assert_replaced(&retained.root(&root()).await.unwrap_err().into(), path);
    assert_replaced(&publish(&first, SECOND).await.unwrap_err(), path);
    drop(retained);
    close(first).await;
    assert_eq!(read_in_new_process(path), Ok(FIRST.to_vec()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacement_invalidates_sibling_snapshots_writes_and_reopens() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let first = Repository::local(path).await.unwrap();
    publish(&first, FIRST).await.unwrap();
    let sibling = Repository::local(path).await.unwrap();
    sibling.metadata().pin_store().await.unwrap();
    let retained = sibling.metadata().snapshot().await.unwrap();
    let original = path.join("original-wal");
    std::fs::hard_link(wal(path), &original).unwrap();
    replace_wal(path);
    assert_replaced(&publish(&first, SECOND).await.unwrap_err(), path);
    close(first).await;

    // Even restoring the original inode cannot clear the recorded failure.
    std::fs::rename(original, wal(path)).unwrap();
    let Err(error) = sibling.metadata().pin_store().await else {
        panic!("returned cached pins for an invalidated engine");
    };
    assert_replaced(&error.into(), path);
    assert_replaced(&retained.root(&root()).await.unwrap_err().into(), path);
    assert_replaced(&publish(&sibling, SECOND).await.unwrap_err(), path);
    match Repository::local(path).await {
        Ok(_) => panic!("reopened an invalidated engine"),
        Err(error) => assert_replaced(&error, path),
    }
    drop(retained);
    close(sibling).await;
    assert_eq!(read_in_new_process(path), Ok(FIRST.to_vec()));
}

fn assert_replaced(error: &RepositoryError, directory: &Path) {
    assert_replaced_at(error, &wal(directory));
}

fn assert_replaced_at(error: &RepositoryError, expected: &Path) {
    assert!(
        matches!(error, RepositoryError::Metadata(MetadataError::DatabaseReplaced { path }) if path == expected),
        "{error:?}"
    );
    assert_eq!(
        error.category(),
        RepositoryErrorCategory::RestartRequired,
        "{error}"
    );
    assert_eq!(error.retry_disposition(), RetryDisposition::Never);
}

#[tokio::test]
async fn removed_database_takes_precedence_over_first_pin_lookup() {
    use casita::experimental::{MemoryBlobStore, TursoMetadataStore};

    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("casita.sqlite");
    let state = TursoMetadataStore::open(&database).await.unwrap();
    // The standard local profile can initialize the pins during startup.
    let repo = Repository::new(MemoryBlobStore::new(), state);
    std::fs::remove_file(&database).unwrap();
    let error = repo.metadata().compact_transient_state().await.unwrap_err();
    assert_replaced_at(&error.into(), &database);

    let Err(error) = repo.retention_hold().await else {
        panic!("acquired a hold after database removal");
    };
    assert_replaced_at(&error, &database);
    let Err(error) = repo.metadata().pin_store().await else {
        panic!("opened pins after database removal");
    };
    assert_replaced_at(&error.into(), &database);
    assert!(!directory.path().join("casita.sqlite.online-pins").exists());
}

/// Exercise the real object-store wrapper around a refused loose deletion.
#[tokio::test]
async fn a_refused_loose_blob_deletion_reports_the_metadata_error() {
    use casita::experimental::{BlobGc as _, ChunkedBlobStore, TursoMetadataStore};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let blobs = path.join("blobs");
    std::fs::create_dir(&blobs).unwrap();
    let repository = Repository::new(
        ChunkedBlobStore::local(blobs).unwrap(),
        TursoMetadataStore::open(path.join("casita.sqlite"))
            .await
            .unwrap(),
    );
    let mutation = repository.mutation_session().await.unwrap();
    let object = mutation.stage_blob(FIRST).await.unwrap();
    let payload = object.record().payload();
    std::fs::remove_file(wal(path)).unwrap();

    let error = RepositoryError::from(
        repository
            .payloads()
            .delete_blob(&payload)
            .await
            .unwrap_err(),
    );
    assert_replaced(&error, path);
    drop(mutation);
    close(repository).await;
}

#[tokio::test]
async fn invalidated_snapshot_rejects_buffered_rows_and_generation() {
    use futures::{StreamExt as _, TryStreamExt as _};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let repo = Repository::local(path).await.unwrap();
    publish(&repo, FIRST).await.unwrap();
    {
        let mutation = repo.mutation_session().await.unwrap();
        let staged = mutation.stage_blob(SECOND).await.unwrap();
        let key = staged.record().key().clone();
        let name = RootName::try_from("foreign-sqlite/other").unwrap();
        mutation
            .publish_rooted(vec![staged], name, key)
            .await
            .unwrap();
    }
    let snapshot = repo.metadata().snapshot().await.unwrap();
    let generation = snapshot.generation().unwrap();
    let prefix = RootName::try_from("foreign-sqlite").unwrap();
    let mut streams = [
        snapshot.objects().map_ok(drop).boxed(),
        snapshot
            .objects_created_through(generation)
            .map_ok(drop)
            .boxed(),
        snapshot.roots().map_ok(drop).boxed(),
        snapshot.roots_under(&prefix).map_ok(drop).boxed(),
    ];
    // Each page has two entries. Leave the second in the stream's buffer.
    for stream in &mut streams {
        stream.next().await.unwrap().unwrap();
    }
    replace_wal(path);
    assert_replaced(&publish(&repo, SECOND).await.unwrap_err(), path);
    for mut stream in streams {
        assert_replaced(&stream.next().await.unwrap().unwrap_err().into(), path);
        assert!(stream.next().await.is_none());
    }
    assert_replaced(&snapshot.generation().unwrap_err().into(), path);
    drop(snapshot);
    close(repo).await;
}

#[tokio::test]
async fn invalidated_snapshot_rejects_empty_record_and_object_batches() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let repo = Repository::local(path).await.unwrap();
    publish(&repo, FIRST).await.unwrap();
    let snapshot = repo.metadata().snapshot().await.unwrap();
    assert!(snapshot.get(&[]).await.unwrap().is_empty());
    assert!(snapshot.object_batch(&[]).await.unwrap().is_empty());
    replace_wal(path);
    assert_replaced(&publish(&repo, SECOND).await.unwrap_err(), path);

    let records = snapshot.get(&[]).await;
    let objects = snapshot.object_batch(&[]).await;
    drop(snapshot);
    close(repo).await;
    assert_replaced(&records.unwrap_err().into(), path);
    assert_replaced(&objects.unwrap_err().into(), path);
}

// A second name for the database alone has different WAL and coordination
// paths. Reject that open without invalidating the original repository.
async fn reject_database_alias(link: impl FnOnce(&Path, &Path) -> std::io::Result<()>) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let other = tempfile::tempdir().unwrap();
    let repo = Repository::local(path).await.unwrap();
    publish(&repo, FIRST).await.unwrap();
    let snapshot = repo.metadata().snapshot().await.unwrap();
    let original = snapshot.root(&root()).await.unwrap().unwrap();
    link(
        &path.join("casita.sqlite"),
        &other.path().join("casita.sqlite"),
    )
    .unwrap();

    let error = match Repository::local(other.path()).await {
        Ok(_) => panic!("opened a second name for a live database"),
        Err(error) => error,
    };
    assert_eq!(
        error.category(),
        RepositoryErrorCategory::InvalidInput,
        "{error}"
    );
    assert_eq!(error.retry_disposition(), RetryDisposition::Never);
    for suffix in ["-wal", "-shm", "-tshm"] {
        assert!(!other.path().join(format!("casita.sqlite{suffix}")).exists());
    }

    let sibling = Repository::local(path).await.unwrap();
    publish(&repo, SECOND).await.unwrap();
    assert_eq!(snapshot.root(&root()).await.unwrap(), Some(original));
    drop(snapshot);
    close(sibling).await;
    close(repo).await;
    assert_eq!(read_in_new_process(path), Ok(SECOND.to_vec()));
}

#[tokio::test]
async fn a_hard_link_cannot_invalidate_the_original_repository() {
    reject_database_alias(|source, alias| std::fs::hard_link(source, alias)).await;
}

#[tokio::test]
async fn a_file_symlink_cannot_invalidate_the_original_repository() {
    reject_database_alias(|source, alias| std::os::unix::fs::symlink(source, alias)).await;
}

#[tokio::test]
async fn a_directory_symlink_shares_the_database_and_wal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("repository");
    let alias = directory.path().join("alias");
    let repo = Repository::local(&path).await.unwrap();
    publish(&repo, FIRST).await.unwrap();
    std::os::unix::fs::symlink(&path, &alias).unwrap();
    let sibling = Repository::local(&alias).await.unwrap();
    publish(&sibling, SECOND).await.unwrap();
    close(sibling).await;
    close(repo).await;
    assert_eq!(read_in_new_process(&path), Ok(SECOND.to_vec()));
}

enum Detect {
    Write,
    Reopen,
}

// Only change the database inode. The old engine still owns the WAL and
// Turso's coordination path. A new handle must not acquire those sidecars.
async fn database_inode_changed(detect: Detect) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let repo = Repository::local(path).await.unwrap();
    publish(&repo, FIRST).await.unwrap();
    let retained = repo.metadata().snapshot().await.unwrap();
    let database = path.join("casita.sqlite");
    let copy = path.join("copy");
    std::fs::copy(&database, &copy).unwrap();
    std::fs::rename(copy, &database).unwrap();
    let index = path.join("casita.sqlite-shm");
    std::fs::remove_file(&index).unwrap();

    let error = match detect {
        Detect::Write => *publish(&repo, SECOND).await.unwrap_err(),
        Detect::Reopen => match Repository::local(path).await {
            Ok(_) => panic!("new engine opened a live coordination path"),
            Err(error) => error,
        },
    };
    let touched = index.exists();
    let read = retained.root(&root()).await;
    drop(retained);
    close(repo).await;
    assert_replaced_at(&error, &database);
    assert!(matches!(read, Err(MetadataError::DatabaseReplaced {path}) if path == database));
    assert!(
        !touched,
        "old engine recreated the replacement database's WAL index"
    );
    // After the last share closes, a fresh engine can adopt the new file.
    let fresh = Repository::local(path).await.unwrap();
    publish(&fresh, SECOND).await.unwrap();
    close(fresh).await;
    assert_eq!(read_in_new_process(path), Ok(SECOND.to_vec()));
}

#[tokio::test]
async fn replaced_database_is_rejected_before_recreating_the_index() {
    database_inode_changed(Detect::Write).await;
}

#[tokio::test]
async fn replaced_database_is_rejected_before_reopening_the_engine() {
    database_inode_changed(Detect::Reopen).await;
}

#[tokio::test]
async fn dropping_a_held_client_releases_its_locks() {
    let directory = closed_repository().await;
    let path = directory.path();
    let client = HeldClient::start(&path.join("casita.sqlite"), Action::Read);
    drop(client);
    close(Repository::local(path).await.unwrap()).await;
}
