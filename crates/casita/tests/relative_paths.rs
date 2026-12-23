//! Changing the process working directory must not redirect an open repository.
#![cfg(all(feature = "native", feature = "experimental"))]

use std::env;
use std::time::Duration;

use casita::experimental::{
    MetadataError, MetadataMutation, MetadataStore as _, Repository, RepositoryError,
    RepositoryProfile, TursoMetadataStore, flush_repository_leases,
};

#[path = "support/worker.rs"]
mod worker;

const CHILD: &str = "CASITA_RELATIVE_PATH_CHILD";
const DB: &str = "casita.sqlite";

#[cfg(unix)]
#[tokio::test]
async fn turso_rejects_non_utf8_paths_as_invalid_input_before_creating_files() {
    use std::os::unix::ffi::OsStrExt as _;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(std::ffi::OsStr::from_bytes(b"db-\xff"));
    let result = TursoMetadataStore::open(path).await;
    assert!(matches!(result, Err(MetadataError::InvalidMetadata(_))));
    assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
}

/// Only the child changes directories. The parent checks for stray files and
/// can reopen the original database independently of the child's engine.
fn run_child(test: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = dir.path().join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    worker::Worker::new(dir.path(), test, "child", |command| {
        command.current_dir(dir.path()).env(CHILD, test);
    })
    .spawn()
    .wait(Duration::from_secs(60));
    assert!(std::fs::read_dir(elsewhere).unwrap().next().is_none());
    dir
}

#[tokio::test]
async fn turso_rejects_memory_names_without_creating_files() {
    use casita::experimental::{RepositoryErrorCategory, RetryDisposition};

    const TEST: &str = "turso_rejects_memory_names_without_creating_files";
    // An explicit disk path may still have a reserved name as its last component.
    let disk = if cfg!(unix) { "./:memory:" } else { DB };
    if env::var(CHILD).as_deref() != Ok(TEST) {
        let dir = run_child(TEST);
        assert!(dir.path().join(disk).is_file());
        return;
    }

    env::set_current_dir("elsewhere").unwrap();
    for name in [
        ":memory:",
        ":memory:tenant",
        "file::memory:",
        "file::memory:?cache=shared",
        "",
    ] {
        let Err(error) = TursoMetadataStore::open(name).await else {
            panic!("opened {name:?} on disk");
        };
        assert!(
            matches!(error, MetadataError::InvalidMetadata(_)),
            "{name:?}: {error}"
        );
        assert_eq!(error.retry_disposition(), RetryDisposition::Never);
        assert_eq!(
            RepositoryError::from(error).category(),
            RepositoryErrorCategory::InvalidInput
        );
        assert!(std::fs::read_dir(".").unwrap().next().is_none(), "{name:?}");
    }
    env::set_current_dir("..").unwrap();
    TursoMetadataStore::open(disk).await.unwrap();
}

#[tokio::test]
async fn changing_directory_preserves_collector_exclusion() {
    const TEST: &str = "changing_directory_preserves_collector_exclusion";
    if env::var(CHILD).as_deref() != Ok(TEST) {
        let dir = run_child(TEST);
        assert!(dir.path().join("repo/gc.lock").exists());
        return;
    }

    let local = Repository::local("repo").await.unwrap().into_erased();
    let profile = RepositoryProfile::local("repo").await.unwrap();
    let composed = Repository::memory()
        .unwrap()
        .with_profile(profile)
        .into_erased();
    let configured = Repository::memory()
        .unwrap()
        .with_fs_coordination("repo")
        .into_erased();
    let lock = std::fs::File::options()
        .read(true)
        .write(true)
        .open("repo/gc.lock")
        .unwrap();
    lock.lock().unwrap();

    env::set_current_dir("elsewhere").unwrap();
    for (name, repository) in [
        ("local", &local),
        ("profile", &composed),
        ("configured", &configured),
    ] {
        let result = repository.try_collect().await;
        assert!(
            matches!(result, Err(RepositoryError::Busy(_))),
            "{name}: {result:?}"
        );
    }
    drop(lock);
    local.try_collect().await.unwrap();
    drop(local);
    flush_repository_leases().await.unwrap();
}

#[tokio::test]
async fn traversal_spills_stay_under_the_configured_root() {
    use casita::experimental::SpillLimits;

    const TEST: &str = "traversal_spills_stay_under_the_configured_root";
    if env::var(CHILD).as_deref() != Ok(TEST) {
        let dir = run_child(TEST);
        assert!(dir.path().join("repo/spill").is_dir());
        return;
    }

    let repository = Repository::memory().unwrap().with_fs_coordination("repo");
    let mutation = repository.mutation_session().await.unwrap();
    let mut staged = Vec::new();
    for byte in 0..4 {
        staged.push(mutation.stage_blob(&[byte]).await.unwrap());
    }
    mutation.publish_unrooted(staged).await.unwrap();
    drop(mutation);

    env::set_current_dir("elsewhere").unwrap();
    let repository = repository.with_spill_limits(SpillLimits {
        max_memory_objects: 1,
        ..SpillLimits::default()
    });
    let report = repository.fsck().await.unwrap();
    assert!(report.is_healthy());
    assert!(report.spill.files_opened > 0);
    drop(repository);
    flush_repository_leases().await.unwrap();
}

#[tokio::test]
async fn empty_root_keeps_the_original_working_directory() {
    const TEST: &str = "empty_root_keeps_the_original_working_directory";
    if env::var(CHILD).as_deref() != Ok(TEST) {
        let dir = run_child(TEST);
        assert!(dir.path().join(DB).exists());
        return;
    }

    let repository = Repository::local("").await.unwrap();
    env::set_current_dir("elsewhere").unwrap();
    repository.try_collect().await.unwrap();
    drop(repository);
    flush_repository_leases().await.unwrap();
}

/// A builder returning Self cannot report an unavailable working directory
/// immediately. It must not silently choose a different root on first use.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn unavailable_working_directory_fails_closed() {
    use casita::experimental::Error;

    const TEST: &str = "unavailable_working_directory_fails_closed";
    const CHECKED: &str = "missing-directory-checked";
    if env::var(CHILD).as_deref() != Ok(TEST) {
        let dir = run_child(TEST);
        // An --exact filter matching zero tests also exits successfully.
        assert!(dir.path().join(CHECKED).is_file());
        assert!(!dir.path().join("repo").exists());
        return;
    }

    let original = env::current_dir().unwrap();
    let removed = original.join("removed");
    std::fs::create_dir(&removed).unwrap();
    env::set_current_dir(&removed).unwrap();
    std::fs::remove_dir(removed).unwrap();
    let repository = Repository::memory().unwrap().with_fs_coordination("repo");
    env::set_current_dir(original).unwrap();
    let error = repository.try_collect().await.unwrap_err();
    assert!(
        matches!(error, RepositoryError::Payload(Error::Io(ref io)) if io.kind() == std::io::ErrorKind::NotFound),
        "{error:?}"
    );
    std::fs::write(CHECKED, []).unwrap();
}

#[tokio::test]
async fn changing_directory_keeps_both_database_handles_usable() {
    const TEST: &str = "changing_directory_keeps_both_database_handles_usable";
    if env::var(CHILD).as_deref() != Ok(TEST) {
        let dir = run_child(TEST);
        let store = TursoMetadataStore::open(dir.path().join(DB)).await.unwrap();
        assert_eq!(store.snapshot().await.unwrap().generation().unwrap(), 2);
        return;
    }

    let original = env::current_dir().unwrap();
    let relative = TursoMetadataStore::open(DB).await.unwrap();
    let absolute = TursoMetadataStore::open(original.join(DB)).await.unwrap();
    let retained = absolute.snapshot().await.unwrap();
    let initial = retained.revision();
    let generation = retained.generation().unwrap();

    env::set_current_dir("elsewhere").unwrap();
    let first = relative
        .commit(&initial, MetadataMutation::new())
        .await
        .unwrap();
    assert_eq!(
        absolute.snapshot().await.unwrap().revision(),
        first.revision
    );
    // The pin store resolves the saved database path on first use.
    relative.pin_store().await.unwrap();

    env::set_current_dir(original).unwrap();
    assert_eq!(retained.generation().unwrap(), generation);
    let second = absolute
        .commit(&first.revision, MetadataMutation::new())
        .await
        .unwrap();
    assert_eq!(
        relative.snapshot().await.unwrap().revision(),
        second.revision
    );
}

#[cfg(unix)]
#[tokio::test]
async fn changing_directory_does_not_hide_a_replaced_wal() {
    const TEST: &str = "changing_directory_does_not_hide_a_replaced_wal";
    if env::var(CHILD).as_deref() != Ok(TEST) {
        let dir = run_child(TEST);
        assert!(dir.path().join(DB).exists());
        return;
    }

    let original = env::current_dir().unwrap();
    let relative = TursoMetadataStore::open(DB).await.unwrap();
    let absolute = TursoMetadataStore::open(original.join(DB)).await.unwrap();
    let initial = absolute.snapshot().await.unwrap().revision();
    let wal = original.join("casita.sqlite-wal");
    let copy = original.join("copy");
    env::set_current_dir("elsewhere").unwrap();
    std::fs::copy(&wal, &copy).unwrap();
    std::fs::rename(copy, &wal).unwrap();

    let error = relative
        .commit(&initial, MetadataMutation::new())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, MetadataError::DatabaseReplaced { path } if path == &wal),
        "{error}"
    );
    env::set_current_dir(original).unwrap();
    let error = absolute
        .commit(&initial, MetadataMutation::new())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, MetadataError::DatabaseReplaced { path } if path == &wal),
        "{error}"
    );
}
