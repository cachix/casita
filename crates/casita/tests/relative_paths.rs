//! Changing the process working directory must not redirect an open repository.
#![cfg(all(feature = "native", feature = "experimental"))]

use std::env;
use std::time::Duration;

use casita::experimental::{MetadataMutation, MetadataStore as _, TursoMetadataStore};

#[path = "support/worker.rs"]
mod worker;

const CHILD: &str = "CASITA_RELATIVE_PATH_CHILD";
const DB: &str = "casita.sqlite";

#[cfg(unix)]
#[tokio::test]
async fn turso_rejects_non_utf8_paths_as_invalid_input_before_creating_files() {
    use casita::experimental::MetadataError;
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
    use casita::experimental::MetadataError;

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
