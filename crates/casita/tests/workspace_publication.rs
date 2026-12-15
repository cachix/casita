#![cfg(all(unix, feature = "cli"))]

use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::Command;

const ID: &str = "12345678-1234-4234-8123-123456789abc";
const STAGED: &str = ".casita-tmp-12345678-1234-4234-8123-123456789abc";

fn casita(workspace: &Path, args: &[&str]) -> String {
    let home = workspace.parent().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_casita"))
        .current_dir(workspace)
        .env("HOME", home)
        .env("XDG_DATA_HOME", home.join("data"))
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn import(workspace: &Path) -> String {
    casita(workspace, &["import", ".", "--root", "test"])
        .lines()
        .next()
        .unwrap()
        .to_owned()
}

#[test]
fn interrupted_init_does_not_change_the_imported_tree_before_or_after_retry() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    fs::create_dir_all(root.join("nested")).unwrap();
    let dir = ".casita-tmp-12345678-1234-4234-8123-123456789abd";
    let link = ".casita-tmp-12345678-1234-4234-8123-123456789abe";
    fs::create_dir(root.join(dir)).unwrap();
    std::os::unix::fs::symlink("nested", root.join(link)).unwrap();
    fs::write(root.join(".casita-tmp-notes"), "user file").unwrap();
    fs::write(root.join("nested").join(STAGED), "nested user file").unwrap();
    let clean = import(&root);

    // A crash can leave a partial marker, even before .casita exists.
    fs::write(root.join(STAGED), "casita-workspace-v1").unwrap();
    assert_eq!(import(&root), clean);
    casita(&root, &["init"]);
    assert_eq!(import(&root), clean);

    casita(&root, &["checkout", &clean, "../restored"]);
    let restored = temp.path().join("restored");
    assert!(!restored.join(STAGED).exists());
    assert!(restored.join(dir).is_dir());
    assert_eq!(
        fs::read_link(restored.join(link)).unwrap(),
        Path::new("nested")
    );
    assert_eq!(
        fs::read_to_string(restored.join(".casita-tmp-notes")).unwrap(),
        "user file"
    );
    assert_eq!(
        fs::read_to_string(restored.join("nested").join(STAGED)).unwrap(),
        "nested user file"
    );
}

#[test]
fn import_omits_a_marker_symlink_only_when_it_identifies_a_workspace() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    fs::create_dir(&root).unwrap();
    let clean = import(&root);
    std::os::unix::fs::symlink("../marker", root.join(".casita")).unwrap();

    let key = import(&root);
    casita(&root, &["checkout", &key, "../restored"]);
    assert_eq!(
        fs::read_link(temp.path().join("restored/.casita")).unwrap(),
        Path::new("../marker")
    );

    fs::write(
        temp.path().join("marker"),
        format!("casita-workspace-v1\nworkspace = \"{ID}\"\n"),
    )
    .unwrap();
    assert_eq!(import(&root), clean);
}

#[test]
fn interrupted_init_inside_an_enclosing_workspace_keeps_the_same_tree() {
    let temp = tempfile::tempdir().unwrap();
    let outer = temp.path().join("outer");
    let child = outer.join("child");
    fs::create_dir_all(&child).unwrap();
    casita(&outer, &["init"]);
    fs::write(child.join("file"), "user file").unwrap();
    let clean = import(&child);

    fs::write(child.join(STAGED), "casita-workspace-v1").unwrap();
    assert_eq!(import(&child), clean);
    casita(&child, &["init"]);
    assert_eq!(import(&child), clean);
}

#[test]
fn import_while_a_competing_marker_is_staged_matches_import_after_cleanup() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    fs::create_dir(&root).unwrap();
    let mut staged = fs::File::create_new(root.join(STAGED)).unwrap();
    write!(staged, "casita-workspace-v1\nworkspace = \"{ID}\"\n").unwrap();
    staged.sync_all().unwrap();
    casita(&root, &["init"]);
    let during = import(&root);
    drop(staged);
    fs::remove_file(root.join(STAGED)).unwrap();
    assert_eq!(import(&root), during);
}
