use std::io::Cursor;

use ::tar::{Builder, EntryType, Header};

use super::*;
use crate::{MemoryBlobStore, MemoryMetadataStore};

pub(super) async fn archive(files: &[(&str, &[u8], u32)]) -> Vec<u8> {
    let mut builder = Builder::new(Vec::new());
    for (path, body, mode) in files {
        let mut header = Header::new_ustar();
        header.set_size(body.len() as u64);
        header.set_mode(*mode);
        builder.append_data(&mut header, path, *body).unwrap();
    }
    builder.into_inner().unwrap()
}

async fn repository() -> Repository<MemoryBlobStore, MemoryMetadataStore> {
    Repository::memory().unwrap()
}

#[tokio::test]
async fn import_streams_files_into_a_canonical_directory_tree() {
    let repository = repository().await;
    let input = archive(&[
        ("bin/tool", b"#!/bin/sh\necho hi\n", 0o755),
        ("empty/.keep", b"", 0o644),
        ("README", b"hello\n", 0o644),
    ])
    .await;
    let root = repository
        .import_tar(
            Cursor::new(input),
            RootName::try_from("tar/demo").unwrap(),
            TarImportLimits::default(),
        )
        .await
        .unwrap()
        .root;

    let output = tempfile::tempdir().unwrap();
    repository.checkout(&root, output.path()).await.unwrap();
    assert_eq!(
        std::fs::read(output.path().join("README")).unwrap(),
        b"hello\n"
    );
    assert_eq!(
        std::fs::read(output.path().join("bin/tool")).unwrap(),
        b"#!/bin/sh\necho hi\n"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_ne!(
            std::fs::metadata(output.path().join("bin/tool"))
                .unwrap()
                .permissions()
                .mode()
                & 0o100,
            0
        );
    }
}

#[tokio::test]
async fn entry_order_does_not_change_the_root_identity() {
    let first = archive(&[("z", b"last", 0o644), ("a", b"first", 0o644)]).await;
    let second = archive(&[("a", b"first", 0o644), ("z", b"last", 0o644)]).await;
    let repository = repository().await;
    let one = repository
        .import_tar(
            Cursor::new(first),
            RootName::try_from("tar/one").unwrap(),
            TarImportLimits::default(),
        )
        .await
        .unwrap()
        .root;
    let two = repository
        .import_tar(
            Cursor::new(second),
            RootName::try_from("tar/two").unwrap(),
            TarImportLimits::default(),
        )
        .await
        .unwrap()
        .root;
    assert_eq!(one, two);
}

#[tokio::test]
async fn links_preserve_their_canonical_filesystem_meaning() {
    let mut builder = Builder::new(Vec::new());
    let mut file = Header::new_ustar();
    file.set_path("bin/tool").unwrap();
    file.set_size(5);
    file.set_mode(0o644);
    file.set_cksum();
    builder.append(&file, &b"tool\n"[..]).unwrap();

    let mut hardlink = Header::new_ustar();
    hardlink.set_entry_type(EntryType::Link);
    hardlink.set_path("bin/tool-copy").unwrap();
    hardlink.set_link_name("bin/tool").unwrap();
    hardlink.set_size(0);
    hardlink.set_mode(0o644);
    hardlink.set_cksum();
    builder.append(&hardlink, &[][..]).unwrap();

    let mut symlink = Header::new_ustar();
    symlink.set_entry_type(EntryType::Symlink);
    symlink.set_path("tool").unwrap();
    symlink.set_link_name("bin/tool").unwrap();
    symlink.set_size(0);
    symlink.set_mode(0o777);
    symlink.set_cksum();
    builder.append(&symlink, &[][..]).unwrap();

    let repository = repository().await;
    let root = repository
        .import_tar(
            Cursor::new(builder.into_inner().unwrap()),
            RootName::try_from("tar/links").unwrap(),
            TarImportLimits::default(),
        )
        .await
        .unwrap()
        .root;
    let output = tempfile::tempdir().unwrap();
    repository.checkout(&root, output.path()).await.unwrap();
    assert_eq!(
        std::fs::read(output.path().join("bin/tool-copy")).unwrap(),
        b"tool\n"
    );
    assert_eq!(
        std::fs::read_link(output.path().join("tool")).unwrap(),
        std::path::PathBuf::from("bin/tool")
    );
}

#[tokio::test]
async fn file_conflicts_with_an_implicit_directory_in_either_order() {
    let parent = ("dir", b"parent".as_slice(), 0o644);
    let child = ("dir/sub/file", b"child".as_slice(), 0o644);
    for entries in [[parent, child], [child, parent]] {
        let result = repository()
            .await
            .import_tar(
                Cursor::new(archive(&entries).await),
                "tar/conflict".parse().unwrap(),
                TarImportLimits::default(),
            )
            .await;
        assert!(matches!(result, Err(TarImportError::ConflictingPath)));
    }

    // A later explicit directory is legal, as is a sibling sharing its prefix.
    let mut builder = Builder::new(Vec::new());
    for (path, kind) in [
        ("dir/sub/file", EntryType::Regular),
        ("dir", EntryType::Directory),
        ("dir2", EntryType::Regular),
    ] {
        let mut header = Header::new_ustar();
        header.set_entry_type(kind);
        header.set_size(0);
        header.set_mode(0o755);
        builder.append_data(&mut header, path, &[][..]).unwrap();
    }
    let report = repository()
        .await
        .import_tar(
            Cursor::new(builder.into_inner().unwrap()),
            "tar/implicit".parse().unwrap(),
            TarImportLimits::default(),
        )
        .await
        .unwrap();
    assert_eq!((report.directories, report.files), (1, 2));
}

#[test]
fn hardlinks_require_a_regular_file_at_the_end_of_each_chain() {
    let key = |path: &str| canonical_path(path.as_bytes(), 64).unwrap();
    let mut tree = BTreeMap::from([
        (key("a"), SourceEntry::Hardlink(key("b"))),
        (key("b"), SourceEntry::Hardlink(key("c"))),
        (key("d"), SourceEntry::Hardlink(key("b"))),
    ]);
    for target in [
        None,
        Some(SourceEntry::Directory),
        Some(SourceEntry::Symlink(Node::Symlink {
            target: SymlinkTarget::try_from("file").unwrap(),
        })),
        Some(SourceEntry::Hardlink(key("a"))),
        Some(SourceEntry::Hardlink(key("c"))),
    ] {
        if let Some(entry) = target {
            tree.insert(key("c"), entry);
        }
        assert!(matches!(
            resolve_links(&tree, BTreeMap::new()),
            Err(TarImportError::InvalidHardlink)
        ));
    }
    tree.insert(key("c"), SourceEntry::File);
    let file = Node::File {
        digest: crate::BlobId::new(blake3::hash(b"x").into()),
        size: 1,
        executable: true,
    };
    let resolved = resolve_links(&tree, BTreeMap::from([(key("c"), file.clone())])).unwrap();
    assert_eq!(resolved.len(), 4);
    assert!(resolved.values().all(|node| node == &file));
}

#[tokio::test]
async fn empty_directories_round_trip() {
    let mut builder = Builder::new(Vec::new());
    let mut directory = Header::new_ustar();
    directory.set_entry_type(EntryType::Directory);
    directory.set_path("empty").unwrap();
    directory.set_size(0);
    directory.set_mode(0o755);
    directory.set_cksum();
    builder.append(&directory, &[][..]).unwrap();

    let repository = repository().await;
    let report = repository
        .import_tar(
            Cursor::new(builder.into_inner().unwrap()),
            RootName::try_from("tar/empty").unwrap(),
            TarImportLimits::default(),
        )
        .await
        .unwrap();
    assert_eq!(report.directories, 1);
    let root = report.root;
    let output = tempfile::tempdir().unwrap();
    repository.checkout(&root, output.path()).await.unwrap();
    let empty = output.path().join("empty");
    assert!(empty.is_dir());
    assert!(std::fs::read_dir(empty).unwrap().next().is_none());
}

#[tokio::test]
async fn unsafe_paths_links_duplicates_and_limits_are_rejected() {
    let traversal = raw_archive(b"../outside", b'0', b"bad");
    assert!(matches!(
        repository()
            .await
            .import_tar(
                Cursor::new(traversal),
                RootName::try_from("tar/traversal").unwrap(),
                TarImportLimits::default(),
            )
            .await,
        Err(TarImportError::InvalidPath)
    ));

    let mut links = Builder::new(Vec::new());
    let mut symlink = Header::new_ustar();
    symlink.set_entry_type(EntryType::Symlink);
    symlink.set_path("link").unwrap();
    symlink.set_link_name("../outside").unwrap();
    symlink.set_size(0);
    symlink.set_mode(0o777);
    symlink.set_cksum();
    links.append(&symlink, &[][..]).unwrap();
    assert!(matches!(
        repository()
            .await
            .import_tar(
                Cursor::new(links.into_inner().unwrap()),
                RootName::try_from("tar/link").unwrap(),
                TarImportLimits::default(),
            )
            .await,
        Err(TarImportError::InvalidLink)
    ));

    let duplicate = archive(&[("same", b"one", 0o644), ("same", b"two", 0o644)]).await;
    assert!(matches!(
        repository()
            .await
            .import_tar(
                Cursor::new(duplicate),
                RootName::try_from("tar/duplicate").unwrap(),
                TarImportLimits::default(),
            )
            .await,
        Err(TarImportError::DuplicatePath)
    ));

    let limits = TarImportLimits {
        max_file_bytes: 2,
        ..TarImportLimits::default()
    };
    assert!(matches!(
        repository()
            .await
            .import_tar(
                Cursor::new(archive(&[("large", b"three", 0o644)]).await),
                RootName::try_from("tar/limited").unwrap(),
                limits,
            )
            .await,
        Err(TarImportError::LimitExceeded {
            field: "file bytes",
            ..
        })
    ));
}

#[tokio::test]
async fn pax_gnu_sparse_metadata_is_rejected_explicitly() {
    let record = pax_record("GNU.sparse.map", "0,1");
    let mut builder = Builder::new(Vec::new());
    let mut pax = Header::new_ustar();
    pax.set_entry_type(EntryType::XHeader);
    pax.set_path("PaxHeaders/sparse").unwrap();
    pax.set_size(record.len() as u64);
    pax.set_cksum();
    builder.append(&pax, &record[..]).unwrap();
    let mut file = Header::new_ustar();
    file.set_path("sparse").unwrap();
    file.set_size(0);
    file.set_cksum();
    builder.append(&file, &[][..]).unwrap();
    let input = builder.into_inner().unwrap();

    let error = repository()
        .await
        .import_tar(
            Cursor::new(input),
            RootName::try_from("tar/sparse").unwrap(),
            TarImportLimits::default(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, TarImportError::UnsupportedPaxSparse));
}

#[tokio::test]
async fn pax_paths_and_executable_files_round_trip() {
    use tar_codec::{ArchiveBuilder as _, EntryMetadata, FilePayload, TarEncoder};
    let path = format!("{}file", "directory/".repeat(20));
    let mut input = Vec::new();
    let mut encoder = TarEncoder::new(&mut input).builder();
    encoder
        .add_file(
            &path,
            FilePayload::new(11, Cursor::new(b"pax content")),
            EntryMetadata::default().executable(true),
        )
        .await
        .unwrap();
    encoder.finish().await.unwrap();
    let repository = repository().await;
    let report = repository
        .import_tar(
            Cursor::new(input),
            RootName::try_from("tar/pax").unwrap(),
            TarImportLimits::default(),
        )
        .await
        .unwrap();
    let output = tempfile::tempdir().unwrap();
    repository
        .checkout(&report.root, output.path())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(output.path().join(path)).unwrap(),
        b"pax content"
    );
    assert_eq!(report.file_bytes, 11);
}

#[tokio::test]
async fn invalid_framing_and_non_utf8_paths_do_not_publish_roots() {
    let valid = raw_archive(b"file", b'0', b"content");
    let mut checksum = valid.clone();
    checksum[0] ^= 1;
    let mut legacy = valid.clone();
    legacy[257..265].fill(0);
    legacy[148..156].fill(b' ');
    let sum: u32 = legacy[..512].iter().map(|byte| u32::from(*byte)).sum();
    legacy[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    for input in [
        checksum,
        legacy,
        valid[..515].to_vec(),
        raw_archive(b"non-utf8-\xff", b'0', b""),
        raw_archive(b"directory", b'5', b"unexpected body"),
    ] {
        let repository = repository().await;
        let name = RootName::try_from("tar/invalid").unwrap();
        let error = repository
            .import_tar(Cursor::new(input), name.clone(), TarImportLimits::default())
            .await
            .unwrap_err();
        assert_eq!(
            error.category(),
            RepositoryErrorCategory::InvalidData,
            "{error}"
        );
        assert!(
            repository
                .metadata()
                .snapshot()
                .await
                .unwrap()
                .root(&name)
                .await
                .unwrap()
                .is_none()
        );
    }
}

fn pax_record(key: &str, value: &str) -> Vec<u8> {
    let mut length = key.len() + value.len() + 4;
    loop {
        let record = format!("{length} {key}={value}\n");
        if record.len() == length {
            return record.into_bytes();
        }
        length = record.len();
    }
}

// The tar builder normally strips dot components from entry paths.
async fn import_literal_paths(
    entries: &[(&str, EntryType, &str)],
) -> Result<TarImportReport, TarImportError> {
    let mut builder = Builder::new(Vec::new());
    for &(path, kind, target) in entries {
        let mut header = Header::new_gnu();
        header.as_mut_bytes()[..path.len()].copy_from_slice(path.as_bytes());
        header.set_entry_type(kind);
        header.set_mode(0o644);
        header.set_size(0);
        if !target.is_empty() {
            header.set_link_name_literal(target).unwrap();
        }
        header.set_cksum();
        builder.append(&header, &[][..]).unwrap();
    }
    repository()
        .await
        .import_tar(
            Cursor::new(builder.into_inner().unwrap()),
            "tar/dot".parse().unwrap(),
            TarImportLimits::default(),
        )
        .await
}

#[tokio::test]
async fn dot_paths_and_hardlink_targets_have_the_same_canonical_root() {
    use EntryType::{Directory, Link, Regular};
    let report = import_literal_paths(&[
        ("./", Directory, ""),
        ("./copy", Link, "./dir/./file"),
        ("./dir/./file", Regular, ""),
    ])
    .await
    .unwrap();
    let plain = import_literal_paths(&[("copy", Regular, ""), ("dir/file", Regular, "")])
        .await
        .unwrap();
    assert_eq!(report.root, plain.root);
    assert_eq!(
        (report.entries, report.directories, report.hardlinks),
        (3, 1, 1)
    );
}

#[tokio::test]
async fn dot_normalization_preserves_path_checks() {
    use EntryType::{Directory, Link, Regular};
    for entries in [
        [("./a", Regular, ""), ("a", Regular, "")],
        [(".", Directory, ""), ("./", Directory, "")],
    ] {
        assert!(matches!(
            import_literal_paths(&entries).await,
            Err(TarImportError::DuplicatePath)
        ));
    }
    for path in [".", "././", "./../a", "./a//b", "/./a"] {
        let result = import_literal_paths(&[(path, Regular, "")]).await;
        assert!(
            matches!(result, Err(TarImportError::InvalidPath)),
            "{path}: {result:?}"
        );
    }
    assert!(matches!(
        import_literal_paths(&[("link", Link, "./")]).await,
        Err(TarImportError::InvalidLink)
    ));
    assert!(matches!(
        canonical_path(b"./a", 2),
        Err(TarImportError::InvalidPath)
    ));
}

fn raw_archive(path: &[u8], kind: u8, body: &[u8]) -> Vec<u8> {
    assert!(path.len() <= 100);
    let mut header = [0_u8; 512];
    header[..path.len()].copy_from_slice(path);
    header[100..108].copy_from_slice(b"0000644\0");
    header[108..116].copy_from_slice(b"0000000\0");
    header[116..124].copy_from_slice(b"0000000\0");
    let size = format!("{:011o}\0", body.len());
    header[124..136].copy_from_slice(size.as_bytes());
    header[136..148].copy_from_slice(b"00000000000\0");
    header[148..156].fill(b' ');
    header[156] = kind;
    header[257..263].copy_from_slice(b"ustar\0");
    header[263..265].copy_from_slice(b"00");
    let checksum: u32 = header.iter().map(|byte| u32::from(*byte)).sum();
    let checksum = format!("{:06o}\0 ", checksum);
    header[148..156].copy_from_slice(checksum.as_bytes());

    let padding = (512 - body.len() % 512) % 512;
    let mut archive = Vec::with_capacity(512 + body.len() + padding + 1024);
    archive.extend_from_slice(&header);
    archive.extend_from_slice(body);
    archive.resize(512 + body.len() + padding, 0);
    archive.resize(archive.len() + 1024, 0);
    archive
}
