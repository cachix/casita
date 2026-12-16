//! Recursive comparison of held canonical filesystem trees.

use std::collections::{BTreeMap, btree_map};

use casita::experimental::{
    BlobStore, Directory, MetadataStore, Node, ObjectKey, OwnedRetentionHold, PathComponent,
    Repository, RepositoryError,
};
use tokio::io::{AsyncWrite, AsyncWriteExt};

use super::{Error, objects::require_complete, parse_directory_key};

type EntryPair = (Option<Node>, Option<Node>);

struct Frame {
    path_len: usize,
    entries: btree_map::IntoIter<PathComponent, EntryPair>,
}

async fn read_directory<PS: BlobStore, SS: MetadataStore>(
    hold: &OwnedRetentionHold<PS, SS>,
    key: Option<&ObjectKey>,
) -> Result<Directory, Error> {
    let Some(key) = key else {
        return Ok(Directory::new());
    };
    let (record, mut reader) = hold
        .open_payload(key)
        .await?
        .ok_or_else(|| RepositoryError::Absent(format!("object {key}")))?;
    let limits = hold.repository().limits();
    let limit = limits.max_metadata_bytes.min(limits.max_payload_bytes);
    Ok(casita::experimental::read_directory_payload(key, &record, &mut *reader, limit).await?)
}

async fn frame<PS: BlobStore, SS: MetadataStore>(
    hold: &OwnedRetentionHold<PS, SS>,
    old: Option<&ObjectKey>,
    new: Option<&ObjectKey>,
    path_len: usize,
    remaining: &mut usize,
) -> Result<Frame, Error> {
    // Charge each path once, before retaining it. The same budget covers
    // pending siblings in ancestor frames and entries already processed.
    let mut charge = || -> Result<(), Error> {
        *remaining = remaining.checked_sub(1).ok_or_else(|| {
            RepositoryError::LimitExceeded("tree diff exceeds traversal entry limit".into())
        })?;
        Ok(())
    };
    let mut entries = BTreeMap::<_, EntryPair>::new();
    for (name, node) in read_directory(hold, old).await?.nodes() {
        charge()?;
        entries.insert(name.clone(), (Some(node.clone()), None));
    }
    for (name, node) in read_directory(hold, new).await?.nodes() {
        match entries.entry(name.clone()) {
            btree_map::Entry::Occupied(mut entry) => entry.get_mut().1 = Some(node.clone()),
            btree_map::Entry::Vacant(entry) => {
                charge()?;
                entry.insert((None, Some(node.clone())));
            }
        }
    }
    Ok(Frame {
        path_len,
        entries: entries.into_iter(),
    })
}

fn directory_key(node: Option<&Node>) -> Option<ObjectKey> {
    match node {
        Some(Node::Directory { digest, .. }) => Some(ObjectKey::directory(*digest)),
        _ => None,
    }
}

fn node_json(node: &Node) -> serde_json::Value {
    match node {
        Node::Directory { digest, size } => serde_json::json!({
            "kind": "directory", "key": ObjectKey::directory(*digest).to_string(), "size": size,
        }),
        Node::File {
            digest,
            size,
            executable,
        } => serde_json::json!({
            "kind": "file", "key": ObjectKey::blob(*digest).to_string(),
            "size": size, "executable": executable,
        }),
        Node::Symlink { target } => serde_json::json!({
            "kind": "symlink", "target": std::str::from_utf8(target.as_bytes()).ok(),
            "target_bytes": target.as_bytes(),
        }),
    }
}

async fn write_change(
    output: &mut (impl AsyncWrite + Unpin),
    json: bool,
    status: &str,
    path: &[u8],
    old: Option<&Node>,
    new: Option<&Node>,
) -> Result<(), Error> {
    let line = if json {
        serde_json::to_string(&serde_json::json!({
            "schema": "casita.tree-diff.v1",
            "status": status,
            "path": std::str::from_utf8(path).ok(),
            "path_bytes": path,
            "before": old.map(node_json),
            "after": new.map(node_json),
        }))?
    } else {
        // BStr's debug representation quotes and escapes raw bytes, including
        // line breaks and invalid UTF-8, so each change occupies exactly one line.
        format!("{status}\t{:?}", bstr::BStr::new(path))
    };
    output.write_all(line.as_bytes()).await?;
    output.write_all(b"\n").await?;
    Ok(())
}

pub(super) async fn write_diff<PS, SS>(
    repository: &Repository<PS, SS>,
    old: &str,
    new: &str,
    audit: bool,
    json: bool,
    output: &mut (impl AsyncWrite + Unpin),
) -> Result<(), Error>
where
    PS: BlobStore,
    SS: MetadataStore + 'static,
{
    let old = parse_directory_key(old)?;
    let new = parse_directory_key(new)?;
    for key in [&old, &new] {
        if key.namespace().as_str() != casita::experimental::DIRECTORY_NAMESPACE {
            return Err(RepositoryError::InvalidInput(format!(
                "tree diff requires `{}`, got `{}`",
                casita::experimental::DIRECTORY_NAMESPACE,
                key.namespace()
            ))
            .into());
        }
    }

    // Both sides use one immutable snapshot and stay protected from collection
    // throughout comparison. Validate even identical keys before returning.
    let hold = repository.owned_retention_hold().await?;
    for key in std::iter::once(&old).chain((old != new).then_some(&new)) {
        let status = if audit {
            hold.verify_closure(key).await?
        } else {
            hold.verify_closure_incremental(key).await?
        };
        require_complete(key, status)?;
    }
    if old != new {
        let mut remaining = repository.limits().max_traversal_objects;
        let mut stack = vec![frame(&hold, Some(&old), Some(&new), 0, &mut remaining).await?];
        let mut path = Vec::new();
        while let Some(current) = stack.last_mut() {
            let Some((name, (old, new))) = current.entries.next() else {
                stack.pop();
                continue;
            };
            if old == new {
                continue;
            }
            path.truncate(current.path_len);
            if !path.is_empty() {
                path.push(b'/');
            }
            path.extend_from_slice(name.as_bytes());

            let old_dir = directory_key(old.as_ref());
            let new_dir = directory_key(new.as_ref());
            let status = match (&old, &new) {
                (None, _) => Some("A"),
                (_, None) => Some("D"),
                (Some(old), Some(new))
                    if std::mem::discriminant(old) != std::mem::discriminant(new) =>
                {
                    Some("T")
                }
                _ if old_dir.is_some() && new_dir.is_some() => None,
                _ => Some("M"),
            };
            if let Some(status) = status {
                write_change(output, json, status, &path, old.as_ref(), new.as_ref()).await?;
            }
            if old_dir != new_dir {
                stack.push(
                    frame(
                        &hold,
                        old_dir.as_ref(),
                        new_dir.as_ref(),
                        path.len(),
                        &mut remaining,
                    )
                    .await?,
                );
            }
        }
    }
    output.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casita::experimental::{
        BlobGc, FormatLimits, FormatRegistry, MemoryBlobStore, MemoryMetadataStore,
    };

    fn links(count: usize) -> Directory {
        Directory::try_from_iter((0..count).map(|index| {
            (
                PathComponent::try_from(format!("link-{index}")).unwrap(),
                Node::Symlink {
                    target: "../outside".try_into().unwrap(),
                },
            )
        }))
        .unwrap()
    }

    fn child(tree: &Directory) -> Node {
        Node::Directory {
            digest: tree.digest(),
            size: tree.size(),
        }
    }

    fn limited_repository(limit: usize) -> Repository<MemoryBlobStore, MemoryMetadataStore> {
        Repository::with_formats(
            MemoryBlobStore::new(),
            MemoryMetadataStore::new().unwrap(),
            FormatRegistry::builtin(),
            FormatLimits {
                max_traversal_objects: limit,
                ..Default::default()
            },
        )
    }

    #[tokio::test]
    async fn pending_siblings_count_before_descending_into_a_child() {
        // The root reserves "a" and "z". Only one slot is left when "a"
        // needs two entries, even though "z" has not been visited yet.
        let repository = limited_repository(3);
        let shared = links(2);
        let old = Directory::try_from_iter([("z".try_into().unwrap(), child(&shared))]).unwrap();
        let mut new = old.clone();
        new.add("a".try_into().unwrap(), child(&shared)).unwrap();
        let session = repository.mutation_session().await.unwrap();
        let mut staged = Vec::new();
        for tree in [&shared, &old, &new] {
            staged.push(session.stage_directory(tree).await.unwrap());
        }
        session.publish_unrooted(staged).await.unwrap();
        let (old, new) = (old.digest().to_string(), new.digest().to_string());
        for (before, after, status) in [(&old, &new, "A"), (&new, &old, "D")] {
            let mut output = Vec::new();
            let error = write_diff(&repository, before, after, false, false, &mut output)
                .await
                .unwrap_err();
            assert!(matches!(
                error.downcast_ref::<RepositoryError>(),
                Some(RepositoryError::LimitExceeded(message)) if message.contains("tree diff")
            ));
            assert_eq!(output, format!("{status}\t\"a\"\n").as_bytes());
        }
    }

    #[tokio::test]
    async fn routine_diff_does_not_read_file_payloads() {
        let repository = Repository::memory().unwrap();
        let session = repository.mutation_session().await.unwrap();
        let file = session.stage_blob_reader(&mut &b"data"[..]).await.unwrap();
        let digest = file.record().payload();
        let old = Directory::new();
        let new = Directory::try_from_iter([(
            "file".try_into().unwrap(),
            Node::File {
                digest,
                size: 4,
                executable: false,
            },
        )])
        .unwrap();
        let staged = vec![
            file,
            session.stage_directory(&old).await.unwrap(),
            session.stage_directory(&new).await.unwrap(),
        ];
        session.publish_unrooted(staged).await.unwrap();
        drop(session);
        repository.payloads().delete_blob(&digest).await.unwrap();
        let old = old.digest().to_string();
        let new = new.digest().to_string();
        let mut output = Vec::new();
        write_diff(&repository, &old, &new, false, false, &mut output)
            .await
            .unwrap();
        assert_eq!(output, b"A\t\"file\"\n");
        for (before, after) in [(&old, &new), (&new, &old), (&new, &new)] {
            output.clear();
            let error = write_diff(&repository, before, after, true, false, &mut output)
                .await
                .unwrap_err();
            assert!(matches!(
                error.downcast_ref::<RepositoryError>(),
                Some(RepositoryError::ObjectNotReadable { .. })
            ));
            assert!(output.is_empty());
        }
    }

    #[tokio::test]
    async fn a_verified_shared_subtree_is_skipped_unless_auditing() {
        let repository = Repository::memory().unwrap();
        let session = repository.mutation_session().await.unwrap();
        let shared = links(2);
        let old = Directory::try_from_iter([("dir".try_into().unwrap(), child(&shared))]).unwrap();
        let mut new = links(1);
        new.add("dir".try_into().unwrap(), child(&shared)).unwrap();
        let shared = session.stage_directory(&shared).await.unwrap();
        let payload = shared.record().payload();
        let staged = vec![
            shared,
            session.stage_directory(&old).await.unwrap(),
            session.stage_directory(&new).await.unwrap(),
        ];
        let old = ObjectKey::directory(old.digest());
        let new = ObjectKey::directory(new.digest());
        session
            .publish_closures(staged, [old.clone(), new.clone()].into())
            .await
            .unwrap();
        drop(session);
        repository.payloads().delete_blob(&payload).await.unwrap();
        let mut output = Vec::new();
        let (old, new) = (old.to_string(), new.to_string());
        write_diff(&repository, &old, &new, false, false, &mut output)
            .await
            .unwrap();
        assert_eq!(output, b"A\t\"link-0\"\n");
        output.clear();
        assert!(
            write_diff(&repository, &old, &new, true, false, &mut output)
                .await
                .is_err()
        );
        assert!(output.is_empty());
    }

    #[tokio::test]
    async fn repeated_dag_paths_obey_the_entry_limit() {
        let shared = links(2);
        let old = links(1);
        let mut new = old.clone();
        new.add("a".try_into().unwrap(), child(&shared)).unwrap();
        new.add("b".try_into().unwrap(), child(&shared)).unwrap();
        // Three root names (one on both sides), plus two paths to each
        // shared leaf. Popping "a" must not refund entries for "b".
        for limit in [6, 7] {
            let repository = limited_repository(limit);
            let session = repository.mutation_session().await.unwrap();
            let mut staged = Vec::new();
            for tree in [&shared, &old, &new] {
                staged.push(session.stage_directory(tree).await.unwrap());
            }
            session.publish_unrooted(staged).await.unwrap();
            let result = write_diff(
                &repository,
                &old.digest().to_string(),
                &new.digest().to_string(),
                false,
                true,
                &mut Vec::new(),
            )
            .await;
            if limit == 7 {
                result.unwrap();
            } else {
                assert!(matches!(
                    result.unwrap_err().downcast_ref::<RepositoryError>(),
                    Some(RepositoryError::LimitExceeded(message)) if message.contains("tree diff")
                ));
            }
        }
    }

    #[tokio::test]
    async fn deep_trees_are_walked_without_recursive_futures() {
        let repository = Repository::memory().unwrap();
        let session = repository.mutation_session().await.unwrap();
        let empty = Directory::new();
        let mut staged = vec![session.stage_directory(&empty).await.unwrap()];
        let mut tree = links(1);
        staged.push(session.stage_directory(&tree).await.unwrap());
        for _ in 0..256 {
            tree = Directory::try_from_iter([("d".try_into().unwrap(), child(&tree))]).unwrap();
            staged.push(session.stage_directory(&tree).await.unwrap());
        }
        session.publish_unrooted(staged).await.unwrap();
        let mut output = Vec::new();
        write_diff(
            &repository,
            &empty.digest().to_string(),
            &tree.digest().to_string(),
            false,
            false,
            &mut output,
        )
        .await
        .unwrap();
        let output = String::from_utf8(output).unwrap();
        assert_eq!(output.lines().count(), 257);
        assert!(output.ends_with(&format!("A\t\"{}link-0\"\n", "d/".repeat(256))));
    }
}
