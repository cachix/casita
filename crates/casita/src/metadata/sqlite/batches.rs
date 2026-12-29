//! Bounded statement shapes on the existing metadata and root indexes.
use std::sync::LazyLock;

use turso::{Connection, Value, transaction::Transaction};

use super::{MetadataError, MetadataKey, MetadataMutation, RootChange};
use crate::metadata::{cache, records};
use crate::repository::root_policy;

const WIDTH: usize = 32;

// One shared namespace plus at most 64 key/value binds. A short tail
// decomposes into at most five smaller statements without inventing rows.
static UPSERT: LazyLock<Vec<String>> = LazyLock::new(|| {
    (0..=WIDTH.ilog2())
        .map(|power| {
            let values = (0..1usize << power)
                .map(|i| format!("(?1,?{},?{})", 2 * i + 2, 2 * i + 3))
                .collect::<Vec<_>>()
                .join(",");
            format!(
                "INSERT INTO metadata_records(namespace,key,value) VALUES {values} \
                 ON CONFLICT(namespace,key) DO UPDATE SET value=excluded.value \
                 WHERE value<>excluded.value"
            )
        })
        .collect()
});

// Both tests run after BEGIN IMMEDIATE and the caller's checks. Absence of
// roots alone does not establish absence of policy rows left by older writers.
async fn remove_roots(
    tx: &Transaction<'_>,
    mutation: &MetadataMutation,
) -> Result<usize, MetadataError> {
    if mutation.roots.is_empty() {
        return Ok(0);
    }
    let mut statement = tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM named_roots), \
             EXISTS(SELECT 1 FROM metadata_records WHERE namespace=?1)",
        )
        .await?;
    let mut rows = statement.query([root_policy::POLICY_NAMESPACE]).await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| MetadataError::Corruption("missing root existence result".into()))?;
    let roots = row.get::<i64>(0)? != 0;
    let policies = row.get::<i64>(1)? != 0;
    drop(rows);
    // On the pinned Turso, "namespace = ? AND key IN (...)" seeks only
    // the namespace, scanning every policy once per batch. Point deletes
    // keep the cost bounded even for repositories with millions of roots.
    let mut changed = 0;
    if roots {
        let mut delete = tx
            .prepare_cached("DELETE FROM named_roots WHERE name=?1")
            .await?;
        for name in mutation.roots.keys() {
            changed += delete.execute([name.as_str()]).await? as usize;
            #[cfg(test)]
            crate::blob::crash_tests::checkpoint("state-root-changed");
        }
    }
    if policies {
        let mut delete = tx
            .prepare_cached("DELETE FROM metadata_records WHERE namespace=?1 AND key=?2")
            .await?;
        for name in mutation.roots.keys() {
            delete
                .execute(turso::params![
                    root_policy::POLICY_NAMESPACE,
                    name.as_str().as_bytes()
                ])
                .await?;
        }
    }
    Ok(changed)
}

// A forwarding store can add objects or set roots after cache admission.
// Only bypass the general publication path for sets and root removals.
// WIDTH bounds one statement. Smaller batches also avoid building the
// expanded policy map and deleting absent roots one at a time.
pub(super) fn can_batch(mutation: &MetadataMutation) -> bool {
    mutation.cache
        && !mutation.records.is_empty()
        && mutation.objects.is_empty()
        && mutation.validated_closures.is_empty()
        && mutation.records.values().all(Option::is_some)
        && mutation
            .roots
            .values()
            .all(|change| matches!(change, RootChange::Remove { .. }))
}

pub(super) async fn apply_cache(
    tx: &Transaction<'_>,
    mutation: &MetadataMutation,
    generation: u64,
) -> Result<usize, MetadataError> {
    let changed = remove_roots(tx, mutation).await?;
    // The policy key's NUL separator preserves the existing BTreeMap order.
    // Bind the two sorted streams separately, without creating an expanded map.
    let rows: Vec<_> = mutation.records.iter().collect();
    for policy in [true, false] {
        for mut group in rows.chunk_by(|a, b| policy || a.0.namespace == b.0.namespace) {
            let namespace = if policy {
                cache::POLICY_NAMESPACE
            } else {
                group[0].0.namespace.as_str()
            };
            while !group.is_empty() {
                let power = group.len().min(WIDTH).ilog2() as usize;
                let (chunk, rest) = group.split_at(1 << power);
                group = rest;
                let mut args = Vec::with_capacity(2 * chunk.len() + 1);
                args.push(Value::Text(namespace.to_owned()));
                for &(key, value) in chunk {
                    let (key, value) = if policy {
                        (cache::policy_bytes(key), generation.to_be_bytes().to_vec())
                    } else {
                        let value = value.as_ref().expect("cache sets only");
                        (key.key.to_vec(), value.to_vec())
                    };
                    args.push(Value::Blob(key));
                    args.push(Value::Blob(value));
                }
                tx.prepare_cached(&UPSERT[power])
                    .await?
                    .execute(args)
                    .await?;
                #[cfg(test)]
                crate::blob::crash_tests::checkpoint("state-metadata-changed");
            }
        }
    }
    Ok(changed)
}

// Keep wanted as the outer loop, seeking the composite index once per key.
// The output already defaults to None. Only hits need to cross the driver
// boundary, and NULL padding cannot match a record's non-null key.
static LOOKUP: LazyLock<String> = LazyLock::new(|| {
    let values = (0..WIDTH)
        .map(|i| format!("({i},?{})", i + 2))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "WITH wanted(pos,k) AS (VALUES {values}) \
        SELECT pos,value FROM wanted CROSS JOIN metadata_records \
        WHERE namespace=?1 AND key=k"
    )
});

pub(super) async fn read(
    connection: &Connection,
    keys: &[MetadataKey],
) -> Result<Vec<Option<bytes::Bytes>>, MetadataError> {
    let mut result = vec![None; keys.len()];
    let mut bytes = 0;
    let mut statement = connection.prepare_cached(&*LOOKUP).await?;
    for (keys, out) in keys.chunks(WIDTH).zip(result.chunks_mut(WIDTH)) {
        let mut args = Vec::with_capacity(WIDTH + 1);
        args.push(Value::Text(keys[0].namespace.as_str().to_owned()));
        args.extend(keys.iter().map(|k| Value::Blob(k.key.to_vec())));
        args.resize(WIDTH + 1, Value::Null);
        let mut rows = statement.query(args).await?;
        while let Some(row) = rows.next().await? {
            let ordinal = row.get::<i64>(0)? as usize;
            let value = row.get::<Vec<u8>>(1)?;
            bytes += value.len();
            if bytes > records::MAX_BATCH_BYTES {
                return Err(records::invalid(
                    "metadata get result exceeds 16 MiB; split the batch",
                ));
            }
            out[ordinal] = Some(value.into());
        }
    }
    Ok(result)
}

#[tokio::test]
async fn metadata_lookup_uses_both_columns_of_the_primary_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = super::TursoMetadataStore::open(dir.path().join("plans.sqlite"))
        .await
        .unwrap();
    store
        .db
        .write(|connection| {
            Box::pin(async move {
                let sql = format!("EXPLAIN QUERY PLAN {}", &*LOOKUP);
                let mut rows = connection.query(sql, vec![Value::Null; WIDTH + 1]).await?;
                let mut details = Vec::new();
                while let Some(row) = rows.next().await? {
                    details.push(row.get::<String>(3)?);
                }
                assert!(
                    details.iter().any(|d| d.contains("SEARCH metadata_records")
                        && d.contains("namespace=? AND key=?"))
                        && !details.iter().any(|d| d.contains("SCAN metadata_records")),
                    "{details:?}"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
}
