//! Immutable, independently authenticated Bao root packs and a copy-on-write index.
use super::*;

#[cfg(test)]
mod bulk_compaction;

const PACK_MAGIC: &[u8; 8] = b"casitab1";
const LEAF_MAGIC: &[u8; 8] = b"casitabl";
const BRANCH_MAGIC: &[u8; 8] = b"casitabb";
const PACK_LIMIT: usize = 64 * 1024;
const ROOT_LIMIT: usize = 4096;
const LEAF_LIMIT: usize = 128;
const INDEX_CONCURRENCY: usize = 16;
const ROW: usize = 72;
const PACK_ROW: usize = 40;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Location {
    pack: Digest,
    offset: u32,
    length: u32,
}

#[derive(Clone)]
pub(super) struct Storage {
    objects: Arc<dyn ObjectStore>,
    base: Path,
}

#[derive(Default)]
struct IndexPlan {
    nodes: Vec<Bytes>,
    affected: HashSet<Digest>,
}

impl Storage {
    pub(super) fn new(objects: Arc<dyn ObjectStore>, base: Path) -> Self {
        Self { objects, base }
    }
    fn path(&self, kind: &str, digest: &Digest) -> Path {
        sharded_path(&self.base, kind, digest)
    }
    async fn read(&self, kind: &str, digest: Digest, limit: usize) -> io::Result<Bytes> {
        let result =
            self.objects
                .get(&self.path(kind, &digest))
                .await
                .map_err(|error| match error {
                    object_store::Error::NotFound { .. } => {
                        io::Error::other(crate::blob::BlobIntegrityError::BaoMetadata {
                            reason: format!("missing referenced {kind} object {digest}"),
                        })
                    }
                    error => io::Error::other(error),
                })?;
        if result.meta.size > limit as u64 {
            return Err(invalid());
        }
        let bytes = result.bytes().await.map_err(io::Error::other)?;
        if bytes.len() > limit || Digest::from(blake3::hash(&bytes)) != digest {
            return Err(invalid());
        }
        Ok(bytes)
    }
    async fn write(&self, kind: &str, bytes: Bytes) -> io::Result<Digest> {
        let digest = Digest::from(blake3::hash(&bytes));
        #[cfg(test)]
        let _timer = crate::repository::time_payload_phase(match kind {
            "bao-packs" => "bao_pack_put",
            "bao-indexes" => "bao_index_put",
            _ => unreachable!(),
        });
        put_object(&self.objects, &self.path(kind, &digest), bytes, false)
            .await
            .map_err(io::Error::other)?;
        Ok(digest)
    }
    pub(super) async fn pack(
        &self,
        roots: &BTreeMap<BlobId, Bytes>,
    ) -> io::Result<BTreeMap<BlobId, Location>> {
        let (bytes, rows) = encode_pack(roots)?;
        let pack = self.write("bao-packs", bytes).await?;
        Ok(rows
            .into_iter()
            .map(|(blob, (offset, length))| {
                (
                    blob,
                    Location {
                        pack,
                        offset,
                        length,
                    },
                )
            })
            .collect())
    }
    pub(super) async fn get(&self, blob: BlobId, location: Location) -> io::Result<Bytes> {
        let bytes = self.read("bao-packs", location.pack, PACK_LIMIT).await?;
        let rows = decode_pack(&bytes)?;
        if rows.get(&blob) != Some(&(location.offset, location.length)) {
            return Err(invalid());
        }
        Ok(bytes.slice(location.offset as usize..(location.offset + location.length) as usize))
    }
    async fn node(&self, root: Digest, depth: usize) -> io::Result<Node> {
        #[cfg(test)]
        let mut timer = crate::repository::time_payload_phase("bao_index_read");
        let bytes = self
            .read("bao-indexes", root, 16 + LEAF_LIMIT * ROW)
            .await?;
        #[cfg(test)]
        if let Some(timer) = &mut timer {
            timer.record_bytes(bytes.len());
        }
        decode_node(&bytes, depth)
    }
    pub(super) async fn lookup(
        &self,
        mut root: Option<Digest>,
        blob: BlobId,
    ) -> io::Result<Option<Location>> {
        for depth in 0..=64 {
            let Some(digest) = root else { return Ok(None) };
            match self.node(digest, depth).await? {
                Node::Leaf(entries) => {
                    for key in entries.keys() {
                        for at in 0..depth {
                            if nibble(*key, at)? != nibble(blob, at)? {
                                return Err(invalid());
                            }
                        }
                    }
                    return Ok(entries.get(&blob).copied());
                }
                Node::Branch(children) => root = children[nibble(blob, depth)?],
            }
        }
        Err(invalid())
    }
    #[cfg(test)]
    async fn update(
        &self,
        root: Option<Digest>,
        changes: BTreeMap<BlobId, Option<Location>>,
        depth: usize,
    ) -> io::Result<Option<Digest>> {
        let (updated, plan) = self.prepare_update(root, changes, depth).await?;
        self.write_indexes(plan.nodes).await?;
        Ok(updated)
    }
    async fn prepare_update(
        &self,
        root: Option<Digest>,
        changes: BTreeMap<BlobId, Option<Location>>,
        depth: usize,
    ) -> io::Result<(Option<Digest>, IndexPlan)> {
        // Child identities depend only on the immutable bytes. The parent
        // can be encoded before the nodes are durable, but not published.
        let mut plan = IndexPlan::default();
        if changes.is_empty() {
            return Ok((root, plan));
        }
        let node = self.update_node(root, depth).await?;
        let updated = self.plan_update(node, changes, depth, &mut plan).await?;
        if updated == root {
            plan.nodes.clear();
        }
        Ok((updated, plan))
    }
    async fn update_node(&self, root: Option<Digest>, depth: usize) -> io::Result<Node> {
        match root {
            Some(root) => self.node(root, depth).await,
            None => Ok(Node::Leaf(BTreeMap::new())),
        }
    }
    async fn write_indexes(&self, nodes: Vec<Bytes>) -> io::Result<()> {
        futures::stream::iter(nodes)
            .map(|bytes| self.write("bao-indexes", bytes))
            .buffer_unordered(INDEX_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }
    fn plan_update<'a>(
        &'a self,
        node: Node,
        changes: BTreeMap<BlobId, Option<Location>>,
        depth: usize,
        plan: &'a mut IndexPlan,
    ) -> futures::future::BoxFuture<'a, io::Result<Option<Digest>>> {
        Box::pin(async move {
            let (mut children, changes) = match node {
                Node::Leaf(mut entries) => {
                    let query = *changes.first_key_value().ok_or_else(invalid)?.0;
                    for key in entries.keys() {
                        for at in 0..depth {
                            if nibble(*key, at)? != nibble(query, at)? {
                                return Err(invalid());
                            }
                        }
                    }
                    for (blob, location) in changes {
                        // This authenticated leaf already answers the old
                        // location lookup needed for pack compaction.
                        let old = match location {
                            Some(location) => entries.insert(blob, location),
                            None => entries.remove(&blob),
                        };
                        if let Some(old) = old
                            && Some(old) != location
                        {
                            plan.affected.insert(old.pack);
                        }
                    }
                    if entries.is_empty() {
                        return Ok(None);
                    }
                    if entries.len() <= LEAF_LIMIT {
                        return Ok(Some(queue_node(
                            encode_node(&Node::Leaf(entries), depth)?,
                            &mut plan.nodes,
                        )));
                    }
                    (
                        [None; 16],
                        entries.into_iter().map(|(k, v)| (k, Some(v))).collect(),
                    )
                }
                Node::Branch(children) => (*children, changes),
            };
            let mut partitions: [BTreeMap<BlobId, Option<Location>>; 16] = Default::default();
            for (blob, location) in changes {
                partitions[nibble(blob, depth)?].insert(blob, location);
            }
            // Read only changed siblings. Finish the group before descending
            // so concurrency never multiplies with depth. Consume leaves
            // first so only branch descriptors survive a deeper read.
            let changed = partitions
                .into_iter()
                .enumerate()
                .filter(|(_, changes)| !changes.is_empty());
            let mut updates = futures::stream::iter(changed)
                .map(|(at, changes)| {
                    let read = self.update_node(children[at], depth + 1);
                    async move { Ok::<_, io::Error>((at, read.await?, changes)) }
                })
                .buffered(INDEX_CONCURRENCY)
                .try_collect::<Vec<_>>()
                .await?;
            updates.sort_by_key(|(_, node, _)| matches!(node, Node::Branch(_)));
            for (at, node, changes) in updates {
                children[at] = self.plan_update(node, changes, depth + 1, plan).await?;
            }
            if children.iter().all(Option::is_none) {
                return Ok(None);
            }
            Ok(Some(queue_node(
                encode_node(&Node::Branch(Box::new(children)), depth)?,
                &mut plan.nodes,
            )))
        })
    }
    pub(super) async fn inventory(
        &self,
        root: Option<Digest>,
    ) -> io::Result<(BTreeMap<BlobId, Location>, HashSet<Path>)> {
        let mut entries = BTreeMap::new();
        let mut packs = HashSet::new();
        let indexes = self
            .visit_index(root, |blob, location| {
                packs.insert(location.pack);
                if entries.insert(blob, location).is_some() {
                    return Err(invalid());
                }
                Ok(())
            })
            .await?;
        let paths = indexes
            .into_iter()
            .map(|d| self.path("bao-indexes", &d))
            .chain(packs.into_iter().map(|d| self.path("bao-packs", &d)))
            .collect();
        Ok((entries, paths))
    }

    /// Visit every authenticated row, including packs the caller will ignore.
    /// Only siblings are read together. Keep branches on a depth-first stack
    /// and consume the leaves before moving to the next sibling group.
    async fn visit_index(
        &self,
        root: Option<Digest>,
        mut visit: impl FnMut(BlobId, Location) -> io::Result<()>,
    ) -> io::Result<HashSet<Digest>> {
        let concurrency = INDEX_CONCURRENCY;
        #[cfg(test)]
        let concurrency = bulk_compaction::inventory_limit(concurrency);
        #[cfg(test)]
        let _timer = crate::repository::time_payload_phase("bao_inventory");
        let mut visited = HashSet::new();
        let Some(root) = root else { return Ok(visited) };
        let mut pending = Vec::new();
        let mut siblings = vec![(root, Vec::new())];
        loop {
            for (digest, _) in &siblings {
                if !visited.insert(*digest) {
                    return Err(invalid());
                }
            }
            let mut reads = futures::stream::iter(siblings)
                .map(|(digest, prefix)| async move {
                    let node = self.node(digest, prefix.len()).await?;
                    Ok::<_, io::Error>((node, prefix))
                })
                .buffer_unordered(concurrency);
            while let Some((node, prefix)) = reads.try_next().await? {
                match node {
                    Node::Leaf(rows) => {
                        // Decoding enforces strictly ordered, unique IDs.
                        // Checking the entire prefix makes leaves disjoint.
                        for (blob, location) in rows {
                            for (depth, expected) in prefix.iter().enumerate() {
                                if nibble(blob, depth)? != *expected {
                                    return Err(invalid());
                                }
                            }
                            visit(blob, location)?;
                        }
                    }
                    Node::Branch(children) => pending.push((children, prefix)),
                }
            }
            let Some((children, prefix)) = pending.pop() else {
                break;
            };
            siblings = (*children)
                .into_iter()
                .enumerate()
                .filter_map(|(at, child)| {
                    let child = child?;
                    let mut path = prefix.clone();
                    path.push(at);
                    Some((child, path))
                })
                .collect();
        }
        Ok(visited)
    }
}

fn queue_node(bytes: Bytes, writes: &mut Vec<Bytes>) -> Digest {
    let digest = blake3::hash(&bytes).into();
    writes.push(bytes);
    digest
}

fn invalid() -> io::Error {
    io::Error::other(crate::blob::BlobIntegrityError::BaoMetadata {
        reason: "invalid packed Bao root or index".into(),
    })
}
fn nibble(blob: BlobId, depth: usize) -> io::Result<usize> {
    let byte = *blob
        .as_digest()
        .as_bytes()
        .get(depth / 2)
        .ok_or_else(invalid)?;
    Ok(usize::from(if depth.is_multiple_of(2) {
        byte >> 4
    } else {
        byte & 15
    }))
}
fn u32_at(bytes: &[u8]) -> io::Result<u32> {
    Ok(u32::from_le_bytes(bytes.try_into().map_err(|_| invalid())?))
}
fn digest(bytes: &[u8]) -> io::Result<Digest> {
    Digest::try_from(bytes).map_err(|_| invalid())
}

type PackRows = BTreeMap<BlobId, (u32, u32)>;
fn encode_pack(roots: &BTreeMap<BlobId, Bytes>) -> io::Result<(Bytes, PackRows)> {
    if roots.is_empty() {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    let mut rows = BTreeMap::new();
    for (blob, data) in roots {
        if data.len() > ROOT_LIMIT {
            return Err(invalid());
        }
        let offset = u32::try_from(bytes.len()).map_err(|_| invalid())?;
        rows.insert(*blob, (offset, data.len() as u32));
        bytes.extend_from_slice(data);
        if bytes.len() > PACK_LIMIT {
            return Err(invalid());
        }
    }
    for (blob, (offset, length)) in &rows {
        bytes.extend_from_slice(blob.as_digest().as_bytes());
        bytes.extend_from_slice(&offset.to_le_bytes());
        bytes.extend_from_slice(&length.to_le_bytes());
    }
    bytes.extend_from_slice(&(rows.len() as u32).to_le_bytes());
    bytes.extend_from_slice(PACK_MAGIC);
    if bytes.len() > PACK_LIMIT {
        return Err(invalid());
    }
    Ok((bytes.into(), rows))
}
fn decode_pack(bytes: &[u8]) -> io::Result<PackRows> {
    if bytes.len() < 12 || bytes.len() > PACK_LIMIT || &bytes[bytes.len() - 8..] != PACK_MAGIC {
        return Err(invalid());
    }
    let count = u32_at(&bytes[bytes.len() - 12..bytes.len() - 8])? as usize;
    let footer = count
        .checked_mul(PACK_ROW)
        .and_then(|n| n.checked_add(12))
        .ok_or_else(invalid)?;
    let start = bytes.len().checked_sub(footer).ok_or_else(invalid)?;
    if count == 0 {
        return Err(invalid());
    }
    let mut rows = BTreeMap::new();
    let mut end = 0;
    let mut previous = None;
    for row in bytes[start..bytes.len() - 12].chunks_exact(PACK_ROW) {
        let blob = BlobId::new(digest(&row[..32])?);
        let offset = u32_at(&row[32..36])?;
        let length = u32_at(&row[36..40])?;
        if previous.is_some_and(|previous| previous >= blob)
            || offset != end
            || length as usize > ROOT_LIMIT
        {
            return Err(invalid());
        }
        end = offset.checked_add(length).ok_or_else(invalid)?;
        if end as usize > start {
            return Err(invalid());
        }
        rows.insert(blob, (offset, length));
        previous = Some(blob);
    }
    if end as usize != start {
        return Err(invalid());
    }
    Ok(rows)
}

enum Node {
    Leaf(BTreeMap<BlobId, Location>),
    Branch(Box<[Option<Digest>; 16]>),
}
fn encode_node(node: &Node, depth: usize) -> io::Result<Bytes> {
    if depth > 64 {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    match node {
        Node::Leaf(rows) => {
            if rows.is_empty() || rows.len() > LEAF_LIMIT {
                return Err(invalid());
            }
            bytes.extend_from_slice(LEAF_MAGIC);
            bytes.extend_from_slice(&(depth as u32).to_le_bytes());
            bytes.extend_from_slice(&(rows.len() as u32).to_le_bytes());
            for (blob, location) in rows {
                bytes.extend_from_slice(blob.as_digest().as_bytes());
                bytes.extend_from_slice(location.pack.as_bytes());
                bytes.extend_from_slice(&location.offset.to_le_bytes());
                bytes.extend_from_slice(&location.length.to_le_bytes());
            }
        }
        Node::Branch(children) => {
            if depth == 64 || children.iter().all(Option::is_none) {
                return Err(invalid());
            }
            bytes.extend_from_slice(BRANCH_MAGIC);
            bytes.extend_from_slice(&(depth as u32).to_le_bytes());
            let mask = children
                .iter()
                .enumerate()
                .fold(0_u32, |mask, (at, child)| {
                    mask | ((child.is_some() as u32) << at)
                });
            bytes.extend_from_slice(&mask.to_le_bytes());
            for child in children.iter().flatten() {
                bytes.extend_from_slice(child.as_bytes());
            }
        }
    }
    Ok(bytes.into())
}
fn decode_node(bytes: &[u8], depth: usize) -> io::Result<Node> {
    if bytes.len() < 16 || depth > 64 || u32_at(&bytes[8..12])? as usize != depth {
        return Err(invalid());
    }
    let count = u32_at(&bytes[12..16])? as usize;
    if &bytes[..8] == LEAF_MAGIC {
        if count == 0 || count > LEAF_LIMIT || bytes.len() != 16 + count * ROW {
            return Err(invalid());
        }
        let mut rows = BTreeMap::new();
        let mut previous = None;
        for row in bytes[16..].chunks_exact(ROW) {
            let blob = BlobId::new(digest(&row[..32])?);
            let location = Location {
                pack: digest(&row[32..64])?,
                offset: u32_at(&row[64..68])?,
                length: u32_at(&row[68..72])?,
            };
            if previous.is_some_and(|previous| previous >= blob)
                || location.length as usize > ROOT_LIMIT
                || location
                    .offset
                    .checked_add(location.length)
                    .is_none_or(|end| end as usize > PACK_LIMIT)
            {
                return Err(invalid());
            }
            rows.insert(blob, location);
            previous = Some(blob);
        }
        Ok(Node::Leaf(rows))
    } else if &bytes[..8] == BRANCH_MAGIC {
        if depth == 64
            || count == 0
            || count > u16::MAX as usize
            || bytes.len() != 16 + count.count_ones() as usize * 32
        {
            return Err(invalid());
        }
        let mut children = [None; 16];
        let mut at = 16;
        for (slot, child) in children.iter_mut().enumerate() {
            if count & (1 << slot) != 0 {
                *child = Some(digest(&bytes[at..at + 32])?);
                at += 32;
            }
        }
        Ok(Node::Branch(Box::new(children)))
    } else {
        Err(invalid())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob(index: usize) -> BlobId {
        BlobId::new(blake3::hash(&index.to_le_bytes()).into())
    }
    fn storage() -> (Storage, Arc<object_store::memory::InMemory>) {
        let objects = Arc::new(object_store::memory::InMemory::new());
        (
            Storage::new(objects.clone(), Path::from("payloads")),
            objects,
        )
    }

    #[tokio::test]
    async fn index_plan_reports_only_displaced_packs_across_a_split() {
        let (store, _) = storage();
        let location = |i: usize| Location {
            pack: Digest::from([i as u8; 32]),
            offset: 0,
            length: 64,
        };
        let initial = (0..LEAF_LIMIT)
            .map(|i| (blob(i), Some(location(i))))
            .collect();
        let root = store.update(None, initial, 0).await.unwrap();
        let changes = BTreeMap::from([
            (blob(0), None),
            (blob(1), Some(location(200))),
            (blob(2), Some(location(2))),
            (blob(128), Some(location(128))),
            (blob(129), Some(location(129))),
            (blob(130), None),
        ]);
        let (next, plan) = store
            .prepare_update(root, changes.clone(), 0)
            .await
            .unwrap();
        assert_eq!(
            plan.affected,
            HashSet::from([location(0).pack, location(1).pack])
        );
        assert!(plan.nodes.len() > 1);
        store.write_indexes(plan.nodes).await.unwrap();
        let (same, repeated) = store.prepare_update(next, changes, 0).await.unwrap();
        assert_eq!(same, next);
        assert!(repeated.affected.is_empty());
        assert!(repeated.nodes.is_empty());
    }

    #[tokio::test]
    async fn mixed_depth_update_checks_changed_siblings_and_preserves_old_root() {
        use object_store::ObjectStoreExt;
        let (store, objects) = storage();
        let key = |prefix: u8, suffix: u8| {
            let mut digest = [0; 32];
            digest[0] = prefix;
            digest[1] = suffix;
            BlobId::new(digest.into())
        };
        let old = Location {
            pack: [1; 32].into(),
            offset: 0,
            length: 1,
        };
        let new = Location {
            pack: [2; 32].into(),
            ..old
        };
        // Prefix 0 branches again. Its siblings at 1 and 2 are leaves.
        let initial = (0..LEAF_LIMIT)
            .map(|i| key(0, i as u8))
            .chain([key(1, 0), key(0x10, 0), key(0x20, 0)])
            .map(|blob| (blob, Some(old)))
            .collect();
        let root = store.update(None, initial, 0).await.unwrap().unwrap();
        let Node::Branch(children) = store.node(root, 0).await.unwrap() else {
            panic!("expected split")
        };
        let path = store.path("bao-indexes", &children[1].unwrap());
        let bytes = objects.get(&path).await.unwrap().bytes().await.unwrap();
        let changes = BTreeMap::from([
            (key(0, 0), Some(new)),
            (key(1, 0), None),
            (key(0x10, 0), Some(new)),
            (key(0x30, 0), Some(new)),
        ]);
        objects.delete(&path).await.unwrap();
        assert!(
            store
                .prepare_update(Some(root), changes.clone(), 0)
                .await
                .is_err()
        );
        objects.put(&path, b"wrong".to_vec().into()).await.unwrap();
        assert!(
            store
                .prepare_update(Some(root), changes.clone(), 0)
                .await
                .is_err()
        );
        objects.put(&path, bytes.into()).await.unwrap();
        let (next, plan) = store
            .prepare_update(Some(root), changes.clone(), 0)
            .await
            .unwrap();
        assert_eq!(plan.affected, HashSet::from([old.pack]));
        store.write_indexes(plan.nodes).await.unwrap();
        let (mut expected, _) = store.inventory(Some(root)).await.unwrap();
        assert_eq!(expected.len(), LEAF_LIMIT + 3);
        for (blob, value) in changes {
            if let Some(value) = value {
                expected.insert(blob, value);
            } else {
                expected.remove(&blob);
            }
        }
        assert_eq!(store.inventory(next).await.unwrap().0, expected);
    }

    #[tokio::test]
    async fn root_updates_preserve_old_snapshots_and_remove_only_selected_entries() {
        let (store, _) = storage();
        for count in [1, 127, 128, 129, 257] {
            let roots: BTreeMap<_, _> = (0..count)
                .map(|i| (blob(i), Bytes::from(vec![i as u8; 64])))
                .collect();
            let locations = store.pack(&roots).await.unwrap();
            let original = store
                .update(
                    None,
                    locations.iter().map(|(k, v)| (*k, Some(*v))).collect(),
                    0,
                )
                .await
                .unwrap();
            let (inventory, paths) = store.inventory(original).await.unwrap();
            assert_eq!(inventory, locations);
            assert!(!paths.is_empty());
            for (key, data) in &roots {
                let location = store.lookup(original, *key).await.unwrap().unwrap();
                assert_eq!(store.get(*key, location).await.unwrap(), *data);
            }
            let removed: BTreeMap<_, _> = roots
                .keys()
                .copied()
                .take(count.div_ceil(2))
                .map(|key| (key, None))
                .collect();
            let updated = store.update(original, removed.clone(), 0).await.unwrap();
            for key in roots.keys() {
                assert!(store.lookup(original, *key).await.unwrap().is_some());
                assert_eq!(
                    store.lookup(updated, *key).await.unwrap().is_none(),
                    removed.contains_key(key)
                );
            }
            let empty = store
                .update(updated, roots.keys().map(|key| (*key, None)).collect(), 0)
                .await
                .unwrap();
            assert!(empty.is_none());
            assert_eq!(store.inventory(original).await.unwrap().0, locations);
        }
    }

    #[test]
    fn pack_limits_include_footer_and_allow_empty_root_objects() {
        for size in [0, 64, ROOT_LIMIT] {
            let max = (PACK_LIMIT - 12) / (size + PACK_ROW);
            for count in [max - 1, max, max + 1] {
                let roots = (0..count)
                    .map(|i| (blob(i), Bytes::from(vec![42; size])))
                    .collect();
                let encoded = encode_pack(&roots);
                assert_eq!(encoded.is_ok(), count <= max);
                if let Ok((bytes, rows)) = encoded {
                    assert_eq!(decode_pack(&bytes).unwrap(), rows);
                }
            }
        }
        assert!(encode_pack(&BTreeMap::new()).is_err());
        assert!(
            encode_pack(&BTreeMap::from([(
                blob(0),
                Bytes::from(vec![0; ROOT_LIMIT + 1])
            )]))
            .is_err()
        );
    }

    #[test]
    fn malformed_pack_counts_offsets_order_and_truncation_are_rejected() {
        let (bytes, _) = encode_pack(&BTreeMap::from([
            (blob(0), Bytes::from_static(b"one")),
            (blob(1), Bytes::from_static(b"two")),
        ]))
        .unwrap();
        for end in 0..bytes.len() {
            assert!(decode_pack(&bytes[..end]).is_err());
        }
        let mut invalid = bytes.to_vec();
        let count = invalid.len() - 12;
        invalid[count..count + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_pack(&invalid).is_err());
        for at in [6 + 32, 6 + 36, 6 + PACK_ROW + 32, 6 + PACK_ROW + 36] {
            let mut invalid = bytes.to_vec();
            invalid[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            assert!(decode_pack(&invalid).is_err());
        }
        let mut invalid = bytes.to_vec();
        invalid[6..6 + 2 * PACK_ROW].rotate_left(PACK_ROW);
        assert!(decode_pack(&invalid).is_err());
        let mut invalid = bytes.to_vec();
        invalid.push(0);
        assert!(decode_pack(&invalid).is_err());
    }

    #[tokio::test]
    async fn corrupt_or_missing_selected_objects_never_become_lookup_misses() {
        use object_store::ObjectStoreExt;
        let (store, objects) = storage();
        let locations = store
            .pack(&BTreeMap::from([(
                blob(0),
                Bytes::from_static(b"outboard"),
            )]))
            .await
            .unwrap();
        let location = locations[&blob(0)];
        let root = store
            .update(None, BTreeMap::from([(blob(0), Some(location))]), 0)
            .await
            .unwrap()
            .unwrap();
        objects
            .put(
                &store.path("bao-packs", &location.pack),
                b"corrupt".to_vec().into(),
            )
            .await
            .unwrap();
        assert!(store.get(blob(0), location).await.is_err());
        objects
            .delete(&store.path("bao-packs", &location.pack))
            .await
            .unwrap();
        assert!(store.get(blob(0), location).await.is_err());
        objects
            .put(
                &store.path("bao-indexes", &root),
                b"corrupt".to_vec().into(),
            )
            .await
            .unwrap();
        assert!(store.lookup(Some(root), blob(0)).await.is_err());
        objects
            .delete(&store.path("bao-indexes", &root))
            .await
            .unwrap();
        assert!(store.lookup(Some(root), blob(0)).await.is_err());
    }

    #[tokio::test]
    async fn catalog_location_must_match_authenticated_pack_footer() {
        let (store, _) = storage();
        let rows = store
            .pack(&BTreeMap::from([
                (blob(0), Bytes::from_static(b"one")),
                (blob(1), Bytes::from_static(b"two")),
            ]))
            .await
            .unwrap();
        assert!(store.get(blob(0), rows[&blob(1)]).await.is_err());
        let mut bad = rows[&blob(0)];
        bad.offset = u32::MAX;
        assert!(store.get(blob(0), bad).await.is_err());
    }

    #[test]
    fn malformed_nodes_reject_oversized_counts_and_depths() {
        let location = Location {
            pack: Digest::from([3; 32]),
            offset: 0,
            length: 64,
        };
        let bytes = encode_node(&Node::Leaf(BTreeMap::from([(blob(0), location)])), 0).unwrap();
        for end in 0..bytes.len() {
            assert!(decode_node(&bytes[..end], 0).is_err());
        }
        assert!(decode_node(&bytes, 1).is_err());
        let mut bad = bytes.to_vec();
        bad[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_node(&bad, 0).is_err());
        assert!(
            encode_node(
                &Node::Branch(Box::new([Some(Digest::from([1; 32])); 16])),
                64
            )
            .is_err()
        );
    }
}

type Pending = BTreeMap<BlobId, (u64, Option<Location>)>;

#[derive(Default)]
pub(super) struct Staging {
    serial: u64,
    roots: BTreeMap<BlobId, (u64, Bytes)>,
    pending: Pending,
}

impl Staging {
    fn next(&mut self) -> io::Result<u64> {
        self.serial = self.serial.checked_add(1).ok_or_else(invalid)?;
        Ok(self.serial)
    }
    fn bytes(&self) -> usize {
        12 + self
            .roots
            .values()
            .map(|(_, data)| PACK_ROW + data.len())
            .sum::<usize>()
    }
}

pub(super) struct PreparedSidecars {
    pub(super) root: Option<Digest>,
    pub(super) captured: BTreeMap<BlobId, u64>,
    pub(super) nodes: Vec<Bytes>,
}

impl PackedChunks {
    fn sidecar_storage(&self) -> Storage {
        Storage::new(self.object_store.clone(), self.base.clone())
    }
    fn sidecar_root(&self) -> Option<Digest> {
        self.index_catalog
            .lock()
            .unwrap()
            .root
            .as_ref()
            .and_then(|root| root.sidecars)
    }
    pub(crate) async fn put_sidecar(&self, blob: BlobId, bytes: Bytes) -> io::Result<()> {
        if bytes.len() > ROOT_LIMIT || !self.uses_state_catalog() {
            return Err(invalid());
        }
        let _writer = self.staging.writer().await;
        let full = {
            let staging = self.sidecars.lock().unwrap();
            staging.bytes() + PACK_ROW + bytes.len() > PACK_LIMIT
        };
        if full {
            self.flush_sidecars().await?;
        }
        let mut staging = self.sidecars.lock().unwrap();
        let serial = staging.next()?;
        staging.roots.insert(blob, (serial, bytes));
        self.index_dirty.store(true, Ordering::Release);
        Ok(())
    }
    pub(super) async fn flush_sidecars(&self) -> io::Result<()> {
        let roots = self.sidecars.lock().unwrap().roots.clone();
        if roots.is_empty() {
            return Ok(());
        }
        let values = roots
            .iter()
            .map(|(blob, (_, bytes))| (*blob, bytes.clone()))
            .collect();
        let locations = self.sidecar_storage().pack(&values).await?;
        let mut staging = self.sidecars.lock().unwrap();
        for (blob, (serial, _)) in roots {
            if staging
                .roots
                .get(&blob)
                .is_some_and(|(current, _)| *current == serial)
            {
                staging.roots.remove(&blob);
                staging
                    .pending
                    .insert(blob, (serial, Some(locations[&blob])));
            }
        }
        Ok(())
    }
    pub(crate) async fn sidecar(
        &self,
        blob: BlobId,
        catalog: Option<&[u8]>,
    ) -> io::Result<Option<Bytes>> {
        let root = if let Some(catalog) = catalog {
            decode_delta_catalog(&self.resolve_state_catalog(catalog).await?)?.sidecars
        } else {
            let pending = {
                let staging = self.sidecars.lock().unwrap();
                if let Some((_, bytes)) = staging.roots.get(&blob) {
                    return Ok(Some(bytes.clone()));
                }
                staging.pending.get(&blob).copied()
            };
            if let Some((_, location)) = pending {
                return match location {
                    Some(location) => Ok(Some(self.sidecar_storage().get(blob, location).await?)),
                    None => Ok(None),
                };
            }
            self.sidecar_root()
        };
        match self.sidecar_storage().lookup(root, blob).await? {
            Some(location) => Ok(Some(self.sidecar_storage().get(blob, location).await?)),
            None => Ok(None),
        }
    }
    pub(crate) fn remove_sidecars(
        &self,
        blobs: impl IntoIterator<Item = BlobId>,
    ) -> io::Result<()> {
        let mut staging = self.sidecars.lock().unwrap();
        for blob in blobs {
            self.index_dirty.store(true, Ordering::Release);
            let serial = staging.next()?;
            staging.roots.remove(&blob);
            staging.pending.insert(blob, (serial, None));
        }
        Ok(())
    }
    pub(super) fn has_pending_sidecars(&self) -> bool {
        let staging = self.sidecars.lock().unwrap();
        !staging.pending.is_empty() || !staging.roots.is_empty()
    }
    pub(super) async fn prepare_sidecars(
        &self,
        previous: Option<Digest>,
    ) -> io::Result<PreparedSidecars> {
        let storage = self.sidecar_storage();
        let changes = |pending: &Pending| {
            pending
                .iter()
                .map(|(blob, (_, location))| (*blob, *location))
                .collect()
        };
        let mut pending = self.sidecars.lock().unwrap().pending.clone();
        let (mut root, mut plan) = storage
            .prepare_update(previous, changes(&pending), 0)
            .await?;
        if !plan.affected.is_empty() {
            #[cfg(test)]
            let _timer = crate::repository::time_payload_phase("bao_compact");
            self.compact_sidecars(previous, &pending, plan.affected)
                .await?;
        }
        // Repacking can move other live blobs. A concurrent removal can
        // also change a serial. Never capture either with a stale plan.
        let changed = {
            let staging = self.sidecars.lock().unwrap();
            (staging.pending != pending).then(|| staging.pending.clone())
        };
        if let Some(latest) = changed {
            drop(plan.nodes);
            pending = latest;
            (root, plan) = storage
                .prepare_update(previous, changes(&pending), 0)
                .await?;
        }
        Ok(PreparedSidecars {
            root,
            nodes: plan.nodes,
            captured: pending
                .into_iter()
                .map(|(blob, (serial, _))| (blob, serial))
                .collect(),
        })
    }
    pub(super) async fn write_sidecar_indexes(&self, nodes: Vec<Bytes>) -> io::Result<()> {
        if nodes.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        let _timer = crate::repository::time_payload_phase("bao_index_flush");
        let storage = self.sidecar_storage();
        if let Some(local) = &self.local_durability
            && nodes.len() > 1
        {
            let entries = nodes.into_iter().map(|bytes| {
                let digest = Digest::from(blake3::hash(&bytes));
                (storage.path("bao-indexes", &digest), bytes)
            });
            return local
                .put_shards(
                    &kind_prefix(&self.base, "bao-indexes"),
                    entries,
                    INDEX_CONCURRENCY,
                )
                .await;
        }
        storage.write_indexes(nodes).await
    }
    pub(super) fn finish_sidecars(&self, captured: BTreeMap<BlobId, u64>) {
        let mut staging = self.sidecars.lock().unwrap();
        for (blob, serial) in captured {
            if staging
                .pending
                .get(&blob)
                .is_some_and(|(current, _)| *current == serial)
            {
                staging.pending.remove(&blob);
            }
        }
    }
    pub(crate) async fn sidecar_blobs(&self) -> io::Result<Vec<BlobId>> {
        let (mut entries, _) = self
            .sidecar_storage()
            .inventory(self.sidecar_root())
            .await?;
        let staging = self.sidecars.lock().unwrap();
        for (blob, (_, location)) in &staging.pending {
            match location {
                Some(location) => {
                    entries.insert(*blob, *location);
                }
                None => {
                    entries.remove(blob);
                }
            }
        }
        let mut ids: BTreeSet<_> = entries.into_keys().collect();
        ids.extend(staging.roots.keys().copied());
        Ok(ids.into_iter().collect())
    }
    pub(super) async fn mark_sidecars(
        &self,
        root: Option<Digest>,
        retained: &mut HashSet<Path>,
    ) -> io::Result<()> {
        retained.extend(self.sidecar_storage().inventory(root).await?.1);
        Ok(())
    }
}

impl PackedChunks {
    /// Stream descriptor-sized roots so page collection does not buffer every
    /// outboard or fetch packs containing only flat roots.
    pub(crate) fn sidecar_roots<'a>(
        &'a self,
        catalog: Option<&'a [u8]>,
        size: usize,
    ) -> futures::stream::BoxStream<'a, io::Result<Bytes>> {
        Box::pin(async_stream::try_stream! {
            let root = match catalog {
                Some(catalog) => decode_delta_catalog(&self.resolve_state_catalog(catalog).await?)?.sidecars,
                None => self.sidecar_root(),
            };
            let storage = self.sidecar_storage();
            let mut pending: Vec<_> = root.into_iter().map(|root| (root, Vec::<usize>::new())).collect();
            while let Some((root, prefix)) = pending.pop() {
                match storage.node(root, prefix.len()).await? {
                    Node::Leaf(rows) => {
                        for (blob, location) in rows {
                            for (depth, expected) in prefix.iter().enumerate() {
                                if nibble(blob, depth)? != *expected { Err(invalid())?; }
                            }
                            if location.length as usize == size {
                                yield storage.get(blob, location).await?;
                            }
                        }
                    }
                    Node::Branch(children) => {
                        for (at, child) in (*children).into_iter().enumerate() {
                            if let Some(child) = child {
                                let mut path = prefix.clone();
                                path.push(at);
                                pending.push((child, path));
                            }
                        }
                    }
                }
            }
            if catalog.is_none() {
                let (staged, pending) = {
                    let staging = self.sidecars.lock().unwrap();
                    (staging.roots.values().filter(|(_, bytes)| bytes.len() == size)
                        .map(|(_, bytes)| bytes.clone()).collect::<Vec<_>>(),
                     staging.pending.iter().filter_map(|(blob, (_, location))|
                        location.filter(|location| location.length as usize == size).map(|location| (*blob, location)))
                        .collect::<Vec<_>>())
                };
                for bytes in staged { yield bytes; }
                for (blob, location) in pending { yield storage.get(blob, location).await?; }
            }
        })
    }
    pub(super) async fn prune_orphan_sidecars(&self) -> io::Result<()> {
        if !self.uses_state_catalog() {
            return Ok(());
        }
        for blob in self.sidecar_blobs().await? {
            if !self.catalog_contains_manifest(blob).await?
                && self
                    .metadata(&ChunkId::new(*blob.as_digest()))
                    .await?
                    .is_none()
            {
                self.remove_sidecars([blob])?;
            }
        }
        Ok(())
    }
    pub(super) async fn reclaim_sidecars(&self, mark: Option<&PayloadPinMark>) -> io::Result<()> {
        let mut retained = HashSet::new();
        self.mark_sidecars(self.sidecar_root(), &mut retained)
            .await?;
        if let Some(mark) = mark {
            retained.extend(mark.retained.iter().cloned());
        }
        for kind in ["bao-packs", "bao-indexes"] {
            let mut listed = self.object_store.list(Some(&self.base.clone().join(kind)));
            let mut deletes = Vec::new();
            while let Some(object) = listed.try_next().await.map_err(io::Error::other)? {
                if !retained.contains(&object.location) {
                    deletes.push(object.location);
                }
                if deletes.len() == 256 {
                    self.delete_catalog_batch(
                        std::mem::take(&mut deletes),
                        mark.map(|mark| &mark.ledger),
                    )
                    .await?;
                }
            }
            if !deletes.is_empty() {
                self.delete_catalog_batch(deletes, mark.map(|mark| &mark.ledger))
                    .await?;
            }
        }
        Ok(())
    }
    async fn compact_sidecars(
        &self,
        previous: Option<Digest>,
        pending: &Pending,
        affected: HashSet<Digest>,
    ) -> io::Result<()> {
        let storage = self.sidecar_storage();
        // Read packs in digest order. Sibling reads may finish in any order,
        // so sort their surviving rows before choosing output boundaries.
        let mut by_pack: BTreeMap<_, Vec<_>> = affected
            .into_iter()
            .map(|pack| (pack, Vec::new()))
            .collect();
        storage
            .visit_index(previous, |blob, location| {
                if let Some(live) = by_pack.get_mut(&location.pack)
                    && pending
                        .get(&blob)
                        .is_none_or(|(_, next)| *next == Some(location))
                {
                    live.push((blob, location));
                }
                Ok(())
            })
            .await?;
        let mut roots = BTreeMap::new();
        let mut size = 12; // Count and pack magic.
        for (pack, mut live) in by_pack {
            if live.is_empty() {
                continue;
            }
            #[cfg(test)]
            let timer = crate::repository::time_payload_phase("bao_pack_read");
            let bytes = storage.read("bao-packs", pack, PACK_LIMIT).await?;
            let original = decode_pack(&bytes)?;
            #[cfg(test)]
            if let Some(mut timer) = timer {
                timer.record_bytes(bytes.len());
            }
            // Compare against the physical pack, not the progressively shrinking
            // index. Otherwise one-at-a-time removals never reach the threshold.
            if live.len() * 2 > original.len() {
                continue;
            }
            live.sort_unstable_by_key(|(blob, _)| *blob);
            for (blob, location) in live {
                if original.get(&blob) != Some(&(location.offset, location.length)) {
                    return Err(invalid());
                }
                let row = PACK_ROW + location.length as usize;
                if size + row > PACK_LIMIT {
                    self.stage_compacted_pack(&roots, pending).await?;
                    roots.clear();
                    size = 12;
                }
                // A slice would keep every source pack alive until the
                // output fills. Copy just the authenticated live bytes.
                let start = location.offset as usize;
                roots.insert(
                    blob,
                    Bytes::copy_from_slice(&bytes[start..start + location.length as usize]),
                );
                size += row;
            }
        }
        if !roots.is_empty() {
            self.stage_compacted_pack(&roots, pending).await?;
        }
        Ok(())
    }

    async fn stage_compacted_pack(
        &self,
        roots: &BTreeMap<BlobId, Bytes>,
        pending: &Pending,
    ) -> io::Result<()> {
        let locations = self.sidecar_storage().pack(roots).await?;
        let mut staging = self.sidecars.lock().unwrap();
        for (blob, location) in locations {
            if staging.pending.get(&blob) == pending.get(&blob)
                && !staging.roots.contains_key(&blob)
            {
                let serial = staging.next()?;
                staging.pending.insert(blob, (serial, Some(location)));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod publication_tests {
    use super::*;

    #[tokio::test]
    async fn compaction_rejects_an_unrelated_bad_leaf_before_repacking() {
        use object_store::ObjectStoreExt;
        let objects = Arc::new(object_store::memory::InMemory::new());
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let store = PackedChunks::open_with_state_catalog(
            objects.clone(),
            Path::default(),
            u64::MAX,
            0,
            &empty,
        )
        .await
        .unwrap();
        // The first pack occupies prefix 0. Only the inventory scan needs
        // prefix 1 when removing half of that first pack.
        let blob = |i: u8| {
            let mut digest = [0; 32];
            digest[0] = if i < 16 { 0 } else { 0x10 };
            digest[1] = i;
            BlobId::new(digest.into())
        };
        for i in 0..=128 {
            store
                .put_sidecar(blob(i), Bytes::from(vec![i]))
                .await
                .unwrap();
            if i == 15 {
                store.flush_sidecars().await.unwrap();
            }
        }
        let prepared = store.prepare_catalog().await.unwrap();
        let old = prepared.catalog().unwrap().to_vec();
        prepared.commit().unwrap();
        let root = store.sidecar_root().unwrap();
        let storage = store.sidecar_storage();
        let Node::Branch(children) = storage.node(root, 0).await.unwrap() else {
            panic!("expected split")
        };
        let other = children[1].unwrap();
        let path = storage.path("bao-indexes", &other);
        let original = storage
            .read("bao-indexes", other, 16 + LEAF_LIMIT * ROW)
            .await
            .unwrap();
        store.remove_sidecars((0..8).map(blob)).unwrap();
        let pending = store.sidecars.lock().unwrap().pending.clone();
        objects
            .put(&path, b"corrupt".to_vec().into())
            .await
            .unwrap();
        assert!(store.prepare_catalog().await.is_err());
        assert_eq!(store.sidecars.lock().unwrap().pending, pending);
        objects.delete(&path).await.unwrap();
        assert!(store.prepare_catalog().await.is_err());
        assert_eq!(store.sidecars.lock().unwrap().pending, pending);
        assert_eq!(store.sidecar_root(), Some(root));
        objects.put(&path, original.into()).await.unwrap();
        store.prepare_catalog().await.unwrap().commit().unwrap();
        assert!(store.sidecar(blob(0), None).await.unwrap().is_none());
        assert!(store.sidecar(blob(0), Some(&old)).await.unwrap().is_some());
        assert_eq!(
            store.sidecar(blob(8), None).await.unwrap().unwrap(),
            [8][..]
        );
    }

    #[tokio::test]
    async fn failed_local_index_split_keeps_the_old_catalog_and_retries_with_pins() {
        use crate::metadata::{
            DataPin, DataPinLease, MemoryPinStore, PinBindings, PinResource, PinScope, PinStore,
        };
        let directory = tempfile::tempdir().unwrap();
        let fs = object_store::local::LocalFileSystem::new_with_prefix(directory.path())
            .unwrap()
            .with_fsync(true);
        let ledger = Arc::new(MemoryPinStore::default());
        let pin = DataPinLease::acquire(
            ledger.clone(),
            DataPin {
                scope: PinScope::Staging,
                catalog: None,
                resources: BTreeSet::new(),
            },
        )
        .await
        .unwrap();
        let bindings = PinBindings::default();
        bindings.attach(&pin);
        let local = LocalDurability::new(fs.clone(), directory.path())
            .unwrap()
            .with_pins(bindings);
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let store = PackedChunks::open_with_initial_catalog(
            Arc::new(fs.clone()),
            Path::default(),
            u64::MAX,
            0,
            Some(&empty),
            Some(local),
        )
        .await
        .unwrap();
        let mut blobs = Vec::new();
        for i in 0..=LEAF_LIMIT {
            let mut digest = [0; 32];
            digest[0] = (i % 16) as u8 * 16;
            digest[1] = i as u8;
            let blob = BlobId::new(digest.into());
            store
                .put_sidecar(blob, Bytes::from_static(b"outboard"))
                .await
                .unwrap();
            blobs.push(blob);
        }
        store.flush().await.unwrap();
        let plan = store.prepare_sidecars(None).await.unwrap();
        assert_eq!(plan.nodes.len(), 17);
        let storage = store.sidecar_storage();
        // A directory at the exact destination allows temporary creation
        // and file sync to succeed, then forces the branch rename to fail.
        let branch = storage.path("bao-indexes", &plan.root.unwrap());
        let obstacle = fs.path_to_filesystem(&branch).unwrap();
        std::fs::create_dir_all(&obstacle).unwrap();
        assert!(store.prepare_catalog().await.is_err());
        assert!(
            store
                .sidecar(blobs[0], Some(&empty))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            fs.list(Some(&Path::from(INDEXES_KIND)))
                .try_next()
                .await
                .unwrap()
                .is_none()
        );
        std::fs::remove_dir(obstacle).unwrap();
        let prepared = store.prepare_catalog().await.unwrap();
        let inventory = ledger.inventory().await.unwrap();
        for node in plan.nodes {
            let path = storage.path("bao-indexes", &blake3::hash(&node).into());
            assert!(
                inventory.pins[pin.token()]
                    .resources
                    .contains(&PinResource::StorageObject(path.to_string()))
            );
        }
        prepared.commit().unwrap();
        for blob in blobs {
            assert_eq!(
                store.sidecar(blob, None).await.unwrap().unwrap(),
                b"outboard"[..]
            );
        }
    }

    #[tokio::test]
    async fn prepared_roots_abort_retry_and_preserve_pinned_catalog_view() {
        let objects = Arc::new(object_store::memory::InMemory::new());
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let store =
            PackedChunks::open_with_state_catalog(objects, Path::default(), 1024 * 1024, 0, &empty)
                .await
                .unwrap();
        let blob = BlobId::new(blake3::hash(b"blob").into());
        store
            .put_sidecar(blob, Bytes::from_static(b"first"))
            .await
            .unwrap();
        let aborted = store.prepare_catalog().await.unwrap();
        assert!(aborted.catalog().is_some());
        drop(aborted);
        assert_eq!(
            store.sidecar(blob, None).await.unwrap().unwrap(),
            b"first"[..]
        );
        assert!(store.sidecar(blob, Some(&empty)).await.unwrap().is_none());
        let first = store.prepare_catalog().await.unwrap();
        let catalog = first.catalog().unwrap().to_vec();
        first.commit().unwrap();
        store
            .put_sidecar(blob, Bytes::from_static(b"second"))
            .await
            .unwrap();
        let next = store.prepare_catalog().await.unwrap();
        assert_eq!(
            store.sidecar(blob, Some(&catalog)).await.unwrap().unwrap(),
            b"first"[..]
        );
        next.commit().unwrap();
        assert_eq!(
            store.sidecar(blob, None).await.unwrap().unwrap(),
            b"second"[..]
        );
        assert_eq!(
            store.sidecar(blob, Some(&catalog)).await.unwrap().unwrap(),
            b"first"[..]
        );
        store.remove_sidecars([blob]).unwrap();
        store.prepare_catalog().await.unwrap().commit().unwrap();
        assert!(store.sidecar(blob, None).await.unwrap().is_none());
        assert_eq!(
            store.sidecar(blob, Some(&catalog)).await.unwrap().unwrap(),
            b"first"[..]
        );
    }
    #[tokio::test]
    async fn sparse_packs_repack_live_roots_and_reclaim_only_after_publication() {
        let objects = Arc::new(object_store::memory::InMemory::new());
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let store = PackedChunks::open_with_state_catalog(
            objects.clone(),
            Path::default(),
            1024 * 1024,
            0,
            &empty,
        )
        .await
        .unwrap();
        let blobs: Vec<_> = (0..4u8)
            .map(|i| BlobId::new(blake3::hash(&[i]).into()))
            .collect();
        for blob in &blobs {
            store
                .put_sidecar(*blob, Bytes::from_static(b"root"))
                .await
                .unwrap();
        }
        let prepared = store.prepare_catalog().await.unwrap();
        let old = prepared.catalog().unwrap().to_vec();
        prepared.commit().unwrap();
        let old_location = store
            .sidecar_storage()
            .lookup(store.sidecar_root(), blobs[0])
            .await
            .unwrap()
            .unwrap();
        store.remove_sidecars(blobs[2..].iter().copied()).unwrap();
        let prepared = store.prepare_catalog().await.unwrap();
        store.reclaim_payloads(true, None).await.unwrap();
        assert!(store.sidecar(blobs[3], Some(&old)).await.unwrap().is_some());
        prepared.commit().unwrap();
        let next = store
            .sidecar_storage()
            .lookup(store.sidecar_root(), blobs[0])
            .await
            .unwrap()
            .unwrap();
        assert_ne!(old_location.pack, next.pack);
        store.reclaim_sidecars(None).await.unwrap();
        assert!(
            objects
                .head(
                    &store
                        .sidecar_storage()
                        .path("bao-packs", &old_location.pack)
                )
                .await
                .is_err()
        );
        for blob in &blobs[..2] {
            assert_eq!(
                store.sidecar(*blob, None).await.unwrap().unwrap(),
                b"root"[..]
            );
        }
        store.remove_sidecars(blobs[..2].iter().copied()).unwrap();
        store.prepare_catalog().await.unwrap().commit().unwrap();
        store.reclaim_sidecars(None).await.unwrap();
        assert!(
            objects
                .list(Some(&Path::from("bao-packs")))
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            objects
                .list(Some(&Path::from("bao-indexes")))
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
    }
    #[tokio::test]
    async fn gradual_deletion_and_replacement_compact_against_physical_capacity() {
        for replace in [false, true] {
            let objects = Arc::new(object_store::memory::InMemory::new());
            let empty = PackedChunks::empty_state_catalog().unwrap();
            let store = PackedChunks::open_with_state_catalog(
                objects,
                Path::default(),
                1024 * 1024,
                0,
                &empty,
            )
            .await
            .unwrap();
            let blobs: Vec<_> = (0..8u8)
                .map(|i| BlobId::new(blake3::hash(&[i]).into()))
                .collect();
            for blob in &blobs {
                store
                    .put_sidecar(*blob, Bytes::from_static(b"original"))
                    .await
                    .unwrap();
            }
            store.prepare_catalog().await.unwrap().commit().unwrap();
            let physical = store
                .sidecar_storage()
                .lookup(store.sidecar_root(), blobs[7])
                .await
                .unwrap()
                .unwrap()
                .pack;
            for (at, blob) in blobs[..4].iter().enumerate() {
                if replace {
                    store
                        .put_sidecar(*blob, Bytes::from_static(b"replacement"))
                        .await
                        .unwrap();
                } else {
                    store.remove_sidecars([*blob]).unwrap();
                }
                store.prepare_catalog().await.unwrap().commit().unwrap();
                let current = store
                    .sidecar_storage()
                    .lookup(store.sidecar_root(), blobs[7])
                    .await
                    .unwrap()
                    .unwrap()
                    .pack;
                assert_eq!(
                    current == physical,
                    at < 3,
                    "replace={replace}, removal={at}"
                );
            }
            for blob in &blobs[4..] {
                assert_eq!(
                    store.sidecar(*blob, None).await.unwrap().unwrap(),
                    b"original"[..]
                );
            }
        }
    }

    #[tokio::test]
    async fn abandoned_outboard_without_payload_is_pruned() {
        let objects = Arc::new(object_store::memory::InMemory::new());
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let store =
            PackedChunks::open_with_state_catalog(objects, Path::default(), 1024 * 1024, 0, &empty)
                .await
                .unwrap();
        let blob = BlobId::new(blake3::hash(b"abandoned").into());
        store
            .put_sidecar(blob, Bytes::from_static(b"root"))
            .await
            .unwrap();
        store.prepare_catalog().await.unwrap().commit().unwrap();
        store.prune_orphan_sidecars().await.unwrap();
        store.prepare_catalog().await.unwrap().commit().unwrap();
        assert!(store.sidecar(blob, None).await.unwrap().is_none());
    }
}

#[cfg(test)]
mod routing_tests {
    use super::*;
    #[tokio::test]
    async fn authenticated_but_misrouted_leaf_is_rejected() {
        let objects = Arc::new(object_store::memory::InMemory::new());
        let storage = Storage::new(objects, Path::default());
        let blob = BlobId::new(Digest::from([0; 32]));
        let location = Location {
            pack: Digest::from([1; 32]),
            offset: 0,
            length: 64,
        };
        let leaf = storage
            .write(
                "bao-indexes",
                encode_node(&Node::Leaf(BTreeMap::from([(blob, location)])), 1).unwrap(),
            )
            .await
            .unwrap();
        let mut children = [None; 16];
        children[1] = Some(leaf);
        let root = storage
            .write(
                "bao-indexes",
                encode_node(&Node::Branch(Box::new(children)), 0).unwrap(),
            )
            .await
            .unwrap();
        let query = BlobId::new(Digest::from([0x10; 32]));
        assert!(storage.lookup(Some(root), query).await.is_err());
        assert!(storage.inventory(Some(root)).await.is_err());
        assert!(
            storage
                .update(Some(root), BTreeMap::from([(query, None)]), 0)
                .await
                .is_err()
        );
    }
}
