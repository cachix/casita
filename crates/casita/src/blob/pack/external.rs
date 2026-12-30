//! Small state/pin witnesses for immutable local catalog roots.
use super::*;

const MAGIC: &[u8; 8] = b"casitae1";
const MAX_ROOT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ExternalCatalog {
    generation: u64,
    length: u64,
    pub(super) digest: Digest,
}

impl ExternalCatalog {
    pub(super) fn decode(bytes: &[u8]) -> io::Result<Option<Self>> {
        if !bytes.starts_with(MAGIC) {
            return Ok(None);
        }
        if bytes.len() != 56 {
            return Err(io::Error::other(
                "invalid external catalog reference length",
            ));
        }
        let generation = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let length = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        if generation == 0 || length == 0 || length > MAX_ROOT_BYTES {
            return Err(io::Error::other(
                "invalid external catalog reference bounds",
            ));
        }
        Ok(Some(Self {
            generation,
            length,
            digest: Digest::from(<[u8; 32]>::try_from(&bytes[24..]).unwrap()),
        }))
    }

    pub(super) fn encode(self) -> Bytes {
        let mut bytes = Vec::with_capacity(56);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&self.generation.to_le_bytes());
        bytes.extend_from_slice(&self.length.to_le_bytes());
        bytes.extend_from_slice(self.digest.as_bytes());
        bytes.into()
    }
}

impl PackedChunks {
    /// All dependencies and the root are durable before this witness may enter
    /// a SQLite transaction. Upload failure leaves the old witness authoritative.
    pub(crate) async fn externalize_state_catalog(&self, catalog: &[u8]) -> io::Result<Vec<u8>> {
        if ExternalCatalog::decode(catalog)?.is_some() {
            // Callers have already synchronized this authenticated witness.
            return Ok(catalog.to_vec());
        }
        self.publish_external_root(catalog, Vec::new()).await
    }

    pub(super) async fn publish_external_root(
        &self,
        catalog: &[u8],
        sidecar_nodes: Vec<Bytes>,
    ) -> io::Result<Vec<u8>> {
        let root = decode_delta_catalog(catalog)?;
        if catalog.len() as u64 > MAX_ROOT_BYTES {
            return Err(io::Error::other("external catalog root is too large"));
        }
        let reference = ExternalCatalog {
            generation: root.generation,
            length: catalog.len() as u64,
            digest: blake3::hash(catalog).into(),
        };
        #[cfg(test)]
        let timer = crate::repository::time_payload_phase("catalog_root");
        let mut publication = self.catalog_object_publication();
        let put = publication.put(reference.digest, Bytes::copy_from_slice(catalog));
        if self.local_durability.is_some() {
            // Local puts queue a hidden sibling. Its file sync can overlap
            // the index and marker, but its rename must follow both.
            put.await?;
            let (indexed, marked, prepared) = tokio::join!(
                self.write_sidecar_indexes(sidecar_nodes),
                self.mark_catalog_reclaim_due(),
                publication.collect_one()
            );
            indexed?;
            marked?;
            prepared?;
        } else {
            // Other backends publish immediately.
            self.write_sidecar_indexes(sidecar_nodes).await?;
            self.mark_catalog_reclaim_due().await?;
            put.await?;
        }
        publication.finish().await?;
        #[cfg(test)]
        drop(timer);
        #[cfg(test)]
        crate::blob::crash_tests::checkpoint("external-catalog-durable");
        Ok(reference.encode().to_vec())
    }
}

impl PackReader {
    /// Resolve one level only. A missing, corrupt, oversized or nested root is
    /// fatal: inventory discovery must never substitute unpublished objects.
    pub(super) async fn resolve_state_catalog(&self, catalog: &[u8]) -> io::Result<Bytes> {
        let Some(reference) = ExternalCatalog::decode(catalog)? else {
            return Ok(Bytes::copy_from_slice(catalog));
        };
        Ok(self.load_external_catalog(reference).await?.0)
    }

    /// Keep the authenticated, decoded root for callers replaying the catalog.
    pub(super) async fn load_external_catalog(
        &self,
        reference: ExternalCatalog,
    ) -> io::Result<(Bytes, DeltaCatalog)> {
        let path = sharded_path(&self.base, INDEXES_KIND, &reference.digest);
        self.read_counters
            .index_requests
            .fetch_add(1, Ordering::Relaxed);
        let result = self
            .object_store
            .get(&path)
            .await
            .map_err(io::Error::other)?;
        if result.meta.size != reference.length {
            return Err(io::Error::other("external catalog object length mismatch"));
        }
        let bytes = result.bytes().await.map_err(io::Error::other)?;
        let started = Instant::now();
        if bytes.len() as u64 != reference.length
            || Digest::from(blake3::hash(&bytes)) != reference.digest
        {
            return Err(io::Error::other(
                "external catalog object identity mismatch",
            ));
        }
        let root = decode_delta_catalog(&bytes)?;
        if root.generation != reference.generation {
            return Err(io::Error::other("external catalog generation mismatch"));
        }
        self.read_counters.index_hash_nanos.fetch_add(
            u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        Ok((bytes, root))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn local(root: &std::path::Path, catalog: &[u8]) -> Arc<PackedChunks> {
        let filesystem = object_store::local::LocalFileSystem::new_with_prefix(root).unwrap();
        let durability = LocalDurability::new(filesystem.clone(), root).unwrap();
        PackedChunks::open_with_initial_catalog(
            Arc::new(filesystem),
            Path::default(),
            u64::MAX,
            0,
            Some(catalog),
            Some(durability),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn failed_reclaim_marker_does_not_publish_a_prepared_root() {
        let directory = tempfile::tempdir().unwrap();
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let packed = local(directory.path(), &empty).await;
        let marker = directory.path().join(INDEX_RECLAIM_MARKER_NAME);
        std::fs::create_dir(&marker).unwrap();
        assert!(packed.externalize_state_catalog(&empty).await.is_err());

        let digest = Digest::from(blake3::hash(&empty));
        let path = sharded_path(&packed.base, INDEXES_KIND, &digest);
        let root = directory.path().join(path.as_ref());
        assert!(!root.exists());
        let parent = root.parent().unwrap();
        if parent.exists() {
            assert!(std::fs::read_dir(parent).unwrap().next().is_none());
        }

        std::fs::remove_dir(&marker).unwrap();
        let witness = packed.externalize_state_catalog(&empty).await.unwrap();
        assert!(marker.is_file());
        assert_eq!(
            packed
                .resolve_state_catalog(&witness)
                .await
                .unwrap()
                .as_ref(),
            empty
        );
    }

    #[tokio::test]
    async fn external_roots_follow_publication_abort_and_retention() {
        let directory = tempfile::tempdir().unwrap();
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let packed = local(directory.path(), &empty).await;
        let original = packed.externalize_state_catalog(&empty).await.unwrap();
        packed
            .synchronize_state_catalog(Some(&original))
            .await
            .unwrap();
        let original_ref = ExternalCatalog::decode(&original).unwrap().unwrap();
        packed.register_manifest(BlobId::new(blake3::hash(b"new manifest").into()));
        let aborted = packed.prepare_state_catalog().await.unwrap().unwrap();
        assert_eq!(aborted.len(), 56);
        packed
            .finish_state_catalog(CatalogOutcome::Aborted)
            .unwrap();
        let swept = packed.reclaim_catalog_objects(&[]).await.unwrap();
        assert_eq!(swept.deleted_objects, 1);
        assert_eq!(
            packed
                .resolve_state_catalog(&original)
                .await
                .unwrap()
                .as_ref(),
            empty
        );
        assert!(packed.resolve_state_catalog(&aborted).await.is_err());
        let next = packed.prepare_state_catalog().await.unwrap().unwrap();
        assert_eq!(next, aborted);
        packed
            .finish_state_catalog(CatalogOutcome::Committed)
            .unwrap();
        let swept = packed
            .reclaim_catalog_objects(&[original.clone().into()])
            .await
            .unwrap();
        assert_eq!(swept.deleted_objects, 0);
        assert_eq!(swept.retained_objects, 2);
        let historical = local(directory.path(), &original).await;
        assert!(
            !historical
                .catalog_contains_manifest(BlobId::new(blake3::hash(b"new manifest").into()))
                .await
                .unwrap()
        );
        assert!(
            local(directory.path(), &next)
                .await
                .catalog_contains_manifest(BlobId::new(blake3::hash(b"new manifest").into()))
                .await
                .unwrap()
        );
        drop(historical);
        let swept = packed.reclaim_catalog_objects(&[]).await.unwrap();
        assert_eq!(swept.deleted_objects, 1);
        assert!(
            packed
                .object_store
                .head(&sharded_path(
                    &packed.base,
                    INDEXES_KIND,
                    &original_ref.digest
                ))
                .await
                .is_err()
        );
        packed.resolve_state_catalog(&next).await.unwrap();
    }

    #[tokio::test]
    async fn external_root_reads_fail_closed() {
        let directory = tempfile::tempdir().unwrap();
        let empty = PackedChunks::empty_state_catalog().unwrap();
        let packed = local(directory.path(), &empty).await;
        let descriptor = packed.externalize_state_catalog(&empty).await.unwrap();
        let reference = ExternalCatalog::decode(&descriptor).unwrap().unwrap();
        let path = sharded_path(&packed.base, INDEXES_KIND, &reference.digest);
        let mut wrong_generation = reference;
        wrong_generation.generation += 1;
        assert!(
            packed
                .synchronize_state_catalog(Some(&wrong_generation.encode()))
                .await
                .is_err()
        );
        assert!(
            packed
                .resolve_state_catalog(&wrong_generation.encode())
                .await
                .is_err()
        );
        let mut wrong_length = reference;
        wrong_length.length += 1;
        assert!(
            packed
                .resolve_state_catalog(&wrong_length.encode())
                .await
                .is_err()
        );
        let mut corrupt = empty.clone();
        corrupt[0] ^= 1;
        packed
            .object_store
            .put(&path, Bytes::from(corrupt).into())
            .await
            .unwrap();
        assert!(
            packed
                .synchronize_state_catalog(Some(&descriptor))
                .await
                .is_err()
        );
        assert!(packed.resolve_state_catalog(&descriptor).await.is_err());
        packed.object_store.delete(&path).await.unwrap();
        assert!(packed.resolve_state_catalog(&descriptor).await.is_err());
        // A malformed witness cannot masquerade as a legacy inline root.
        assert!(packed.resolve_state_catalog(b"casitae1").await.is_err());
        let mut oversized = reference;
        oversized.length = MAX_ROOT_BYTES + 1;
        assert!(ExternalCatalog::decode(&oversized.encode()).is_err());
    }
}
