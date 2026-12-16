//! Read Bao proofs and flat manifest rows on demand, with bounded buffers.

use super::{ChunkedBlobStore, manifest};
use crate::blob::chunked_reader::ChunkSource;
use crate::blob::{BlobReader, BlobStore};
use crate::digest::DIGEST_LEN;
use crate::error::Error;
use crate::wire::{MANIFEST_HEADER_BYTES, MANIFEST_ROW_BYTES, manifest_row_count_for_bytes};
use crate::{
    BlobId, ChunkId, Digest,
    blob::{BlobStreamReader, ChunkMeta, MAX_CHUNK_SIZE},
};
use bao_tree::{BaoTree, io::outboard::PreOrderOutboard};
use bytes::{Buf, Bytes};
use object_store::{ObjectStoreExt, path::Path};
use std::io;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

/// Flat manifest rows fetched per request once a read needs more of them.
pub(super) const MANIFEST_ROWS_PER_READ: u64 = 256;

/// A valid object length and the probe limit both end on row boundaries.
/// Consume the header in place, leaving only whole rows.
fn take_flat_header(length: u64, prefix: &mut Bytes) -> Result<u64, &'static str> {
    let count = manifest_row_count_for_bytes(length).ok_or("invalid manifest length")?;
    if prefix.get_u64_le() != count {
        return Err("invalid manifest count");
    }
    Ok(count)
}

pub(super) struct OutboardSource {
    inline: Option<Bytes>,
    paged: Option<super::pages::Cursor>,
    store: ChunkedBlobStore,
    path: Path,
    size: u64,
}

impl OutboardSource {
    pub async fn new(
        store: &ChunkedBlobStore,
        digest: &BlobId,
        size: u64,
        catalog: Option<&[u8]>,
    ) -> io::Result<Self> {
        let path = store.outboard_path(digest);
        // A single Bao group needs no outboard reads. Explicit preparation
        // may have stored an empty object, which some range APIs reject.
        if size == 0 {
            return Ok(Self {
                store: store.clone(),
                inline: None,
                path,
                size,
                paged: None,
            });
        }
        let inline = store.packed_outboard_root(digest, catalog).await?;
        let root = match &inline {
            Some(bytes) => super::pages::Root::decode(bytes)?,
            None => {
                super::pages::loose_descriptor(store, &path, super::pages::PageKind::Outboard)
                    .await?
            }
        };
        let paged = match root {
            Some(root) => {
                if root.span != size || root.kind != super::pages::PageKind::Outboard {
                    return Err(io::Error::other("outboard size mismatch"));
                }
                Some(super::pages::Cursor::new(store, root).await?)
            }
            None => None,
        };
        if paged.is_none()
            && inline
                .as_ref()
                .is_some_and(|bytes| bytes.len() as u64 != size)
        {
            return Err(io::Error::other("packed outboard size mismatch"));
        }
        Ok(Self {
            inline,
            store: store.clone(),
            path,
            size,
            paged,
        })
    }
}

impl iroh_io::AsyncSliceReader for OutboardSource {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        let end = offset
            .checked_add(len as u64)
            .filter(|end| *end <= self.size)
            .ok_or_else(|| io::Error::other("outboard read outside tree"))?;
        if let Some(paged) = &mut self.paged {
            return paged.read_at(offset, len).await;
        }
        if let Some(bytes) = &self.inline {
            return Ok(bytes.slice(offset as usize..end as usize));
        }
        self.store
            .object_store
            .get_range(&self.path, offset..end)
            .await
            .map_err(io::Error::other)
    }
    async fn size(&mut self) -> io::Result<u64> {
        Ok(self.size)
    }
}

struct ProofData {
    paged: Option<super::pages::Data>,
    store: ChunkedBlobStore,
    path: Path,
    blob: BlobId,
    count: u64,
    next_row: u64,
    rows: Bytes,
    bare: Option<ChunkMeta>,
    start: u64,
    current: Bytes,
    size: u64,
}

impl ProofData {
    async fn advance(&mut self) -> io::Result<bool> {
        let meta = if let Some(meta) = self.bare.take() {
            // The caller supplies the size of a bare blob. A bad hint
            // does not establish that stored metadata is damaged.
            if !(1..=MAX_CHUNK_SIZE).contains(&meta.size) {
                return Err(io::Error::other("invalid proof source chunk size"));
            }
            meta
        } else {
            if self.next_row == self.count {
                return Ok(false);
            }
            if self.rows.is_empty() {
                let count = (self.count - self.next_row).min(MANIFEST_ROWS_PER_READ);
                let begin =
                    MANIFEST_HEADER_BYTES as u64 + self.next_row * MANIFEST_ROW_BYTES as u64;
                // A misplaced batch can look like a malformed row. Check the
                // response against the original header before decoding it.
                let range = begin..begin + count * MANIFEST_ROW_BYTES as u64;
                let options = object_store::GetOptions::new().with_range(Some(range.clone()));
                let result = self
                    .store
                    .object_store
                    .get_opts(&self.path, options)
                    .await
                    .map_err(io::Error::other)?;
                if result.range != range
                    || manifest_row_count_for_bytes(result.meta.size) != Some(self.count)
                {
                    return Err(io::Error::other("inconsistent manifest batch range"));
                }
                let rows = result.bytes().await.map_err(io::Error::other)?;
                if rows.len() != count as usize * MANIFEST_ROW_BYTES {
                    return Err(io::Error::other("unexpected manifest batch length"));
                }
                self.rows = rows;
            }
            let row = &self.rows[..MANIFEST_ROW_BYTES];
            let (digest, size) = row.split_at(DIGEST_LEN);
            let size = u64::from_le_bytes(size.try_into().unwrap());
            if !(1..=MAX_CHUNK_SIZE).contains(&size) {
                return Err(manifest::invalid(self.blob, "invalid chunk size"));
            }
            let meta = ChunkMeta {
                digest: ChunkId::new(Digest::try_from(digest).map_err(io::Error::other)?),
                size,
            };
            self.rows.advance(MANIFEST_ROW_BYTES);
            self.next_row += 1;
            meta
        };
        self.start = self
            .start
            .checked_add(self.current.len() as u64)
            .ok_or_else(|| io::Error::other("manifest size overflow"))?;
        self.current = self.store.fetch_chunk(meta.digest, meta.size).await?;
        Ok(true)
    }
}

impl iroh_io::AsyncSliceReader for ProofData {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        let end = offset
            .checked_add(len as u64)
            .filter(|end| *end <= self.size)
            .ok_or_else(|| io::Error::other("proof data range outside file"))?;
        if let Some(paged) = &mut self.paged {
            return paged.read_at(offset, len).await;
        }
        if offset < self.start {
            return Err(io::Error::other("proof source cannot rewind"));
        }
        let mut result = Vec::with_capacity(len);
        let mut position = offset;
        while position < end {
            while position >= self.start + self.current.len() as u64 {
                if !self.advance().await? {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
            }
            let from = (position - self.start) as usize;
            let count = (end - position).min((self.current.len() - from) as u64) as usize;
            result.extend_from_slice(&self.current[from..from + count]);
            position += count as u64;
        }
        Ok(result.into())
    }
    async fn size(&mut self) -> io::Result<u64> {
        Ok(self.size)
    }
}

// Adapt the same frozen payload plan used by ordinary object readers.
struct ScopedProofData {
    reader: Box<dyn BlobReader>,
    size: u64,
}

impl iroh_io::AsyncSliceReader for ScopedProofData {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        offset
            .checked_add(len as u64)
            .filter(|end| *end <= self.size)
            .ok_or_else(|| io::Error::other("proof data range outside file"))?;
        self.reader.seek(io::SeekFrom::Start(offset)).await?;
        let mut bytes = vec![0; len];
        self.reader.read_exact(&mut bytes).await?;
        Ok(bytes.into())
    }

    async fn size(&mut self) -> io::Result<u64> {
        Ok(self.size)
    }
}

impl ChunkedBlobStore {
    pub(super) async fn scoped_proof_reader(
        &self,
        digest: &BlobId,
        size: u64,
        pin: crate::metadata::DataPinLease,
        catalog: Option<&[u8]>,
    ) -> Result<Option<Box<dyn BlobStreamReader>>, Error> {
        let Some(reader) = self.open_read_scoped(digest, pin.clone(), catalog).await? else {
            return Ok(None);
        };
        let tree = BaoTree::new(size, crate::verified::BLOCK_SIZE);
        let source = OutboardSource::new(self, digest, tree.outboard_size(), catalog).await?;
        let mut resources = std::collections::BTreeSet::new();
        if tree.outboard_size() > 0 {
            resources.insert(crate::metadata::PinResource::StorageObject(
                source.path.to_string(),
            ));
        }
        if let Some(cursor) = &source.paged {
            // Page GC traces descendants of retained page roots.
            resources.insert(crate::metadata::PinResource::StorageObject(
                cursor.pages.path(&cursor.root.hash).to_string(),
            ));
        }
        pin.protect(resources).await.map_err(io::Error::other)?;
        let outboard = PreOrderOutboard {
            root: bao_tree::blake3::Hash::from(*digest.digest().as_bytes()),
            tree,
            data: source,
        };
        Ok(Some(crate::verified::stream::produced(
            move |writer| async move {
                let _pin = pin;
                bao_tree::io::fsm::encode_ranges_validated(
                    ScopedProofData { reader, size },
                    outboard,
                    &bao_tree::ChunkRanges::all(),
                    iroh_io::TokioStreamWriter(writer),
                )
                .await
                .map_err(io::Error::other)
            },
        )))
    }

    // A full window cannot distinguish a bad stored header from a bad
    // object length in the range response. Confirm only on this error path.
    #[cold]
    async fn invalid_manifest_header(
        &self,
        path: &Path,
        blob: BlobId,
        observation: super::pages::ProbeMetadata,
        reason: &'static str,
    ) -> io::Error {
        if observation.length >= super::pages::FLAT_MANIFEST_BYTES as u64 {
            let meta = match manifest::diagnostic_head(self, path).await {
                Ok(meta) => meta,
                Err(error) => return error,
            };
            if meta.size != observation.length
                || meta.version != observation.version
                || meta.e_tag != observation.e_tag
            {
                return io::Error::other("inconsistent manifest metadata");
            }
        }
        manifest::invalid(blob, reason)
    }

    pub(super) async fn proof_reader(
        &self,
        digest: &BlobId,
        size: u64,
    ) -> Result<Option<Box<dyn BlobStreamReader>>, Error> {
        let path = self.blob_path(digest);
        use super::pages::LooseDescriptor;
        // One request classifies the manifest. It returns a paged descriptor,
        // or a flat manifest's length, count and leading rows: every row of a
        // manifest the writer keeps flat. Absence is observed once per open
        // and never cached: an open overlapping first publication may miss the
        // manifest, and a fresh open probes again.
        let probe = super::pages::probe_loose_descriptor(
            self,
            &path,
            super::pages::Probe::VerifiedManifest(digest),
        )
        .await?;
        let (paged, count, rows, bare) = match probe {
            LooseDescriptor::Paged(root) => {
                if root.span != size {
                    return Err(io::Error::other("manifest size mismatch").into());
                }
                let paged = super::pages::Data::new(self, root).await?;
                (Some(paged), 0, Bytes::new(), None)
            }
            LooseDescriptor::Flat {
                observation,
                mut prefix,
            } => match take_flat_header(observation.length, &mut prefix) {
                Ok(count) => (None, count, prefix, None),
                Err(reason) => {
                    return Err(self
                        .invalid_manifest_header(&path, *digest, observation, reason)
                        .await
                        .into());
                }
            },
            LooseDescriptor::Missing => {
                if !self.chunk_present(super::single_chunk_id(*digest)).await? {
                    return Ok(None);
                }
                let bare = ChunkMeta {
                    digest: super::single_chunk_id(*digest),
                    size,
                };
                (None, 0, Bytes::new(), Some(bare))
            }
        };
        let tree = BaoTree::new(size, crate::verified::BLOCK_SIZE);
        let outboard = PreOrderOutboard {
            root: bao_tree::blake3::Hash::from(*digest.digest().as_bytes()),
            tree,
            data: OutboardSource::new(self, digest, tree.outboard_size(), None).await?,
        };
        let data = ProofData {
            paged,
            store: self.clone(),
            path,
            blob: *digest,
            count,
            next_row: 0,
            rows,
            bare,
            start: 0,
            current: Bytes::new(),
            size,
        };
        Ok(Some(crate::verified::stream::produced(
            move |writer| async move {
                bao_tree::io::fsm::encode_ranges_validated(
                    data,
                    outboard,
                    &bao_tree::ChunkRanges::all(),
                    iroh_io::TokioStreamWriter(writer),
                )
                .await
                .map_err(io::Error::other)
            },
        )))
    }
}
