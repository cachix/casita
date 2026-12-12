//! Immutable reads using existing collection protection and short metadata views.

use super::*;

/// Protected immutable objects without a persistent metadata snapshot.
/// Clones and opened payloads share the admitted generation's protection.
/// Roots and mutable application metadata require a [`RetainedReader`] instead.
/// Queries reject objects born after this reader's generation, even if another
/// writer has since published them. Local and memory stores support this API.
#[derive(Clone)]
pub struct ObjectReader {
    inner: Arc<Inner>,
}

struct Inner {
    repository: BuiltinRepository,
    generation: RepositoryGeneration,
    _protection: Arc<dyn Send + Sync>,
}

impl ObjectReader {
    pub(super) fn new(
        repository: BuiltinRepository,
        generation: RepositoryGeneration,
        protection: Arc<dyn Send + Sync>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                repository,
                generation,
                _protection: protection,
            }),
        }
    }

    /// Latest commit generation whose immutable objects are protected.
    pub fn generation(&self) -> RepositoryGeneration {
        self.inner.generation
    }

    /// Look up one object. Missing objects and objects newer than this reader
    /// return `None`.
    pub async fn object(&self, key: &ObjectKey) -> Result<Option<ObjectRecord>, Error> {
        Ok(self
            .object_batch(std::slice::from_ref(key))
            .await?
            .pop()
            .flatten())
    }

    /// Read records in input order, preserving duplicates and missing entries.
    /// Each call releases its metadata transaction before returning.
    pub async fn object_batch(
        &self,
        keys: &[ObjectKey],
    ) -> Result<Vec<Option<ObjectRecord>>, Error> {
        self.inner
            .repository
            .metadata()
            .object_batch_created_through(keys, self.inner.generation.get())
            .await
            .app()
    }

    /// Look up protected object handles in one batch. Order, duplicate keys and
    /// absent/future entries match [`Self::object_batch`]. Each handle can open
    /// verified payloads without another metadata lookup. It retains this
    /// reader's protection without retaining a database cursor or payload I/O.
    pub async fn objects(&self, keys: &[ObjectKey]) -> Result<Vec<Option<ProtectedObject>>, Error> {
        Ok(self
            .object_batch(keys)
            .await?
            .into_iter()
            .map(|record| {
                record.map(|record| ProtectedObject {
                    record,
                    inner: self.inner.clone(),
                })
            })
            .collect())
    }

    /// Open a seekable payload while sharing this reader's collection protection.
    pub async fn open(&self, key: &ObjectKey) -> Result<Option<Reader>, Error> {
        let Some(record) = self.object(key).await? else {
            return Ok(None);
        };
        open_record(&self.inner, record).await.map(Some)
    }

    /// Open a sequential payload that authenticates bytes before returning them.
    /// Missing or corrupt proofs fail verification, as for a retained reader.
    pub async fn open_verified(&self, key: &ObjectKey) -> Result<Option<VerifiedReader>, Error> {
        let Some(record) = self.object(key).await? else {
            return Ok(None);
        };
        open_verified_record(&self.inner.repository, record, self.inner.clone())
            .await
            .map(Some)
    }
}

/// An immutable record bound to the collection protection that admitted it.
/// Created by [`ObjectReader::objects`]; [`Self::open`] and
/// [`Self::open_verified`] reuse this verified metadata without querying it
/// again. Verified reads still authenticate every payload byte. Clones and
/// opened streams keep the same protection alive.
#[derive(Clone)]
pub struct ProtectedObject {
    record: ObjectRecord,
    inner: Arc<Inner>,
}

impl ProtectedObject {
    /// Immutable logical metadata selected by the protected batch lookup.
    pub fn record(&self) -> &ObjectRecord {
        &self.record
    }

    /// Open a seekable payload without another metadata lookup. Like
    /// [`ObjectReader::open`], it does not authenticate payload bytes; use
    /// [`Self::open_verified`] for that. A missing payload is an error.
    pub async fn open(&self) -> Result<Reader, Error> {
        open_record(&self.inner, self.record.clone()).await
    }

    /// Open a sequential reader that authenticates every byte before returning it.
    /// A missing or damaged payload is an error, even though the record exists.
    pub async fn open_verified(&self) -> Result<VerifiedReader, Error> {
        open_verified_record(
            &self.inner.repository,
            self.record.clone(),
            self.inner.clone(),
        )
        .await
    }
}

/// Open a seekable payload that shares the reader's collection protection.
async fn open_record(inner: &Arc<Inner>, record: ObjectRecord) -> Result<Reader, Error> {
    let payload = inner
        .repository
        .payloads()
        .open_read(&record.payload())
        .await
        .map_err(RepositoryError::Payload)
        .app()?
        .ok_or(RepositoryError::MissingPayload(record.payload()))
        .app()?;
    Ok(Reader {
        record,
        inner: payload,
        _hold: Some(inner.clone()),
        nar_health: crate::nar::store::ReadHealth::new(inner.repository.nar_store.clone()),
    })
}
