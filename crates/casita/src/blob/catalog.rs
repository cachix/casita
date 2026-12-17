//! Opaque payload catalog witnesses shared by metadata and blob stores.
use bytes::Bytes;
use std::fmt;

/// The exact encoded witness for a payload catalog, including an external
/// descriptor when the root lives in object storage. The payload backend
/// interprets and authenticates these bytes. Clones share the allocation.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Catalog(Bytes);

impl Catalog {
    /// The bytes to persist alongside the logical metadata.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Borrow the witness without losing the ability to share its storage.
    pub fn as_catalog_ref(&self) -> CatalogRef<'_> {
        CatalogRef(Storage::Shared(self))
    }

    /// Transfer ownership of the encoded witness.
    pub fn into_bytes(self) -> Bytes {
        self.0
    }

    /// Transfer the allocation when uniquely owned, copying only if necessary.
    pub fn into_vec(self) -> Vec<u8> {
        self.0.into()
    }

    /// Whether the encoded witness contains zero bytes.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The length of the encoded witness.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn shared_bytes(&self) -> &Bytes {
        &self.0
    }
}

impl From<Bytes> for Catalog {
    fn from(bytes: Bytes) -> Self {
        Self(bytes)
    }
}

impl From<Vec<u8>> for Catalog {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes.into())
    }
}

impl fmt::Debug for Catalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_catalog_ref().fmt(f)
    }
}

/// A borrowed catalog witness. A present witness can encode an empty catalog.
/// Absence is represented separately by the caller.
#[derive(Clone, Copy)]
pub struct CatalogRef<'a>(Storage<'a>);

#[derive(Clone, Copy)]
enum Storage<'a> {
    Shared(&'a Catalog),
    Borrowed(&'a [u8]),
}

impl<'a> CatalogRef<'a> {
    /// Return the exact bytes supplied by the backend.
    pub fn as_bytes(self) -> &'a [u8] {
        match self.0 {
            Storage::Shared(catalog) => catalog.as_bytes(),
            Storage::Borrowed(bytes) => bytes,
        }
    }

    /// Borrow a backend's encoded witness without allocating.
    pub fn from_bytes(bytes: &'a [u8]) -> Self {
        Self(Storage::Borrowed(bytes))
    }

    /// Share a catalog's backing allocation or copy a borrowed slice.
    pub fn into_owned(self) -> Catalog {
        match self.0 {
            Storage::Shared(catalog) => catalog.clone(),
            Storage::Borrowed(bytes) => Catalog(Bytes::copy_from_slice(bytes)),
        }
    }

    /// Whether the encoded witness contains zero bytes.
    pub fn is_empty(self) -> bool {
        self.as_bytes().is_empty()
    }

    /// The length of the encoded witness.
    pub fn len(self) -> usize {
        self.as_bytes().len()
    }

    /// Copy the encoded witness into a new buffer.
    pub fn to_vec(self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl PartialEq for CatalogRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        let left = self.as_bytes();
        let right = other.as_bytes();
        std::ptr::eq(left, right) || left == right
    }
}

impl Eq for CatalogRef<'_> {}

impl fmt::Debug for CatalogRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Catalog").field("len", &self.len()).finish()
    }
}

/// A payload catalog exactly as one metadata revision committed it.
///
/// Every successful metadata commit advances `metadata_generation`.
/// Payload stores can use it to order snapshots of the same repository.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct CommittedCatalog<'a> {
    pub catalog: CatalogRef<'a>,
    pub metadata_generation: u64,
}

#[cfg(test)]
impl<'a> CommittedCatalog<'a> {
    pub(crate) fn at_generation(bytes: &'a [u8], metadata_generation: u64) -> Self {
        Self {
            catalog: CatalogRef::from_bytes(bytes),
            metadata_generation,
        }
    }

    /// Assign a fresh generation in call order. Use explicit generations
    /// throughout a test when the ordering itself matters.
    pub(crate) fn next_test_snapshot(bytes: &'a [u8]) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};

        static GENERATION: AtomicU64 = AtomicU64::new(1);
        Self::at_generation(bytes, GENERATION.fetch_add(1, Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_is_shared_without_affecting_witness_identity() {
        let bytes = vec![1, 2, 3];
        let original = bytes.as_ptr();
        let catalog = Catalog::from(bytes);
        let shared = catalog.as_catalog_ref();
        let borrowed = CatalogRef::from_bytes(&[1, 2, 3]);
        assert_eq!(shared, borrowed);
        assert_ne!(shared, CatalogRef::from_bytes(&[1, 2]));
        assert_eq!(shared.into_owned().as_bytes().as_ptr(), original);
        assert_eq!(borrowed.into_owned(), catalog);
    }
}
