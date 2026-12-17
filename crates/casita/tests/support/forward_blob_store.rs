//! Forward pinning and proof operations shared by unit and integration test
//! stores. Each wrapper supplies its own publication, reader, and writer.

macro_rules! impl_blob_store {
    ($lib:ident, $field:ident, $store:ident $(<$param:ident>)? { $($method:item)* }) => {
        const _: () = {
            use $lib::experimental as api;

            #[async_trait::async_trait]
            impl $(<$param: api::BlobStore>)? api::BlobStore for $store $(<$param>)? {
                fn write_scope(&self) -> api::BackendWriteScope {
                    self.$field.write_scope()
                }

                fn begin_pinned_batch(
                    &self,
                    pin: api::DataPinLease,
                ) -> Result<api::BlobBatchGuard, api::Error> {
                    self.$field.begin_pinned_batch(pin)
                }

                async fn has(&self, digest: &api::BlobId) -> Result<bool, api::Error> {
                    self.$field.has(digest).await
                }

                async fn open_proof(
                    &self,
                    digest: &api::BlobId,
                    size: u64,
                ) -> Result<Option<Box<dyn api::BlobStreamReader>>, api::Error> {
                    self.$field.open_proof(digest, size).await
                }

                async fn open_proof_scoped(
                    &self,
                    digest: &api::BlobId,
                    size: u64,
                    pin: api::DataPinLease,
                    catalog: Option<&[u8]>,
                ) -> Result<Option<Box<dyn api::BlobStreamReader>>, api::Error> {
                    self.$field.open_proof_scoped(digest, size, pin, catalog).await
                }

                async fn open_read_scoped(
                    &self,
                    digest: &api::BlobId,
                    pin: api::DataPinLease,
                    catalog: Option<&[u8]>,
                ) -> Result<Option<Box<dyn api::BlobReader>>, api::Error> {
                    self.$field.open_read_scoped(digest, pin, catalog).await
                }

                async fn overwrite(
                    &self,
                    digest: &api::BlobId,
                    size: u64,
                    offset: u64,
                    replacement: &[u8],
                ) -> Result<(api::BlobId, bytes::Bytes), api::Error> {
                    self.$field.overwrite(digest, size, offset, replacement).await
                }

                $($method)*
            }
        };
    };
}
pub(crate) use impl_blob_store;
