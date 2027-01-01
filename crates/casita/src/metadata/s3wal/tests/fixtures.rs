use super::*;

pub(super) async fn verified_blob(bytes: &[u8]) -> crate::VerifiedObject {
    use crate::format::{FormatLimits, FormatRegistry};

    let key = ObjectKey::blob(crate::BlobId::new(crate::Digest::hash(bytes)));
    let mut reader = Cursor::new(bytes.to_vec());
    FormatRegistry::builtin()
        .verify(
            &key,
            &mut reader as &mut dyn crate::PayloadReader,
            &FormatLimits::default(),
        )
        .await
        .unwrap()
}

pub(super) fn logical_key(index: u32) -> ObjectKey {
    ObjectKey::new(
        crate::NamespaceId::try_from("test.logical.v1").unwrap(),
        index.to_be_bytes().to_vec(),
    )
    .unwrap()
}

pub(super) fn logical_record(index: u32) -> ObjectRecord {
    let key = logical_key(index);
    let payload = crate::BlobId::new(crate::Digest::from(
        *blake3::hash(&index.to_le_bytes()).as_bytes(),
    ));
    ObjectRecord::new(key, payload, 4, Vec::new()).unwrap()
}
