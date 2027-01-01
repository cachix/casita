use super::*;

#[test]
fn legacy_checkpoints_receive_generation_zero() {
    let mut state = StateData::empty().unwrap();
    state.generation = 123;
    let encoded = encode_state(&state).unwrap();
    assert_eq!(decode_state(&encoded).unwrap().generation, 123);
    let mut legacy = encoded;
    legacy[..STATE_MAGIC_V3.len()].copy_from_slice(STATE_MAGIC_V3);
    let generation_offset = STATE_MAGIC_V3.len() + 32;
    legacy.drain(generation_offset..generation_offset + 8);
    let decoded = decode_state(&legacy).unwrap();
    assert_eq!(decoded.generation, 0);
    assert_eq!(decoded.revision, state.revision);
}

#[test]
fn empty_state_encoding_round_trips() {
    let original = StateData::empty().unwrap();
    let decoded = decode_state(&encode_state(&original).unwrap()).unwrap();
    assert_eq!(decoded.revision, original.revision);
    assert_eq!(decoded.base_objects.object_count, 0);
    assert!(decoded.objects.is_empty());
    assert!(decoded.roots.is_empty());
    assert!(decoded.validated.is_empty());
    assert!(decoded.payload_catalog.starts_with(b"casitap1"));
}

#[test]
fn state_encoding_round_trips_payload_catalog() {
    let mut original = StateData::empty().unwrap();
    original.payload_catalog = b"exact v1 catalog root".to_vec();
    let encoded = encode_state(&original).unwrap();
    assert!(encoded.starts_with(STATE_MAGIC_V4));
    let decoded = decode_state(&encoded).unwrap();
    assert_eq!(decoded.payload_catalog, original.payload_catalog);
}

#[test]
fn state_encoding_rejects_truncation() {
    let state = StateData::empty().unwrap();
    let bytes = encode_state(&state).unwrap();
    for end in 0..bytes.len() {
        assert!(
            matches!(
                decode_state(&bytes[..end]),
                Err(MetadataError::Corruption(_))
            ),
            "truncated at {end}"
        );
    }
    assert!(matches!(
        decode_state(&bytes[..bytes.len() - 1]),
        Err(MetadataError::Corruption(message)) if message == "truncated s3wal state record"
    ));

    let mut trailing = bytes;
    trailing.push(0);
    assert!(matches!(
        decode_state(&trailing),
        Err(MetadataError::Corruption(message)) if message == "trailing bytes in s3wal state record"
    ));
}

#[test]
fn state_encoding_rejects_unknown_format() {
    let mut bytes = encode_state(&StateData::empty().unwrap()).unwrap();
    bytes[STATE_MAGIC_V3.len() - 2] = b'9';
    assert!(matches!(
        decode_state(&bytes),
        Err(MetadataError::Corruption(_))
    ));
}
