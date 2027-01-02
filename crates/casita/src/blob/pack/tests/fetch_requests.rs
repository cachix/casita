use super::*;

#[tokio::test]
async fn planned_requests_preserve_consumer_order_duplicates_and_cached_frames() {
    use object_store::memory::InMemory;

    let objects = Arc::new(InMemory::new());
    let packed = PackedChunks::open_with_cache(objects.clone(), Path::default(), 256 * 1024, 128)
        .await
        .unwrap();
    let packs = [9, 3, 7].map(|n| PackId::new(Digest::from([n; 32])));
    for (pack, bytes) in packs
        .iter()
        .zip([&b"aaaabbbb"[..], &b"cccc"[..], &b"xxddddxx"[..]])
    {
        objects
            .put(
                &pack_path(&Path::default(), pack),
                Bytes::copy_from_slice(bytes).into(),
            )
            .await
            .unwrap();
    }
    let chunks: Vec<_> = [1, 2, 3, 4, 1, 5]
        .into_iter()
        .map(|n| ChunkMeta {
            digest: ChunkId::new(Digest::from([n; 32])),
            size: 4,
        })
        .collect();
    let frozen = [
        (1, 0, 4, 8),
        (2, 1, 0, 4),
        (3, 0, 0, 8),
        (4, 2, 2, 8),
        (5, 1, 0, 4),
    ]
    .into_iter()
    .map(|(n, pack, offset, pack_len)| {
        (
            ChunkId::new(Digest::from([n; 32])),
            FrozenChunk(Location {
                pack: packs[pack],
                pack_len,
                offset,
                framed_len: 4,
                uncompressed_len: 4,
            }),
        )
    })
    .collect();
    packed
        .fetch
        .cache
        .lock()
        .unwrap()
        .insert(chunks[5].digest, b"warm");
    let context = Arc::new(Context {
        packed: packed.reader(),
        plan: ReadPlan {
            chunks: chunks.clone(),
            frozen,
            _pin: None,
        },
        decode: ByteBudget::new(BUFFER_BYTES),
    });
    let frames = context.demand(0..chunks.len()).await.unwrap();
    assert_eq!(frames.len(), chunks.len());
    for ((frame, chunk), expected) in frames
        .iter()
        .zip(&chunks)
        .zip([b"bbbb", b"cccc", b"aaaa", b"dddd", b"bbbb", b"warm"])
    {
        assert_eq!(frame.chunk.digest, chunk.digest);
        assert_eq!(frame.bytes.as_ref(), expected);
    }
    assert!(frames[..5].iter().all(|frame| frame.missed));
    assert!(!frames[5].missed);
    let stats = packed.read_stats();
    assert_eq!(stats.chunk_range_requests, 3);
    assert_eq!(stats.chunk_range_bytes, 16);
    assert_eq!(packed.fetch.requests.available_permits(), 4);
    drop(frames);
    assert!(packed.fetch.buffers.try_reserve(BUFFER_BYTES).is_some());
}

#[tokio::test]
async fn parked_pump_allows_another_demand() {
    use object_store::{
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };
    use std::time::Duration;
    for count in [3usize, 4] {
        let objects = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let packed =
            PackedChunks::open_with_cache(objects.clone(), Path::default(), 64 * 1024, 2 << 20)
                .await
                .unwrap();
        let mut chunks = Vec::new();
        let mut encoded = Vec::new();
        for index in 0..7u8 {
            let mut bytes = vec![0; 1 << 20];
            blake3::Hasher::new()
                .update(&[index])
                .finalize_xof()
                .fill(&mut bytes);
            let chunk = ChunkMeta {
                digest: ChunkId::new(blake3::hash(&bytes).into()),
                size: bytes.len() as u64,
            };
            let frame = Bytes::from(zstd::encode_all(bytes.as_slice(), 0).unwrap());
            assert_eq!(WINDOW_BYTES as usize / frame.len(), 15);
            packed.put(chunk.clone(), frame.clone()).await.unwrap();
            chunks.push(chunk);
            encoded.push(frame);
        }
        packed.flush().await.unwrap();
        let frozen = packed.freeze_manifest(&chunks).await.unwrap().unwrap();
        let mut cache = Cache::new(2 << 20);
        cache.insert(chunks[0].digest, &encoded[0]);
        *packed.fetch.cache.lock().unwrap() = cache;
        // Each full window contains fifteen frames. Cache hits fill the
        // channel before the two windows doing real range I/O start.
        // Chunk 0 supplies the initial demand and two cached windows.
        // Chunk 1 repeats in a single range. The last window queues one
        // range per distinct pack, just below or at the four-permit limit.
        let mut plan = vec![chunks[0].clone(); 31];
        plan.extend(vec![chunks[1].clone(); 15]);
        plan.extend_from_slice(&chunks[2..2 + count]);
        let make_context = |chunks| {
            Arc::new(Context {
                packed: packed.reader(),
                plan: ReadPlan {
                    frozen: frozen.clone(),
                    chunks,
                    _pin: None,
                },
                decode: ByteBudget::new(BUFFER_BYTES),
            })
        };
        let parked = make_context(plan);
        let other = make_context(vec![chunks[6].clone()]);
        let requests = packed.fetch.requests.clone();
        // Leave one permit for the first miss. The last window queues
        // its requests while that miss is still in flight.
        let held = requests.clone().acquire_many_owned(3).await.unwrap();
        objects.config_mut(|c| c.wait_get_per_call = Duration::from_millis(30));
        let before = packed.read_stats().chunk_range_bytes;
        // Stop after the first window. The second fills the channel and
        // the pump blocks delivering the first uncached window.
        let mut frames = parked.frames(0, false);
        for _ in 0..16 {
            let frame = frames.try_next().await.unwrap().unwrap();
            assert_eq!(frame.bytes, encoded[0]);
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while packed.read_stats().chunk_range_bytes == before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first uncached window never completed");
        // Release all permits held by the test. A second reader must
        // progress without any further polls of the first reader.
        drop(held);
        let result = tokio::time::timeout(Duration::from_secs(2), other.demand(0..1)).await;
        let read = result
            .unwrap_or_else(|_| panic!("second reader starved with {count} queued requests"))
            .unwrap();
        assert_eq!(read[0].bytes, encoded[6]);
        drop(read);
        drop(frames);
        crate::metadata::flush_repository_leases().await.unwrap();
        assert_eq!(requests.available_permits(), 4);
        assert!(packed.fetch.buffers.try_reserve(BUFFER_BYTES).is_some());
    }
}
