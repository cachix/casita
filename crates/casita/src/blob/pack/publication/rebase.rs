//! Rebuild sharded catalog bases from an index or a stream of immutable runs.

use super::*;

impl PackedChunks {
    async fn stage_catalog_root_overlay(
        &self,
        root: &DeltaCatalog,
        base: &ShardedIndexBase,
    ) -> io::Result<CatalogRunReaders> {
        let mut staged = Vec::with_capacity(root.runs.len() + root.deltas.len());
        let mut references = root.runs.values().cloned().collect::<Vec<_>>();
        references.sort_unstable_by_key(|reference| reference.first_generation);
        for mut reference in references {
            if let Some(query) = reference.query.as_mut()
                && query.routing.is_empty()
            {
                query.routing = base
                    .map
                    .run_routing
                    .get(&reference.digest)
                    .cloned()
                    .ok_or_else(|| io::Error::other("catalog rebase map is missing run routing"))?;
            }
            staged.push(self.stage_catalog_run(reference).await?);
        }
        let delta_first = root
            .generation
            .checked_sub(root.deltas.len() as u64)
            .and_then(|generation| generation.checked_add(1))
            .ok_or_else(|| io::Error::other("catalog rebase delta generations underflow"))?;
        for (ordinal, delta) in root.deltas.iter().enumerate() {
            let generation = delta_first + ordinal as u64;
            let run = CatalogRun {
                first_generation: generation,
                last_generation: generation,
                delta: delta.clone(),
            };
            let encoded = encode_catalog_run(&run)?;
            let reference = CatalogRunRef {
                digest: Digest::from(blake3::hash(&encoded)),
                first_generation: generation,
                last_generation: generation,
                encoded_bytes: encoded.len() as u64,
                query: Some(catalog_run_query_ref(&encoded)?),
            };
            staged.push(stage_bytes(&encoded, reference)?);
        }
        staged.sort_unstable_by_key(|run| run.reference.first_generation);
        tokio::task::spawn_blocking(move || {
            let prepared = merge_staged_runs(&staged)?;
            stage_file(prepared.file, prepared.reference)?.into_readers()
        })
        .await
        .map_err(io::Error::other)?
    }

    /// Fold one frozen run epoch into the immutable shard base without ever
    /// constructing the repository-wide Index. At most one old shard, one new
    /// shard, the changed-pack routing set, and small iterator buffers are live.
    pub(in crate::blob::pack) async fn rebase_catalog_shards_streaming(
        &self,
        root: &DeltaCatalog,
        old: &ShardedIndexBase,
    ) -> io::Result<ShardedIndexBase> {
        self.mark_catalog_reclaim_due().await?;
        let mut overlay = self.stage_catalog_root_overlay(root, old).await?;
        let changed_packs = overlay
            .changed_packs()
            .iter()
            .copied()
            .collect::<HashSet<_>>();
        let base_entries = old
            .map
            .chunks
            .iter()
            .map(|shard| shard.entries)
            .sum::<u64>();
        let shard_bits = old.map.shard_bits.max(recommended_shard_bits(
            base_entries.saturating_add(overlay.chunk_entries()),
            DEFAULT_SHARD_TARGET_BYTES,
        )?);
        let expansion = shard_bits - old.map.shard_bits;
        let parent_ref = |refs: &[ShardRef], prefix: u32| {
            let parent = prefix >> expansion;
            refs.binary_search_by_key(&parent, |reference| reference.prefix)
                .ok()
                .map(|at| refs[at])
        };
        let prefix_count = 1_u32 << shard_bits;
        let mut publication = self.catalog_object_publication();

        let mut chunk_refs = Vec::new();
        let mut next_chunk = overlay.next_chunk()?;
        for prefix in 0..prefix_count {
            let has_overlay = next_chunk.as_ref().is_some_and(|entry| {
                digest_prefix(entry.digest.as_digest(), shard_bits)
                    .is_ok_and(|known| known == prefix)
            });
            let parent = parent_ref(&old.map.chunks, prefix);
            if parent.is_none() && !has_overlay {
                continue;
            }
            let mut entries = if let Some(reference) = parent {
                let bytes = self.load_catalog_shard(reference).await?;
                decode_chunk_shard(&bytes, reference.prefix)?
                    .into_iter()
                    .filter(|entry| {
                        !changed_packs.contains(&entry.location.pack)
                            && digest_prefix(entry.digest.as_digest(), shard_bits)
                                .is_ok_and(|known| known == prefix)
                    })
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            while next_chunk.as_ref().is_some_and(|entry| {
                digest_prefix(entry.digest.as_digest(), shard_bits)
                    .is_ok_and(|known| known == prefix)
            }) {
                entries.push(next_chunk.take().expect("matched streamed chunk"));
                next_chunk = overlay.next_chunk()?;
            }
            if !entries.is_empty() {
                let (reference, bytes) =
                    encode_chunk_shard_object(shard_bits, prefix, &mut entries)?;
                publication.put(reference.digest, bytes).await?;
                chunk_refs.push(reference);
            }
        }
        if next_chunk.is_some() {
            return Err(io::Error::other("streamed chunk lies outside shard width"));
        }

        let mut manifest_refs = Vec::new();
        let mut next_added = overlay.next_added_manifest()?;
        let mut next_removed = overlay.next_removed_manifest()?;
        for prefix in 0..prefix_count {
            let added_here = next_added.as_ref().is_some_and(|manifest| {
                digest_prefix(manifest.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            });
            let removed_here = next_removed.as_ref().is_some_and(|manifest| {
                digest_prefix(manifest.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            });
            let parent = parent_ref(&old.map.manifests, prefix);
            if parent.is_none() && !added_here && !removed_here {
                continue;
            }
            let mut removed = HashSet::new();
            while next_removed.as_ref().is_some_and(|manifest| {
                digest_prefix(manifest.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            }) {
                removed.insert(next_removed.take().expect("matched removed manifest"));
                next_removed = overlay.next_removed_manifest()?;
            }
            let mut manifests = if let Some(reference) = parent {
                let bytes = self.load_catalog_shard(reference).await?;
                list_manifest_shard(&bytes, reference.prefix)?
                    .into_iter()
                    .filter(|manifest| {
                        !removed.contains(manifest)
                            && digest_prefix(manifest.as_digest(), shard_bits)
                                .is_ok_and(|known| known == prefix)
                    })
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            while next_added.as_ref().is_some_and(|manifest| {
                digest_prefix(manifest.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            }) {
                manifests.push(next_added.take().expect("matched added manifest"));
                next_added = overlay.next_added_manifest()?;
            }
            manifests.sort_unstable();
            manifests.dedup();
            if !manifests.is_empty() {
                let (reference, bytes) =
                    encode_manifest_shard_object(shard_bits, prefix, &manifests)?;
                publication.put(reference.digest, bytes).await?;
                manifest_refs.push(reference);
            }
        }
        if next_added.is_some() || next_removed.is_some() {
            return Err(io::Error::other(
                "streamed manifest lies outside shard width",
            ));
        }

        let mut pack_refs = Vec::new();
        let mut next_pack = overlay.next_pack()?;
        let mut next_removed_pack = overlay.next_removed_pack()?;
        let mut next_superseded = overlay.next_superseded()?;
        for prefix in 0..prefix_count {
            let present_here = next_pack.as_ref().is_some_and(|(pack, _)| {
                digest_prefix(pack.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            });
            let removed_here = next_removed_pack.as_ref().is_some_and(|pack| {
                digest_prefix(pack.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            });
            let superseded_here = next_superseded.as_ref().is_some_and(|pack| {
                digest_prefix(pack.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            });
            let parent = parent_ref(&old.map.packs, prefix);
            if parent.is_none() && !present_here && !removed_here && !superseded_here {
                continue;
            }
            while next_removed_pack.as_ref().is_some_and(|pack| {
                digest_prefix(pack.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            }) {
                next_removed_pack = overlay.next_removed_pack()?;
            }
            let mut merged = Index::default();
            if let Some(reference) = parent {
                let bytes = self.load_catalog_shard(reference).await?;
                let base = decode_pack_shard(&bytes, reference.prefix, reference.entries)?;
                for (pack, entries) in base.packs {
                    if changed_packs.contains(&pack)
                        || digest_prefix(pack.as_digest(), shard_bits)? != prefix
                    {
                        continue;
                    }
                    let pack_len = base.pack_lengths.get(&pack).copied().unwrap_or_default();
                    merged.add_pack_metadata(pack, pack_len, entries);
                    if let Some(dead) = base.tombstoned.get(&pack) {
                        merged.tombstoned.insert(pack, dead.clone());
                    }
                    if let Some(records) = base.tombstone_records.get(&pack) {
                        merged.tombstone_records.insert(pack, records.clone());
                    }
                }
                merged
                    .superseded
                    .extend(base.superseded.into_iter().filter(|pack| {
                        !changed_packs.contains(pack)
                            && digest_prefix(pack.as_digest(), shard_bits)
                                .is_ok_and(|known| known == prefix)
                    }));
            }
            while next_pack.as_ref().is_some_and(|(pack, _)| {
                digest_prefix(pack.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            }) {
                let (pack, single) = next_pack.take().expect("matched streamed pack");
                let entries = single.packs.get(&pack).cloned().ok_or_else(|| {
                    io::Error::other("streamed pack record contains the wrong pack")
                })?;
                merged.add_pack_metadata(
                    pack,
                    single.pack_lengths.get(&pack).copied().unwrap_or_default(),
                    entries,
                );
                if let Some(dead) = single.tombstoned.get(&pack) {
                    merged.tombstoned.insert(pack, dead.clone());
                }
                if let Some(records) = single.tombstone_records.get(&pack) {
                    merged.tombstone_records.insert(pack, records.clone());
                }
                next_pack = overlay.next_pack()?;
            }
            while next_superseded.as_ref().is_some_and(|pack| {
                digest_prefix(pack.as_digest(), shard_bits).is_ok_and(|known| known == prefix)
            }) {
                merged
                    .superseded
                    .insert(next_superseded.take().expect("matched superseded pack"));
                next_superseded = overlay.next_superseded()?;
            }
            if !merged.packs.is_empty() || !merged.superseded.is_empty() {
                let (reference, bytes) = encode_pack_shard_object(shard_bits, prefix, &merged)?;
                publication.put(reference.digest, bytes).await?;
                pack_refs.push(reference);
            }
        }
        if next_pack.is_some() || next_removed_pack.is_some() || next_superseded.is_some() {
            return Err(io::Error::other("streamed pack lies outside shard width"));
        }

        let map = Arc::new(ShardMap {
            shard_bits,
            chunks: chunk_refs,
            manifests: manifest_refs,
            packs: pack_refs,
            run_routing: BTreeMap::new(),
        });
        let map_bytes = encode_shard_map(&map)?;
        let map_digest = Digest::from(blake3::hash(&map_bytes));
        publication.put(map_digest, map_bytes).await?;
        publication.finish().await?;
        Ok(ShardedIndexBase { map })
    }

    pub(super) async fn rebase_catalog_shards(
        &self,
        candidate: &Index,
        lazy: &LazyCatalogOverlay,
    ) -> io::Result<ShardedIndexBase> {
        // Write the persistent cleanup hint before any new immutable object. A
        // process crash at any later point therefore leaves startup maintenance
        // enough information to collect both superseded and never-published
        // shards.
        self.mark_catalog_reclaim_due().await?;
        let mut publication = self.catalog_object_publication();
        let Some(old) = &lazy.base else {
            let shard_bits =
                recommended_shard_bits(candidate.chunks.len() as u64, DEFAULT_SHARD_TARGET_BYTES)?;
            let encoded = encode_index_shards(candidate, shard_bits)?;
            for (digest, bytes) in encoded.objects {
                publication.put(digest, bytes).await?;
            }
            let map = Arc::new(decode_shard_map(&encoded.map)?);
            publication.put(encoded.map_digest, encoded.map).await?;
            publication.finish().await?;
            return Ok(ShardedIndexBase { map });
        };

        let base_entries = old
            .map
            .chunks
            .iter()
            .map(|shard| shard.entries)
            .sum::<u64>();
        let added_entries = lazy
            .changed_packs
            .iter()
            .filter_map(|pack| candidate.packs.get(pack))
            .map(|entries| entries.len() as u64)
            .sum::<u64>();
        let shard_bits = old.map.shard_bits.max(recommended_shard_bits(
            base_entries.saturating_add(added_entries),
            DEFAULT_SHARD_TARGET_BYTES,
        )?);
        let expansion = shard_bits - old.map.shard_bits;

        let expanded = |refs: &[ShardRef]| {
            let mut prefixes = BTreeSet::new();
            for reference in refs {
                let first = reference.prefix << expansion;
                for suffix in 0..(1_u32 << expansion) {
                    prefixes.insert(first | suffix);
                }
            }
            prefixes
        };
        let parent_ref = |refs: &[ShardRef], prefix: u32| {
            let parent = prefix >> expansion;
            refs.binary_search_by_key(&parent, |reference| reference.prefix)
                .ok()
                .map(|at| refs[at])
        };

        let mut overlay_chunks: BTreeMap<u32, Vec<IndexedLocation>> = BTreeMap::new();
        for pack in &lazy.changed_packs {
            if candidate.superseded.contains(pack) {
                continue;
            }
            let Some(entries) = candidate.packs.get(pack) else {
                continue;
            };
            let pack_len = candidate
                .pack_lengths
                .get(pack)
                .copied()
                .unwrap_or_default();
            let dead = candidate.tombstoned.get(pack);
            for entry in entries {
                if dead.is_some_and(|dead| dead.contains(&entry.digest)) {
                    continue;
                }
                overlay_chunks
                    .entry(digest_prefix(entry.digest.as_digest(), shard_bits)?)
                    .or_default()
                    .push(IndexedLocation {
                        digest: entry.digest,
                        location: Location {
                            pack: *pack,
                            pack_len,
                            offset: entry.offset,
                            framed_len: entry.framed_len,
                            uncompressed_len: entry.uncompressed_len,
                        },
                    });
            }
        }
        let mut chunk_prefixes = expanded(&old.map.chunks);
        chunk_prefixes.extend(overlay_chunks.keys().copied());
        let mut chunk_refs = Vec::new();
        for prefix in chunk_prefixes {
            let mut entries = if let Some(reference) = parent_ref(&old.map.chunks, prefix) {
                let bytes = self.load_catalog_shard(reference).await?;
                decode_chunk_shard(&bytes, reference.prefix)?
                    .into_iter()
                    .filter(|entry| {
                        !lazy.changed_packs.contains(&entry.location.pack)
                            && digest_prefix(entry.digest.as_digest(), shard_bits)
                                .is_ok_and(|known| known == prefix)
                    })
                    .collect()
            } else {
                Vec::new()
            };
            entries.extend(overlay_chunks.remove(&prefix).unwrap_or_default());
            if entries.is_empty() {
                continue;
            }
            let (reference, bytes) = encode_chunk_shard_object(shard_bits, prefix, &mut entries)?;
            publication.put(reference.digest, bytes).await?;
            chunk_refs.push(reference);
        }

        let local_manifests = candidate.manifests.sorted_ids();
        let mut overlay_manifests: BTreeMap<u32, Vec<BlobId>> = BTreeMap::new();
        for manifest in &local_manifests {
            overlay_manifests
                .entry(digest_prefix(manifest.as_digest(), shard_bits)?)
                .or_default()
                .push(*manifest);
        }
        let mut manifest_prefixes = expanded(&old.map.manifests);
        manifest_prefixes.extend(overlay_manifests.keys().copied());
        let local_manifest_set = local_manifests.iter().copied().collect::<HashSet<_>>();
        let mut manifest_refs = Vec::new();
        for prefix in manifest_prefixes {
            let mut manifests = if let Some(reference) = parent_ref(&old.map.manifests, prefix) {
                let bytes = self.load_catalog_shard(reference).await?;
                list_manifest_shard(&bytes, reference.prefix)?
                    .into_iter()
                    .filter(|manifest| {
                        !lazy.removed_manifests.contains(manifest)
                            && !local_manifest_set.contains(manifest)
                            && digest_prefix(manifest.as_digest(), shard_bits)
                                .is_ok_and(|known| known == prefix)
                    })
                    .collect()
            } else {
                Vec::new()
            };
            manifests.extend(overlay_manifests.remove(&prefix).unwrap_or_default());
            manifests.sort_unstable();
            manifests.dedup();
            if manifests.is_empty() {
                continue;
            }
            let (reference, bytes) = encode_manifest_shard_object(shard_bits, prefix, &manifests)?;
            publication.put(reference.digest, bytes).await?;
            manifest_refs.push(reference);
        }

        let mut overlay_packs: BTreeMap<u32, Vec<PackId>> = BTreeMap::new();
        for pack in &lazy.changed_packs {
            if candidate.packs.contains_key(pack) || candidate.superseded.contains(pack) {
                overlay_packs
                    .entry(digest_prefix(pack.as_digest(), shard_bits)?)
                    .or_default()
                    .push(*pack);
            }
        }
        let mut pack_prefixes = expanded(&old.map.packs);
        pack_prefixes.extend(overlay_packs.keys().copied());
        let mut pack_refs = Vec::new();
        for prefix in pack_prefixes {
            let mut merged = Index::default();
            if let Some(reference) = parent_ref(&old.map.packs, prefix) {
                let bytes = self.load_catalog_shard(reference).await?;
                let base = decode_pack_shard(&bytes, reference.prefix, reference.entries)?;
                for (pack, entries) in base.packs {
                    if lazy.changed_packs.contains(&pack)
                        || digest_prefix(pack.as_digest(), shard_bits)? != prefix
                    {
                        continue;
                    }
                    let pack_len = base.pack_lengths.get(&pack).copied().unwrap_or_default();
                    merged.add_pack_metadata(pack, pack_len, entries);
                    if let Some(dead) = base.tombstoned.get(&pack) {
                        merged.tombstoned.insert(pack, dead.clone());
                    }
                    if let Some(records) = base.tombstone_records.get(&pack) {
                        merged.tombstone_records.insert(pack, records.clone());
                    }
                }
                merged
                    .superseded
                    .extend(base.superseded.into_iter().filter(|pack| {
                        !lazy.changed_packs.contains(pack)
                            && digest_prefix(pack.as_digest(), shard_bits)
                                .is_ok_and(|known| known == prefix)
                    }));
            }
            for pack in overlay_packs.remove(&prefix).unwrap_or_default() {
                if let Some(entries) = candidate.packs.get(&pack) {
                    merged.add_pack_metadata(
                        pack,
                        candidate
                            .pack_lengths
                            .get(&pack)
                            .copied()
                            .unwrap_or_default(),
                        entries.clone(),
                    );
                    if let Some(dead) = candidate.tombstoned.get(&pack) {
                        merged.tombstoned.insert(pack, dead.clone());
                    }
                    if let Some(records) = candidate.tombstone_records.get(&pack) {
                        merged.tombstone_records.insert(pack, records.clone());
                    }
                }
                if candidate.superseded.contains(&pack) {
                    merged.superseded.insert(pack);
                }
            }
            if merged.packs.is_empty() && merged.superseded.is_empty() {
                continue;
            }
            let (reference, bytes) = encode_pack_shard_object(shard_bits, prefix, &merged)?;
            publication.put(reference.digest, bytes).await?;
            pack_refs.push(reference);
        }

        let map = Arc::new(ShardMap {
            shard_bits,
            chunks: chunk_refs,
            manifests: manifest_refs,
            packs: pack_refs,
            run_routing: BTreeMap::new(),
        });
        let map_bytes = encode_shard_map(&map)?;
        let map_digest = Digest::from(blake3::hash(&map_bytes));
        publication.put(map_digest, map_bytes).await?;
        publication.finish().await?;
        Ok(ShardedIndexBase { map })
    }
}
