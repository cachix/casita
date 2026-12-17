//! Encode catalog candidates and persist their immutable dependencies.

use super::*;

impl PackedChunks {
    pub(super) async fn build_background_rebase_catalog(
        &self,
        candidate: &Index,
        mutations: &IndexMutations,
        previous: &IndexCatalogWitness,
        ready: &ShardedIndexBase,
    ) -> Result<(IndexCatalogWitness, Bytes, ShardedIndexBase), object_store::Error> {
        let generation =
            previous
                .generation
                .checked_add(1)
                .ok_or_else(|| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: "pack index catalog generation overflow".into(),
                })?;
        let mut installed = ready.clone();
        let mut root = DeltaCatalog {
            sidecars: None,
            generation,
            base: CatalogBase::Inline(Bytes::new()),
            runs: BTreeMap::new(),
            deltas: Vec::new(),
        };
        let mut loaded_runs = BTreeMap::new();
        let delta = if mutations.is_empty() {
            None
        } else {
            Some(
                encode_index_mutations(candidate, mutations).map_err(|error| {
                    object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    }
                })?,
            )
        };
        if let Some(delta) = delta {
            if !delta_catalog_needs_compaction(&root, &delta) {
                root.deltas.push(delta);
            } else {
                let run = CatalogRun {
                    first_generation: generation,
                    last_generation: generation,
                    delta,
                };
                let encoded =
                    encode_catalog_run(&run).map_err(|error| object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    })?;
                let mut query = catalog_run_query_ref(&encoded).map_err(|error| {
                    object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    }
                })?;
                let digest = Digest::from(blake3::hash(&encoded));
                self.mark_catalog_reclaim_due().await.map_err(|error| {
                    object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    }
                })?;
                self.put_catalog_object(digest, encoded.clone())
                    .await
                    .map_err(|error| object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    })?;
                let mut map = (*ready.map).clone();
                map.run_routing.insert(digest, query.routing.clone());
                query.routing = Bytes::new();
                let map_bytes =
                    encode_shard_map(&map).map_err(|error| object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    })?;
                let map_digest = Digest::from(blake3::hash(&map_bytes));
                self.put_catalog_object(map_digest, map_bytes)
                    .await
                    .map_err(|error| object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    })?;
                installed = ShardedIndexBase { map: Arc::new(map) };
                root.runs.insert(
                    0,
                    CatalogRunRef {
                        digest,
                        first_generation: generation,
                        last_generation: generation,
                        encoded_bytes: encoded.len() as u64,
                        query: Some(query),
                    },
                );
                loaded_runs.insert(0, run);
            }
        }
        let map =
            encode_shard_map(&installed.map).map_err(|error| object_store::Error::Generic {
                store: "pack index catalog",
                source: Box::new(error),
            })?;
        root.base = CatalogBase::Sharded {
            root: Digest::from(blake3::hash(&map)),
            shard_bits: installed.map.shard_bits,
        };
        let catalog =
            encode_delta_catalog(&root).map_err(|error| object_store::Error::Generic {
                store: "pack index catalog",
                source: Box::new(error),
            })?;
        Ok((
            IndexCatalogWitness {
                version: previous.version.clone(),
                external: None,
                pointer_digest: previous.pointer_digest,
                generation,
                root: Some(root),
                runs: loaded_runs,
                prepared_rebase: None,
                prepared_map: None,
            },
            catalog,
            installed,
        ))
    }

    async fn externalize_catalog_run_routing(
        &self,
        base: &CatalogBase,
        refs: &mut BTreeMap<u8, CatalogRunRef>,
        current: Option<&ShardMap>,
    ) -> io::Result<(CatalogBase, Option<ShardedIndexBase>)> {
        let CatalogBase::Sharded { shard_bits, .. } = base else {
            return Ok((base.clone(), None));
        };
        let current =
            current.ok_or_else(|| io::Error::other("sharded catalog has no loaded map"))?;
        if current.shard_bits != *shard_bits {
            return Err(io::Error::other("sharded catalog map width changed"));
        }
        let mut map = current.clone();
        let previous_routing = std::mem::take(&mut map.run_routing);
        for reference in refs.values_mut() {
            let Some(query) = reference.query.as_mut() else {
                continue;
            };
            let routing = if query.routing.is_empty() {
                previous_routing
                    .get(&reference.digest)
                    .cloned()
                    .ok_or_else(|| io::Error::other("catalog run has no external routing"))?
            } else {
                query.routing.clone()
            };
            let mut authenticated = query.clone();
            authenticated.routing = routing.clone();
            decode_catalog_run_routing(&authenticated)?;
            map.run_routing.insert(reference.digest, routing);
            query.routing = Bytes::new();
        }
        let encoded = encode_shard_map(&map)?;
        let digest = Digest::from(blake3::hash(&encoded));
        self.put_catalog_object(digest, encoded).await?;
        let installed = ShardedIndexBase { map: Arc::new(map) };
        Ok((
            CatalogBase::Sharded {
                root: digest,
                shard_bits: *shard_bits,
            },
            Some(installed),
        ))
    }

    pub(in crate::blob::pack) async fn build_index_catalog(
        &self,
        candidate: &Index,
        delta: Option<&[u8]>,
        force: bool,
        synchronous_rebase: bool,
        witness: &IndexCatalogWitness,
        lazy: &LazyCatalogOverlay,
    ) -> Result<(IndexCatalogWitness, Bytes), object_store::Error> {
        if force && lazy.base.is_some() {
            return Err(object_store::Error::Generic {
                store: "pack index catalog",
                source: "cannot checkpoint a partially materialized sharded catalog".into(),
            });
        }
        // A publication without index mutations, such as one that only updates
        // sidecars, would otherwise fall through to the checkpoint branch below
        // and rebuild the base from `candidate`. After a lazy open of a sharded
        // base, `candidate` holds only the entries this process materialized,
        // so that checkpoint would silently drop every other chunk, pack and
        // manifest. Publish an empty delta over the unchanged base instead.
        let empty_delta;
        let delta = match delta {
            None if !force && lazy.base.is_some() && witness.root.is_some() => {
                empty_delta = encode_index_mutations(candidate, &IndexMutations::default())
                    .map_err(|error| object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    })?;
                Some(&empty_delta[..])
            }
            delta => delta,
        };
        let generation =
            witness
                .generation
                .checked_add(1)
                .ok_or_else(|| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: "pack index catalog generation overflow".into(),
                })?;
        let (root, loaded_runs, prepared_rebase, prepared_map) = if synchronous_rebase
            && !force
            && let (Some(previous), Some(delta)) = (&witness.root, delta)
            && self.catalog_rebase_due(previous, delta)
        {
            let rebased = self
                .rebase_catalog_shards(candidate, lazy)
                .await
                .map_err(|error| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                })?;
            let map =
                encode_shard_map(&rebased.map).map_err(|error| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                })?;
            let root_digest = Digest::from(blake3::hash(&map));
            (
                DeltaCatalog {
                    sidecars: None,
                    generation,
                    base: CatalogBase::Sharded {
                        root: root_digest,
                        shard_bits: rebased.map.shard_bits,
                    },
                    runs: BTreeMap::new(),
                    deltas: Vec::new(),
                },
                BTreeMap::new(),
                Some(rebased),
                None,
            )
        } else if !force
            && let (Some(previous), Some(delta)) = (&witness.root, delta)
            && !delta_catalog_needs_compaction(previous, delta)
        {
            let mut root = previous.clone();
            root.generation = generation;
            root.deltas.push(Bytes::copy_from_slice(delta));
            (root, witness.runs.clone(), None, None)
        } else if !force && let (Some(previous), Some(delta)) = (&witness.root, delta) {
            let first_generation = generation
                .checked_sub(previous.deltas.len() as u64)
                .ok_or_else(|| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: "catalog delta generations underflow".into(),
                })?;
            let batch = previous
                .deltas
                .iter()
                .map(Bytes::clone)
                .chain(std::iter::once(Bytes::copy_from_slice(delta)))
                .enumerate()
                .map(|(ordinal, delta)| CatalogRun {
                    first_generation: first_generation + ordinal as u64,
                    last_generation: first_generation + ordinal as u64,
                    delta,
                })
                .collect::<Vec<_>>();
            let incoming =
                merge_catalog_runs(&batch).map_err(|error| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                })?;
            let target_level = (0..run::MAX_CATALOG_RUN_LEVELS)
                .find(|level| !previous.runs.contains_key(level))
                .ok_or_else(|| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: "catalog run levels are exhausted".into(),
                })?;
            let encoded =
                encode_catalog_run(&incoming).map_err(|error| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                })?;
            let incoming_reference = CatalogRunRef {
                digest: Digest::from(blake3::hash(&encoded)),
                first_generation: incoming.first_generation,
                last_generation: incoming.last_generation,
                encoded_bytes: encoded.len() as u64,
                query: Some(catalog_run_query_ref(&encoded).map_err(|error| {
                    object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    }
                })?),
            };

            // Sharded roots externalize routing into their map. A lazily
            // opened catalog holds that map as its base. A checkpoint that
            // outgrew the inline limit publishes a sharded root while this
            // process keeps its index materialized, so the map is read back
            // instead: installing it as a lazy base would claim the
            // materialized index is only an overlay.
            let loaded_map = match (&previous.base, &lazy.base) {
                (CatalogBase::Sharded { root, .. }, None) => {
                    Some(self.load_catalog_map(*root).await.map_err(|error| {
                        object_store::Error::Generic {
                            store: "pack index catalog",
                            source: Box::new(error),
                        }
                    })?)
                }
                _ => None,
            };
            let current_map = lazy
                .base
                .as_ref()
                .map(|base| &*base.map)
                .or(loaded_map.as_ref());

            let mut staged = Vec::with_capacity(usize::from(target_level) + 1);
            for level in 0..target_level {
                let reference =
                    previous
                        .runs
                        .get(&level)
                        .ok_or_else(|| object_store::Error::Generic {
                            store: "pack index catalog",
                            source: "catalog run carry has a missing lower level".into(),
                        })?;
                // The lazy references are the authenticated, hydrated copies.
                let mut reference = lazy
                    .run_refs
                    .values()
                    .find(|hydrated| hydrated.digest == reference.digest)
                    .unwrap_or(reference)
                    .clone();
                if let Some(query) = reference.query.as_mut()
                    && query.routing.is_empty()
                    && let Some(map) = current_map
                {
                    query.routing =
                        map.run_routing
                            .get(&reference.digest)
                            .cloned()
                            .ok_or_else(|| object_store::Error::Generic {
                                store: "pack index catalog",
                                source: "sharded catalog map is missing run routing".into(),
                            })?;
                }
                staged.push(self.stage_catalog_run(reference).await.map_err(|error| {
                    object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    }
                })?);
            }
            staged.push(stage_bytes(&encoded, incoming_reference).map_err(|error| {
                object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                }
            })?);
            staged.sort_unstable_by_key(|run| run.reference.first_generation);
            let prepared = tokio::task::spawn_blocking(move || merge_staged_runs(&staged))
                .await
                .map_err(|error| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                })?
                .map_err(|error| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                })?;
            self.mark_catalog_reclaim_due().await.map_err(|error| {
                object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                }
            })?;
            let merged_reference =
                self.put_prepared_catalog_run(prepared)
                    .await
                    .map_err(|error| object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    })?;
            let mut refs = previous.runs.clone();
            for level in 0..=target_level {
                refs.remove(&level);
            }
            refs.insert(target_level, merged_reference);
            let (base, prepared_map) = self
                .externalize_catalog_run_routing(&previous.base, &mut refs, current_map)
                .await
                .map_err(|error| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                })?;
            (
                DeltaCatalog {
                    sidecars: None,
                    generation,
                    base,
                    runs: refs,
                    deltas: Vec::new(),
                },
                witness
                    .runs
                    .iter()
                    .filter(|(level, _)| **level > target_level)
                    .map(|(level, run)| (*level, run.clone()))
                    .collect(),
                None,
                prepared_map,
            )
        } else {
            // `candidate` is the complete index only without a lazy base.
            if lazy.base.is_some() {
                return Err(object_store::Error::Generic {
                    store: "pack index catalog",
                    source: "cannot checkpoint a partially materialized sharded catalog".into(),
                });
            }
            let checkpoint = encode_index_checkpoint(
                candidate,
                Digest::from(blake3::hash(b"casita authoritative pack index v1\0")),
            )
            .map_err(|error| object_store::Error::Generic {
                store: "pack index catalog",
                source: Box::new(error),
            })?;
            let base = if checkpoint.len() <= INDEX_INLINE_BASE_MAX_BYTES {
                CatalogBase::Inline(checkpoint)
            } else {
                drop(checkpoint);
                let shard_bits = recommended_shard_bits(
                    candidate.chunks.len() as u64,
                    DEFAULT_SHARD_TARGET_BYTES,
                )
                .map_err(|error| object_store::Error::Generic {
                    store: "pack index catalog",
                    source: Box::new(error),
                })?;
                let sharded = encode_index_shards(candidate, shard_bits).map_err(|error| {
                    object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    }
                })?;
                self.mark_catalog_reclaim_due().await.map_err(|error| {
                    object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    }
                })?;
                let mut publication = self.catalog_object_publication();
                for (digest, bytes) in &sharded.objects {
                    publication
                        .put(*digest, bytes.clone())
                        .await
                        .map_err(|error| object_store::Error::Generic {
                            store: "pack index catalog",
                            source: Box::new(error),
                        })?;
                }
                publication
                    .put(sharded.map_digest, sharded.map)
                    .await
                    .map_err(|error| object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    })?;
                publication
                    .finish()
                    .await
                    .map_err(|error| object_store::Error::Generic {
                        store: "pack index catalog",
                        source: Box::new(error),
                    })?;
                CatalogBase::Sharded {
                    root: sharded.map_digest,
                    shard_bits,
                }
            };
            (
                DeltaCatalog {
                    sidecars: None,
                    generation,
                    base,
                    runs: Default::default(),
                    deltas: Vec::new(),
                },
                BTreeMap::new(),
                None,
                None,
            )
        };
        let catalog =
            encode_delta_catalog(&root).map_err(|error| object_store::Error::Generic {
                store: "pack index catalog",
                source: Box::new(error),
            })?;
        Ok((
            IndexCatalogWitness {
                version: witness.version.clone(),
                external: None,
                pointer_digest: witness.pointer_digest,
                generation,
                root: Some(root),
                runs: loaded_runs,
                prepared_rebase,
                prepared_map,
            },
            catalog,
        ))
    }
}
