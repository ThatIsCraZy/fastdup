use crate::page_cache::ACCOUNTED_PAGE_BYTES;
use std::fmt;
use std::io;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use fastdup_format::{
    ChunkId, ExactIndexRunSetId, SIMILARITY_BUCKET_REFERENCES_PER_PAGE,
    SIMILARITY_INDEX_ENTRIES_PER_PAGE, SIMILARITY_INDEX_HEADER_BYTES, SIMILARITY_INDEX_PAGE_BYTES,
    SimilarityBucketKey, SimilarityBucketPage, SimilarityIndexEntry, SimilarityIndexFamilyError,
    SimilarityIndexFormatError, SimilarityIndexPage, SimilarityIndexPartitionRef,
    SimilarityIndexRun, SimilarityIndexRunDescriptor, SimilarityIndexRunFamily,
    similarity_bucket_length,
};

use crate::StorageIo;
use crate::read_cache::{MemoryPressureSnapshot, shared_cache_reserve_bytes};
use crate::reduction_similarity::{
    MAX_SIMILARITY_CANDIDATES, SIMILARITY_BUCKET_PROFILE_CURRENT, SIMILARITY_BUCKET_PROFILE_V1,
    SIMILARITY_BUCKET_PROFILE_V2, SIMILARITY_BUCKET_PROFILE_V3, SIMILARITY_PROFILE_V1,
    SimilarityError, SimilarityFingerprint, admissible_base_length,
};
use crate::similarity_external_sort::{
    BuiltSimilarityPartition, PartitionedSimilarityBuild, SimilarityEntryStager,
    write_partitioned_runs,
};
use crate::similarity_read::{
    BucketEvidence, ImmutableSimilarityRun, PartitionPages, for_each_page_span,
};

/// The complete pool fingerprint algorithm written by this implementation.
pub const SIMILARITY_FINGERPRINT_PROFILE_V1: u16 = SIMILARITY_PROFILE_V1;
/// The bounded 64-representative bucket policy written by this implementation.
pub const SIMILARITY_REPRESENTATIVE_PROFILE_V1: u16 = SIMILARITY_BUCKET_PROFILE_V1;
/// The bucket profile written for new Similarity families: one band for every
/// logical length (ADR 0106). Profile-v1 and v2 families stay readable and
/// queryable until a pool-index rebuild converts them.
pub const SIMILARITY_REPRESENTATIVE_PROFILE_CURRENT: u16 = SIMILARITY_BUCKET_PROFILE_CURRENT;

/// Durable immutable Similarity snapshot publication and streaming rebuild.
#[derive(Clone, Debug)]
pub struct SimilarityIndexRepository<I> {
    storage: I,
    publish_lock: Arc<Mutex<()>>,
    page_cache: Arc<SimilarityPageCache>,
}

impl<I: Clone + StorageIo> SimilarityIndexRepository<I> {
    pub(crate) fn storage(&self) -> &I {
        &self.storage
    }

    pub(crate) fn family_hash(
        &self,
        generation: u64,
    ) -> Result<[u8; 32], SimilarityIndexStoreError> {
        Ok(*blake3::hash(&self.read_family(&family_name(generation))?.encode()?).as_bytes())
    }

    /// Publishes complete replacement buckets using the existing audited,
    /// leased partition format. Only one bounded partition is materialized.
    #[allow(
        clippy::too_many_lines,
        reason = "bounded partition construction and ordered immutable publication"
    )]
    pub(crate) fn publish_buckets(
        &self,
        generation: u64,
        bucket_profile: u16,
        buckets: impl IntoIterator<
            Item = Result<
                (SimilarityBucketKey, Vec<SimilarityIndexEntry>),
                SimilarityIndexStoreError,
            >,
        >,
    ) -> Result<(RecoveredSimilarityIndex<I>, [u8; 32]), SimilarityIndexStoreError> {
        use crate::similarity_external_sort::stream_partition_vectors;
        use fastdup_format::{SimilarityBucketReference, SimilarityIndexRunLayout};
        use std::collections::BTreeMap;
        let mut build = PartitionedSimilarityBuild {
            logical_entry_count: 0,
            partitions: Vec::new(),
        };
        let mut pending = Vec::new();
        let mut reference_count = 0;
        let mut previous = None;
        let flush = |pending: &mut Vec<(SimilarityBucketKey, Vec<SimilarityIndexEntry>)>,
                     build: &mut PartitionedSimilarityBuild|
         -> Result<(), SimilarityIndexStoreError> {
            if pending.is_empty() {
                return Ok(());
            }
            let mut unique = BTreeMap::new();
            for (_, entries) in pending.iter() {
                for &entry in entries {
                    if unique
                        .insert(entry.chunk_id(), entry)
                        .is_some_and(|old| old != entry)
                    {
                        return Err(SimilarityIndexStoreError::IndexCorruption);
                    }
                }
            }
            let entries: Vec<_> = unique.into_values().collect();
            let mut references = Vec::new();
            for (key, values) in pending.iter() {
                for entry in values {
                    let ordinal = entries
                        .binary_search_by_key(&entry.chunk_id(), |e| e.chunk_id())
                        .map_err(|_| SimilarityIndexStoreError::IndexCorruption)?;
                    references.push(SimilarityBucketReference::new(
                        *key,
                        u32::try_from(ordinal)
                            .map_err(|_| SimilarityIndexStoreError::CounterOverflow)?,
                    ));
                }
            }
            let ordinal = u16::try_from(build.partitions.len())
                .map_err(|_| SimilarityIndexStoreError::TooManyPartitions)?;
            let published_name = partition_name(generation, ordinal);
            let temporary_name = format!(".online-{generation:016x}-{ordinal:04x}.building");
            let layout = SimilarityIndexRunLayout::new(
                SIMILARITY_FINGERPRINT_PROFILE_V1,
                bucket_profile,
                generation,
                entries.len(),
                pending.len(),
                references.len(),
                [entries[0].chunk_id(), entries[entries.len() - 1].chunk_id()],
            )?;
            let descriptor = stream_partition_vectors(
                &self.storage,
                &temporary_name,
                layout,
                &entries,
                &references,
            )?;
            build.logical_entry_count = build
                .logical_entry_count
                .checked_add(
                    u64::try_from(entries.len())
                        .map_err(|_| SimilarityIndexStoreError::CounterOverflow)?,
                )
                .ok_or(SimilarityIndexStoreError::CounterOverflow)?;
            build.partitions.push(BuiltSimilarityPartition {
                temporary_name,
                published_name,
                descriptor,
                minimum_bucket_key: pending[0].0,
                maximum_bucket_key: pending[pending.len() - 1].0,
            });
            pending.clear();
            Ok(())
        };
        for item in buckets {
            let (key, entries) = item?;
            if previous.is_some_and(|old| old >= key) || entries.is_empty() || entries.len() > 64 {
                return Err(SimilarityIndexStoreError::IndexCorruption);
            }
            for (ordinal, &entry) in entries.iter().enumerate() {
                validate_query_entry(entry, key, usize::from(key.slot()), bucket_profile)?;
                if ordinal > 0 && entries[ordinal - 1].chunk_id() >= entry.chunk_id() {
                    return Err(SimilarityIndexStoreError::IndexCorruption);
                }
            }
            previous = Some(key);
            // At most ~6 MiB of entry metadata plus sort/reference workspace.
            if reference_count + entries.len() > 32_768 {
                flush(&mut pending, &mut build)?;
                reference_count = 0;
            }
            reference_count += entries.len();
            pending.push((key, entries));
        }
        flush(&mut pending, &mut build)?;
        self.publish_built_online_family(generation, bucket_profile, &build)
    }

    /// Audits the published immutable objects once and carries their leases
    /// through family activation. A crash before the manifest leaves orphans.
    fn publish_built_online_family(
        &self,
        generation: u64,
        bucket_profile: u16,
        build: &PartitionedSimilarityBuild,
    ) -> Result<(RecoveredSimilarityIndex<I>, [u8; 32]), SimilarityIndexStoreError> {
        let _guard = self
            .publish_lock
            .lock()
            .expect("ASSERT: Similarity publication lock poisoned");
        let temporary = format!(".similarity-family-{generation:016x}.building");
        let mut cleanup = build
            .partitions
            .iter()
            .map(|part| part.temporary_name.clone())
            .collect::<Vec<_>>();
        cleanup.push(temporary.clone());
        let _cleanup = TemporarySimilarityFiles::new(&self.storage, cleanup);
        for part in &build.partitions {
            self.storage.sync_file(&part.temporary_name)?;
        }
        self.publish_physical_partitions(&build.partitions)?;
        let count = u16::try_from(build.partitions.len())
            .map_err(|_| SimilarityIndexStoreError::TooManyPartitions)?;
        let mut references = Vec::new();
        let mut verified = Vec::new();
        for (ordinal, part) in build.partitions.iter().enumerate() {
            let observed =
                self.recover_partition_named(&part.published_name, Some(part.descriptor))?;
            verify_expected_descriptor(part.descriptor, observed.descriptor)?;
            if observed.minimum_bucket_key != part.minimum_bucket_key
                || observed.maximum_bucket_key != part.maximum_bucket_key
            {
                return Err(SimilarityIndexStoreError::IndexCorruption);
            }
            references.push(SimilarityIndexPartitionRef::new(
                generation,
                u16::try_from(ordinal).map_err(|_| SimilarityIndexStoreError::TooManyPartitions)?,
                count,
                observed.descriptor,
                observed.minimum_bucket_key,
                observed.maximum_bucket_key,
            )?);
            verified.push(observed);
        }
        let family = SimilarityIndexRunFamily::new(
            SIMILARITY_FINGERPRINT_PROFILE_V1,
            bucket_profile,
            generation,
            build.logical_entry_count,
            references,
        )?;
        // Durable Runs precede the only selection point. Mapping owners keep
        // exactly the audited bytes immutable through and after this barrier.
        self.storage.sync_root()?;
        let encoded = family.encode()?;
        self.publish_family_manifest(&family_name(generation), &temporary, &family, &encoded)?;
        let index = self.index_from_verified_family(&family, verified)?;
        Ok((index, *blake3::hash(&encoded).as_bytes()))
    }

    fn index_from_verified_family(
        &self,
        family: &SimilarityIndexRunFamily,
        verified: Vec<VerifiedSimilarityPartition>,
    ) -> Result<RecoveredSimilarityIndex<I>, SimilarityIndexStoreError> {
        if family.partitions().len() != verified.len() {
            return Err(SimilarityIndexStoreError::IdentityMismatch);
        }
        let mut partitions = Vec::new();
        let mut buckets = 0_u64;
        for (reference, verified) in family.partitions().iter().copied().zip(verified) {
            verify_partition_reference(
                reference,
                verified.descriptor,
                verified.minimum_bucket_key,
                verified.maximum_bucket_key,
            )?;
            buckets = buckets
                .checked_add(reference.bucket_count())
                .ok_or(SimilarityIndexStoreError::CounterOverflow)?;
            partitions.push(RecoveredSimilarityPartition {
                name: partition_name(family.generation(), reference.partition_ordinal()),
                descriptor: verified.descriptor,
                minimum_bucket_key: verified.minimum_bucket_key,
                maximum_bucket_key: verified.maximum_bucket_key,
                mapping: verified.mapping,
                fences: verified.fences,
                presence: verified.presence,
                page_cache: Arc::clone(&self.page_cache),
            });
        }
        let mapped = partitions
            .iter()
            .filter(|part| part.mapping.is_some())
            .count();
        let read_mode = match mapped {
            0 => SimilarityIndexReadMode::ReadExactAt,
            n if n == partitions.len() => SimilarityIndexReadMode::DirectLease,
            _ => return Err(SimilarityIndexStoreError::IdentityMismatch),
        };
        Ok(RecoveredSimilarityIndex {
            storage: self.storage.clone(),
            partitions: partitions.into_boxed_slice(),
            page_cache: Arc::clone(&self.page_cache),
            status: SimilarityIndexRebuildStatus {
                generation: family.generation(),
                entries_streamed: family.logical_entry_count(),
                resident_representatives: 0,
                buckets,
                read_mode,
                source_exact_run_set_id: family.source_exact_run_set_id(),
            },
        })
    }

    /// The caller syncs the directory once after unlinking a retired batch.
    pub(crate) fn unlink_retired_family(
        &self,
        generation: u64,
    ) -> Result<(), SimilarityIndexStoreError> {
        let name = family_name(generation);
        if !self.storage.exists(&name)? {
            return Ok(());
        }
        let family = self.read_family(&name)?;
        for part in family.partitions() {
            let name = partition_name(generation, part.partition_ordinal());
            if self.storage.exists(&name)? {
                self.storage.remove_file(&name)?;
            }
            // A deleted Run can never be queried again. Releasing its pages
            // here keeps retired generations from displacing the active
            // index working set until ordinary eviction reaches them.
            let entry_pages = usize::try_from(part.entry_count())
                .map_err(|_| SimilarityIndexStoreError::CounterOverflow)?
                .div_ceil(SIMILARITY_INDEX_ENTRIES_PER_PAGE);
            let bucket_pages = usize::try_from(part.bucket_reference_count())
                .map_err(|_| SimilarityIndexStoreError::CounterOverflow)?
                .div_ceil(SIMILARITY_BUCKET_REFERENCES_PER_PAGE);
            self.page_cache
                .purge_run(part.run_hash(), entry_pages, bucket_pages);
        }
        self.storage.remove_file(&name)?;
        Ok(())
    }
    #[must_use]
    pub fn new(storage: I) -> Self {
        let snapshot = MemoryPressureSnapshot::read_system()
            .unwrap_or_else(|_| MemoryPressureSnapshot::new(0, 0, 1));
        Self {
            storage,
            publish_lock: Arc::new(Mutex::new(())),
            page_cache: Arc::new(SimilarityPageCache::new(snapshot, true)),
        }
    }

    /// Constructs a repository with deterministic, manually fixed memory
    /// pressure for tests and embedded runtimes with an external governor.
    #[must_use]
    pub fn new_with_memory_snapshot(storage: I, snapshot: MemoryPressureSnapshot) -> Self {
        Self {
            storage,
            publish_lock: Arc::new(Mutex::new(())),
            page_cache: Arc::new(SimilarityPageCache::new(snapshot, false)),
        }
    }

    /// Returns repository-wide bounded Similarity page-cache evidence.
    #[must_use]
    pub fn page_cache_status(&self) -> SimilarityIndexPageCacheStatus {
        self.page_cache.status()
    }

    /// Durably publishes one complete immutable pool snapshot in the current
    /// partition-family topology.
    ///
    /// # Errors
    ///
    /// Returns format, I/O, profile, collision, reread, or durability errors.
    ///
    /// # Panics
    ///
    /// Panics if the process-local writer lock is poisoned.
    pub fn publish(
        &self,
        run: &SimilarityIndexRun,
    ) -> Result<SimilarityIndexRunFamily, SimilarityIndexStoreError> {
        require_supported_profiles(run.fingerprint_profile(), run.bucket_profile())?;
        self.publish_entries(run.generation(), run.entries().iter().copied())
    }

    /// Externally sorts and durably publishes an unsorted entry stream.
    ///
    /// Sorting and representative selection use bounded in-memory chunks and
    /// private on-storage spools. Global representative selection is identical
    /// to a canonical [`SimilarityIndexRun`] built from the same entries.
    ///
    /// # Errors
    ///
    /// Returns format, I/O, profile, duplicate-identity, reread, cleanup, or
    /// durability errors.
    ///
    /// # Panics
    ///
    /// Panics if the process-local writer lock is poisoned.
    pub fn publish_entries<E>(
        &self,
        generation: u64,
        entries: E,
    ) -> Result<SimilarityIndexRunFamily, SimilarityIndexStoreError>
    where
        E: IntoIterator<Item = SimilarityIndexEntry>,
    {
        self.reject_unsupported_direct_publications()?;
        let build = write_partitioned_runs(&self.storage, generation, entries)?;
        let staged = {
            let _guard = self
                .publish_lock
                .lock()
                .expect("ASSERT: Similarity Index publication lock poisoned");
            self.stage_built_family(generation, &build, None)?
        };
        self.activate_staged_family(staged)
    }

    pub(crate) fn entry_stager(&self, generation: u64) -> SimilarityEntryStager<'_, I> {
        SimilarityEntryStager::new(&self.storage, generation)
    }

    pub(crate) fn finish_staged_entries(
        &self,
        generation: u64,
        stager: SimilarityEntryStager<'_, I>,
        source_exact_run_set_id: ExactIndexRunSetId,
    ) -> Result<StagedSimilarityIndex, SimilarityIndexStoreError> {
        let _guard = self
            .publish_lock
            .lock()
            .expect("ASSERT: Similarity Index publication lock poisoned");
        if stager.is_empty() {
            return Self::stage_empty_family(generation, source_exact_run_set_id);
        }
        let build = stager.finish()?;
        self.stage_built_family(generation, &build, Some(source_exact_run_set_id))
    }

    fn stage_built_family(
        &self,
        generation: u64,
        build: &PartitionedSimilarityBuild,
        source_exact_run_set_id: Option<ExactIndexRunSetId>,
    ) -> Result<StagedSimilarityIndex, SimilarityIndexStoreError> {
        let family_temporary_name = format!(".similarity-family-{generation:016x}.building");
        let mut cleanup_names = build
            .partitions
            .iter()
            .map(|partition| partition.temporary_name.clone())
            .collect::<Vec<_>>();
        cleanup_names.push(family_temporary_name.clone());
        let _cleanup = TemporarySimilarityFiles::new(&self.storage, cleanup_names);
        let family_name = family_name(generation);
        let partition_count = u16::try_from(build.partitions.len())
            .map_err(|_| SimilarityIndexStoreError::TooManyPartitions)?;
        let mut references = Vec::new();
        references
            .try_reserve_exact(build.partitions.len())
            .map_err(|_| SimilarityIndexStoreError::OutOfMemory)?;
        for (ordinal, partition) in build.partitions.iter().enumerate() {
            let (observed, minimum_bucket_key, maximum_bucket_key) =
                self.audit_partition_named(&partition.temporary_name)?;
            verify_expected_descriptor(partition.descriptor, observed)?;
            if minimum_bucket_key != partition.minimum_bucket_key
                || maximum_bucket_key != partition.maximum_bucket_key
            {
                return Err(SimilarityIndexStoreError::IndexCorruption);
            }
            self.storage.sync_file(&partition.temporary_name)?;
            references.push(SimilarityIndexPartitionRef::new(
                generation,
                u16::try_from(ordinal).map_err(|_| SimilarityIndexStoreError::TooManyPartitions)?,
                partition_count,
                observed,
                minimum_bucket_key,
                maximum_bucket_key,
            )?);
        }
        let family = match source_exact_run_set_id {
            Some(id) => SimilarityIndexRunFamily::new_bound(
                SIMILARITY_FINGERPRINT_PROFILE_V1,
                SIMILARITY_REPRESENTATIVE_PROFILE_CURRENT,
                generation,
                build.logical_entry_count,
                id,
                references,
            )?,
            None => SimilarityIndexRunFamily::new(
                SIMILARITY_FINGERPRINT_PROFILE_V1,
                SIMILARITY_REPRESENTATIVE_PROFILE_CURRENT,
                generation,
                build.logical_entry_count,
                references,
            )?,
        };
        let encoded_family = family.encode()?;

        if self.storage.exists(&family_name)? {
            let observed = self.read_family(&family_name)?;
            if observed != family || self.storage.read(&family_name)? != encoded_family {
                return Err(SimilarityIndexStoreError::PublishVerificationMismatch);
            }
            self.verify_published_partitions(&build.partitions)?;
            self.storage.sync_root()?;
            return Ok(StagedSimilarityIndex {
                family: observed,
                encoded_family,
                family_temporary_name,
            });
        }

        self.publish_physical_partitions(&build.partitions)?;
        self.storage.sync_root()?;
        Ok(StagedSimilarityIndex {
            family,
            encoded_family,
            family_temporary_name,
        })
    }

    fn stage_empty_family(
        generation: u64,
        source_exact_run_set_id: ExactIndexRunSetId,
    ) -> Result<StagedSimilarityIndex, SimilarityIndexStoreError> {
        let family = SimilarityIndexRunFamily::new_bound(
            SIMILARITY_FINGERPRINT_PROFILE_V1,
            SIMILARITY_REPRESENTATIVE_PROFILE_CURRENT,
            generation,
            0,
            source_exact_run_set_id,
            Vec::new(),
        )?;
        let encoded_family = family.encode()?;
        Ok(StagedSimilarityIndex {
            family,
            encoded_family,
            family_temporary_name: format!(".similarity-family-{generation:016x}.building"),
        })
    }

    /// Returns the largest generation named by any published Similarity
    /// object, including orphan partitions left by an interrupted rebuild.
    pub(crate) fn discover_generation_high_water(
        &self,
    ) -> Result<Option<u64>, SimilarityIndexStoreError> {
        let mut high_water = None;
        for name in self.storage.list_names()? {
            if is_unsupported_direct_publication_name(&name) {
                return Err(SimilarityIndexStoreError::IdentityMismatch);
            }
            let generation = parse_family_name(&name)?.or(parse_partition_name(&name)?);
            if let Some(generation) = generation {
                high_water =
                    Some(high_water.map_or(generation, |value: u64| value.max(generation)));
            }
        }
        Ok(high_water)
    }

    fn reject_unsupported_direct_publications(&self) -> Result<(), SimilarityIndexStoreError> {
        if self
            .storage
            .list_names()?
            .iter()
            .any(|name| is_unsupported_direct_publication_name(name))
        {
            return Err(SimilarityIndexStoreError::IdentityMismatch);
        }
        Ok(())
    }

    pub(crate) fn activate_staged_family(
        &self,
        staged: StagedSimilarityIndex,
    ) -> Result<SimilarityIndexRunFamily, SimilarityIndexStoreError> {
        let _guard = self
            .publish_lock
            .lock()
            .expect("ASSERT: Similarity Index publication lock poisoned");
        self.verify_family_partitions(&staged.family)?;
        let family_name = family_name(staged.family.generation());
        let _cleanup = TemporarySimilarityFiles::new(
            &self.storage,
            vec![staged.family_temporary_name.clone()],
        );
        self.publish_family_manifest(
            &family_name,
            &staged.family_temporary_name,
            &staged.family,
            &staged.encoded_family,
        )?;
        Ok(staged.family)
    }

    fn publish_physical_partitions(
        &self,
        partitions: &[BuiltSimilarityPartition],
    ) -> Result<(), SimilarityIndexStoreError> {
        for partition in partitions {
            if self.storage.exists(&partition.published_name)? {
                self.verify_built_partition(&partition.published_name, partition)?;
                remove_if_present(&self.storage, &partition.temporary_name)?;
                continue;
            }
            match self
                .storage
                .publish_noreplace(&partition.temporary_name, &partition.published_name)
            {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    self.verify_built_partition(&partition.published_name, partition)?;
                    remove_if_present(&self.storage, &partition.temporary_name)?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn verify_published_partitions(
        &self,
        partitions: &[BuiltSimilarityPartition],
    ) -> Result<(), SimilarityIndexStoreError> {
        for partition in partitions {
            self.verify_built_partition(&partition.published_name, partition)?;
        }
        Ok(())
    }

    fn verify_family_partitions(
        &self,
        family: &SimilarityIndexRunFamily,
    ) -> Result<(), SimilarityIndexStoreError> {
        for reference in family.partitions().iter().copied() {
            let name = partition_name(family.generation(), reference.partition_ordinal());
            let (descriptor, minimum_bucket_key, maximum_bucket_key) =
                self.audit_partition_named(&name)?;
            verify_partition_reference(
                reference,
                descriptor,
                minimum_bucket_key,
                maximum_bucket_key,
            )?;
        }
        Ok(())
    }

    fn verify_built_partition(
        &self,
        name: &str,
        expected: &BuiltSimilarityPartition,
    ) -> Result<(), SimilarityIndexStoreError> {
        let (descriptor, minimum_bucket_key, maximum_bucket_key) =
            self.audit_partition_named(name)?;
        verify_expected_descriptor(expected.descriptor, descriptor)?;
        if minimum_bucket_key != expected.minimum_bucket_key
            || maximum_bucket_key != expected.maximum_bucket_key
        {
            return Err(SimilarityIndexStoreError::IndexCorruption);
        }
        Ok(())
    }

    fn publish_family_manifest(
        &self,
        published_name: &str,
        temporary_name: &str,
        family: &SimilarityIndexRunFamily,
        encoded: &[u8],
    ) -> Result<(), SimilarityIndexStoreError> {
        crate::immutable_write::write_or_resume_image(&self.storage, temporary_name, encoded)?;
        // The canonical encoder output is the expected family. Compare the
        // complete stored bytes once before selecting them.
        if self.storage.read(temporary_name)? != encoded {
            return Err(SimilarityIndexStoreError::PublishVerificationMismatch);
        }
        self.storage.sync_file(temporary_name)?;
        match self
            .storage
            .publish_noreplace(temporary_name, published_name)
        {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                if self.read_family(published_name)? != *family {
                    return Err(SimilarityIndexStoreError::PublishVerificationMismatch);
                }
                remove_if_present(&self.storage, temporary_name)?;
            }
            Err(error) => return Err(error.into()),
        }
        self.storage.sync_root()?;
        Ok(())
    }

    /// Verifies and opens the newest complete v1-profile pool snapshot.
    ///
    /// Pool buckets remain in the immutable format-v2 Run. Only bounded hot
    /// pages are admitted to RAM. A Similarity result still needs an Exact
    /// Index lookup before the Base bytes may be used.
    ///
    /// # Errors
    ///
    /// Returns I/O, envelope, page, hash, profile, identity, index-invariant,
    /// or checked-counter failures. It never falls back to an older snapshot
    /// when the newest published generation is corrupt.
    pub fn recover_latest(
        &self,
    ) -> Result<Option<RecoveredSimilarityIndex<I>>, SimilarityIndexStoreError> {
        let Some(publication) = self.latest_published()? else {
            return Ok(None);
        };
        self.recover_generation(publication.generation).map(Some)
    }

    pub(crate) fn recover_generation(
        &self,
        generation: u64,
    ) -> Result<RecoveredSimilarityIndex<I>, SimilarityIndexStoreError> {
        let family = self.read_family(&family_name(generation))?;
        require_supported_profiles(family.fingerprint_profile(), family.bucket_profile())?;
        if family.generation() != generation {
            return Err(SimilarityIndexStoreError::IdentityMismatch);
        }
        let verified = family
            .partitions()
            .iter()
            .map(|reference| {
                self.recover_partition_named(
                    &partition_name(generation, reference.partition_ordinal()),
                    None,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.index_from_verified_family(&family, verified)
    }

    /// Recovers only a family produced from the supplied active Exact Run Set.
    ///
    /// Unbound snapshots and snapshots bound to an older Exact generation are
    /// not selected; this is the fail-closed reader seam for paired advanced
    /// reduction state.
    ///
    /// # Errors
    ///
    /// Returns recovery failures. An unbound or different Exact identity is a
    /// safe `None`, because it is an expected crash state during replacement.
    pub fn recover_latest_for_exact(
        &self,
        exact_run_set_id: ExactIndexRunSetId,
    ) -> Result<Option<RecoveredSimilarityIndex<I>>, SimilarityIndexStoreError> {
        let Some(publication) = self.latest_published()? else {
            return Ok(None);
        };
        if self
            .read_family(&publication.name)?
            .source_exact_run_set_id()
            != Some(exact_run_set_id)
        {
            return Ok(None);
        }
        self.recover_generation(publication.generation).map(Some)
    }

    pub(crate) fn latest_bound_generation(
        &self,
        exact: fastdup_format::ExactIndexRunSetId,
    ) -> Result<Option<u64>, SimilarityIndexStoreError> {
        let Some(publication) = self.latest_published()? else {
            return Ok(None);
        };
        Ok((self
            .read_family(&publication.name)?
            .source_exact_run_set_id()
            == Some(exact))
        .then_some(publication.generation))
    }

    /// Streams and verifies the newest complete Similarity snapshot without
    /// constructing query state.
    ///
    /// This is the offline-scrub seam for Header/Footer identity, page CRCs,
    /// reserved fields, profile consistency, canonical cross-page ordering,
    /// entry count, and the complete-file run hash.
    ///
    /// # Errors
    ///
    /// Returns I/O, envelope, page, hash, profile, identity, or checked-counter
    /// failures. A corrupt newest generation is reported, never skipped.
    pub fn audit_latest(
        &self,
    ) -> Result<Option<SimilarityIndexAuditStatus>, SimilarityIndexStoreError> {
        let Some(publication) = self.latest_published()? else {
            return Ok(None);
        };
        self.audit_publication(publication)
    }

    pub(crate) fn audit_generation(
        &self,
        generation: u64,
    ) -> Result<(), SimilarityIndexStoreError> {
        self.audit_publication(LatestSimilarityPublication {
            generation,
            name: family_name(generation),
        })?;
        Ok(())
    }

    fn audit_publication(
        &self,
        publication: LatestSimilarityPublication,
    ) -> Result<Option<SimilarityIndexAuditStatus>, SimilarityIndexStoreError> {
        let _independent = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
        {
            let LatestSimilarityPublication { generation, name } = publication;
            let family = self.read_family(&name)?;
            require_supported_profiles(family.fingerprint_profile(), family.bucket_profile())?;
            if family.generation() != generation {
                return Err(SimilarityIndexStoreError::IdentityMismatch);
            }
            let mut pages_verified = 0_u64;
            for reference in family.partitions().iter().copied() {
                let name = partition_name(generation, reference.partition_ordinal());
                let (descriptor, minimum_bucket_key, maximum_bucket_key) =
                    self.audit_partition_named(&name)?;
                verify_partition_reference(
                    reference,
                    descriptor,
                    minimum_bucket_key,
                    maximum_bucket_key,
                )?;
                pages_verified = pages_verified
                    .checked_add(
                        u64::try_from(
                            descriptor
                                .page_count()
                                .checked_add(descriptor.bucket_page_count())
                                .ok_or(SimilarityIndexStoreError::CounterOverflow)?,
                        )
                        .map_err(|_| SimilarityIndexStoreError::CounterOverflow)?,
                    )
                    .ok_or(SimilarityIndexStoreError::CounterOverflow)?;
            }
            let encoded = family.encode()?;
            Ok(Some(SimilarityIndexAuditStatus {
                generation,
                entries_verified: family.logical_entry_count(),
                pages_verified,
                run_hash: *blake3::hash(&encoded).as_bytes(),
            }))
        }
    }

    /// Audits the newest Similarity snapshot and its binding to an Exact Run
    /// Set selected by the caller's Exact-index recovery path.
    ///
    /// # Errors
    ///
    /// Returns audit failures. An unbound or different Exact identity produces
    /// `None`, while the standalone snapshot remains auditable separately.
    pub fn audit_latest_for_exact(
        &self,
        exact_run_set_id: ExactIndexRunSetId,
    ) -> Result<Option<SimilarityIndexAuditStatus>, SimilarityIndexStoreError> {
        let Some(publication) = self.latest_published()? else {
            return Ok(None);
        };
        if self
            .read_family(&publication.name)?
            .source_exact_run_set_id()
            != Some(exact_run_set_id)
        {
            return Ok(None);
        }
        self.audit_publication(publication)
    }

    fn latest_published(
        &self,
    ) -> Result<Option<LatestSimilarityPublication>, SimilarityIndexStoreError> {
        let mut latest: Option<LatestSimilarityPublication> = None;
        for name in self.storage.list_names()? {
            if is_unsupported_direct_publication_name(&name) {
                return Err(SimilarityIndexStoreError::IdentityMismatch);
            }
            let candidate = parse_family_name(&name)?
                .map(|generation| LatestSimilarityPublication { generation, name });
            let Some(candidate) = candidate else {
                continue;
            };
            match latest.as_ref() {
                None => latest = Some(candidate),
                Some(current) if candidate.generation() > current.generation() => {
                    latest = Some(candidate);
                }
                Some(current) if candidate.generation() == current.generation() => {
                    return Err(SimilarityIndexStoreError::IdentityMismatch);
                }
                Some(_) => {}
            }
        }
        Ok(latest)
    }

    fn read_envelope(
        file: &crate::IndependentObject<'_>,
    ) -> Result<OpenedSimilarityRun, SimilarityIndexStoreError> {
        let _read_reason =
            crate::MetadataReadScope::enter(crate::MetadataReadReason::IndexEnvelope);
        let file_length = file.logical_len();
        let block_bytes = u64::try_from(SIMILARITY_INDEX_PAGE_BYTES)
            .expect("ASSERT: Similarity block bytes fit u64");
        if file_length < block_bytes * 3 {
            return Err(SimilarityIndexFormatError::InvalidObjectLength(
                usize::try_from(file_length).unwrap_or(usize::MAX),
            )
            .into());
        }
        let footer_offset = file_length
            .checked_sub(block_bytes)
            .expect("ASSERT: minimum Similarity run length was checked");
        let header = file.read_at(0, SIMILARITY_INDEX_HEADER_BYTES)?;
        let footer = file.read_at(footer_offset, SIMILARITY_INDEX_HEADER_BYTES)?;
        let descriptor = SimilarityIndexRunDescriptor::decode(&header, &footer, file_length)?;
        Ok(OpenedSimilarityRun {
            descriptor,
            header,
            footer,
            footer_offset,
        })
    }

    fn audit_partition_named(
        &self,
        name: &str,
    ) -> Result<
        (
            SimilarityIndexRunDescriptor,
            SimilarityBucketKey,
            SimilarityBucketKey,
        ),
        SimilarityIndexStoreError,
    > {
        let _independent = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
        let _read_reason = crate::MetadataReadScope::enter(crate::MetadataReadReason::IndexAudit);
        let file = self.storage.open_independent(name)?;
        let envelope = Self::read_envelope(&file)?;
        let descriptor = envelope.descriptor;
        let mut audit = descriptor.start_hash_audit();
        let mut semantic_entry_page = None;
        let mut fresh_entries = BucketEvidence::reserve(descriptor.entry_count(), 32 << 20);
        audit.update(0, &envelope.header)?;
        for_each_page_span(
            |offset, length| file.read_at(offset, length),
            |ordinal| descriptor.page_offset(ordinal),
            descriptor.page_count(),
            |ordinal, offset, bytes| {
                let page = descriptor.decode_page(ordinal, bytes)?;
                audit.verify_page(&page)?;
                if let Some(entries) = &mut fresh_entries {
                    entries.extend(
                        page.entries()
                            .iter()
                            .map(|&entry| BucketEvidence::new(descriptor, entry)),
                    );
                }
                Ok(audit.update(offset, bytes)?)
            },
        )?;
        let mut minimum = None;
        let mut maximum = None;
        for_each_page_span(
            |offset, length| file.read_at(offset, length),
            |ordinal| descriptor.bucket_page_offset(ordinal),
            descriptor.bucket_page_count(),
            |ordinal, offset, bytes| {
                let page = descriptor.decode_bucket_page(ordinal, bytes)?;
                minimum.get_or_insert_with(|| page.first_key());
                maximum = Some(page.last_key());
                for reference in page.references() {
                    let ordinal = reference.entry_ordinal();
                    let evidence = if let Some(entries) = &fresh_entries {
                        *entries
                            .get(ordinal as usize)
                            .ok_or(SimilarityIndexStoreError::IndexCorruption)?
                    } else {
                        BucketEvidence::new(
                            descriptor,
                            read_entry_at(&file, descriptor, ordinal, &mut semantic_entry_page)?,
                        )
                    };
                    evidence.verify(reference.key())?;
                }
                audit.verify_bucket_page(&page)?;
                Ok(audit.update(offset, bytes)?)
            },
        )?;
        audit.update(envelope.footer_offset, &envelope.footer)?;
        audit.finish()?;
        Ok((
            descriptor,
            minimum.ok_or(SimilarityIndexStoreError::IndexCorruption)?,
            maximum.ok_or(SimilarityIndexStoreError::IndexCorruption)?,
        ))
    }

    fn recover_partition_named(
        &self,
        name: &str,
        expected: Option<SimilarityIndexRunDescriptor>,
    ) -> Result<VerifiedSimilarityPartition, SimilarityIndexStoreError> {
        let descriptor = match expected {
            Some(descriptor) => descriptor,
            None => Self::read_envelope(&self.storage.open_independent(name)?)?.descriptor,
        };
        if let Some(lease) = self
            .storage
            .lease_immutable_file(name, descriptor.file_length())?
        {
            // Bucket fences are the search spine: one last-key per Bucket
            // page, bounded to 64 KiB per partition and roughly 0.15% of
            // the index bytes. They stay resident with the partition
            // instead of competing with streaming DATA in the unified
            // cache, where one eviction downgrades every later search on
            // this partition to a binary search over disk pages.
            let count = descriptor.bucket_page_count();
            let mut fences = Vec::new();
            let collect = count <= MAX_BUCKET_FENCE_BYTES / size_of::<SimilarityBucketKey>()
                && fences.try_reserve_exact(count).is_ok();
            // The audit walk already decodes every Bucket page, so the
            // presence filter costs no extra I/O. It is sized by the
            // descriptor's distinct Bucket-key count and fails open (None)
            // past its caps; queries then probe pages exactly as before.
            let mut presence = self.page_cache.presence_builder(descriptor.bucket_count());
            let mut last_inserted: Option<SimilarityBucketKey> = None;
            let mapping = Arc::new(ImmutableSimilarityRun::open(
                lease,
                descriptor,
                &self.page_cache,
                |page| {
                    if collect {
                        fences.push(page.last_key());
                    }
                    if let Some(builder) = &mut presence {
                        // References are key-sorted, so each distinct key
                        // forms one run; inserting once per run is enough.
                        for reference in page.references() {
                            let key = reference.key();
                            if last_inserted != Some(key) {
                                builder.insert(key);
                                last_inserted = Some(key);
                            }
                        }
                    }
                },
            )?);
            return Ok(VerifiedSimilarityPartition {
                descriptor: mapping.descriptor(),
                minimum_bucket_key: mapping.minimum_bucket_key(),
                maximum_bucket_key: mapping.maximum_bucket_key(),
                mapping: Some(mapping),
                fences: collect.then(|| fences.into()),
                presence: presence.map(|builder| Arc::new(builder.finish())),
            });
        }
        let (descriptor, minimum_bucket_key, maximum_bucket_key) =
            self.audit_partition_named(name)?;
        Ok(VerifiedSimilarityPartition {
            descriptor,
            minimum_bucket_key,
            maximum_bucket_key,
            mapping: None,
            fences: None,
            presence: None,
        })
    }

    fn read_family(
        &self,
        name: &str,
    ) -> Result<SimilarityIndexRunFamily, SimilarityIndexStoreError> {
        let bytes = self
            .storage
            .read_bounded(name, 16 * 1_024 * 1_024)?
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        Ok(SimilarityIndexRunFamily::decode(&bytes)?)
    }
}

struct OpenedSimilarityRun {
    descriptor: SimilarityIndexRunDescriptor,
    header: Vec<u8>,
    footer: Vec<u8>,
    footer_offset: u64,
}

struct VerifiedSimilarityPartition {
    descriptor: SimilarityIndexRunDescriptor,
    minimum_bucket_key: SimilarityBucketKey,
    maximum_bucket_key: SimilarityBucketKey,
    mapping: Option<Arc<ImmutableSimilarityRun>>,
    fences: Option<Arc<[SimilarityBucketKey]>>,
    presence: Option<Arc<crate::similarity_presence::BucketPresenceFilter>>,
}

pub(crate) struct StagedSimilarityIndex {
    family: SimilarityIndexRunFamily,
    encoded_family: Vec<u8>,
    family_temporary_name: String,
}

impl StagedSimilarityIndex {
    pub(crate) const fn family(&self) -> &SimilarityIndexRunFamily {
        &self.family
    }
}

struct LatestSimilarityPublication {
    generation: u64,
    name: String,
}

impl LatestSimilarityPublication {
    const fn generation(&self) -> u64 {
        self.generation
    }
}

struct TemporarySimilarityFiles<'a, I: StorageIo> {
    storage: &'a I,
    names: Vec<String>,
}

impl<'a, I: StorageIo> TemporarySimilarityFiles<'a, I> {
    fn new(storage: &'a I, names: Vec<String>) -> Self {
        Self { storage, names }
    }
}

impl<I: StorageIo> Drop for TemporarySimilarityFiles<'_, I> {
    fn drop(&mut self) {
        for name in &self.names {
            let _ = remove_if_present(self.storage, name);
        }
    }
}

fn read_entry_at(
    file: &crate::IndependentObject<'_>,
    descriptor: SimilarityIndexRunDescriptor,
    entry_ordinal: u32,
    cached_page: &mut Option<(usize, SimilarityIndexPage)>,
) -> Result<SimilarityIndexEntry, SimilarityIndexStoreError> {
    let entry_ordinal =
        usize::try_from(entry_ordinal).map_err(|_| SimilarityIndexStoreError::IndexCorruption)?;
    if entry_ordinal >= descriptor.entry_count() {
        return Err(SimilarityIndexStoreError::IndexCorruption);
    }
    let page_ordinal = entry_ordinal / SIMILARITY_INDEX_ENTRIES_PER_PAGE;
    if cached_page
        .as_ref()
        .is_none_or(|(cached_ordinal, _)| *cached_ordinal != page_ordinal)
    {
        let offset = descriptor
            .page_offset(page_ordinal)
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        let bytes = file.read_at(offset, SIMILARITY_INDEX_PAGE_BYTES)?;
        let page = descriptor.decode_page(page_ordinal, &bytes)?;
        *cached_page = Some((page_ordinal, page));
    }
    cached_page
        .as_ref()
        .and_then(|(_, page)| {
            page.entries()
                .get(entry_ordinal % SIMILARITY_INDEX_ENTRIES_PER_PAGE)
        })
        .copied()
        .ok_or(SimilarityIndexStoreError::IndexCorruption)
}

/// One verified immutable pool index queried directly from fixed 4-KiB pages.
pub struct RecoveredSimilarityIndex<I> {
    storage: I,
    partitions: Box<[RecoveredSimilarityPartition]>,
    page_cache: Arc<SimilarityPageCache>,
    status: SimilarityIndexRebuildStatus,
}

struct RecoveredSimilarityPartition {
    name: String,
    descriptor: SimilarityIndexRunDescriptor,
    minimum_bucket_key: SimilarityBucketKey,
    maximum_bucket_key: SimilarityBucketKey,
    mapping: Option<Arc<ImmutableSimilarityRun>>,
    fences: Option<Arc<[SimilarityBucketKey]>>,
    presence: Option<Arc<crate::similarity_presence::BucketPresenceFilter>>,
    page_cache: Arc<SimilarityPageCache>,
}

impl<I: Clone + StorageIo> RecoveredSimilarityIndex<I> {
    pub(crate) fn bucket_entries(
        &self,
        key: SimilarityBucketKey,
    ) -> Result<Vec<SimilarityIndexEntry>, SimilarityIndexStoreError> {
        let Some(partition) = self.partition_for_key(key) else {
            return Ok(Vec::new());
        };
        // A definite-absent presence answer proves this partition holds no
        // reference for the key, so the Bucket-page probe (and its possible
        // disk read) cannot find anything either. The filter is rebuilt
        // from the audited pages of this same immutable Run on activation;
        // when it is missing, probing proceeds exactly as before.
        let filtered = self.partitions[partition].presence.as_deref();
        if let Some(filter) = filtered
            && !filter.might_contain(key)
        {
            self.page_cache.record_presence_skip();
            return Ok(Vec::new());
        }
        let ordinals = self.read_bucket(partition, key)?;
        if ordinals.len == 0 && filtered.is_some() {
            self.page_cache.record_presence_false_positive();
        }
        let mut entries = Vec::with_capacity(usize::from(ordinals.len));
        // Bucket ordinals ascend, so candidates frequently share one Entry
        // page. Reusing it avoids one cache lookup (and one potential
        // reload after a mid-bucket eviction) per candidate.
        let mut entry_page = None;
        for &ordinal in &ordinals.values[..usize::from(ordinals.len)] {
            let entry = self.read_entry_cached(partition, ordinal, &mut entry_page)?;
            validate_query_entry(entry, key, usize::from(key.slot()), self.bucket_profile())?;
            entries.push(entry);
        }
        Ok(entries)
    }

    pub(crate) fn buckets(&self) -> SimilarityBuckets<'_, I> {
        SimilarityBuckets {
            index: self,
            partition: 0,
            page: 0,
            reference: 0,
            cached: None,
            entry_page: None,
            window: None,
            failed: false,
        }
    }
    /// Returns the bucket profile shared by every partition in this family.
    /// An empty partition set carries no buckets and reports the current
    /// writer profile.
    #[must_use]
    pub fn bucket_profile(&self) -> u16 {
        self.partitions
            .first()
            .map_or(SIMILARITY_REPRESENTATIVE_PROFILE_CURRENT, |partition| {
                partition.descriptor.bucket_profile()
            })
    }

    #[must_use]
    pub const fn status(&self) -> SimilarityIndexRebuildStatus {
        self.status
    }

    #[must_use]
    pub fn page_cache_status(&self) -> SimilarityIndexPageCacheStatus {
        self.page_cache.status()
    }

    /// Returns at most 16 pool-wide candidate identities for one target.
    ///
    /// The method hashes and fingerprints `target` once. It never reads Base
    /// payloads and does not claim that a returned Chunk remains live.
    ///
    /// # Errors
    ///
    /// Rejects empty or oversized targets and corrupt entry or bucket pages.
    pub fn candidates(
        &self,
        target: &[u8],
    ) -> Result<Vec<SimilarityBaseCandidate>, SimilarityIndexStoreError> {
        let target_id = ChunkId::of(target);
        self.candidates_prehashed(target_id, target)
    }

    /// Returns candidates while reusing the Chunk identity already computed
    /// by `SeqCDC` ingest.
    ///
    /// The identity is trusted as prior writer work exactly like prehashed
    /// Container publication. Independent readers and scrub still recompute
    /// it from durable bytes.
    ///
    /// # Errors
    ///
    /// Rejects invalid targets, corrupt touched pages or bucket relationships,
    /// unsupported profiles, and bounded allocation failures.
    pub fn candidates_prehashed(
        &self,
        target_id: ChunkId,
        target: &[u8],
    ) -> Result<Vec<SimilarityBaseCandidate>, SimilarityIndexStoreError> {
        let fingerprint = SimilarityFingerprint::v1(target).map_err(map_similarity_error)?;
        let logical_length =
            u32::try_from(target.len()).map_err(|_| SimilarityIndexStoreError::InvalidTarget)?;
        self.candidates_fingerprinted(target_id, &fingerprint, logical_length)
    }

    #[allow(
        clippy::too_many_lines,
        reason = "bounded cursor merge and complete candidate validation"
    )]
    pub(crate) fn candidates_fingerprinted(
        &self,
        target_id: ChunkId,
        fingerprint: &SimilarityFingerprint,
        logical_length: u32,
    ) -> Result<Vec<SimilarityBaseCandidate>, SimilarityIndexStoreError> {
        let bucket_profile = self.bucket_profile();
        let bucket_length = similarity_bucket_length(bucket_profile, logical_length);
        let target_superfeatures = fingerprint.superfeatures();
        let mut cursors: [Option<QueryBucketCursor>; 4] = [None, None, None, None];
        for (slot, superfeature) in target_superfeatures.into_iter().enumerate() {
            let key = SimilarityBucketKey::new(
                fingerprint.profile(),
                u8::try_from(slot).map_err(|_| SimilarityIndexStoreError::CounterOverflow)?,
                bucket_length,
                superfeature,
            )?;
            let Some(partition_ordinal) = self.partition_for_key(key) else {
                continue;
            };
            let bucket = self.read_bucket(partition_ordinal, key)?;
            if let Some(entry_ordinal) = bucket.get(0) {
                let mut entry_page = None;
                let entry =
                    self.read_entry_cached(partition_ordinal, entry_ordinal, &mut entry_page)?;
                validate_query_entry(entry, key, slot, bucket_profile)?;
                cursors[slot] = Some(QueryBucketCursor {
                    key,
                    partition_ordinal,
                    ordinals: bucket,
                    next: 1,
                    current: entry,
                    entry_page,
                });
            }
        }

        if cursors.iter().all(Option::is_none) {
            return Ok(Vec::new());
        }
        let mut candidates = Vec::with_capacity(MAX_SIMILARITY_CANDIDATES);
        while let Some(chunk_id) = cursors
            .iter()
            .flatten()
            .map(|cursor| cursor.current.chunk_id())
            .min()
        {
            let mut selected = None;
            let mut matched_slots = 0_u8;
            for (slot, cursor) in cursors.iter_mut().enumerate() {
                let Some(current) = cursor.as_ref().map(|cursor| cursor.current) else {
                    continue;
                };
                if current.chunk_id() != chunk_id {
                    continue;
                }
                if selected.is_some_and(|previous| previous != current) {
                    return Err(SimilarityIndexStoreError::IndexCorruption);
                }
                selected = Some(current);
                matched_slots |= 1_u8 << slot;
                let active = cursor
                    .as_mut()
                    .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
                if let Some(ordinal) = active.ordinals.get(active.next) {
                    active.next = active
                        .next
                        .checked_add(1)
                        .ok_or(SimilarityIndexStoreError::CounterOverflow)?;
                    let next = self.read_entry_cached(
                        active.partition_ordinal,
                        ordinal,
                        &mut active.entry_page,
                    )?;
                    validate_query_entry(next, active.key, slot, bucket_profile)?;
                    if next.chunk_id() <= current.chunk_id() {
                        return Err(SimilarityIndexStoreError::IndexCorruption);
                    }
                    active.current = next;
                } else {
                    *cursor = None;
                }
            }
            let entry = selected.ok_or(SimilarityIndexStoreError::IndexCorruption)?;
            if entry.chunk_id() == target_id
                || !admissible_base_length(entry.logical_length(), logical_length)
            {
                continue;
            }
            if similarity_bucket_length(bucket_profile, entry.logical_length()) != bucket_length
                || entry.fingerprint_profile() != fingerprint.profile()
                || matched_slots == 0
                || entry
                    .superfeatures()
                    .into_iter()
                    .zip(target_superfeatures)
                    .enumerate()
                    .any(|(slot, (candidate, target))| {
                        matched_slots & (1_u8 << slot) != 0 && candidate != target
                    })
            {
                return Err(SimilarityIndexStoreError::IndexCorruption);
            }
            let candidate = SimilarityBaseCandidate::from_entry(
                entry,
                fingerprint,
                u8::try_from(matched_slots.count_ones())
                    .map_err(|_| SimilarityIndexStoreError::CounterOverflow)?,
            )?;
            insert_ranked_candidate(&mut candidates, candidate);
        }
        Ok(candidates)
    }

    pub(crate) fn partition_for_key(&self, key: SimilarityBucketKey) -> Option<usize> {
        let ordinal = self
            .partitions
            .partition_point(|partition| partition.maximum_bucket_key < key);
        self.partitions
            .get(ordinal)
            .filter(|partition| partition.minimum_bucket_key <= key)
            .map(|_| ordinal)
    }

    fn read_bucket(
        &self,
        partition_ordinal: usize,
        key: SimilarityBucketKey,
    ) -> Result<BucketOrdinals, SimilarityIndexStoreError> {
        let partition = self
            .partitions
            .get(partition_ordinal)
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        let mut lower = 0_usize;
        if let Some(fences) = partition.fences.as_deref() {
            lower = fences.partition_point(|last| *last < key);
        } else {
            let mut upper = partition.descriptor.bucket_page_count();
            while lower < upper {
                let middle = lower + (upper - lower) / 2;
                let page = self.read_bucket_page(partition_ordinal, middle)?;
                if page.last_key() < key {
                    lower = middle + 1;
                } else {
                    upper = middle;
                }
            }
        }

        let mut ordinals = BucketOrdinals::default();
        for ordinal in lower..partition.descriptor.bucket_page_count() {
            let page = self.read_bucket_page(partition_ordinal, ordinal)?;
            if page.first_key() > key {
                break;
            }
            for reference in page.references() {
                if reference.key() == key {
                    ordinals.push(reference.entry_ordinal())?;
                }
            }
            if page.last_key() > key {
                break;
            }
        }
        Ok(ordinals)
    }

    fn read_bucket_page(
        &self,
        partition_ordinal: usize,
        ordinal: usize,
    ) -> Result<Arc<SimilarityBucketPage>, SimilarityIndexStoreError> {
        let partition = self
            .partitions
            .get(partition_ordinal)
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        let run_hash = partition.descriptor.run_hash();
        if let Some(page) = partition.page_cache.get_bucket(run_hash, ordinal) {
            return Ok(page);
        }
        let offset = partition
            .descriptor
            .bucket_page_offset(ordinal)
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        partition.page_cache.load_page(
            SimilarityPageCache::key(run_hash, ordinal, 1),
            || partition.read_page(&self.storage, offset),
            |bytes| partition.descriptor.decode_bucket_page(ordinal, bytes),
        )
    }

    fn read_entry_cached(
        &self,
        partition_ordinal: usize,
        entry_ordinal: u32,
        cached: &mut Option<QueryEntryPage>,
    ) -> Result<SimilarityIndexEntry, SimilarityIndexStoreError> {
        const ENTRIES_PER_PAGE: usize = 25;
        let partition = self
            .partitions
            .get(partition_ordinal)
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        let entry_ordinal = usize::try_from(entry_ordinal)
            .map_err(|_| SimilarityIndexStoreError::IndexCorruption)?;
        if entry_ordinal >= partition.descriptor.entry_count() {
            return Err(SimilarityIndexStoreError::IndexCorruption);
        }
        let page_ordinal = entry_ordinal / ENTRIES_PER_PAGE;
        if let Some(cached) = cached.as_ref().filter(|cached| {
            cached.partition_ordinal == partition_ordinal && cached.page_ordinal == page_ordinal
        }) {
            return cached
                .page
                .entries()
                .get(entry_ordinal % ENTRIES_PER_PAGE)
                .copied()
                .ok_or(SimilarityIndexStoreError::IndexCorruption);
        }
        let run_hash = partition.descriptor.run_hash();
        let page = if let Some(page) = partition.page_cache.get_entry(run_hash, page_ordinal) {
            page
        } else {
            let offset = partition
                .descriptor
                .page_offset(page_ordinal)
                .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
            partition.page_cache.load_page(
                SimilarityPageCache::key(run_hash, page_ordinal, 0),
                || partition.read_page(&self.storage, offset),
                |bytes| partition.descriptor.decode_page(page_ordinal, bytes),
            )?
        };
        let entry = page
            .entries()
            .get(entry_ordinal % ENTRIES_PER_PAGE)
            .copied()
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        *cached = Some(QueryEntryPage {
            partition_ordinal,
            page_ordinal,
            page,
        });
        Ok(entry)
    }
}

impl RecoveredSimilarityPartition {
    fn read_page<I: StorageIo>(&self, storage: &I, offset: u64) -> io::Result<Vec<u8>> {
        match &self.mapping {
            Some(mapping) => mapping.read_at(offset, SIMILARITY_INDEX_PAGE_BYTES),
            None => storage.read_exact_at(&self.name, offset, SIMILARITY_INDEX_PAGE_BYTES),
        }
    }
}

const SIMILARITY_PAGE_CACHE_SLOTS_PER_KIND: usize = 256;

const MAX_BUCKET_FENCE_BYTES: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) struct SimilarityPageCache {
    cache: crate::ReadCacheNamespace,
    automatic_pressure: bool,
    capacity_pages: u64,
    target_pages: AtomicU64,
    // Indexed by cache kind: 0 Entry, 1 Bucket. The aggregate namespace
    // counters cannot tell a missing search spine (Bucket) from missing
    // candidate payload (Entry), which need opposite remedies. Fences are
    // resident with their partition and are not cache entries.
    kind_hits: [AtomicU64; 2],
    kind_misses: [AtomicU64; 2],
    // Presence filters live with their partitions, outside the unified
    // cache budget; this ledger is their only bound and their evidence.
    presence_budget: Arc<crate::similarity_presence::PresenceBudget>,
    presence_skips: AtomicU64,
    presence_false_positives: AtomicU64,
    presence_declined: AtomicU64,
}
impl SimilarityPageCache {
    fn new(snapshot: MemoryPressureSnapshot, automatic_pressure: bool) -> Self {
        let cache = Self {
            cache: if automatic_pressure {
                crate::ReadCacheNamespace::system(crate::ReadCacheClass::SimilarityPage)
            } else {
                crate::ReadCacheNamespace::isolated(crate::ReadCacheClass::SimilarityPage, 0)
            },
            capacity_pages: if automatic_pressure {
                snapshot.effective_limit_bytes() / ACCOUNTED_PAGE_BYTES
            } else {
                similarity_page_cache_capacity()
            },
            automatic_pressure,
            target_pages: AtomicU64::new(0),
            kind_hits: [AtomicU64::new(0), AtomicU64::new(0)],
            kind_misses: [AtomicU64::new(0), AtomicU64::new(0)],
            presence_budget: crate::similarity_presence::PresenceBudget::new(
                crate::similarity_presence::MAX_PRESENCE_BYTES_TOTAL,
            ),
            presence_skips: AtomicU64::new(0),
            presence_false_positives: AtomicU64::new(0),
            presence_declined: AtomicU64::new(0),
        };
        cache.apply_pressure_snapshot(snapshot);
        cache
    }
    fn key(hash: [u8; 32], ordinal: usize, kind: u64) -> crate::ReadCacheKey {
        crate::ReadCacheKey {
            identity: hash,
            ordinal: (ordinal as u64) * 3 + kind,
        }
    }
    fn record_kind(&self, kind: usize, hit: bool) {
        // Independent verification bypasses the namespace counters as well;
        // counting only here would make the per-kind sums diverge.
        if crate::read_intent::independent() {
            return;
        }
        let counter = if hit {
            &self.kind_hits[kind]
        } else {
            &self.kind_misses[kind]
        };
        counter.fetch_add(1, AtomicOrdering::Relaxed);
    }
    pub(crate) fn get_entry(
        &self,
        hash: [u8; 32],
        ordinal: usize,
    ) -> Option<Arc<SimilarityIndexPage>> {
        let found = self.cache.get(Self::key(hash, ordinal, 0));
        self.record_kind(0, found.is_some());
        found
    }
    pub(crate) fn get_bucket(
        &self,
        hash: [u8; 32],
        ordinal: usize,
    ) -> Option<Arc<SimilarityBucketPage>> {
        let found = self.cache.get(Self::key(hash, ordinal, 1));
        self.record_kind(1, found.is_some());
        found
    }
    /// Share a cold page read and decode across concurrent queries, even
    /// when pressure prevents admission. A failed decode is never cached.
    fn load_page<P: Send + Sync + 'static>(
        &self,
        key: crate::ReadCacheKey,
        read: impl FnOnce() -> io::Result<Vec<u8>>,
        decode: impl FnOnce(&[u8]) -> Result<P, SimilarityIndexFormatError>,
    ) -> Result<Arc<P>, SimilarityIndexStoreError> {
        let result = self.cache.coalesce(key, || {
            // A previous leader may have finished between the miss and
            // registration. Independent verification always reads storage.
            if !crate::read_intent::independent()
                && let Some(page) = self.cache.peek::<P>(key)
            {
                return Ok(Arc::new(Ok(page)));
            }
            let _reason = crate::MetadataReadScope::enter_unless_attributed(
                crate::MetadataReadReason::IndexLookup,
            );
            let decoded = decode(&read()?).map(Arc::new);
            if let Ok(page) = &decoded {
                self.cache.insert(
                    key,
                    Arc::clone(page),
                    SIMILARITY_INDEX_PAGE_BYTES as u64,
                    SIMILARITY_INDEX_PAGE_BYTES as u64,
                );
            }
            Ok(Arc::new(decoded))
        })?;
        result.as_ref().clone().map_err(Into::into)
    }

    pub(crate) fn can_warm_page(&self) -> bool {
        !crate::read_intent::independent()
            && self.cache.has_headroom(SIMILARITY_INDEX_PAGE_BYTES as u64)
    }

    pub(crate) fn prepare_audited_partition(&self, pages: usize) {
        self.cache
            .prepare_audited_index((pages as u64).saturating_mul(ACCOUNTED_PAGE_BYTES));
    }

    pub(crate) fn insert_entry(
        &self,
        hash: [u8; 32],
        ordinal: usize,
        page: Arc<SimilarityIndexPage>,
    ) {
        self.cache.insert(
            Self::key(hash, ordinal, 0),
            page,
            SIMILARITY_INDEX_PAGE_BYTES as u64,
            SIMILARITY_INDEX_PAGE_BYTES as u64,
        );
    }
    pub(crate) fn insert_bucket(
        &self,
        hash: [u8; 32],
        ordinal: usize,
        page: Arc<SimilarityBucketPage>,
    ) {
        self.cache.insert(
            Self::key(hash, ordinal, 1),
            page,
            SIMILARITY_INDEX_PAGE_BYTES as u64,
            SIMILARITY_INDEX_PAGE_BYTES as u64,
        );
    }
    pub(crate) fn presence_builder(
        &self,
        distinct_keys: usize,
    ) -> Option<crate::similarity_presence::BucketPresenceBuilder> {
        let builder = crate::similarity_presence::BucketPresenceBuilder::new(
            distinct_keys,
            Arc::clone(&self.presence_budget),
        );
        if builder.is_none() {
            self.presence_declined.fetch_add(1, AtomicOrdering::Relaxed);
        }
        builder
    }

    pub(crate) fn record_presence_skip(&self) {
        self.presence_skips.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn record_presence_false_positive(&self) {
        self.presence_false_positives
            .fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn purge_run(&self, hash: [u8; 32], entry_pages: usize, bucket_pages: usize) {
        self.cache.remove(Self::key(hash, 0, 2));
        for ordinal in 0..entry_pages {
            self.cache.remove(Self::key(hash, ordinal, 0));
        }
        for ordinal in 0..bucket_pages {
            self.cache.remove(Self::key(hash, ordinal, 1));
        }
    }
    fn status(&self) -> SimilarityIndexPageCacheStatus {
        let stats = self.cache.stats();
        let pressure = self.cache.pressure();
        SimilarityIndexPageCacheStatus {
            hits: stats.hits,
            misses: stats.misses,
            entry_hits: self.kind_hits[0].load(AtomicOrdering::Relaxed),
            entry_misses: self.kind_misses[0].load(AtomicOrdering::Relaxed),
            bucket_hits: self.kind_hits[1].load(AtomicOrdering::Relaxed),
            bucket_misses: self.kind_misses[1].load(AtomicOrdering::Relaxed),
            resident_pages: stats.entries,
            evictions: stats.evictions,
            pressure_evictions: stats.pressure_evictions,
            admission_evictions: stats.admission_evictions,
            removals: stats.removals,
            pressure_rejections: stats.rejections,
            target_pages: self.cache.capacity() / ACCOUNTED_PAGE_BYTES,
            capacity_pages: self.capacity_pages,
            reserve_bytes: shared_cache_reserve_bytes(pressure.effective_limit_bytes()),
            effective_limit_bytes: pressure.effective_limit_bytes(),
            available_bytes: pressure.available_bytes(),
            swap_used_bytes: pressure.swap_used_bytes(),
            presence_skips: self.presence_skips.load(AtomicOrdering::Relaxed),
            presence_false_positives: self.presence_false_positives.load(AtomicOrdering::Relaxed),
            presence_declined: self.presence_declined.load(AtomicOrdering::Relaxed),
            presence_bytes: self.presence_budget.used_bytes(),
            presence_filters: self.presence_budget.live_filters(),
        }
    }
    fn apply_pressure_snapshot(&self, snapshot: MemoryPressureSnapshot) {
        if !self.automatic_pressure {
            self.cache.update_pressure(
                snapshot,
                self.capacity_pages * ACCOUNTED_PAGE_BYTES,
                shared_cache_reserve_bytes(snapshot.effective_limit_bytes()),
            );
        }
        self.target_pages.store(
            self.cache.capacity() / ACCOUNTED_PAGE_BYTES,
            AtomicOrdering::Release,
        );
    }
}

fn similarity_page_cache_capacity() -> u64 {
    u64::try_from(2 * SIMILARITY_PAGE_CACHE_SLOTS_PER_KIND)
        .expect("ASSERT: Similarity page-cache capacity fits u64")
}

#[derive(Clone, Copy)]
struct BucketOrdinals {
    values: [u32; 64],
    len: u8,
}

impl Default for BucketOrdinals {
    fn default() -> Self {
        Self {
            values: [0; 64],
            len: 0,
        }
    }
}

impl BucketOrdinals {
    fn push(&mut self, ordinal: u32) -> Result<(), SimilarityIndexStoreError> {
        let index = usize::from(self.len);
        if index >= self.values.len() || index != 0 && self.values[index - 1] >= ordinal {
            return Err(SimilarityIndexStoreError::IndexCorruption);
        }
        self.values[index] = ordinal;
        self.len = self
            .len
            .checked_add(1)
            .ok_or(SimilarityIndexStoreError::CounterOverflow)?;
        Ok(())
    }

    fn get(self, index: usize) -> Option<u32> {
        (index < usize::from(self.len)).then(|| self.values[index])
    }
}

// A query retains at most one independently verified Entry page per cursor.
// It belongs to this immutable index only and is released with the cursor;
// no cache lock or Arc clone is needed for subsequent entries on that page.
struct QueryEntryPage {
    partition_ordinal: usize,
    page_ordinal: usize,
    page: Arc<SimilarityIndexPage>,
}

struct QueryBucketCursor {
    key: SimilarityBucketKey,
    partition_ordinal: usize,
    ordinals: BucketOrdinals,
    next: usize,
    current: SimilarityIndexEntry,
    entry_page: Option<QueryEntryPage>,
}

fn validate_query_entry(
    entry: SimilarityIndexEntry,
    key: SimilarityBucketKey,
    slot: usize,
    bucket_profile: u16,
) -> Result<(), SimilarityIndexStoreError> {
    if entry.fingerprint_profile() != key.fingerprint_profile()
        || similarity_bucket_length(bucket_profile, entry.logical_length()) != key.logical_length()
        || entry.superfeatures().get(slot) != Some(&key.superfeature())
    {
        return Err(SimilarityIndexStoreError::IndexCorruption);
    }
    Ok(())
}

pub(crate) fn insert_ranked_candidate(
    candidates: &mut Vec<SimilarityBaseCandidate>,
    candidate: SimilarityBaseCandidate,
) {
    let key = candidate.rank();
    let position = candidates.partition_point(|existing| existing.rank() < key);
    if candidates.len() < MAX_SIMILARITY_CANDIDATES {
        candidates.insert(position, candidate);
    } else if position < MAX_SIMILARITY_CANDIDATES {
        candidates.pop();
        candidates.insert(position, candidate);
    }
}

/// One pool-wide candidate identity awaiting Exact Index resolution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SimilarityBaseCandidate {
    chunk_id: ChunkId,
    logical_length: u32,
    sketch_distance: u16,
    matched_buckets: u8,
}

impl SimilarityBaseCandidate {
    pub(crate) fn from_entry(
        entry: SimilarityIndexEntry,
        fingerprint: &SimilarityFingerprint,
        matched_buckets: u8,
    ) -> Result<Self, SimilarityIndexStoreError> {
        Ok(Self {
            chunk_id: entry.chunk_id(),
            logical_length: entry.logical_length(),
            sketch_distance: fingerprint
                .distance_from_sketch(entry.fingerprint_profile(), entry.sketch())
                .map_err(map_similarity_error)?,
            matched_buckets,
        })
    }

    /// Ranks more shared Superfeature buckets first, then the nearer Sketch,
    /// then the Chunk ID (ADR 0106). Each shared bucket estimates a quarter
    /// of the content overlap; the Sketch only breaks ties.
    fn rank(self) -> (std::cmp::Reverse<u8>, u16, ChunkId) {
        (
            std::cmp::Reverse(self.matched_buckets),
            self.sketch_distance,
            self.chunk_id,
        )
    }
}

/// Streams one complete bucket at a time; memory does not grow with the pool.
pub(crate) struct SimilarityBuckets<'a, I> {
    index: &'a RecoveredSimilarityIndex<I>,
    partition: usize,
    page: usize,
    reference: usize,
    cached: Option<Arc<SimilarityBucketPage>>,
    entry_page: Option<QueryEntryPage>,
    window: Option<PartitionPages>,
    failed: bool,
}

impl<I: Clone + StorageIo> SimilarityBuckets<'_, I> {
    fn peek_reference(
        &mut self,
    ) -> Result<Option<fastdup_format::SimilarityBucketReference>, SimilarityIndexStoreError> {
        loop {
            let Some(part) = self.index.partitions.get(self.partition) else {
                return Ok(None);
            };
            if self.page >= part.descriptor.bucket_page_count() {
                self.partition += 1;
                self.page = 0;
                self.reference = 0;
                self.cached = None;
                self.entry_page = None;
                self.window = None;
                continue;
            }
            if self.cached.is_none() {
                if self.page == 0
                    && let Some(mapping) = &part.mapping
                {
                    self.window = mapping.compaction_pages(&part.page_cache)?;
                }
                self.cached = Some(match &self.window {
                    Some(pages) => pages.bucket(self.page)?,
                    None => self.index.read_bucket_page(self.partition, self.page)?,
                });
            }
            if let Some(reference) = self
                .cached
                .as_ref()
                .and_then(|page| page.references().get(self.reference))
                .copied()
            {
                return Ok(Some(reference));
            }
            self.page += 1;
            self.reference = 0;
            self.cached = None;
        }
    }

    fn next_bucket(
        &mut self,
    ) -> Result<Option<(SimilarityBucketKey, Vec<SimilarityIndexEntry>)>, SimilarityIndexStoreError>
    {
        let Some(first) = self.peek_reference()? else {
            return Ok(None);
        };
        let key = first.key();
        let mut entries = Vec::new();
        while let Some(reference) = self.peek_reference()? {
            if reference.key() != key {
                break;
            }
            if entries.len() == 64 {
                return Err(SimilarityIndexStoreError::IndexCorruption);
            }
            let entry = match &self.window {
                Some(pages) => pages.entry(reference.entry_ordinal())?,
                None => self.index.read_entry_cached(
                    self.partition,
                    reference.entry_ordinal(),
                    &mut self.entry_page,
                )?,
            };
            validate_query_entry(
                entry,
                key,
                usize::from(key.slot()),
                self.index.bucket_profile(),
            )?;
            if entries
                .last()
                .is_some_and(|previous: &SimilarityIndexEntry| {
                    previous.chunk_id() >= entry.chunk_id()
                })
            {
                return Err(SimilarityIndexStoreError::IndexCorruption);
            }
            entries.push(entry);
            self.reference += 1;
        }
        Ok(Some((key, entries)))
    }
}

impl<I: Clone + StorageIo> Iterator for SimilarityBuckets<'_, I> {
    type Item = Result<(SimilarityBucketKey, Vec<SimilarityIndexEntry>), SimilarityIndexStoreError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        match self.next_bucket() {
            Ok(bucket) => bucket.map(Ok),
            Err(error) => {
                self.failed = true;
                Some(Err(error))
            }
        }
    }
}

impl SimilarityBaseCandidate {
    #[must_use]
    pub const fn chunk_id(self) -> ChunkId {
        self.chunk_id
    }

    #[must_use]
    pub const fn logical_length(self) -> u32 {
        self.logical_length
    }

    #[must_use]
    pub const fn sketch_distance(self) -> u16 {
        self.sketch_distance
    }

    #[must_use]
    pub const fn matched_buckets(self) -> u8 {
        self.matched_buckets
    }
}

/// Evidence from one complete streamed snapshot rebuild.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SimilarityIndexRebuildStatus {
    generation: u64,
    entries_streamed: u64,
    resident_representatives: u64,
    buckets: u64,
    read_mode: SimilarityIndexReadMode,
    source_exact_run_set_id: Option<ExactIndexRunSetId>,
}

/// Repository-wide pressure-bounded Similarity hot-page cache evidence.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SimilarityIndexPageCacheStatus {
    hits: u64,
    misses: u64,
    entry_hits: u64,
    entry_misses: u64,
    bucket_hits: u64,
    bucket_misses: u64,
    resident_pages: u64,
    evictions: u64,
    pressure_evictions: u64,
    admission_evictions: u64,
    removals: u64,
    pressure_rejections: u64,
    target_pages: u64,
    capacity_pages: u64,
    reserve_bytes: u64,
    effective_limit_bytes: u64,
    available_bytes: u64,
    swap_used_bytes: u64,
    presence_skips: u64,
    presence_false_positives: u64,
    presence_declined: u64,
    presence_bytes: u64,
    presence_filters: u64,
}

impl SimilarityIndexPageCacheStatus {
    #[must_use]
    pub const fn hits(self) -> u64 {
        self.hits
    }

    #[must_use]
    pub const fn misses(self) -> u64 {
        self.misses
    }

    #[must_use]
    pub const fn entry_hits(self) -> u64 {
        self.entry_hits
    }

    #[must_use]
    pub const fn entry_misses(self) -> u64 {
        self.entry_misses
    }

    #[must_use]
    pub const fn bucket_hits(self) -> u64 {
        self.bucket_hits
    }

    #[must_use]
    pub const fn bucket_misses(self) -> u64 {
        self.bucket_misses
    }

    #[must_use]
    pub const fn hit_rate_basis_points(self) -> u64 {
        let total = self.hits.saturating_add(self.misses);
        match self.hits.saturating_mul(10_000).checked_div(total) {
            Some(rate) => rate,
            None => 0,
        }
    }

    #[must_use]
    pub const fn resident_pages(self) -> u64 {
        self.resident_pages
    }

    #[must_use]
    pub const fn evictions(self) -> u64 {
        self.evictions
    }

    #[must_use]
    pub const fn pressure_evictions(self) -> u64 {
        self.pressure_evictions
    }

    #[must_use]
    pub const fn admission_evictions(self) -> u64 {
        self.admission_evictions
    }

    #[must_use]
    pub const fn removals(self) -> u64 {
        self.removals
    }

    #[must_use]
    pub const fn pressure_rejections(self) -> u64 {
        self.pressure_rejections
    }

    #[must_use]
    pub const fn target_pages(self) -> u64 {
        self.target_pages
    }

    #[must_use]
    pub const fn capacity_pages(self) -> u64 {
        self.capacity_pages
    }

    #[must_use]
    pub const fn reserve_bytes(self) -> u64 {
        self.reserve_bytes
    }

    #[must_use]
    pub const fn effective_limit_bytes(self) -> u64 {
        self.effective_limit_bytes
    }

    #[must_use]
    pub const fn available_bytes(self) -> u64 {
        self.available_bytes
    }

    #[must_use]
    pub const fn swap_used_bytes(self) -> u64 {
        self.swap_used_bytes
    }

    #[must_use]
    pub const fn presence_skips(self) -> u64 {
        self.presence_skips
    }

    #[must_use]
    pub const fn presence_false_positives(self) -> u64 {
        self.presence_false_positives
    }

    #[must_use]
    pub const fn presence_declined(self) -> u64 {
        self.presence_declined
    }

    #[must_use]
    pub const fn presence_bytes(self) -> u64 {
        self.presence_bytes
    }

    #[must_use]
    pub const fn presence_filters(self) -> u64 {
        self.presence_filters
    }
}

/// Physical page source selected for a recovered Similarity snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SimilarityIndexReadMode {
    /// Bounded positional reads through the generic storage adapter.
    ReadExactAt,
    /// Fully audited direct readers protected by generation leases.
    DirectLease,
}

impl SimilarityIndexRebuildStatus {
    #[must_use]
    pub const fn generation(self) -> u64 {
        self.generation
    }

    #[must_use]
    pub const fn entries_streamed(self) -> u64 {
        self.entries_streamed
    }

    #[must_use]
    pub const fn resident_representatives(self) -> u64 {
        self.resident_representatives
    }

    #[must_use]
    pub const fn buckets(self) -> u64 {
        self.buckets
    }

    #[must_use]
    pub const fn read_mode(self) -> SimilarityIndexReadMode {
        self.read_mode
    }

    /// Exact Run Set built from the same verified pool scan, when the durable
    /// family uses the paired-rebuild format.
    #[must_use]
    pub const fn source_exact_run_set_id(self) -> Option<ExactIndexRunSetId> {
        self.source_exact_run_set_id
    }
}

/// Payload-free evidence from one complete offline Similarity Run audit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SimilarityIndexAuditStatus {
    generation: u64,
    entries_verified: u64,
    pages_verified: u64,
    run_hash: [u8; 32],
}

impl SimilarityIndexAuditStatus {
    #[must_use]
    pub const fn generation(self) -> u64 {
        self.generation
    }

    #[must_use]
    pub const fn entries_verified(self) -> u64 {
        self.entries_verified
    }

    #[must_use]
    pub const fn pages_verified(self) -> u64 {
        self.pages_verified
    }

    #[must_use]
    pub const fn run_hash(self) -> [u8; 32] {
        self.run_hash
    }
}

/// Computes the canonical v1 durable entry for verified logical bytes.
///
/// # Errors
///
/// Rejects empty or oversized logical chunks and arithmetic or format errors.
pub fn similarity_index_entry_v1(
    bytes: &[u8],
) -> Result<SimilarityIndexEntry, SimilarityIndexStoreError> {
    similarity_index_entry_v1_from_verified(ChunkId::of(bytes), bytes)
}

pub(crate) fn similarity_index_entry_v1_from_verified(
    chunk_id: ChunkId,
    bytes: &[u8],
) -> Result<SimilarityIndexEntry, SimilarityIndexStoreError> {
    let fingerprint = SimilarityFingerprint::v1(bytes).map_err(map_similarity_error)?;
    let logical_length =
        u32::try_from(bytes.len()).map_err(|_| SimilarityIndexStoreError::InvalidTarget)?;
    Ok(SimilarityIndexEntry::new(
        chunk_id,
        logical_length,
        fingerprint.profile(),
        fingerprint.superfeatures(),
        fingerprint.sketch(),
    )?)
}

fn verify_expected_descriptor(
    expected: SimilarityIndexRunDescriptor,
    observed: SimilarityIndexRunDescriptor,
) -> Result<(), SimilarityIndexStoreError> {
    if expected.fingerprint_profile() != observed.fingerprint_profile()
        || expected.bucket_profile() != observed.bucket_profile()
        || expected.generation() != observed.generation()
        || expected.file_length() != observed.file_length()
        || expected.run_hash() != observed.run_hash()
    {
        return Err(SimilarityIndexStoreError::PublishVerificationMismatch);
    }
    Ok(())
}

fn verify_partition_reference(
    reference: SimilarityIndexPartitionRef,
    descriptor: SimilarityIndexRunDescriptor,
    minimum_bucket_key: SimilarityBucketKey,
    maximum_bucket_key: SimilarityBucketKey,
) -> Result<(), SimilarityIndexStoreError> {
    if reference.run_hash() != descriptor.run_hash()
        || reference.file_length() != descriptor.file_length()
        || usize::try_from(reference.entry_count()).ok() != Some(descriptor.entry_count())
        || usize::try_from(reference.bucket_count()).ok() != Some(descriptor.bucket_count())
        || usize::try_from(reference.bucket_reference_count()).ok()
            != Some(descriptor.bucket_reference_count())
        || reference.minimum_chunk_id() != descriptor.minimum_chunk_id()
        || reference.maximum_chunk_id() != descriptor.maximum_chunk_id()
        || reference.minimum_bucket_key() != minimum_bucket_key
        || reference.maximum_bucket_key() != maximum_bucket_key
    {
        return Err(SimilarityIndexStoreError::PublishVerificationMismatch);
    }
    Ok(())
}

fn require_supported_profiles(
    fingerprint_profile: u16,
    bucket_profile: u16,
) -> Result<(), SimilarityIndexStoreError> {
    if fingerprint_profile != SIMILARITY_PROFILE_V1
        || !matches!(
            bucket_profile,
            SIMILARITY_BUCKET_PROFILE_V1
                | SIMILARITY_BUCKET_PROFILE_V2
                | SIMILARITY_BUCKET_PROFILE_V3
        )
    {
        return Err(SimilarityIndexStoreError::UnsupportedProfile);
    }
    Ok(())
}

fn remove_if_present<I: StorageIo>(storage: &I, name: &str) -> io::Result<()> {
    match storage.remove_file(name) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

// Object names keep the v1 profile fields as a frozen naming scheme so a
// family stays addressable by generation alone; the manifest and Run
// headers carry the authoritative bucket profile.
fn family_name(generation: u64) -> String {
    format!(
        "similarity-family.{SIMILARITY_PROFILE_V1:04x}.{SIMILARITY_BUCKET_PROFILE_V1:04x}.{generation:016x}.fdsf"
    )
}

fn is_unsupported_direct_publication_name(name: &str) -> bool {
    name.starts_with("similarity.")
        && std::path::Path::new(name)
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("fds"))
}

fn partition_name(generation: u64, partition_ordinal: u16) -> String {
    format!(
        "similarity-part.{SIMILARITY_PROFILE_V1:04x}.{SIMILARITY_BUCKET_PROFILE_V1:04x}.{generation:016x}.{partition_ordinal:04x}.fds"
    )
}

fn parse_family_name(name: &str) -> Result<Option<u64>, SimilarityIndexStoreError> {
    if !name.starts_with("similarity-family.") || name.strip_suffix(".fdsf").is_none() {
        return Ok(None);
    }
    let fields = name.split('.').collect::<Vec<_>>();
    if fields.len() != 5
        || fields[0] != "similarity-family"
        || fields[1] != format!("{SIMILARITY_PROFILE_V1:04x}")
        || fields[2] != format!("{SIMILARITY_BUCKET_PROFILE_V1:04x}")
        || fields[4] != "fdsf"
    {
        return Err(SimilarityIndexStoreError::IdentityMismatch);
    }
    let generation = u64::from_str_radix(fields[3], 16)
        .map_err(|_| SimilarityIndexStoreError::IdentityMismatch)?;
    if generation == 0 || fields[3].len() != 16 {
        return Err(SimilarityIndexStoreError::IdentityMismatch);
    }
    Ok(Some(generation))
}

fn parse_partition_name(name: &str) -> Result<Option<u64>, SimilarityIndexStoreError> {
    if !name.starts_with("similarity-part.") || name.strip_suffix(".fds").is_none() {
        return Ok(None);
    }
    let fields = name.split('.').collect::<Vec<_>>();
    if fields.len() != 6
        || fields[0] != "similarity-part"
        || fields[1] != format!("{SIMILARITY_PROFILE_V1:04x}")
        || fields[2] != format!("{SIMILARITY_BUCKET_PROFILE_V1:04x}")
        || fields[5] != "fds"
        || fields[3].len() != 16
        || fields[4].len() != 4
    {
        return Err(SimilarityIndexStoreError::IdentityMismatch);
    }
    let generation = u64::from_str_radix(fields[3], 16)
        .map_err(|_| SimilarityIndexStoreError::IdentityMismatch)?;
    let ordinal = u16::from_str_radix(fields[4], 16)
        .map_err(|_| SimilarityIndexStoreError::IdentityMismatch)?;
    if generation == 0 || partition_name(generation, ordinal) != name {
        return Err(SimilarityIndexStoreError::IdentityMismatch);
    }
    Ok(Some(generation))
}

fn map_similarity_error(error: SimilarityError) -> SimilarityIndexStoreError {
    match error {
        SimilarityError::EmptyChunk
        | SimilarityError::ChunkTooLarge
        | SimilarityError::InvalidLogicalLength
        | SimilarityError::ProfileMismatch
        | SimilarityError::CandidateLimitExceeded => SimilarityIndexStoreError::InvalidTarget,
        SimilarityError::ArithmeticOverflow => SimilarityIndexStoreError::CounterOverflow,
        _ => SimilarityIndexStoreError::IndexCorruption,
    }
}

#[derive(Debug)]
pub enum SimilarityIndexStoreError {
    Io(io::Error),
    Format(SimilarityIndexFormatError),
    UnsupportedProfile,
    IdentityMismatch,
    PublishVerificationMismatch,
    InvalidTarget,
    IndexCorruption,
    CounterOverflow,
    OutOfMemory,
    TooManyPartitions,
}

impl fmt::Display for SimilarityIndexStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for SimilarityIndexStoreError {}

impl From<io::Error> for SimilarityIndexStoreError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<SimilarityIndexFormatError> for SimilarityIndexStoreError {
    fn from(error: SimilarityIndexFormatError) -> Self {
        Self::Format(error)
    }
}

impl From<SimilarityIndexFamilyError> for SimilarityIndexStoreError {
    fn from(error: SimilarityIndexFamilyError) -> Self {
        match error {
            SimilarityIndexFamilyError::OutOfMemory => Self::OutOfMemory,
            SimilarityIndexFamilyError::TooManyPartitions => Self::TooManyPartitions,
            SimilarityIndexFamilyError::ArithmeticOverflow => Self::CounterOverflow,
            _ => Self::IndexCorruption,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::BucketOrdinals;

    /// Auditing a Run on every mount must stream it once in spans. Doing that
    /// one page at a time is device-bound at a few thousand IOPS regardless of
    /// how fast the Run streams, which put a 22 second single-threaded audit in
    /// front of every mount on the test appliance. Reading it twice would put
    /// the same avoidable load on the metadata device during ingest, where
    /// online publication audits every new batch and compaction family.
    #[test]
    fn auditing_a_similarity_run_reads_it_in_spans_not_pages() {
        use super::*;
        let root =
            std::env::temp_dir().join(format!("similarity-audit-spans-{}", std::process::id()));
        let mut storage = crate::FsStorageIo::open(&root).unwrap();
        let counters = Arc::new(crate::metadata_read_telemetry::MetadataReadCounters::default());
        storage.metadata_reads = Some(Arc::clone(&counters));
        let repo = SimilarityIndexRepository::new_with_memory_snapshot(
            storage,
            MemoryPressureSnapshot::new(32 << 30, 30 << 30, 0),
        );
        let entries = (1..=8_000_u64)
            .map(|n| {
                let mut id = [0; 32];
                id[..8].copy_from_slice(&n.to_be_bytes());
                SimilarityIndexEntry::new(
                    ChunkId::from_bytes(id),
                    65536,
                    1,
                    [n.wrapping_mul(131) % 1021; 4],
                    [n; 8],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        repo.publish_entries(1, entries).unwrap();
        let lease_reads = || {
            counters
                .rows()
                .iter()
                .filter(|row| row.mode == "directLease")
                .map(|row| row.operations)
                .sum::<u64>()
        };
        let before = lease_reads();
        let index = repo.recover_generation(1).unwrap();
        let reads = lease_reads() - before;
        let descriptor = index.partitions[0].descriptor;
        assert!(
            descriptor.page_count() > crate::similarity_read::SIMILARITY_AUDIT_PAGES_PER_IO_V1,
            "the fixture must span more than one range read: {} pages",
            descriptor.page_count()
        );
        let spans = |pages: usize| {
            pages.div_ceil(crate::similarity_read::SIMILARITY_AUDIT_PAGES_PER_IO_V1) as u64
        };
        let budget = spans(descriptor.page_count()) + spans(descriptor.bucket_page_count()) + 8;
        assert!(
            reads <= budget,
            "auditing {} entry and {} bucket pages took {reads} reads against a {budget} budget",
            descriptor.page_count(),
            descriptor.bucket_page_count()
        );
        // A forced-empty shared cache used to reread random Entry pages
        // for every bucket reference during compaction.
        repo.page_cache
            .apply_pressure_snapshot(MemoryPressureSnapshot::new(32 << 30, 0, 1));
        assert_eq!(repo.page_cache_status().resident_pages(), 0);
        let before = lease_reads();
        let _scan = crate::ReadIntentScope::enter(crate::ReadIntent::Scan);
        let references = index
            .buckets()
            .map(|bucket| bucket.unwrap().1.len())
            .sum::<usize>();
        assert_eq!(references, descriptor.bucket_reference_count());
        assert_eq!(
            lease_reads() - before,
            spans(descriptor.page_count()) + spans(descriptor.bucket_page_count())
        );
        assert_eq!(repo.page_cache_status().resident_pages(), 0);
        drop(index);
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn audited_similarity_pages_are_warm_for_queries() {
        use super::*;
        let root =
            std::env::temp_dir().join(format!("similarity-audit-cache-{}", std::process::id()));
        let mut storage = crate::FsStorageIo::open(&root).unwrap();
        let counters = Arc::new(crate::metadata_read_telemetry::MetadataReadCounters::default());
        storage.metadata_reads = Some(Arc::clone(&counters));
        let repo = SimilarityIndexRepository::new_with_memory_snapshot(
            storage,
            MemoryPressureSnapshot::new(32 << 30, 30 << 30, 0),
        );
        let entries = (1..=512_u64)
            .map(|n| {
                let mut id = [0; 32];
                id[..8].copy_from_slice(&n.to_be_bytes());
                SimilarityIndexEntry::new(
                    ChunkId::from_bytes(id),
                    65536,
                    1,
                    [n.wrapping_mul(131) % 1021; 4],
                    [n; 8],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        repo.publish_entries(1, entries).unwrap();
        let audit_reads = || {
            counters
                .rows()
                .iter()
                .filter(|r| r.mode == "directLease")
                .map(|r| r.operations)
                .sum::<u64>()
        };
        let before_audit = audit_reads();
        let index = repo.recover_generation(1).unwrap();
        let descriptor = index.partitions[0].descriptor;
        assert!(
            audit_reads() - before_audit
                <= 2 * (descriptor.page_count() + descriptor.bucket_page_count()) as u64 + 8,
            "semantic bucket checks must not repeatedly reread all referenced entry pages"
        );
        let before = index.page_cache_status().misses();
        assert_ne!(
            index.buckets().collect::<Result<Vec<_>, _>>().unwrap(),
            [] as [(
                fastdup_format::SimilarityBucketKey,
                std::vec::Vec<fastdup_format::SimilarityIndexEntry>
            ); 0]
        );
        assert_eq!(
            index.page_cache_status().misses(),
            before,
            "a fresh full audit must supply query pages without another backend read"
        );
        let kinds = index.page_cache_status();
        assert_eq!(
            kinds.entry_hits() + kinds.bucket_hits(),
            kinds.hits(),
            "per-kind hits must account for every Similarity page-cache hit"
        );
        assert_eq!(
            kinds.entry_misses() + kinds.bucket_misses(),
            kinds.misses(),
            "per-kind misses must account for every Similarity page-cache miss"
        );
        assert!(
            kinds.bucket_hits() > 0 && kinds.entry_hits() > 0,
            "streaming buckets must touch Bucket and Entry pages"
        );
        let name = partition_name(1, 0);
        drop(index);
        // The warm decoded cache must not conceal a later bad durable image.
        repo.storage
            .write_at(&name, SIMILARITY_INDEX_HEADER_BYTES as u64 + 64, &[255])
            .unwrap();
        assert!(repo.recover_generation(1).is_err());
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn audit_warming_never_evicts_demand_resident_pages() {
        use super::*;
        let root =
            std::env::temp_dir().join(format!("similarity-audit-scan-{}", std::process::id()));
        let storage = crate::FsStorageIo::open(&root).unwrap();
        // The isolated namespace is capped at 512 pages, so two Runs of
        // 12,000 entries each (~480 Entry pages plus Bucket pages) cannot
        // both be resident: warming the second must fill headroom only.
        let repo = SimilarityIndexRepository::new_with_memory_snapshot(
            storage,
            MemoryPressureSnapshot::new(32 << 30, 30 << 30, 0),
        );
        let entries = |range: std::ops::RangeInclusive<u64>| {
            range
                .map(|n| {
                    let mut id = [0; 32];
                    id[..8].copy_from_slice(&n.to_be_bytes());
                    SimilarityIndexEntry::new(
                        ChunkId::from_bytes(id),
                        65536,
                        1,
                        [n.wrapping_mul(131) % 1021; 4],
                        [n; 8],
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>()
        };
        repo.publish_entries(1, entries(1..=12_000)).unwrap();
        let index = repo.recover_generation(1).unwrap();
        // Demand-touch the first Run so its pages are proven residents.
        assert_ne!(
            index.buckets().collect::<Result<Vec<_>, _>>().unwrap(),
            [] as [(
                fastdup_format::SimilarityBucketKey,
                std::vec::Vec<fastdup_format::SimilarityIndexEntry>
            ); 0]
        );
        let filled = repo.page_cache_status();
        assert!(
            filled.resident_pages() >= filled.capacity_pages() - 32,
            "fixture must fill the isolated cache: {} resident of {} capacity",
            filled.resident_pages(),
            filled.capacity_pages()
        );
        repo.publish_entries(2, entries(100_001..=112_000)).unwrap();
        let before = repo.page_cache_status();
        let second = repo.recover_generation(2).unwrap();
        let after = repo.page_cache_status();
        assert_eq!(
            after.admission_evictions(),
            before.admission_evictions(),
            "audit warming is speculative: it must not evict demand pages"
        );
        assert_eq!(
            after.evictions(),
            before.evictions(),
            "audit warming must not evict any resident page"
        );
        drop(second);
        drop(index);
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn page_load_retries_after_io_or_decode_failure_and_bypasses_warm_pages_for_audits() {
        use super::*;
        let cache =
            SimilarityPageCache::new(MemoryPressureSnapshot::new(1 << 30, 1 << 30, 0), false);
        let key = SimilarityPageCache::key([57; 32], 11, 0);
        let read = || Ok(vec![23_u8]);
        let decode = |bytes: &[u8]| Ok(bytes[0]);
        let failed = cache.load_page(key, || Err(io::ErrorKind::UnexpectedEof.into()), decode);
        assert!(
            matches!(failed, Err(SimilarityIndexStoreError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof)
        );
        assert!(
            cache
                .load_page::<u8>(key, read, |_| Err(SimilarityIndexFormatError::InvalidPage))
                .is_err()
        );
        assert_eq!(*cache.load_page(key, read, decode).unwrap(), 23);
        let hit = || cache.load_page(key, || panic!("resident page read again"), decode);
        assert_eq!(*hit().unwrap(), 23);
        {
            let _scope = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
            assert_eq!(*cache.load_page(key, || Ok(vec![42]), decode).unwrap(), 42);
        }
        assert_eq!(*hit().unwrap(), 23);
    }

    #[test]
    fn presence_filter_skips_absent_probes_without_changing_results() {
        use super::*;
        let root = std::env::temp_dir().join(format!("similarity-presence-{}", std::process::id()));
        let storage = crate::FsStorageIo::open(&root).unwrap();
        let repo = SimilarityIndexRepository::new_with_memory_snapshot(
            storage,
            MemoryPressureSnapshot::new(32 << 30, 30 << 30, 0),
        );
        let entries = (1..=2_000_u64)
            .map(|n| {
                let mut id = [0; 32];
                id[..8].copy_from_slice(&n.to_be_bytes());
                SimilarityIndexEntry::new(
                    ChunkId::from_bytes(id),
                    65536,
                    1,
                    [n.wrapping_mul(131) % 1021; 4],
                    [n; 8],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        repo.publish_entries(1, entries.clone()).unwrap();
        let index = repo.recover_generation(1).unwrap();
        let status = repo.page_cache_status();
        assert!(
            status.presence_filters() >= 1 && status.presence_bytes() > 0,
            "recovered partitions must carry a presence filter: {status:?}"
        );
        let profile = index.bucket_profile();
        let present_length = similarity_bucket_length(profile, 65536);
        // Present keys: results must equal the brute-force entry set.
        for n in [1_u64, 7, 123, 999, 2_000] {
            let sf = n.wrapping_mul(131) % 1021;
            for slot in 0..4_u8 {
                let key = SimilarityBucketKey::new(1, slot, present_length, sf).unwrap();
                let found = index.bucket_entries(key).unwrap();
                let mut expected: Vec<ChunkId> = entries
                    .iter()
                    .filter(|entry| entry.superfeatures()[usize::from(slot)] == sf)
                    .map(|entry| entry.chunk_id())
                    .collect();
                let mut got: Vec<ChunkId> = found.iter().map(|entry| entry.chunk_id()).collect();
                expected.sort_unstable();
                got.sort_unstable();
                assert_eq!(got, expected, "filter changed results for {key:?}");
                assert_ne!(got, [] as [fastdup_format::ChunkId; 0]);
            }
        }
        // Absent keys (Superfeatures no entry uses) must be answered by the
        // filter without touching a Bucket page.
        let before = repo.page_cache_status();
        for sf in [2_000_u64, 3_000, 5_000, 9_000] {
            let key = SimilarityBucketKey::new(1, 1, present_length, sf).unwrap();
            assert_eq!(
                index.bucket_entries(key).unwrap(),
                [] as [fastdup_format::SimilarityIndexEntry; 0]
            );
        }
        let after = repo.page_cache_status();
        assert!(
            after.presence_skips() > before.presence_skips(),
            "absent probes must be answered by the presence filter"
        );
        assert_eq!(
            after.bucket_misses(),
            before.bucket_misses(),
            "a presence skip must not touch a Bucket page"
        );
        assert_eq!(after.presence_false_positives(), 0);
        drop(index);
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn removing_a_retired_family_purges_its_cached_pages() {
        use super::*;
        let root =
            std::env::temp_dir().join(format!("similarity-retired-purge-{}", std::process::id()));
        assert!(!root.exists());
        let repository = SimilarityIndexRepository::new_with_memory_snapshot(
            crate::FsStorageIo::open(&root).unwrap(),
            MemoryPressureSnapshot::new(32 << 30, 30 << 30, 0),
        );
        let entries = (1..=512_u64)
            .map(|n| {
                let mut id = [0; 32];
                id[..8].copy_from_slice(&n.to_be_bytes());
                SimilarityIndexEntry::new(
                    ChunkId::from_bytes(id),
                    65536,
                    1,
                    [n.wrapping_mul(131) % 1021; 4],
                    [n; 8],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        repository.publish_entries(1, entries).unwrap();
        let index = repository.recover_generation(1).unwrap();
        assert!(repository.page_cache_status().resident_pages() > 0);
        drop(index);
        repository.unlink_retired_family(1).unwrap();
        repository.storage().sync_root().unwrap();
        assert_eq!(
            repository.page_cache_status().resident_pages(),
            0,
            "pages of a deleted Run cannot be queried again and must not \
             keep displacing active index pages"
        );
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn streamed_buckets_cross_pages_and_resident_fences_survive_cache_pressure() {
        use super::*;
        use std::collections::BTreeMap;
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.artifacts/tests")
            .join(format!("similarity-fences-{}", std::process::id()));
        if root.exists() {
            std::fs::remove_dir_all(&root).unwrap();
        }
        let storage = crate::FsStorageIo::open(&root).unwrap();
        let repository = SimilarityIndexRepository::new_with_memory_snapshot(
            storage,
            MemoryPressureSnapshot::new(32 << 30, 30 << 30, 0),
        );
        let mut expected = BTreeMap::<SimilarityBucketKey, Vec<SimilarityIndexEntry>>::new();
        let entries = (1..=2048_u64)
            .map(|ordinal| {
                let mut id = [0; 32];
                id[..8].copy_from_slice(&ordinal.to_be_bytes());
                let features = [ordinal / 4; 4];
                let entry = SimilarityIndexEntry::new(
                    ChunkId::from_bytes(id),
                    65536,
                    1,
                    features,
                    [ordinal; 8],
                )
                .unwrap();
                for slot in 0..4 {
                    let length =
                        similarity_bucket_length(SIMILARITY_REPRESENTATIVE_PROFILE_CURRENT, 65536);
                    expected
                        .entry(SimilarityBucketKey::new(1, slot, length, ordinal / 4).unwrap())
                        .or_default()
                        .push(entry);
                }
                entry
            })
            .collect::<Vec<_>>();
        repository.publish_entries(1, entries).unwrap();
        let index = repository.recover_generation(1).unwrap();
        assert!(
            index.partitions[0].fences.is_some(),
            "bucket fences must stay resident with their partition"
        );
        assert_eq!(
            index
                .buckets()
                .collect::<Result<BTreeMap<_, _>, _>>()
                .unwrap(),
            expected
        );
        for (&key, entries) in &expected {
            assert_eq!(&index.bucket_entries(key).unwrap(), entries);
        }
        repository
            .page_cache
            .apply_pressure_snapshot(MemoryPressureSnapshot::new(32 << 30, 0, 1));
        assert_eq!(repository.page_cache.status().resident_pages(), 0);
        assert!(
            index.partitions[0].fences.is_some(),
            "cache pressure must not evict the resident search spine"
        );
        for (&key, entries) in &expected {
            assert_eq!(&index.bucket_entries(key).unwrap(), entries);
        }
        assert_eq!(
            index
                .buckets()
                .collect::<Result<BTreeMap<_, _>, _>>()
                .unwrap(),
            expected
        );
        drop(index);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn query_entry_cursor_reuses_verified_pages_and_releases_after_pressure() {
        use super::*;
        let root =
            std::env::temp_dir().join(format!("similarity-query-page-{}", std::process::id()));
        assert!(!root.exists());
        let repository = SimilarityIndexRepository::new_with_memory_snapshot(
            crate::FsStorageIo::open(&root).unwrap(),
            MemoryPressureSnapshot::new(32 << 30, 30 << 30, 0),
        );
        let entries = (1..=51_u64)
            .map(|ordinal| {
                let mut id = [0; 32];
                id[..8].copy_from_slice(&ordinal.to_be_bytes());
                SimilarityIndexEntry::new(ChunkId::from_bytes(id), 65536, 1, [7; 4], [ordinal; 8])
                    .unwrap()
            })
            .collect::<Vec<_>>();
        repository.publish_entries(1, entries.clone()).unwrap();
        let index = repository.recover_generation(1).unwrap();
        let mut cached = None;
        for (ordinal, expected) in entries.iter().enumerate() {
            let before = index.page_cache_status();
            assert_eq!(
                index
                    .read_entry_cached(0, u32::try_from(ordinal).unwrap(), &mut cached)
                    .unwrap(),
                *expected
            );
            let after = index.page_cache_status();
            let lookups = after.hits() + after.misses() - before.hits() - before.misses();
            assert_eq!(lookups, u64::from(ordinal % 25 == 0));
        }
        assert!(index.read_entry_cached(0, 51, &mut cached).is_err());
        assert!(index.read_entry_cached(usize::MAX, 0, &mut cached).is_err());
        // Crossing a partition must not reuse an equal page ordinal from it.
        cached.as_mut().unwrap().partition_ordinal = 1;
        let before = index.page_cache_status();
        assert_eq!(
            index.read_entry_cached(0, 50, &mut cached).unwrap(),
            entries[50]
        );
        let after = index.page_cache_status();
        assert_eq!(
            after.hits() + after.misses() - before.hits() - before.misses(),
            1
        );
        repository
            .page_cache
            .apply_pressure_snapshot(MemoryPressureSnapshot::new(32 << 30, 0, 1));
        assert_eq!(index.page_cache_status().resident_pages(), 0);
        let owner = Arc::downgrade(&cached.as_ref().unwrap().page);
        assert_eq!(
            index.read_entry_cached(0, 50, &mut cached).unwrap(),
            entries[50]
        );
        drop(cached);
        assert!(owner.upgrade().is_none());
        drop(index);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn bucket_ordinals_returns_none_at_capacity() {
        let mut ordinals = BucketOrdinals::default();
        for ordinal in 0..64_u32 {
            ordinals.push(ordinal).expect("fill representative bucket");
        }

        assert_eq!(ordinals.get(63), Some(63));
        assert_eq!(ordinals.get(64), None);
    }
    #[test]
    #[ignore = "manual release-mode shared-cache workload replay"]
    fn shared_cache_similarity_replay_benchmark() {
        use super::*;
        let root =
            std::env::temp_dir().join(format!("similarity-cache-replay-{}", std::process::id()));
        assert!(!root.exists());
        let repository = SimilarityIndexRepository::new(crate::FsStorageIo::open(&root).unwrap());
        let entries = (1..=25_600_u64)
            .map(|ordinal| {
                let mut id = [0; 32];
                id[..8].copy_from_slice(&ordinal.to_be_bytes());
                SimilarityIndexEntry::new(
                    ChunkId::from_bytes(id),
                    65536,
                    1,
                    [ordinal; 4],
                    [ordinal; 8],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        repository.publish_entries(1, entries.clone()).unwrap();
        let index = repository.recover_generation(1).unwrap();
        for round in 0..7 {
            let before = index.page_cache_status();
            let start = std::time::Instant::now();
            for query in 0..8192_u32 {
                let ordinal = (query % 1024) * 25;
                let entry = index.read_entry_cached(0, ordinal, &mut None).unwrap();
                assert_eq!(entry, entries[ordinal as usize]);
                std::hint::black_box(entry);
            }
            let elapsed = start.elapsed();
            let after = index.page_cache_status();
            println!(
                "similarity_replay round={round} queries=8192 elapsed_ns={} hits={} misses={} resident_pages={} target_pages={}",
                elapsed.as_nanos(),
                after.hits() - before.hits(),
                after.misses() - before.misses(),
                after.resident_pages(),
                after.target_pages()
            );
        }
        drop(index);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }
}
