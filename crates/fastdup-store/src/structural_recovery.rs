//! Startup-only structure checks. Never implements `RequiredChunkVerifier` and
//! never manufactures a verified payload or deletion capability.
use crate::{ContainerRepository, StorageIo, StoreError, parse_published_name};
use fastdup_format::{
    ChunkId, ContainerId, ContainerStructure, FOOTER_BYTES, HEADER_BYTES, MAX_CONTAINER_BYTES,
};
use std::collections::{BTreeMap, BTreeSet};
use std::io;

#[cfg(test)]
#[path = "structural_recovery/scrub_lookup_tests.rs"]
mod scrub_lookup_tests;

/// Outstanding DATA identities from one selected committed Metadata graph.
/// This is scrub work, never a content proof or deletion capability. Only a
/// completely verified selectable Container can discharge an identity.
#[derive(Debug)]
#[must_use = "the initial scrub must check the selected commit's DATA requirements"]
pub struct PendingDataVerification {
    required: BTreeMap<ChunkId, u64>,
}

impl PendingDataVerification {
    pub(crate) fn new(required: BTreeMap<ChunkId, u64>) -> Self {
        Self { required }
    }

    #[must_use]
    pub fn remaining_chunks(&self) -> usize {
        self.required.len()
    }

    /// Confirms that the scrub found all required identities, including those
    /// whose Container files are missing from the directory snapshot entirely.
    ///
    /// # Errors
    /// Returns the first required Chunk not verified in a selectable Container.
    pub fn finish(self) -> Result<(), StoreError> {
        if let Some((&chunk_id, &logical_length)) = self.required.first_key_value() {
            return Err(StoreError::MissingVerifiedChunk {
                chunk_id,
                logical_length,
            });
        }
        Ok(())
    }

    pub(crate) fn observe_chunks(&mut self, chunks: &[fastdup_format::StructuralChunk]) {
        for chunk in chunks {
            if self.required.get(&chunk.chunk_id).copied() == Some(u64::from(chunk.logical_length))
            {
                self.required.remove(&chunk.chunk_id);
            }
        }
    }
}

impl<I: StorageIo> ContainerRepository<I> {
    /// Independently scrubs one complete Container without retaining its decoded
    /// corpus. Index hints accelerate Base lookup; unavailable hints fall back
    /// to the ordinary independently verified Base discovery path.
    ///
    /// # Errors
    /// Returns payload, dependency, format, identity, or storage failures.
    pub fn scrub_container<X: StorageIo>(
        &self,
        id: ContainerId,
        index: Option<&crate::ActivatedExactIndex<X>>,
    ) -> Result<u64, StoreError> {
        Ok(self
            .scrub_structure(id, index)?
            .descriptor()
            .layout()
            .file_length)
    }

    /// Fully scrubs a Container and discharges matching startup requirements.
    /// Dependent Bases must independently verify before any identity is counted.
    ///
    /// # Errors
    /// Returns the same failures as `scrub_container`.
    pub fn scrub_container_for_recovery<X: StorageIo>(
        &self,
        id: ContainerId,
        index: Option<&crate::ActivatedExactIndex<X>>,
        required: &mut PendingDataVerification,
    ) -> Result<u64, StoreError> {
        let structure = self.scrub_structure(id, index)?;
        if self.selectable_container(id) {
            required.observe_chunks(structure.chunks());
        }
        Ok(structure.descriptor().layout().file_length)
    }

    pub(crate) fn scrub_structure<X: StorageIo>(
        &self,
        id: ContainerId,
        index: Option<&crate::ActivatedExactIndex<X>>,
    ) -> Result<ContainerStructure, StoreError> {
        self.scrub_structure_with_evidence(id, index)
            .map(|(structure, _)| structure)
    }

    pub(crate) fn scrub_structure_with_evidence<X: StorageIo>(
        &self,
        id: ContainerId,
        index: Option<&crate::ActivatedExactIndex<X>>,
    ) -> Result<
        (
            ContainerStructure,
            fastdup_format::VerifiedContainerPublication,
        ),
        StoreError,
    > {
        let _independent = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
        let bytes = self.storage.read(&crate::published_name(id))?;
        // Structural metadata only supplies lookup keys. Full payload proof is
        // still produced below from these same freshly read immutable bytes.
        let structure = fastdup_format::StructuredContainerImage::inspect(&bytes);
        // A speculative structural error must not outrank the full verifier's
        // original error. Reuse the result only after payload verification.
        let mut hints = structure
            .as_ref()
            .ok()
            .map(|image| ScrubBaseHints::new(image.structure(), index));
        let names = hints
            .as_ref()
            .map_or_else(BTreeMap::new, ScrubBaseHints::repeated_containers);
        let mut files = ScrubBaseFiles::default();
        let mut fallback = crate::ContainerBaseResolver::new(self);
        let mut resolver_error = None;
        let mut resolve = |dependency: fastdup_format::DependentDependency| {
            let key = (dependency.chunk_id(), dependency.logical_length());
            if let Some(hints) = &mut hints
                && let Some(slot) = hints.slot(key)
            {
                if let Some(base) = hints.take_verified(slot) {
                    return Ok(base);
                }
                let mut candidates = hints.candidates[slot].into_iter().flatten();
                if let Some(read) = candidates.find_map(|entry| {
                    self.read_verified_candidate_via(entry, || files.read(self, &names, entry))
                        .ok()
                }) {
                    let (mut requested, groups) = read.into_parts();
                    hints.remember_needed(groups);
                    if let Some(base) = requested.pop() {
                        return Ok(base.into_payload());
                    }
                }
            } else if let Some(index) = index
                && let Some(base) = self.find_verified_independent_base_with_index(
                    index,
                    dependency.chunk_id(),
                    dependency.logical_length(),
                )
            {
                return Ok(base);
            }
            fallback.resolve(dependency).map_err(|error| {
                resolver_error = Some(error);
                fastdup_format::FormatError::DependentBaseRequired
            })
        };
        let verified = match structure {
            Ok(image) => image.verify_payloads(&mut resolve),
            // Preserve the full verifier's error priority on damaged images.
            Err(structural_error) => {
                fastdup_format::SealedContainer::verify_publication_with_dependent_resolver(
                    &bytes,
                    &mut resolve,
                )
                .and(Err(structural_error))
            }
        };
        if let Some(error) = resolver_error {
            return Err(error);
        }
        let (structure, verified) = verified?;
        if verified.header().container_id() != id {
            return Err(StoreError::PublishVerificationMismatch);
        }
        Ok((structure, verified))
    }

    /// Validates all metadata of one immutable Container, without payload reads.
    ///
    /// # Errors
    /// Returns naming, length, seal, Record metadata, Index or commitment errors.
    pub fn read_structure(&self, id: ContainerId) -> Result<ContainerStructure, StoreError> {
        let name = crate::published_name(id);
        let length = self.storage.object_len(&name)?;
        if !(HEADER_BYTES as u64 + FOOTER_BYTES..=MAX_CONTAINER_BYTES).contains(&length) {
            return Err(fastdup_format::FormatError::InvalidContainerLength(
                usize::try_from(length).unwrap_or(usize::MAX),
            )
            .into());
        }
        let header = self.storage.read_structure_at(&name, 0, HEADER_BYTES)?;
        let footer = self
            .storage
            .read_structure_at(&name, length - FOOTER_BYTES, HEADER_BYTES)?;
        let structure = ContainerStructure::read(&header, &footer, length, |offset, count| {
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(count)
                .map_err(|_| std::io::Error::from(std::io::ErrorKind::OutOfMemory))?;
            while bytes.len() < count {
                let length = (count - bytes.len()).min(crate::MAX_STORAGE_RANGE_BYTES);
                let part =
                    self.storage
                        .read_structure_at(&name, offset + bytes.len() as u64, length)?;
                if part.len() != length {
                    return Err(StoreError::from(std::io::Error::from(
                        std::io::ErrorKind::UnexpectedEof,
                    )));
                }
                bytes.extend_from_slice(&part);
            }
            Ok::<_, StoreError>(bytes)
        })?;
        if structure.descriptor().container_id() != id {
            return Err(StoreError::PublishedIdentityMismatch {
                name: id,
                header: structure.descriptor().container_id(),
            });
        }
        Ok(structure)
    }

    /// Returns one immutable name snapshot for a startup/background verification
    /// pass. It grants no content or GC authority; concurrent deletion must be
    /// excluded by the owning runtime until the pass completes.
    ///
    /// # Errors
    /// Returns directory or canonical-name errors.
    pub fn recovery_container_snapshot(&self) -> Result<Vec<ContainerId>, StoreError> {
        self.published_container_names()?
            .iter()
            .map(|name| parse_published_name(name)?.ok_or(StoreError::PublishVerificationMismatch))
            .collect()
    }

    /// Returns every Base Chunk named by a stored dependent record in the
    /// published Containers among `names`, sorted and unique, from
    /// authenticated structure alone (ADR 0105). It holds Bases only, never an
    /// inventory of every stored Chunk; callers that then fully verify each
    /// Container must check that this set covers every dependency they observe.
    ///
    /// # Errors
    /// Returns naming, length, seal, structure or allocation errors.
    pub(crate) fn stored_dependent_bases(
        &self,
        names: &[String],
    ) -> Result<Vec<ChunkId>, StoreError> {
        let mut bases = Vec::new();
        for name in names {
            let Some(id) = parse_published_name(name)? else {
                continue;
            };
            let structure = self.read_structure(id)?;
            let dependents = structure
                .chunks()
                .iter()
                .filter(|chunk| chunk.dependency.is_some())
                .count();
            bases
                .try_reserve(dependents)
                .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
            bases.extend(
                structure
                    .chunks()
                    .iter()
                    .filter_map(|chunk| chunk.dependency.map(|(base, _)| base)),
            );
        }
        bases.sort_unstable();
        bases.dedup();
        Ok(bases)
    }

    pub(crate) fn verify_required_chunk_structure(
        &self,
        required: &BTreeMap<ChunkId, u64>,
    ) -> Result<(), StoreError> {
        let names = self.recovery_container_snapshot()?;
        let mut missing = required.clone();
        // Only the selected graph's identities and candidate Bases are retained;
        // never an inventory of every Chunk in the physical pool.
        let mut dependent = BTreeMap::<ChunkId, BTreeSet<(ChunkId, u32)>>::new();
        for id in &names {
            if !self.selectable_container(*id) {
                continue;
            }
            let structure = self.read_structure(*id)?;
            for chunk in structure.chunks() {
                if missing.get(&chunk.chunk_id).copied() != Some(u64::from(chunk.logical_length)) {
                    continue;
                }
                if let Some(base) = chunk.dependency {
                    dependent.entry(chunk.chunk_id).or_default().insert(base);
                } else {
                    missing.remove(&chunk.chunk_id);
                    dependent.remove(&chunk.chunk_id);
                }
            }
        }
        let mut bases: BTreeSet<_> = dependent.values().flatten().copied().collect();
        let mut available = BTreeSet::new();
        if !bases.is_empty() {
            for id in names {
                if !self.selectable_container(id) {
                    continue;
                }
                let structure = self.read_structure(id)?;
                for chunk in structure.chunks() {
                    let key = (chunk.chunk_id, chunk.logical_length);
                    if chunk.dependency.is_none() && bases.remove(&key) {
                        available.insert(key);
                    }
                }
                if bases.is_empty() {
                    break;
                }
            }
        }
        missing.retain(|id, _| {
            !dependent
                .get(id)
                .is_some_and(|choices| choices.iter().any(|base| available.contains(base)))
        });
        if let Some((&chunk_id, &logical_length)) = missing.first_key_value() {
            return Err(StoreError::MissingVerifiedChunk {
                chunk_id,
                logical_length,
            });
        }
        Ok(())
    }
}

// A single Container may depend repeatedly on the same Base or on several
// siblings from one compressed Record. Keep only the bytes still needed in
// this verification, never the potentially much larger backing allocation.
// An overflow uses the same independent lookup or verified scan as before.
const SCRUB_BASE_HINT_KEYS: usize = 256;
const SCRUB_BASE_BYTES: usize = 2 * 1024 * 1024;
const SCRUB_BASE_FILES: usize = 8;

/// One full Container verification may need many different records from the
/// same immutable Base Container. Keep its file and freshly checked envelope
/// together. No handle or earlier verification survives this operation.
#[derive(Default)]
struct ScrubBaseFiles<'a>(
    BTreeMap<
        [u8; 16],
        (
            crate::IndependentObject<'a>,
            fastdup_format::SealedContainerDescriptor,
        ),
    >,
);

impl<'a> ScrubBaseFiles<'a> {
    fn read<I: StorageIo>(
        &mut self,
        repository: &'a ContainerRepository<I>,
        names: &'a BTreeMap<[u8; 16], String>,
        candidate: fastdup_format::ExactIndexEntry,
    ) -> Result<(fastdup_format::SealedContainerDescriptor, Vec<u8>), StoreError> {
        let id = candidate.location().container_id();
        let Some(name) = names.get(&id.bytes()) else {
            return repository
                .read_candidate_record_with_intent(candidate, crate::ReadIntent::Independent);
        };
        let (file, descriptor) = match self.0.entry(id.bytes()) {
            std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
            std::collections::btree_map::Entry::Vacant(slot) => {
                let file = repository.storage.open_independent(name)?;
                let descriptor = ContainerRepository::<I>::fresh_descriptor(id, &file)?;
                slot.insert((file, descriptor))
            }
        };
        ContainerRepository::<I>::read_fresh_record(candidate, *descriptor, file)
    }
}

#[derive(Default)]
struct ScrubBase {
    remaining: usize,
    verified: Option<Box<[u8]>>,
}

type BaseCandidates = [Option<fastdup_format::ExactIndexEntry>; 2];

struct ScrubBaseHints {
    keys: Vec<(ChunkId, u32)>,
    candidates: Vec<BaseCandidates>,
    bases: Vec<ScrubBase>,
    retained: usize,
}

impl ScrubBaseHints {
    fn repeated_containers(&self) -> BTreeMap<[u8; 16], String> {
        let mut ids: Vec<_> = self
            .candidates
            .iter()
            .filter_map(|pair| pair[0].map(|entry| entry.location().container_id()))
            .collect();
        ids.sort_unstable_by_key(|id| id.bytes());
        let mut repeated: Vec<_> = ids
            .chunk_by(|a, b| a == b)
            .filter(|group| group.len() > 1)
            .map(|group| (group[0], group.len()))
            .collect();
        repeated.sort_unstable_by_key(|&(id, count)| (std::cmp::Reverse(count), id.bytes()));
        repeated
            .into_iter()
            .take(SCRUB_BASE_FILES)
            .map(|(id, _)| (id.bytes(), crate::published_name(id)))
            .collect()
    }

    fn new<X: StorageIo>(
        structure: &ContainerStructure,
        index: Option<&crate::ActivatedExactIndex<X>>,
    ) -> Self {
        let mut counts = BTreeMap::<_, ScrubBase>::new();
        if index.is_some() {
            for key in structure
                .chunks()
                .iter()
                .filter_map(|chunk| chunk.dependency)
            {
                if counts.len() < SCRUB_BASE_HINT_KEYS {
                    counts.entry(key).or_default().remaining += 1;
                } else if let Some(base) = counts.get_mut(&key) {
                    base.remaining += 1;
                }
            }
        }
        let (keys, bases): (Vec<_>, Vec<_>) = counts.into_iter().unzip();
        // Index damage remains advisory. Even a matching hint is never proof.
        let candidates = index
            .filter(|_| !keys.is_empty())
            .and_then(|index| index.lookup_transitions_batch(&keys).ok())
            .unwrap_or_default()
            .into_iter()
            .zip(&keys)
            .map(|(lookup, &(chunk, length))| lookup.independent_bases(chunk, length))
            .collect();
        Self {
            keys,
            candidates,
            bases,
            retained: 0,
        }
    }

    fn slot(&self, key: (ChunkId, u32)) -> Option<usize> {
        self.keys
            .binary_search(&key)
            .ok()
            .filter(|&i| i < self.candidates.len())
    }

    fn take_verified(&mut self, slot: usize) -> Option<Vec<u8>> {
        let base = &mut self.bases[slot];
        // Structural counts are a hint, not a condition for correctness.
        base.remaining = base.remaining.saturating_sub(1);
        if base.remaining == 0 {
            let bytes = base.verified.take()?;
            self.retained -= bytes.len();
            Some(bytes.into_vec())
        } else {
            Some(base.verified.as_deref()?.to_vec())
        }
    }

    fn remember_needed(&mut self, groups: Vec<Vec<fastdup_format::VerifiedChunkPayload>>) {
        for payload in groups.into_iter().flatten() {
            let Ok(length) = u32::try_from(payload.len()) else {
                continue;
            };
            let Some(slot) = self.slot((payload.chunk_id(), length)) else {
                continue;
            };
            let base = &mut self.bases[slot];
            if base.remaining == 0
                || base.verified.is_some()
                || payload.len() > SCRUB_BASE_BYTES - self.retained
            {
                continue;
            }
            // Only reuse a sibling at a still-active physical location. The
            // latest transition for that location wins, including tombstones.
            let Some(proof) = payload
                .verified_location()
                .and_then(|location| fastdup_format::ExactIndexEntry::from_verified(location).ok())
            else {
                continue;
            };
            if self.candidates[slot].contains(&Some(proof)) {
                self.retained += payload.len();
                base.verified = Some(payload.as_slice().into());
            }
        }
    }
}
