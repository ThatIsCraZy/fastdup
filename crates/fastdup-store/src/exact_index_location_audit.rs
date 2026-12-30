//! Bounded physical-order verification of effective ACTIVE Exact locations.
//! All bytes are read under Independent intent. The caller validates global
//! transition order in the same merge that supplies these windows.

use std::sync::Arc;

use fastdup_format::{ExactIndexEntry, SealedContainerDescriptor};

use crate::{
    ActivatedExactIndex, ContainerRepository, ExactIndexStoreError, MAX_STORAGE_RANGE_BYTES,
    StorageIo, StoreError, map_exact_location_error, published_name,
};

// At most ~1 MiB of Exact coordinates, independent of repository size.
pub(crate) const WINDOW_ENTRIES: usize = 8192;

pub(crate) fn verify_window<I: StorageIo, J: StorageIo>(
    containers: &ContainerRepository<I>,
    index: &ActivatedExactIndex<J>,
    entries: &mut [ExactIndexEntry],
) -> Result<(), ExactIndexStoreError> {
    entries.sort_unstable_by_key(|entry| {
        let location = entry.location();
        (location.container_id().bytes(), location.record_offset())
    });
    for group in entries.chunk_by(|a, b| a.location().container_id() == b.location().container_id())
    {
        let id = group[0].location().container_id();
        let name = published_name(id);
        let file = containers
            .storage
            .open_independent(&name)
            .map_err(StoreError::from)?;
        let descriptor = ContainerRepository::<I>::fresh_descriptor(id, &file)?;
        let mut pending = group;
        while let Some(first) = pending.first() {
            let start = first.location().record_offset();
            let mut end = start;
            let mut previous_offset = start;
            let mut count = 0;
            // Keep siblings in one read and combine adjacent records only.
            // Every range is paired before it can extend the physical read.
            for &entry in pending {
                let range = descriptor
                    .record_range(entry)
                    .map_err(map_exact_location_error)?;
                let next_end = range.offset() + range.length() as u64;
                if range.offset() < end && (range.offset() != previous_offset || next_end != end) {
                    return Err(StoreError::ExactLocationMismatch.into());
                }
                if range.offset() > end || next_end - start > MAX_STORAGE_RANGE_BYTES as u64 {
                    break;
                }
                previous_offset = range.offset();
                end = next_end;
                count += 1;
            }
            if count == 0 {
                return Err(StoreError::ExactLocationMismatch.into());
            }
            let length =
                usize::try_from(end - start).map_err(|_| ExactIndexStoreError::CounterOverflow)?;
            let bytes = Arc::new(file.read_at(start, length).map_err(StoreError::from)?);
            let (batch, rest) = pending.split_at(count);
            for record in
                batch.chunk_by(|a, b| a.location().record_offset() == b.location().record_offset())
            {
                verify_record(containers, index, descriptor, record, &bytes, start)?;
            }
            pending = rest;
        }
    }
    Ok(())
}

fn verify_record<I: StorageIo, J: StorageIo>(
    containers: &ContainerRepository<I>,
    index: &ActivatedExactIndex<J>,
    descriptor: SealedContainerDescriptor,
    entries: &[ExactIndexEntry],
    bytes: &Arc<Vec<u8>>,
    start: u64,
) -> Result<(), ExactIndexStoreError> {
    let first = entries[0];
    let location = first.location();
    let offset = usize::try_from(location.record_offset() - start)
        .map_err(|_| ExactIndexStoreError::CounterOverflow)?;
    let range = offset..offset + location.record_length() as usize;
    if location.dependency_id() == [0; 32] {
        descriptor
            .decode_owned_candidate_payloads(entries, bytes, range)
            .map_err(map_exact_location_error)?;
    } else {
        // A dependent record contains exactly one target. Resolve the Base
        // using the length authenticated by this record (including codec 5).
        if entries.len() != 1 {
            return Err(StoreError::ExactLocationMismatch.into());
        }
        let encoded = bytes.get(range).ok_or(StoreError::ExactLocationMismatch)?;
        let mut missing = false;
        let result =
            descriptor.decode_dependent_candidate_resolving_base(first, encoded, |dependency| {
                let base = containers.find_verified_independent_base_payload_with_index(
                    index,
                    dependency.chunk_id(),
                    dependency.logical_length(),
                    None,
                );
                missing = base.is_none();
                base
            });
        if missing {
            return Err(ExactIndexStoreError::DependencyMismatch);
        }
        result.map_err(map_exact_location_error)?;
    }
    Ok(())
}
