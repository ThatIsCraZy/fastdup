//! Audited immutable-file leases with bounded Direct-I/O reads.
//! Decoded views and encoded ranges use the common application cache.

use fastdup_format::{
    SIMILARITY_INDEX_HEADER_BYTES, SIMILARITY_INDEX_PAGE_BYTES, SimilarityBucketKey,
    SimilarityBucketPage, SimilarityIndexEntry, SimilarityIndexPage, SimilarityIndexRunDescriptor,
    similarity_bucket_length,
};

use crate::ImmutableFileLease;

/// Pages per audit range read: one 256 KiB Direct-I/O range per 64 pages.
pub(crate) const SIMILARITY_AUDIT_PAGES_PER_IO_V1: usize = 64;
/// Decoded pages an audit may hold locally until its complete-file hash
/// passes. This covers every online partition (at most 32,768 bucket
/// references) while keeping the transient decoded set near 10 MiB.
const SIMILARITY_AUDIT_RETAINED_PAGE_LIMIT: usize = 2_048;
use crate::similarity_index_repository::{SimilarityIndexStoreError, SimilarityPageCache};
use std::sync::Arc;

/// One fully audited immutable Similarity Run backed by a read-only file lease.
pub(crate) struct ImmutableSimilarityRun {
    // The lease protects physical identity until the final reader drops.
    lease: ImmutableFileLease,
    descriptor: SimilarityIndexRunDescriptor,
    minimum_bucket_key: SimilarityBucketKey,
    maximum_bucket_key: SimilarityBucketKey,
}

impl ImmutableSimilarityRun {
    pub(crate) fn open(
        lease: ImmutableFileLease,
        expected: SimilarityIndexRunDescriptor,
        page_cache: &SimilarityPageCache,
        observe_bucket_page: impl FnMut(&SimilarityBucketPage),
    ) -> Result<Self, SimilarityIndexStoreError> {
        let _read_reason = crate::MetadataReadScope::enter(crate::MetadataReadReason::IndexAudit);
        let descriptor = expected;
        let (minimum_bucket_key, maximum_bucket_key) =
            audit_source(&lease, descriptor, page_cache, observe_bucket_page)?;
        Ok(Self {
            lease,
            descriptor,
            minimum_bucket_key,
            maximum_bucket_key,
        })
    }

    pub(crate) const fn descriptor(&self) -> SimilarityIndexRunDescriptor {
        self.descriptor
    }

    pub(crate) const fn minimum_bucket_key(&self) -> SimilarityBucketKey {
        self.minimum_bucket_key
    }

    pub(crate) const fn maximum_bucket_key(&self) -> SimilarityBucketKey {
        self.maximum_bucket_key
    }

    /// Full-bucket compaction consumes a complete partition in key order,
    /// while Entry ordinals jump between pages. Hold one bounded partition
    /// per cursor and fetch only contiguous holes in its decoded page cache.
    pub(crate) fn compaction_pages(
        &self,
        cache: &SimilarityPageCache,
    ) -> Result<Option<PartitionPages>, SimilarityIndexStoreError> {
        let run = self.descriptor;
        if run.page_count().saturating_add(run.bucket_page_count())
            > SIMILARITY_AUDIT_RETAINED_PAGE_LIMIT
        {
            return Ok(None);
        }
        let hash = run.run_hash();
        Ok(Some(PartitionPages {
            entries: load_page_holes(
                &self.lease,
                run.page_count(),
                |ordinal| cache.get_entry(hash, ordinal),
                |ordinal| run.page_offset(ordinal),
                |ordinal, bytes| run.decode_page(ordinal, bytes),
            )?,
            buckets: load_page_holes(
                &self.lease,
                run.bucket_page_count(),
                |ordinal| cache.get_bucket(hash, ordinal),
                |ordinal| run.bucket_page_offset(ordinal),
                |ordinal, bytes| run.decode_bucket_page(ordinal, bytes),
            )?,
        }))
    }

    pub(crate) fn read_at(&self, offset: u64, length: usize) -> std::io::Result<Vec<u8>> {
        self.lease.read_at(offset, length)
    }
}

/// Bucket references only depend on these fields of the verified Entry.
/// A large Run can have hundreds of thousands of references in a different
/// order than its Entries. Keep the exact fields for this audit only, even
/// when pressure leaves no room for any reusable page.
#[derive(Clone, Copy)]
pub(super) struct BucketEvidence {
    profile: u16,
    length: u32,
    features: [u64; 4],
}

impl BucketEvidence {
    pub(super) fn new(
        descriptor: SimilarityIndexRunDescriptor,
        entry: SimilarityIndexEntry,
    ) -> Self {
        Self {
            profile: entry.fingerprint_profile(),
            length: similarity_bucket_length(descriptor.bucket_profile(), entry.logical_length()),
            features: entry.superfeatures(),
        }
    }

    pub(super) fn verify(self, key: SimilarityBucketKey) -> Result<(), SimilarityIndexStoreError> {
        if self.profile != key.fingerprint_profile()
            || self.length != key.logical_length()
            || self.features.get(usize::from(key.slot())) != Some(&key.superfeature())
        {
            return Err(SimilarityIndexStoreError::IndexCorruption);
        }
        Ok(())
    }

    pub(super) fn reserve(entries: usize, max_bytes: usize) -> Option<Vec<Self>> {
        // Larger legacy Runs and allocation failure use the paged fallback.
        if entries > max_bytes / size_of::<Self>() {
            return None;
        }
        let mut values = Vec::new();
        values.try_reserve_exact(entries).ok()?;
        Some(values)
    }
}

fn audit_source(
    lease: &ImmutableFileLease,
    descriptor: SimilarityIndexRunDescriptor,
    page_cache: &SimilarityPageCache,
    observe_bucket_page: impl FnMut(&SimilarityBucketPage),
) -> Result<(SimilarityBucketKey, SimilarityBucketKey), SimilarityIndexStoreError> {
    let independent = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
    // One fresh length snapshot and one copy of each endpoint cover the
    // complete audit. The file lease prevents mutation during the walk.
    let batch = lease.independent_read_batch()?;
    if batch.logical_len() != descriptor.file_length() {
        return Err(SimilarityIndexStoreError::IdentityMismatch);
    }
    let header = batch.read_at(0, SIMILARITY_INDEX_HEADER_BYTES)?;
    let footer_offset = descriptor.footer_offset();
    let footer = batch.read_at(footer_offset, SIMILARITY_INDEX_HEADER_BYTES)?;
    if SimilarityIndexRunDescriptor::decode(&header, &footer, batch.logical_len())? != descriptor {
        return Err(SimilarityIndexStoreError::IdentityMismatch);
    }
    let mut audit = descriptor.start_hash_audit();
    audit.update(0, &header)?;
    // Bounded Runs keep their decoded pages only in this local set until
    // the complete-file hash passes. They are admitted to the shared cache
    // after `finish`, so a failed audit cannot poison later opens, and the
    // semantic Bucket walk needs no second pass over the metadata device.
    let mut retained = descriptor
        .page_count()
        .checked_add(descriptor.bucket_page_count())
        .filter(|total| *total <= SIMILARITY_AUDIT_RETAINED_PAGE_LIMIT)
        .map(|_| PartitionPages::default());
    let mut evidence = if retained.is_none() {
        BucketEvidence::reserve(
            descriptor.entry_count(),
            SIMILARITY_AUDIT_RETAINED_PAGE_LIMIT * SIMILARITY_INDEX_PAGE_BYTES,
        )
    } else {
        None
    };
    if let Some(retained) = &mut retained {
        retained
            .entries
            .try_reserve_exact(descriptor.page_count())
            .map_err(|_| SimilarityIndexStoreError::OutOfMemory)?;
        retained
            .buckets
            .try_reserve_exact(descriptor.bucket_page_count())
            .map_err(|_| SimilarityIndexStoreError::OutOfMemory)?;
    }

    for_each_page_span(
        |offset, length| batch.read_at(offset, length),
        |ordinal| descriptor.page_offset(ordinal),
        descriptor.page_count(),
        |ordinal, offset, bytes| {
            let page = descriptor.decode_page(ordinal, bytes)?;
            audit.verify_page(&page)?;
            if let Some(retained) = &mut retained {
                if retained.entries.len() != ordinal {
                    return Err(SimilarityIndexStoreError::IndexCorruption);
                }
                retained.entries.push(Arc::new(page));
            } else if let Some(evidence) = &mut evidence {
                evidence.extend(
                    page.entries()
                        .iter()
                        .map(|&entry| BucketEvidence::new(descriptor, entry)),
                );
            }
            Ok(audit.update(offset, bytes)?)
        },
    )?;

    // Verify the complete fresh on-disk hash and page ordering first. Cached
    // bytes cannot make a damaged publication pass this gate.
    for_each_page_span(
        |offset, length| batch.read_at(offset, length),
        |ordinal| descriptor.bucket_page_offset(ordinal),
        descriptor.bucket_page_count(),
        |ordinal, offset, bytes| {
            let page = descriptor.decode_bucket_page(ordinal, bytes)?;
            audit.verify_bucket_page(&page)?;
            if let Some(retained) = &mut retained {
                if retained.buckets.len() != ordinal {
                    return Err(SimilarityIndexStoreError::IndexCorruption);
                }
                retained.buckets.push(Arc::new(page));
            }
            Ok(audit.update(offset, bytes)?)
        },
    )?;
    audit.update(footer_offset, &footer)?;
    audit.finish()?;
    drop(independent);
    // Post-audit retention is speculative warming: it may fill eviction-free
    // headroom (notably the empty cache at startup) but must never displace
    // demand-resident pages. A newly compacted Run otherwise floods the
    // cache with every Entry page and evicts hot query pages of other Runs.
    let _warming = crate::ReadIntentScope::enter(crate::ReadIntent::Scan);

    if let Some(retained) = retained {
        page_cache.prepare_audited_partition(retained.entries.len() + retained.buckets.len());
        let run_hash = descriptor.run_hash();
        for (ordinal, page) in retained.entries.iter().enumerate() {
            page_cache.insert_entry(run_hash, ordinal, Arc::clone(page));
        }
        return walk_buckets_retained(descriptor, &retained, page_cache, observe_bucket_page);
    }

    // With no reusable space, the local evidence already covers every
    // Entry. Only the sequential Bucket walk remains.
    if evidence.is_none() || page_cache.can_warm_page() {
        warm_entry_pages(lease, descriptor, page_cache)?;
    }
    walk_buckets(
        lease,
        descriptor,
        page_cache,
        evidence.as_deref(),
        observe_bucket_page,
    )
}

fn warm_entry_pages(
    lease: &ImmutableFileLease,
    descriptor: SimilarityIndexRunDescriptor,
    page_cache: &SimilarityPageCache,
) -> Result<(), SimilarityIndexStoreError> {
    let run_hash = descriptor.run_hash();
    let mut ordinal = 0;
    while ordinal < descriptor.page_count() {
        if page_cache.get_entry(run_hash, ordinal).is_some() {
            ordinal += 1;
            continue;
        }
        // Retain only the contiguous absent pages: a warm cache still pays
        // nothing, and a cold one pays one range read instead of one per page.
        let mut span = 1;
        while span < SIMILARITY_AUDIT_PAGES_PER_IO_V1
            && ordinal + span < descriptor.page_count()
            && page_cache.get_entry(run_hash, ordinal + span).is_none()
        {
            span += 1;
        }
        let offset = descriptor
            .page_offset(ordinal)
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        let bytes = page_span(lease, offset, span)?;
        let (page_slices, _) = bytes.as_chunks::<SIMILARITY_INDEX_PAGE_BYTES>();
        for (index, page_bytes) in page_slices.iter().enumerate() {
            let page = Arc::new(descriptor.decode_page(ordinal + index, page_bytes)?);
            page_cache.insert_entry(run_hash, ordinal + index, page);
        }
        ordinal += span;
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct PartitionPages {
    entries: Vec<Arc<SimilarityIndexPage>>,
    buckets: Vec<Arc<SimilarityBucketPage>>,
}

impl PartitionPages {
    pub(crate) fn bucket(
        &self,
        ordinal: usize,
    ) -> Result<Arc<SimilarityBucketPage>, SimilarityIndexStoreError> {
        self.buckets
            .get(ordinal)
            .cloned()
            .ok_or(SimilarityIndexStoreError::IndexCorruption)
    }

    pub(crate) fn entry(
        &self,
        ordinal: u32,
    ) -> Result<SimilarityIndexEntry, SimilarityIndexStoreError> {
        let ordinal =
            usize::try_from(ordinal).map_err(|_| SimilarityIndexStoreError::IndexCorruption)?;
        self.entries
            .get(ordinal / fastdup_format::SIMILARITY_INDEX_ENTRIES_PER_PAGE)
            .and_then(|page| {
                page.entries()
                    .get(ordinal % fastdup_format::SIMILARITY_INDEX_ENTRIES_PER_PAGE)
            })
            .copied()
            .ok_or(SimilarityIndexStoreError::IndexCorruption)
    }
}

fn load_page_holes<P>(
    lease: &ImmutableFileLease,
    count: usize,
    cached: impl Fn(usize) -> Option<Arc<P>>,
    offset: impl Fn(usize) -> Option<u64>,
    decode: impl Fn(usize, &[u8]) -> Result<P, fastdup_format::SimilarityIndexFormatError>,
) -> Result<Vec<Arc<P>>, SimilarityIndexStoreError> {
    let mut pages: Vec<_> = (0..count).map(cached).collect();
    let mut first = 0;
    while first < count {
        if pages[first].is_some() {
            first += 1;
            continue;
        }
        let span = pages[first..]
            .iter()
            .take(SIMILARITY_AUDIT_PAGES_PER_IO_V1)
            .take_while(|page| page.is_none())
            .count();
        let start = offset(first).ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        let bytes = page_span(lease, start, span)?;
        for (index, bytes) in bytes
            .as_chunks::<SIMILARITY_INDEX_PAGE_BYTES>()
            .0
            .iter()
            .enumerate()
        {
            pages[first + index] = Some(Arc::new(decode(first + index, bytes)?));
        }
        first += span;
    }
    pages
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or(SimilarityIndexStoreError::IndexCorruption)
}

/// Proves every Bucket reference against the Entry pages retained by the
/// hash audit. No page is read from the lease a second time.
fn walk_buckets_retained(
    descriptor: SimilarityIndexRunDescriptor,
    retained: &PartitionPages,
    page_cache: &SimilarityPageCache,
    mut observe_bucket_page: impl FnMut(&SimilarityBucketPage),
) -> Result<(SimilarityBucketKey, SimilarityBucketKey), SimilarityIndexStoreError> {
    if retained.entries.len() != descriptor.page_count()
        || retained.buckets.len() != descriptor.bucket_page_count()
    {
        return Err(SimilarityIndexStoreError::IndexCorruption);
    }
    let run_hash = descriptor.run_hash();
    let mut minimum_bucket_key = None;
    let mut maximum_bucket_key = None;
    for (ordinal, page) in retained.buckets.iter().enumerate() {
        minimum_bucket_key.get_or_insert_with(|| page.first_key());
        maximum_bucket_key = Some(page.last_key());
        observe_bucket_page(page);
        for reference in page.references() {
            let entry = retained.entry(reference.entry_ordinal())?;
            BucketEvidence::new(descriptor, entry).verify(reference.key())?;
        }
        page_cache.insert_bucket(run_hash, ordinal, Arc::clone(page));
    }
    Ok((
        minimum_bucket_key.ok_or(SimilarityIndexStoreError::IndexCorruption)?,
        maximum_bucket_key.ok_or(SimilarityIndexStoreError::IndexCorruption)?,
    ))
}

/// Proves every Bucket reference against its Entry and reports the Run's key range.
fn walk_buckets(
    lease: &ImmutableFileLease,
    descriptor: SimilarityIndexRunDescriptor,
    page_cache: &SimilarityPageCache,
    evidence: Option<&[BucketEvidence]>,
    mut observe_bucket_page: impl FnMut(&SimilarityBucketPage),
) -> Result<(SimilarityBucketKey, SimilarityBucketKey), SimilarityIndexStoreError> {
    let run_hash = descriptor.run_hash();
    let mut semantic_entry_page = None;
    let mut minimum_bucket_key = None;
    let mut maximum_bucket_key = None;
    // The walk consumes Bucket pages in ascending order, so a miss can refill a
    // whole span at once instead of paying one Direct-I/O read per page.
    let mut bucket_span: Option<(usize, Vec<u8>)> = None;
    for ordinal in 0..descriptor.bucket_page_count() {
        let page = if let Some(page) = page_cache.get_bucket(run_hash, ordinal) {
            page
        } else {
            bucket_page_from_span(lease, descriptor, ordinal, &mut bucket_span)?
        };
        minimum_bucket_key.get_or_insert_with(|| page.first_key());
        maximum_bucket_key = Some(page.last_key());
        observe_bucket_page(&page);
        for reference in page.references() {
            let ordinal = reference.entry_ordinal();
            let entry = if let Some(entries) = evidence {
                *entries
                    .get(ordinal as usize)
                    .ok_or(SimilarityIndexStoreError::IndexCorruption)?
            } else {
                BucketEvidence::new(
                    descriptor,
                    mapped_entry(
                        lease,
                        descriptor,
                        ordinal,
                        &mut semantic_entry_page,
                        page_cache,
                    )?,
                )
            };
            entry.verify(reference.key())?;
        }
        page_cache.insert_bucket(run_hash, ordinal, page);
    }
    Ok((
        minimum_bucket_key.ok_or(SimilarityIndexStoreError::IndexCorruption)?,
        maximum_bucket_key.ok_or(SimilarityIndexStoreError::IndexCorruption)?,
    ))
}

/// Decodes one Bucket page from the resident span, refilling the span first.
fn bucket_page_from_span(
    lease: &ImmutableFileLease,
    descriptor: SimilarityIndexRunDescriptor,
    ordinal: usize,
    bucket_span: &mut Option<(usize, Vec<u8>)>,
) -> Result<Arc<SimilarityBucketPage>, SimilarityIndexStoreError> {
    let covered = bucket_span.as_ref().is_some_and(|(first, bytes)| {
        ordinal >= *first && ordinal - *first < bytes.len() / SIMILARITY_INDEX_PAGE_BYTES
    });
    if !covered {
        let span = SIMILARITY_AUDIT_PAGES_PER_IO_V1.min(descriptor.bucket_page_count() - ordinal);
        let offset = descriptor
            .bucket_page_offset(ordinal)
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        *bucket_span = Some((ordinal, page_span(lease, offset, span)?));
    }
    let (first, bytes) = bucket_span
        .as_ref()
        .expect("ASSERT: a Bucket span covering this ordinal is resident");
    let start = (ordinal - first) * SIMILARITY_INDEX_PAGE_BYTES;
    Ok(Arc::new(descriptor.decode_bucket_page(
        ordinal,
        &bytes[start..start + SIMILARITY_INDEX_PAGE_BYTES],
    )?))
}

fn mapped_entry(
    lease: &ImmutableFileLease,
    descriptor: SimilarityIndexRunDescriptor,
    entry_ordinal: u32,
    cached_page: &mut Option<(usize, Arc<SimilarityIndexPage>)>,
    page_cache: &SimilarityPageCache,
) -> Result<SimilarityIndexEntry, SimilarityIndexStoreError> {
    let entry_ordinal =
        usize::try_from(entry_ordinal).map_err(|_| SimilarityIndexStoreError::IndexCorruption)?;
    if entry_ordinal >= descriptor.entry_count() {
        return Err(SimilarityIndexStoreError::IndexCorruption);
    }
    let page_ordinal = entry_ordinal / fastdup_format::SIMILARITY_INDEX_ENTRIES_PER_PAGE;
    if cached_page
        .as_ref()
        .is_none_or(|(cached_ordinal, _)| *cached_ordinal != page_ordinal)
    {
        let offset = descriptor
            .page_offset(page_ordinal)
            .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        let page = if let Some(page) = page_cache.get_entry(descriptor.run_hash(), page_ordinal) {
            page
        } else {
            let page = Arc::new(descriptor.decode_page(page_ordinal, &exact_page(lease, offset)?)?);
            page_cache.insert_entry(descriptor.run_hash(), page_ordinal, Arc::clone(&page));
            page
        };
        *cached_page = Some((page_ordinal, page));
    }
    cached_page
        .as_ref()
        .and_then(|(_, page)| {
            page.entries()
                .get(entry_ordinal % fastdup_format::SIMILARITY_INDEX_ENTRIES_PER_PAGE)
        })
        .copied()
        .ok_or(SimilarityIndexStoreError::IndexCorruption)
}

fn exact_page(
    lease: &ImmutableFileLease,
    offset: u64,
) -> Result<Vec<u8>, SimilarityIndexStoreError> {
    let offset = usize::try_from(offset).map_err(|_| SimilarityIndexStoreError::IndexCorruption)?;
    exact_range(lease, offset, SIMILARITY_INDEX_PAGE_BYTES)
}

/// Reads `pages` consecutive pages from `offset` as one Direct-I/O range.
fn page_span(
    lease: &ImmutableFileLease,
    offset: u64,
    pages: usize,
) -> Result<Vec<u8>, SimilarityIndexStoreError> {
    let offset = usize::try_from(offset).map_err(|_| SimilarityIndexStoreError::IndexCorruption)?;
    let length = pages
        .checked_mul(SIMILARITY_INDEX_PAGE_BYTES)
        .ok_or(SimilarityIndexStoreError::IndexCorruption)?;
    let bytes = exact_range(lease, offset, length)?;
    if bytes.len() != length {
        return Err(SimilarityIndexStoreError::IndexCorruption);
    }
    Ok(bytes)
}

/// Walks `count` consecutive pages in ascending order, reading them in bounded
/// spans instead of one range per page.
///
/// The audit sees the same pages, in the same order, decoded from the same
/// bytes; only the I/O granularity differs. Auditing a Run on every mount
/// otherwise costs one 4 KiB Direct-I/O read per page, which is device-bound
/// at a few thousand IOPS no matter how fast the Run can be streamed.
pub(super) fn for_each_page_span(
    read: impl Fn(u64, usize) -> std::io::Result<Vec<u8>>,
    page_offset: impl Fn(usize) -> Option<u64>,
    count: usize,
    mut observe: impl FnMut(usize, u64, &[u8]) -> Result<(), SimilarityIndexStoreError>,
) -> Result<(), SimilarityIndexStoreError> {
    let mut ordinal = 0;
    while ordinal < count {
        let span = SIMILARITY_AUDIT_PAGES_PER_IO_V1.min(count - ordinal);
        let first = page_offset(ordinal).ok_or(SimilarityIndexStoreError::IndexCorruption)?;
        let bytes = read(first, span * SIMILARITY_INDEX_PAGE_BYTES)?;
        let (page_slices, _) = bytes.as_chunks::<SIMILARITY_INDEX_PAGE_BYTES>();
        for (index, page_bytes) in page_slices.iter().enumerate() {
            let offset =
                page_offset(ordinal + index).ok_or(SimilarityIndexStoreError::IndexCorruption)?;
            observe(ordinal + index, offset, page_bytes)?;
        }
        ordinal += span;
    }
    Ok(())
}

fn exact_range(
    lease: &ImmutableFileLease,
    offset: usize,
    length: usize,
) -> Result<Vec<u8>, SimilarityIndexStoreError> {
    Ok(lease.read_at(offset as u64, length)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_evidence_checks_the_exact_slot_profile_length_and_feature() {
        let evidence = BucketEvidence {
            profile: 1,
            length: 65_536,
            features: [5, 6, 7, 8],
        };
        let key = |profile, slot, length, feature| {
            SimilarityBucketKey::new(profile, slot, length, feature).unwrap()
        };
        evidence.verify(key(1, 2, 65_536, 7)).unwrap();
        for mismatch in [
            key(2, 2, 65_536, 7),
            key(1, 1, 65_536, 7),
            key(1, 2, 32_768, 7),
            key(1, 2, 65_536, 8),
        ] {
            assert!(matches!(
                evidence.verify(mismatch),
                Err(SimilarityIndexStoreError::IndexCorruption)
            ));
        }
        let limit = 3 * size_of::<BucketEvidence>();
        assert!(BucketEvidence::reserve(3, limit).is_some());
        assert!(BucketEvidence::reserve(4, limit).is_none());
        assert!(BucketEvidence::reserve(usize::MAX, limit).is_none());
    }
}
