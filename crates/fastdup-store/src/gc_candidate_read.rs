//! Audited immutable-file leases with bounded Direct-I/O reads.
//! Decoded views and encoded ranges use the common application cache.

use fastdup_format::{
    GC_CANDIDATE_CATALOG_HEADER_BYTES, GC_CANDIDATE_CATALOG_ROW_BYTES,
    GcCandidateCatalogDescriptor, GcCandidateCatalogRow,
};

use crate::ImmutableFileLease;
use crate::gc_candidate_catalog::GcCandidateCatalogStoreError;

pub(crate) struct ImmutableGcCandidateCatalog {
    // The lease protects physical identity until the final reader drops.
    lease: ImmutableFileLease,
    descriptor: GcCandidateCatalogDescriptor,
}

impl ImmutableGcCandidateCatalog {
    pub(crate) fn open(
        lease: ImmutableFileLease,
        expected: GcCandidateCatalogDescriptor,
    ) -> Result<Self, GcCandidateCatalogStoreError> {
        Self::open_checked(lease, expected, true)
    }

    /// Opens a lease whose Header/Footer descriptor matches a prior complete
    /// row audit in this process. The immutable lease keeps the same physical
    /// bytes frozen for the reader; the caller must treat the retained row audit
    /// as process-local hint state rather than fresh recovery proof.
    pub(crate) fn open_verified(
        lease: ImmutableFileLease,
        expected: GcCandidateCatalogDescriptor,
    ) -> Result<Self, GcCandidateCatalogStoreError> {
        Self::open_checked(lease, expected, false)
    }

    fn open_checked(
        lease: ImmutableFileLease,
        expected: GcCandidateCatalogDescriptor,
        audit_rows: bool,
    ) -> Result<Self, GcCandidateCatalogStoreError> {
        let _read_reason =
            crate::MetadataReadScope::enter(crate::MetadataReadReason::GarbageCollection);
        let _independent = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
        let batch = lease.independent_read_batch()?;
        if batch.logical_len() != expected.file_length() {
            return Err(GcCandidateCatalogStoreError::IdentityMismatch);
        }

        let descriptor = GcCandidateCatalogDescriptor::decode(
            &batch.read_at(0, GC_CANDIDATE_CATALOG_HEADER_BYTES)?,
            &batch.read_at(expected.footer_offset(), GC_CANDIDATE_CATALOG_HEADER_BYTES)?,
            expected.file_length(),
        )?;
        if descriptor != expected {
            return Err(GcCandidateCatalogStoreError::IdentityMismatch);
        }
        if audit_rows {
            audit_source(&batch, descriptor)?;
        }
        Ok(Self { lease, descriptor })
    }

    pub(crate) const fn descriptor(&self) -> GcCandidateCatalogDescriptor {
        self.descriptor
    }

    pub(crate) fn row(
        &self,
        ordinal: u64,
    ) -> Result<GcCandidateCatalogRow, GcCandidateCatalogStoreError> {
        let _read_reason =
            crate::MetadataReadScope::enter(crate::MetadataReadReason::GarbageCollection);
        let offset = self
            .descriptor
            .row_offset(ordinal)
            .ok_or(GcCandidateCatalogStoreError::IndexCorruption)?;
        let offset =
            usize::try_from(offset).map_err(|_| GcCandidateCatalogStoreError::CounterOverflow)?;
        Ok(self.descriptor.decode_row(
            ordinal,
            &exact_range(&self.lease, offset, GC_CANDIDATE_CATALOG_ROW_BYTES)?,
        )?)
    }

    pub(crate) fn visit_range(
        &self,
        start: u64,
        rows: u64,
        mut visit: impl FnMut(GcCandidateCatalogRow) -> Result<(), GcCandidateCatalogStoreError>,
    ) -> Result<u64, GcCandidateCatalogStoreError> {
        let _read_reason =
            crate::MetadataReadScope::enter(crate::MetadataReadReason::GarbageCollection);
        let start = start.min(self.descriptor.row_count());
        let rows = rows.min(self.descriptor.row_count().saturating_sub(start));
        let mut ordinal = start;
        let mut scanned = 0_u64;
        while scanned < rows {
            let batch = (rows - scanned).min(4_096);
            let offset = self
                .descriptor
                .row_offset(ordinal)
                .ok_or(GcCandidateCatalogStoreError::IndexCorruption)?;
            let length = usize::try_from(batch)
                .map_err(|_| GcCandidateCatalogStoreError::CounterOverflow)?
                * GC_CANDIDATE_CATALOG_ROW_BYTES;
            let bytes = self.lease.read_at(offset, length)?;
            for row in bytes.as_chunks::<GC_CANDIDATE_CATALOG_ROW_BYTES>().0 {
                visit(self.descriptor.decode_row(ordinal, row)?)?;
                ordinal += 1;
                scanned += 1;
            }
        }
        Ok(scanned)
    }

    pub(crate) fn visit_rows(
        &self,
        mut visit: impl FnMut(GcCandidateCatalogRow) -> Result<(), GcCandidateCatalogStoreError>,
    ) -> Result<(), GcCandidateCatalogStoreError> {
        let _read_reason =
            crate::MetadataReadScope::enter(crate::MetadataReadReason::GarbageCollection);
        let mut ordinal = 0;
        while ordinal < self.descriptor.row_count() {
            let rows = (self.descriptor.row_count() - ordinal).min(4096);
            let offset = self
                .descriptor
                .row_offset(ordinal)
                .ok_or(GcCandidateCatalogStoreError::IndexCorruption)?;
            let length = usize::try_from(rows)
                .map_err(|_| GcCandidateCatalogStoreError::CounterOverflow)?
                * GC_CANDIDATE_CATALOG_ROW_BYTES;
            let bytes = self.lease.read_at(offset, length)?;
            for row in bytes.as_chunks::<GC_CANDIDATE_CATALOG_ROW_BYTES>().0 {
                visit(self.descriptor.decode_row(ordinal, row)?)?;
                ordinal += 1;
            }
        }
        Ok(())
    }
}

fn audit_source(
    lease: &crate::IndependentFileReadBatch<'_>,
    descriptor: GcCandidateCatalogDescriptor,
) -> Result<(), GcCandidateCatalogStoreError> {
    let mut audit = descriptor.start_audit();
    let mut ordinal = 0;
    while ordinal < descriptor.row_count() {
        let rows = (descriptor.row_count() - ordinal).min(4096);
        let offset = descriptor
            .row_offset(ordinal)
            .ok_or(GcCandidateCatalogStoreError::IndexCorruption)?;
        let length = usize::try_from(rows)
            .map_err(|_| GcCandidateCatalogStoreError::CounterOverflow)?
            * GC_CANDIDATE_CATALOG_ROW_BYTES;
        let bytes = lease.read_at(offset, length)?;
        for row in bytes.as_chunks::<GC_CANDIDATE_CATALOG_ROW_BYTES>().0 {
            audit.push(row)?;
        }
        ordinal += rows;
    }

    let rows_end = descriptor
        .rows_end()
        .ok_or(GcCandidateCatalogStoreError::IndexCorruption)?;
    let padding = descriptor
        .footer_offset()
        .checked_sub(rows_end)
        .and_then(|len| usize::try_from(len).ok())
        .ok_or(GcCandidateCatalogStoreError::IndexCorruption)?;
    if lease
        .read_at(rows_end, padding)?
        .iter()
        .any(|byte| *byte != 0)
    {
        return Err(GcCandidateCatalogStoreError::IndexCorruption);
    }
    audit.finish()?;
    Ok(())
}

fn exact_range(
    lease: &ImmutableFileLease,
    offset: usize,
    length: usize,
) -> Result<Vec<u8>, GcCandidateCatalogStoreError> {
    Ok(lease.read_at(offset as u64, length)?)
}
