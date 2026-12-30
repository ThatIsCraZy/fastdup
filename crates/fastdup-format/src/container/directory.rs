//! One Record walk for the writer and the independent verifier. The caller
//! supplies freshly encoded or fully checked records in physical order.
use super::envelope::{ContainerCommitment, ContainerHeader, IndexEntry};
use super::image::VerifiedContainerPublication;
use super::{
    CHUNK_TABLE_ENTRY_BYTES, FormatError, RAW_CODEC, RECORD_HEADER_BYTES, SPARSE_XOR_CODEC,
    VerifiedChunkLocation, VerifiedRawLocation, ZSTD_CODEC, ZSTD_PREFIX_CODEC,
    ZSTD_PREFIX_FLEX_CODEC, get_u16, get_u32,
};

pub(super) struct RecordDirectory {
    header: ContainerHeader,
    pub(super) entries: Vec<IndexEntry>,
    pub(super) commitment: Option<ContainerCommitment>,
    locations: Vec<VerifiedChunkLocation>,
    raw_locations: Vec<VerifiedRawLocation>,
    logical_bytes: u64,
    raw_record_count: usize,
    zstd_record_count: usize,
    zstd_prefix_record_count: usize,
    sparse_xor_record_count: usize,
}

impl RecordDirectory {
    pub(super) fn new(
        header: ContainerHeader,
        hash_header: Option<&[u8]>,
    ) -> Result<Self, FormatError> {
        let capacity = header.layout.chunk_entry_count as usize;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(capacity)
            .map_err(|_| FormatError::ArithmeticOverflow)?;
        Ok(Self {
            header,
            entries,
            commitment: hash_header.map(ContainerCommitment::new),
            locations: Vec::with_capacity(capacity),
            raw_locations: Vec::with_capacity(header.layout.record_count as usize),
            logical_bytes: 0,
            raw_record_count: 0,
            zstd_record_count: 0,
            zstd_prefix_record_count: 0,
            sparse_xor_record_count: 0,
        })
    }

    pub(super) fn append(&mut self, encoded: &[u8], record_offset: u64) -> Result<(), FormatError> {
        let start = self.entries.len();
        IndexEntry::append_from_encoded_record(encoded, record_offset, &mut self.entries)?;
        let entries = &self.entries[start..];
        if let Some(commitment) = &mut self.commitment {
            // The table was just parsed with bounded offsets. Feed it while
            // hot, before advancing to the next physical Record.
            let prefix = RECORD_HEADER_BYTES + CHUNK_TABLE_ENTRY_BYTES * entries.len();
            commitment.append_prefix(
                encoded
                    .get(..prefix)
                    .ok_or(FormatError::InvalidContainerLayout)?,
            );
        }
        self.logical_bytes = self
            .logical_bytes
            .checked_add(u64::from(get_u32(encoded, 36)))
            .ok_or(FormatError::ArithmeticOverflow)?;
        let count = match get_u16(encoded, 12) {
            RAW_CODEC => &mut self.raw_record_count,
            ZSTD_CODEC => &mut self.zstd_record_count,
            ZSTD_PREFIX_CODEC | ZSTD_PREFIX_FLEX_CODEC => &mut self.zstd_prefix_record_count,
            SPARSE_XOR_CODEC => &mut self.sparse_xor_record_count,
            _ => return Err(FormatError::UnsupportedHeaderField),
        };
        *count += 1;
        for entry in entries {
            self.locations.push(VerifiedChunkLocation {
                chunk_id: entry.chunk_id,
                logical_length: entry.logical_length,
                container_id: self.header.container_id,
                container_generation: self.header.container_generation,
                record_offset: entry.record_offset,
                record_length: entry.record_length,
                chunk_ordinal: entry.chunk_ordinal,
                decoded_offset: entry.decoded_offset,
                codec_id: entry.codec_id,
                dependency_id: entry.dependency_id,
                record_crc32c: entry.record_crc32c,
                record_decoded_length: entry.record_decoded_length,
                record_payload_length: entry.record_payload_length,
            });
        }
        if get_u16(encoded, 12) == RAW_CODEC {
            let entry = entries.first().ok_or(FormatError::InvalidRawRecord)?;
            self.raw_locations.push(VerifiedRawLocation {
                chunk_id: entry.chunk_id,
                logical_length: entry.logical_length,
                container_id: self.header.container_id,
                container_generation: self.header.container_generation,
                record_offset: entry.record_offset,
                record_length: entry.record_length,
                record_crc32c: entry.record_crc32c,
            });
        }

        Ok(())
    }

    pub(super) fn record_ranges(&self) -> impl Iterator<Item = (u64, u32)> + '_ {
        self.locations
            .iter()
            .filter(|location| location.chunk_ordinal == 0)
            .map(|location| (location.record_offset, location.record_length))
    }

    /// The reader calls this only after checking the complete image against
    /// the freshly derived Index, summary and commitment.
    pub(super) fn into_publication(self) -> VerifiedContainerPublication {
        VerifiedContainerPublication {
            header: self.header,
            locations: self.locations,
            raw_locations: self.raw_locations,
            logical_bytes: self.logical_bytes,
            raw_record_count: self.raw_record_count,
            zstd_record_count: self.zstd_record_count,
            zstd_prefix_record_count: self.zstd_prefix_record_count,
            sparse_xor_record_count: self.sparse_xor_record_count,
        }
    }
}
