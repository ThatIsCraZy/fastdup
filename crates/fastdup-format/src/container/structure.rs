//! Payload-free structural validation. This is deliberately not a content proof.
use super::dependent::DependentDependency;
use super::directory::RecordDirectory;
use super::image::{VerifiedContainerPublication, verify_payload};
use std::borrow::Cow;

use super::dependent::{is_dependent_codec, is_zstd_prefix_codec, zstd_prefix_codec_id};
use super::envelope::{ContainerCommitment, IndexEntry, verify_index};
use super::records::{validate_logical_chunk_length, validate_raw_record_constants};
use super::summary::IntrinsicSummaryAccumulator;
use super::{
    CHUNK_TABLE_ENTRY_BYTES, CHUNK_TABLE_ENTRY_BYTES_U16, ChunkId, FORMAT_VERSION, FormatError,
    HEADER_BYTES, MAX_DECODED_RECORD_BYTES, MAX_RECORD_BYTES, MIN_RAW_RECORD_BYTES, RAW_CODEC,
    RECORD_ALIGNMENT, RECORD_HEADER_BYTES, RECORD_HEADER_BYTES_U16, RECORD_HEADER_BYTES_U32,
    RECORD_MAGIC, SPARSE_XOR_CODEC, SealedContainerDescriptor, ZSTD_CODEC, ZSTD_LEVEL_V1,
    ZSTD_PREFIX_CODEC, ZSTD_PREFIX_FLEX_CODEC, ZSTD_PREFIX_LEVEL_V1, align_up_usize, get_u16,
    get_u32,
};

/// A Chunk identity and optional Depth-1 dependency authenticated by Container
/// structure. No decoded bytes, verified Location, or publication proof is exposed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StructuralChunk {
    pub chunk_id: ChunkId,
    pub logical_length: u32,
    pub dependency: Option<(ChunkId, u32)>,
}

/// Complete Container metadata, including its structural BLAKE3 commitment.
/// Payload checksums and decoded identities still require demand reads or scrub.
#[derive(Clone, Debug)]
pub struct ContainerStructure {
    descriptor: SealedContainerDescriptor,
    chunks: Vec<StructuralChunk>,
}

/// A borrowed image whose structural commitment, directory, padding and
/// summary match. Its private directory cannot be used as evidence until
/// every payload from these same immutable bytes has been checked.
pub struct StructuredContainerImage<'a> {
    bytes: &'a [u8],
    structure: ContainerStructure,
    directory: Box<RecordDirectory>,
}

impl<'a> StructuredContainerImage<'a> {
    /// Authenticates metadata and prepares the record ranges for one scrub.
    /// # Errors
    /// Returns structural, length, checksum, or directory errors.
    pub fn inspect(bytes: &'a [u8]) -> Result<Self, FormatError> {
        let footer = bytes
            .len()
            .checked_sub(super::FOOTER_BYTES_USIZE)
            .filter(|&offset| offset >= HEADER_BYTES)
            .ok_or(FormatError::InvalidContainerLength(bytes.len()))?;
        let (structure, directory) = ContainerStructure::read_inner(
            &bytes[..HEADER_BYTES],
            &bytes[footer..],
            bytes.len() as u64,
            |offset, length| {
                let start = usize::try_from(offset).map_err(|_| FormatError::ArithmeticOverflow)?;
                let end = start
                    .checked_add(length)
                    .ok_or(FormatError::ArithmeticOverflow)?;
                bytes
                    .get(start..end)
                    .map(Cow::Borrowed)
                    .ok_or(FormatError::InvalidContainerLayout)
            },
            true,
        )?;
        Ok(Self {
            bytes,
            structure,
            directory: directory.ok_or(FormatError::InvalidContainerLayout)?,
        })
    }

    /// Structural hints for batching Base lookups. No payload proof is exposed.
    #[must_use]
    pub const fn structure(&self) -> &ContainerStructure {
        &self.structure
    }

    /// Checks every Record CRC, Base identity, decoded length and target ID.
    /// # Errors
    /// Returns the first record, resolution, codec or content error.
    pub fn verify_payloads(
        self,
        resolve: &mut dyn FnMut(DependentDependency) -> Result<Vec<u8>, FormatError>,
    ) -> Result<(ContainerStructure, VerifiedContainerPublication), FormatError> {
        let mut resolve = Some(resolve);
        for (offset, length) in self.directory.record_ranges() {
            let start = usize::try_from(offset).map_err(|_| FormatError::ArithmeticOverflow)?;
            let end = start
                .checked_add(length as usize)
                .ok_or(FormatError::ArithmeticOverflow)?;
            let encoded = self
                .bytes
                .get(start..end)
                .ok_or(FormatError::InvalidContainerLayout)?;
            verify_payload(encoded, &mut resolve, &mut None)?;
        }
        Ok((self.structure, self.directory.into_publication()))
    }
}

impl ContainerStructure {
    #[must_use]
    pub const fn descriptor(&self) -> SealedContainerDescriptor {
        self.descriptor
    }

    #[must_use]
    pub fn chunks(&self) -> &[StructuralChunk] {
        &self.chunks
    }

    /// Checks the seal, every Record header/Chunk Table, Recovery Index,
    /// structural commitment, and inter-section padding without reading payload.
    ///
    /// # Errors
    /// Returns a bounded-read, structural, checksum, or identity mismatch.
    pub fn read<E: From<FormatError>>(
        header: &[u8],
        footer: &[u8],
        file_length: u64,
        mut read: impl FnMut(u64, usize) -> Result<Vec<u8>, E>,
    ) -> Result<Self, E> {
        Self::read_inner(
            header,
            footer,
            file_length,
            |offset, length| read(offset, length).map(Cow::Owned),
            false,
        )
        .map(|(structure, _)| structure)
    }

    fn read_inner<'a, E: From<FormatError>>(
        header: &[u8],
        footer: &[u8],
        file_length: u64,
        mut read: impl FnMut(u64, usize) -> Result<Cow<'a, [u8]>, E>,
        prepare_scrub: bool,
    ) -> Result<(Self, Option<Box<RecordDirectory>>), E> {
        let (descriptor, expected_summary) =
            SealedContainerDescriptor::decode_envelope(header, footer, file_length)?;
        let layout = descriptor.layout();
        let mut hash = ContainerCommitment::new(header);
        let mut entries = Vec::new();
        let mut directory = if prepare_scrub {
            Some(Box::new(RecordDirectory::new(descriptor.header(), None)?))
        } else {
            entries
                .try_reserve_exact(layout.chunk_entry_count as usize)
                .map_err(|_| FormatError::ArithmeticOverflow)?;
            None
        };
        // The Recovery Index carries no Base length; only the record header
        // (offset 100) records it. Flex records pair differing Base/target
        // lengths, so the target's own length must never stand in for it.
        let mut base_lengths = Vec::new();
        let mut summary =
            IntrinsicSummaryAccumulator::with_record_capacity(layout.record_count as usize)?;
        let mut cursor = HEADER_BYTES as u64;
        for _ in 0..layout.record_count {
            let fixed = read(cursor, RECORD_HEADER_BYTES)?;
            let (record_length, prefix_length) = record_geometry(&fixed)?;
            let end = cursor
                .checked_add(record_length as u64)
                .filter(|end| *end <= layout.index_offset)
                .ok_or(FormatError::InvalidContainerLayout)?;
            let prefix = match fixed {
                // In-memory scrubs can take the whole slice without copying
                // the header and table into a new allocation per Record.
                Cow::Borrowed(_) => read(cursor, prefix_length)?,
                Cow::Owned(mut fixed) => {
                    let table = read(
                        cursor + RECORD_HEADER_BYTES as u64,
                        prefix_length - RECORD_HEADER_BYTES,
                    )?;
                    if table.len() != prefix_length - RECORD_HEADER_BYTES {
                        return Err(FormatError::InvalidRecoveryIndex.into());
                    }
                    fixed.extend_from_slice(&table);
                    Cow::Owned(fixed)
                }
            };
            validate_prefix(&prefix, record_length)?;
            let codec = get_u16(&prefix, 12);
            let mut dependency_id = [0_u8; 32];
            dependency_id.copy_from_slice(&prefix[64..96]);
            summary.observe(
                codec,
                record_length,
                get_u32(&prefix, 36) as usize,
                get_u32(&prefix, 56) as usize,
                is_dependent_codec(codec).then_some(dependency_id),
            )?;
            if is_dependent_codec(codec) {
                let base_length = get_u32(&prefix, 100);
                validate_logical_chunk_length(base_length as usize)?;
                base_lengths.push((cursor, base_length));
            }
            if let Some(directory) = &mut directory {
                directory.append(&prefix, cursor)?;
            } else {
                IndexEntry::append_from_encoded_record(&prefix, cursor, &mut entries)?;
            }
            hash.append_prefix(&prefix);
            cursor = end;
        }
        if cursor != layout.index_offset || summary.finish(layout)? != expected_summary {
            return Err(FormatError::ContainerSummaryMismatch.into());
        }
        let index = read(
            layout.index_offset,
            usize::try_from(layout.index_length).map_err(|_| FormatError::ArithmeticOverflow)?,
        )?;
        if let Some(directory) = &mut directory {
            entries = std::mem::take(&mut directory.entries);
        }
        entries.sort_unstable();
        verify_index(&index, layout.chunk_entry_count, &entries)?;
        if hash.finish(&index, footer) != descriptor.container_hash() {
            return Err(FormatError::ContainerHashMismatch.into());
        }
        let index_end = layout.index_offset + layout.index_length;
        let padding_length = usize::try_from(layout.footer_offset - index_end)
            .map_err(|_| FormatError::ArithmeticOverflow)?;
        let padding = read(index_end, padding_length)?;
        if padding.len() != padding_length || padding.iter().any(|byte| *byte != 0) {
            return Err(FormatError::NonZeroContainerPadding.into());
        }
        let chunks = structural_chunks(entries, &base_lengths)?;
        Ok((Self { descriptor, chunks }, directory))
    }
}

// Records are already visited in increasing offset order. Keep the compact
// Base lengths in that order while the checked directory is sorted by ID.
fn structural_chunks(
    entries: Vec<IndexEntry>,
    base_lengths: &[(u64, u32)],
) -> Result<Vec<StructuralChunk>, FormatError> {
    entries
        .into_iter()
        .map(|entry| {
            let dependency = if is_dependent_codec(entry.codec_id) {
                let position = base_lengths
                    .binary_search_by_key(&entry.record_offset, |&(offset, _)| offset)
                    .map_err(|_| FormatError::InvalidDependentRecord)?;
                Some((ChunkId(entry.dependency_id), base_lengths[position].1))
            } else {
                None
            };
            Ok(StructuralChunk {
                chunk_id: entry.chunk_id,
                logical_length: entry.logical_length,
                dependency,
            })
        })
        .collect()
}

fn record_geometry(bytes: &[u8]) -> Result<(usize, usize), FormatError> {
    if bytes.len() != RECORD_HEADER_BYTES || &bytes[..8] != RECORD_MAGIC {
        return Err(FormatError::InvalidRecordMagic);
    }
    let length = get_u32(bytes, 32) as usize;
    let count = get_u32(bytes, 56) as usize;
    let prefix = count
        .checked_mul(CHUNK_TABLE_ENTRY_BYTES)
        .and_then(|table| table.checked_add(RECORD_HEADER_BYTES))
        .ok_or(FormatError::ArithmeticOverflow)?;
    if !(MIN_RAW_RECORD_BYTES..=MAX_RECORD_BYTES).contains(&length)
        || !length.is_multiple_of(RECORD_ALIGNMENT as usize)
        || count == 0
        || prefix > length
        || prefix != get_u32(bytes, 40) as usize
    {
        return Err(FormatError::InvalidRecordLength(length));
    }
    Ok((length, prefix))
}

fn validate_prefix(bytes: &[u8], record_length: usize) -> Result<(), FormatError> {
    let codec = get_u16(bytes, 12);
    let decoded = get_u32(bytes, 36) as usize;
    let payload = get_u32(bytes, 44) as usize;
    if get_u16(bytes, 8) != FORMAT_VERSION
        || get_u16(bytes, 10) != RECORD_HEADER_BYTES_U16
        || get_u16(bytes, 14) != 0
        || bytes[16..32].iter().any(|b| *b != 0)
        || get_u32(bytes, 48) != RECORD_HEADER_BYTES_U32
        || get_u16(bytes, 52) != CHUNK_TABLE_ENTRY_BYTES_U16
        || get_u16(bytes, 54) != 0
        || decoded == 0
        || decoded > MAX_DECODED_RECORD_BYTES
        || payload == 0
        || align_up_usize(
            bytes
                .len()
                .checked_add(payload)
                .ok_or(FormatError::ArithmeticOverflow)?,
            RECORD_ALIGNMENT as usize,
        )? != record_length
    {
        return Err(FormatError::InvalidRawRecord);
    }
    match codec {
        RAW_CODEC => {
            validate_raw_record_constants(bytes)?;
            if decoded != payload {
                return Err(FormatError::InvalidRawRecord);
            }
        }
        ZSTD_CODEC
            if get_u32(bytes, 96) == ZSTD_LEVEL_V1 as u32
                && bytes[64..96]
                    .iter()
                    .chain(&bytes[100..128])
                    .all(|b| *b == 0) => {}
        ZSTD_PREFIX_CODEC | ZSTD_PREFIX_FLEX_CODEC | SPARSE_XOR_CODEC => {
            if get_u32(bytes, 56) != 1
                || (is_zstd_prefix_codec(codec)
                    && codec != zstd_prefix_codec_id(get_u32(bytes, 100), get_u32(bytes, 36)))
                || (codec == SPARSE_XOR_CODEC && get_u32(bytes, 100) != get_u32(bytes, 36))
                || bytes[64..96].iter().all(|b| *b == 0)
                || get_u32(bytes, 96)
                    != if is_zstd_prefix_codec(codec) {
                        ZSTD_PREFIX_LEVEL_V1 as u32
                    } else {
                        1
                    }
                || (is_zstd_prefix_codec(codec) && bytes[104..128].iter().any(|b| *b != 0))
                || (codec == SPARSE_XOR_CODEC && bytes[112..128].iter().any(|b| *b != 0))
            {
                return Err(FormatError::InvalidDependentRecord);
            }
            if codec == SPARSE_XOR_CODEC {
                let runs = get_u32(bytes, 104) as usize;
                let xor = get_u32(bytes, 108) as usize;
                if runs == 0
                    || xor == 0
                    || runs > decoded
                    || xor > decoded
                    || runs.checked_mul(8).and_then(|v| v.checked_add(xor)) != Some(payload)
                {
                    return Err(FormatError::InvalidDependentRecord);
                }
            }
        }
        _ => return Err(FormatError::InvalidZstdRecord),
    }
    let mut cursor = 0_usize;
    for chunk in bytes[RECORD_HEADER_BYTES..]
        .as_chunks::<CHUNK_TABLE_ENTRY_BYTES>()
        .0
    {
        let length = get_u32(chunk, 36) as usize;
        validate_logical_chunk_length(length)?;
        if get_u32(chunk, 32) as usize != cursor || chunk[40..].iter().any(|b| *b != 0) {
            return Err(FormatError::InvalidRecoveryIndex);
        }
        cursor = cursor
            .checked_add(length)
            .ok_or(FormatError::ArithmeticOverflow)?;
    }
    if cursor != decoded {
        return Err(FormatError::InvalidRecoveryIndex);
    }
    Ok(())
}
