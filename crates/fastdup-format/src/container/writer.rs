//! Container layout, record assembly and sealing with writer-carried evidence.
use super::adaptive::{AdaptiveContainerEncoding, AdaptiveRecordPlan};
use super::aligned::AlignedContainerBuilder;
#[cfg(test)]
use super::aligned::AlignedContainerBytes;
use super::compression::IncompressibilityGateMetrics;
use super::directory::RecordDirectory;
use super::envelope::{ContainerHeader, encode_footer, encode_index_into_zeroed, validate_layout};
use super::summary::{ContainerIntrinsicSummary, IntrinsicSummaryAccumulator};
use super::{
    ContainerId, ContainerLayout, FOOTER_BYTES, FOOTER_CRC_OFFSET, FOOTER_HASH_OFFSET, FormatError,
    HEADER_BYTES, INDEX_ENTRY_BYTES, INDEX_HEADER_BYTES, MAX_RECORD_BYTES, MIN_RAW_RECORD_BYTES,
    RECORD_ALIGNMENT, align_up, crc32c_with_zeroed_field, get_u32, put_u32,
};
use fastdup_copy_metrics::CopyClass;
use fastdup_copy_metrics::record_copy;
use std::num::NonZeroUsize;

fn adaptive_container_layout(
    records: &[AdaptiveRecordPlan<'_>],
) -> Result<(ContainerLayout, ContainerIntrinsicSummary), FormatError> {
    if records.is_empty() {
        return Err(FormatError::InvalidContainerLayout);
    }
    let record_count = u32::try_from(records.len()).map_err(|_| FormatError::ArithmeticOverflow)?;
    let mut chunk_entry_count = 0_u32;
    let mut summary = IntrinsicSummaryAccumulator::with_record_capacity(records.len())?;
    let mut index_offset =
        u64::try_from(HEADER_BYTES).map_err(|_| FormatError::ArithmeticOverflow)?;
    for record in records {
        record.observe_intrinsic_summary(&mut summary)?;
        chunk_entry_count = chunk_entry_count
            .checked_add(
                u32::try_from(record.chunk_count()).map_err(|_| FormatError::ArithmeticOverflow)?,
            )
            .ok_or(FormatError::ArithmeticOverflow)?;
        index_offset = index_offset
            .checked_add(
                u64::try_from(record.record_length()?)
                    .map_err(|_| FormatError::ArithmeticOverflow)?,
            )
            .ok_or(FormatError::ArithmeticOverflow)?;
    }
    let index_length = INDEX_HEADER_BYTES
        .checked_add(
            u64::from(chunk_entry_count)
                .checked_mul(INDEX_ENTRY_BYTES)
                .ok_or(FormatError::ArithmeticOverflow)?,
        )
        .ok_or(FormatError::ArithmeticOverflow)?;
    let footer_offset = align_up(
        index_offset
            .checked_add(index_length)
            .ok_or(FormatError::ArithmeticOverflow)?,
        FOOTER_BYTES,
    )?;
    let file_length = footer_offset
        .checked_add(FOOTER_BYTES)
        .ok_or(FormatError::ArithmeticOverflow)?;
    let layout = ContainerLayout {
        record_count,
        chunk_entry_count,
        index_offset,
        index_length,
        footer_offset,
        file_length,
    };
    validate_layout(layout)?;
    let summary = summary.finish(layout)?;
    Ok((layout, summary))
}

fn seal_container_envelope(
    container: &mut [u8],
    header: &ContainerHeader,
    intrinsic_summary: ContainerIntrinsicSummary,
    footer_offset: usize,
    directory: &mut RecordDirectory,
) -> Result<(), FormatError> {
    encode_footer(&mut container[footer_offset..], header, intrinsic_summary);
    let offset =
        usize::try_from(header.layout.index_offset).map_err(|_| FormatError::ArithmeticOverflow)?;
    let length =
        usize::try_from(header.layout.index_length).map_err(|_| FormatError::ArithmeticOverflow)?;
    directory.entries.sort_unstable();
    encode_index_into_zeroed(&directory.entries, &mut container[offset..offset + length])?;
    let hash = directory
        .commitment
        .take()
        .ok_or(FormatError::InvalidContainerLayout)?
        .finish(
            &container[offset..offset + length],
            &container[footer_offset..],
        );
    container[footer_offset + FOOTER_HASH_OFFSET..footer_offset + FOOTER_HASH_OFFSET + 32]
        .copy_from_slice(&hash);
    let footer_checksum = crc32c_with_zeroed_field(&container[footer_offset..], FOOTER_CRC_OFFSET);
    put_u32(
        &mut container[footer_offset..],
        FOOTER_CRC_OFFSET,
        footer_checksum,
    );
    Ok(())
}

pub(super) fn encode_container_from_adaptive_plans(
    container_id: ContainerId,
    container_generation: u64,
    records: Vec<AdaptiveRecordPlan<'_>>,
    _permitted_hash_workers: NonZeroUsize,
) -> Result<AdaptiveContainerEncoding, FormatError> {
    let (layout, intrinsic_summary) = adaptive_container_layout(&records)?;
    let header = ContainerHeader::sealed(container_id, container_generation, layout)?;
    let file_length =
        usize::try_from(layout.file_length).map_err(|_| FormatError::ArithmeticOverflow)?;
    let footer_offset =
        usize::try_from(layout.footer_offset).map_err(|_| FormatError::ArithmeticOverflow)?;
    let header_bytes = header.encode(intrinsic_summary);
    let mut directory = RecordDirectory::new(header, Some(&header_bytes))?;
    let mut builder = AlignedContainerBuilder::new(file_length);
    builder.append_slice(&header_bytes);
    let mut cursor = HEADER_BYTES;
    for record in records {
        let record_length = record.record_length()?;
        let end = cursor
            .checked_add(record_length)
            .ok_or(FormatError::ArithmeticOverflow)?;
        record.append_to(&mut builder)?;
        assert_eq!(builder.image_length(), end);
        let container = builder.image();
        directory.append(&container[cursor..end], cursor as u64)?;
        cursor = end;
    }
    assert_eq!(
        u64::try_from(cursor),
        Ok(layout.index_offset),
        "ASSERT: adaptive record plans exactly fill the record region"
    );
    builder.append_zeroed(file_length - cursor);
    let mut container = builder.finish();
    seal_container_envelope(
        &mut container,
        &header,
        intrinsic_summary,
        footer_offset,
        &mut directory,
    )?;
    Ok(AdaptiveContainerEncoding {
        bytes: container,
        publication: directory.into_publication(),
        metrics: IncompressibilityGateMetrics::default(),
    })
}

fn encoded_container_layout(
    records: &[Vec<u8>],
) -> Result<(ContainerLayout, ContainerIntrinsicSummary), FormatError> {
    if records.is_empty() {
        return Err(FormatError::InvalidContainerLayout);
    }
    let record_count = u32::try_from(records.len()).map_err(|_| FormatError::ArithmeticOverflow)?;
    let mut chunk_entry_count = 0_u32;
    let mut summary = IntrinsicSummaryAccumulator::with_record_capacity(records.len())?;
    let mut index_offset =
        u64::try_from(HEADER_BYTES).map_err(|_| FormatError::ArithmeticOverflow)?;
    for record in records {
        assert!(
            record.len() >= MIN_RAW_RECORD_BYTES
                && record.len() <= MAX_RECORD_BYTES
                && record.len().is_multiple_of(usize::from(RECORD_ALIGNMENT))
                && usize::try_from(get_u32(record, 32)) == Ok(record.len())
                && get_u32(record, 56) != 0,
            "ASSERT: internal record writer emitted an impossible structural shape"
        );
        summary.observe_encoded_record(record)?;
        chunk_entry_count = chunk_entry_count
            .checked_add(get_u32(record, 56))
            .ok_or(FormatError::ArithmeticOverflow)?;
        index_offset = index_offset
            .checked_add(u64::try_from(record.len()).map_err(|_| FormatError::ArithmeticOverflow)?)
            .ok_or(FormatError::ArithmeticOverflow)?;
    }
    let index_length = INDEX_HEADER_BYTES
        .checked_add(
            u64::from(chunk_entry_count)
                .checked_mul(INDEX_ENTRY_BYTES)
                .ok_or(FormatError::ArithmeticOverflow)?,
        )
        .ok_or(FormatError::ArithmeticOverflow)?;
    let footer_offset = align_up(
        index_offset
            .checked_add(index_length)
            .ok_or(FormatError::ArithmeticOverflow)?,
        FOOTER_BYTES,
    )?;
    let file_length = footer_offset
        .checked_add(FOOTER_BYTES)
        .ok_or(FormatError::ArithmeticOverflow)?;
    let layout = ContainerLayout {
        record_count,
        chunk_entry_count,
        index_offset,
        index_length,
        footer_offset,
        file_length,
    };
    validate_layout(layout)?;
    let summary = summary.finish(layout)?;
    Ok((layout, summary))
}

pub(super) fn encode_container_from_records(
    container_id: ContainerId,
    container_generation: u64,
    encoded_records: Vec<Vec<u8>>,
    _permitted_hash_workers: NonZeroUsize,
) -> Result<AdaptiveContainerEncoding, FormatError> {
    let (layout, intrinsic_summary) = encoded_container_layout(&encoded_records)?;
    let mut record_offset = HEADER_BYTES as u64;
    let header = ContainerHeader::sealed(container_id, container_generation, layout)?;
    let header_bytes = header.encode(intrinsic_summary);
    let mut directory = RecordDirectory::new(header, Some(&header_bytes))?;
    for encoded in &encoded_records {
        directory.append(encoded, record_offset)?;
        record_offset = record_offset
            .checked_add(u64::try_from(encoded.len()).map_err(|_| FormatError::ArithmeticOverflow)?)
            .ok_or(FormatError::ArithmeticOverflow)?;
    }
    assert_eq!(record_offset, layout.index_offset);
    let file_length_usize =
        usize::try_from(layout.file_length).map_err(|_| FormatError::ArithmeticOverflow)?;
    let footer_offset_usize =
        usize::try_from(layout.footer_offset).map_err(|_| FormatError::ArithmeticOverflow)?;
    let mut container = AlignedContainerBuilder::new(file_length_usize);
    container.append_slice(&header_bytes);
    for mut record in encoded_records {
        record_copy(CopyClass::ContainerAssembly, record.len());
        container.append(&mut record);
    }
    assert_eq!(
        u64::try_from(container.image_length()),
        Ok(layout.index_offset),
        "ASSERT: encoded Records exactly fill the declared record region"
    );
    container.append_zeroed(file_length_usize - container.image_length());
    let mut container = container.finish();
    seal_container_envelope(
        &mut container,
        &header,
        intrinsic_summary,
        footer_offset_usize,
        &mut directory,
    )?;
    Ok(AdaptiveContainerEncoding {
        bytes: container,
        publication: directory.into_publication(),
        metrics: IncompressibilityGateMetrics::default(),
    })
}

#[cfg(test)]
pub(super) fn encode_container_from_adaptive_plans_zeroed(
    container_id: ContainerId,
    container_generation: u64,
    records: Vec<AdaptiveRecordPlan<'_>>,
    _permitted_hash_workers: NonZeroUsize,
) -> Result<AdaptiveContainerEncoding, FormatError> {
    let (layout, intrinsic_summary) = adaptive_container_layout(&records)?;
    let header = ContainerHeader::sealed(container_id, container_generation, layout)?;
    let file_length =
        usize::try_from(layout.file_length).map_err(|_| FormatError::ArithmeticOverflow)?;
    let footer_offset =
        usize::try_from(layout.footer_offset).map_err(|_| FormatError::ArithmeticOverflow)?;
    let header_bytes = header.encode(intrinsic_summary);
    let mut directory = RecordDirectory::new(header, Some(&header_bytes))?;
    let mut container = AlignedContainerBytes::zeroed(file_length);
    container[..HEADER_BYTES].copy_from_slice(&header_bytes);
    let mut cursor = HEADER_BYTES;
    for record in records {
        let record_length = record.record_length()?;
        let end = cursor
            .checked_add(record_length)
            .ok_or(FormatError::ArithmeticOverflow)?;
        record.encode_into(&mut container[cursor..end])?;
        directory.append(&container[cursor..end], cursor as u64)?;
        cursor = end;
    }
    assert_eq!(
        u64::try_from(cursor),
        Ok(layout.index_offset),
        "ASSERT: adaptive record plans exactly fill the record region"
    );
    seal_container_envelope(
        &mut container,
        &header,
        intrinsic_summary,
        footer_offset,
        &mut directory,
    )?;
    Ok(AdaptiveContainerEncoding {
        bytes: container,
        publication: directory.into_publication(),
        metrics: IncompressibilityGateMetrics::default(),
    })
}
