//! A fresh read of one published immutable name. This is operation-local:
//! neither its file handle nor its envelope goes into a resident cache.
use std::io;

use crate::{
    FsStorageIo, MAX_STORAGE_RANGE_BYTES, ReadIntent, ReadIntentScope, check_read_end, direct_io,
    metadata_read_telemetry,
};

/// An independent bounded reader for a single immutable object. Opening the
/// next reader must observe fresh length heads, even for the same name.
pub struct IndependentObject<'a> {
    length: u64,
    read: Box<dyn Fn(u64, usize) -> io::Result<Vec<u8>> + 'a>,
}

impl<'a> IndependentObject<'a> {
    /// Wraps a backend's independent reads, e.g. to apply pacing or telemetry.
    pub fn new(length: u64, read: impl Fn(u64, usize) -> io::Result<Vec<u8>> + 'a) -> Self {
        Self {
            length,
            read: Box::new(read),
        }
    }

    #[must_use]
    pub const fn logical_len(&self) -> u64 {
        self.length
    }

    /// Reads exactly one bounded range in this operation.
    ///
    /// # Errors
    /// Returns range, short-read or backend I/O errors.
    pub fn read_at(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        if length > MAX_STORAGE_RANGE_BYTES {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let end = offset
            .checked_add(length as u64)
            .ok_or(io::ErrorKind::InvalidInput)?;
        check_read_end(end, self.length)?;
        let _independent = ReadIntentScope::enter(ReadIntent::Independent);
        let bytes = (self.read)(offset, length)?;
        if bytes.len() != length {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(bytes)
    }
}

impl FsStorageIo {
    pub(super) fn open_fresh_object<'a>(
        &'a self,
        name: &'a str,
    ) -> io::Result<IndependentObject<'a>> {
        // Pin the inode, as for a whole-object read. Published container bytes
        // are immutable. Never resolve a later range against a different inode.
        let file = direct_io::open(&self.path(name)?, false)?;
        let (layout, prefix) = direct_io::layout_with_prefix(&file)?;
        Ok(IndependentObject::new(
            layout.length,
            move |offset, length| {
                let span = metadata_read_telemetry::ReadSpan::start(
                    self.metadata_reads.as_deref(),
                    name,
                    0,
                    Some(length),
                );
                let result = if offset == 0 && length <= prefix.len() {
                    Ok(prefix[..length].to_vec())
                } else {
                    direct_io::read_with_layout(&file, layout, offset, length)
                };
                span.finish(&result);
                result
            },
        ))
    }
}
