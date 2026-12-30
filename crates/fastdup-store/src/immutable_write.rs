//! Bounded write batching for unpublished immutable objects. This is transient
//! writer workspace, not a cache: callers explicitly flush before verification,
//! synchronization or publication. Dropping a failed writer publishes nothing.
use std::io;

use crate::StorageIo;

/// Maximum payload per buffered write of a temporary immutable image.
pub const WRITE_BATCH_BYTES: usize = 1024 * 1024;

/// Writes a fresh image or replaces an unpublished temporary left by an
/// interrupted attempt. Only the owner of the temporary name may resume it.
/// A final file sync is required before publication in either case.
pub(crate) fn write_or_resume_image<I: StorageIo>(
    storage: &I,
    name: &str,
    bytes: &[u8],
) -> io::Result<()> {
    match storage.create_new_unpublished_image(name, bytes) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            write_image_unpublished(storage, name, bytes)?;
            storage.set_len_unpublished(name, bytes.len() as u64)
        }
        Err(error) => Err(error),
    }
}

/// Writes an unpublished temporary image. Its caller must fix the final length
/// and synchronize the file before publication.
pub(crate) fn write_image_unpublished<I: StorageIo + ?Sized>(
    storage: &I,
    name: &str,
    bytes: &[u8],
) -> io::Result<()> {
    for (ordinal, batch) in bytes.chunks(WRITE_BATCH_BYTES).enumerate() {
        storage.write_unpublished_at(name, (ordinal * WRITE_BATCH_BYTES) as u64, batch)?;
    }
    Ok(())
}

/// Default creation of one unpublished object whose complete image is already
/// known. Backends that can bundle the storage envelope and payload into fewer
/// aligned writes override the trait entry point and reuse this fallback for
/// images above their batching bound.
pub(crate) fn write_new_unpublished_image_default<I: StorageIo + ?Sized>(
    storage: &I,
    name: &str,
    bytes: &[u8],
) -> io::Result<()> {
    storage.create_new(name)?;
    write_image_unpublished(storage, name, bytes)?;
    let length =
        u64::try_from(bytes.len()).map_err(|_| io::Error::other("image length must fit u64"))?;
    storage.set_len_unpublished(name, length)
}

/// Sequential output starts at zero so intermediate writes end at aligned
/// offsets, even when individual format fields and entries are unaligned.
pub(crate) struct ImmutableWriteBuffer {
    bytes: Vec<u8>,
    offset: u64,
}

impl ImmutableWriteBuffer {
    pub(crate) fn new() -> io::Result<Self> {
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(WRITE_BATCH_BYTES)
            .map_err(io::Error::other)?;
        Ok(Self { bytes, offset: 0 })
    }

    pub(crate) fn append<I: StorageIo>(
        &mut self,
        storage: &I,
        name: &str,
        mut bytes: &[u8],
    ) -> io::Result<()> {
        while !bytes.is_empty() {
            let count = bytes.len().min(WRITE_BATCH_BYTES - self.bytes.len());
            self.bytes.extend_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
            if self.bytes.len() == WRITE_BATCH_BYTES {
                self.flush(storage, name)?;
            }
        }
        Ok(())
    }

    /// Replaces the placeholder while the first batch is still in memory,
    /// or patches the temporary file if streaming has already begun.
    pub(crate) fn patch_header<I: StorageIo>(
        &mut self,
        storage: &I,
        name: &str,
        header: &[u8],
    ) -> io::Result<()> {
        if self.offset == 0 {
            self.bytes
                .get_mut(..header.len())
                .ok_or(io::ErrorKind::InvalidInput)?
                .copy_from_slice(header);
            Ok(())
        } else {
            storage.write_unpublished_at(name, 0, header)
        }
    }

    pub(crate) fn finish<I: StorageIo>(
        mut self,
        storage: &I,
        name: &str,
        expected: u64,
    ) -> io::Result<()> {
        self.flush(storage, name)?;
        if self.offset != expected || expected == 0 {
            return Err(io::Error::other("unexpected immutable image length"));
        }
        // The first batch fixes its length on both new and resumed files.
        if self.offset > WRITE_BATCH_BYTES as u64 {
            storage.set_len_unpublished(name, self.offset)?;
        }
        Ok(())
    }

    fn flush<I: StorageIo>(&mut self, storage: &I, name: &str) -> io::Result<()> {
        if !self.bytes.is_empty() {
            let end = self
                .offset
                .checked_add(self.bytes.len() as u64)
                .ok_or(io::ErrorKind::InvalidInput)?;
            if self.offset == 0 {
                write_or_resume_image(storage, name, &self.bytes)?;
            } else {
                storage.write_unpublished_at(name, self.offset, &self.bytes)?;
            }
            self.offset = end;
            self.bytes.clear();
        }
        Ok(())
    }
}
