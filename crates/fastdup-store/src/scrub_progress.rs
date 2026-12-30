//! Resumable scrub work, never a current payload proof or GC deletion authority.
use crate::{ContainerRepository, PendingDataVerification, StorageIo, StoreError};
use fastdup_format::{
    ChunkId, ContainerId, ContainerStructure, FOOTER_BYTES, HEADER_BYTES, MAX_CONTAINER_BYTES,
    MAX_LOGICAL_CHUNK_BYTES, SealedContainerDescriptor, StructuralChunk,
};
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::io;

const NAME: &str = ".fastdup-scrub-progress-v1";
// v1 entries can carry a flex target's length as its Base length (the
// structural reader once substituted it), so old rounds must never resume.
const MAGIC: &[u8; 8] = b"FDSCRB02";
const HEADER_LEN: usize = 80;
const PENDING_FLUSH_BYTES: usize = 1024 * 1024;
// Neither stopped nor completed passes may postpone latent-corruption checks indefinitely.
const MAX_ROUND_AGE: u64 = 7 * 24 * 60 * 60;

/// A past complete verification within one scrub round. Opaque and deliberately
/// incompatible with payload/publication proofs. Entries also retain the Chunk
/// map so a new committed graph can be checked without trusting index hints.
#[derive(Debug)]
pub struct ScrubCertificate {
    id: ContainerId,
    generation: u64,
    length: u64,
    fingerprint: [u8; 32],
    checked_at: u64,
    chunks: Vec<StructuralChunk>,
}

impl ScrubCertificate {
    fn new(structure: &ContainerStructure, checked_at: u64) -> Self {
        let descriptor = structure.descriptor();
        Self {
            id: descriptor.container_id(),
            generation: descriptor.container_generation(),
            length: descriptor.layout().file_length,
            fingerprint: descriptor.container_hash(),
            checked_at,
            chunks: structure.chunks().to_vec(),
        }
    }

    #[must_use]
    pub const fn bytes(&self) -> u64 {
        self.length
    }

    #[must_use]
    pub const fn container_id(&self) -> ContainerId {
        self.id
    }

    /// Yields `(Chunk ID, logical length, Base Chunk ID)` for every dependent
    /// record the certified Container stores.
    pub fn dependents(&self) -> impl Iterator<Item = (ChunkId, u32, ChunkId)> + '_ {
        self.chunks.iter().filter_map(|chunk| {
            chunk
                .dependency
                .map(|(base, _)| (chunk.chunk_id, chunk.logical_length, base))
        })
    }
}

/// Coverage of today's startup graph and all resumed dependent Bases. Independent
/// locations are retained only for this pass; RETIRING locations never count.
#[must_use = "finish must establish current graph and Base coverage before opening the GC gate"]
pub struct ScrubCoverage {
    required: PendingDataVerification,
    independent: BTreeSet<(ChunkId, u32)>,
    bases: BTreeSet<(ChunkId, u32)>,
}

impl ScrubCoverage {
    pub fn new(required: PendingDataVerification) -> Self {
        Self {
            required,
            independent: BTreeSet::new(),
            bases: BTreeSet::new(),
        }
    }

    fn observe(&mut self, certificate: &ScrubCertificate) {
        self.required.observe_chunks(&certificate.chunks);
        for chunk in &certificate.chunks {
            if let Some(base) = chunk.dependency {
                if !self.independent.contains(&base) {
                    self.bases.insert(base);
                }
            } else {
                let key = (chunk.chunk_id, chunk.logical_length);
                self.independent.insert(key);
                self.bases.remove(&key);
            }
        }
    }

    /// Finishes only when current Chunk requirements and independent Bases exist.
    /// # Errors
    /// Returns missing DATA even when every existing directory entry passed.
    pub fn finish(self) -> Result<(), StoreError> {
        self.required.finish()?;
        if let Some((chunk_id, logical_length)) = self.bases.first().copied() {
            return Err(StoreError::MissingVerifiedChunk {
                chunk_id,
                logical_length: u64::from(logical_length),
            });
        }
        Ok(())
    }
}

impl<I: StorageIo> ContainerRepository<I> {
    /// Fully scrubs current bytes and offers the resulting physical evidence to
    /// the common online cache. Historical resume entries cannot use this path.
    ///
    /// # Errors
    /// Returns the same integrity and I/O failures as `scrub_for_progress`.
    pub fn scrub_for_progress_with_cache<X: StorageIo>(
        &self,
        id: ContainerId,
        index: Option<&crate::ActivatedExactIndex<X>>,
        coverage: &mut ScrubCoverage,
        checked_at: u64,
        cache: &crate::VerifiedReadCache,
    ) -> Result<ScrubCertificate, StoreError> {
        let entry = self.scrub_certificate_with_cache(id, index, checked_at, cache)?;
        if self.selectable_container(id) {
            coverage.observe(&entry);
        }
        Ok(entry)
    }

    fn scrub_certificate_with_cache<X: StorageIo>(
        &self,
        id: ContainerId,
        index: Option<&crate::ActivatedExactIndex<X>>,
        checked_at: u64,
        cache: &crate::VerifiedReadCache,
    ) -> Result<ScrubCertificate, StoreError> {
        let (structure, verified) = self.scrub_structure_with_evidence(id, index)?;
        let entry = ScrubCertificate::new(&structure, checked_at);
        if self.selectable_container(id) {
            // The fresh-media scope has ended. Offer only compact evidence
            // from this successful full verification, never a resumed journal
            // certificate or payload bytes. The caller's intent and common
            // pressure owner may still decline all admission.
            for location in verified.locations() {
                let checked = fastdup_format::ExactIndexEntry::from_verified(*location)
                    .map_err(|_| StoreError::ExactLocationMismatch)?;
                cache.admit_verified_location(checked);
            }
        }
        Ok(entry)
    }

    /// Fully checks bytes and dependencies before minting a progress entry.
    /// # Errors
    /// Returns full scrub integrity, dependency, or I/O failures.
    pub fn scrub_for_progress<X: StorageIo>(
        &self,
        id: ContainerId,
        index: Option<&crate::ActivatedExactIndex<X>>,
        coverage: &mut ScrubCoverage,
        checked_at: u64,
    ) -> Result<ScrubCertificate, StoreError> {
        let entry = ScrubCertificate::new(&self.scrub_structure(id, index)?, checked_at);
        if self.selectable_container(id) {
            coverage.observe(&entry);
        }
        Ok(entry)
    }

    /// Reconciles one past check with today's actual immutable envelope. This
    /// skips only scrub payload work; demand reads and offline scrub still verify.
    /// # Errors
    /// Returns missing, damaged, or unreadable current Container envelopes.
    pub fn resume_scrub(
        &self,
        entry: &ScrubCertificate,
        coverage: &mut ScrubCoverage,
    ) -> Result<bool, StoreError> {
        if !self.matches_scrub_envelope(entry)? {
            return Ok(false);
        }
        if self.selectable_container(entry.id) {
            coverage.observe(entry);
        }
        Ok(true)
    }

    fn matches_scrub_envelope(&self, entry: &ScrubCertificate) -> Result<bool, StoreError> {
        let name = crate::published_name(entry.id);
        let length = self.storage.object_len(&name)?;
        if length != entry.length || !(8192..=MAX_CONTAINER_BYTES).contains(&length) {
            return Ok(false);
        }
        let header = self.storage.read_structure_at(&name, 0, HEADER_BYTES)?;
        let footer = self
            .storage
            .read_structure_at(&name, length - FOOTER_BYTES, HEADER_BYTES)?;
        let descriptor = SealedContainerDescriptor::decode(&header, &footer, length)?;
        Ok(descriptor.container_id() == entry.id
            && descriptor.container_generation() == entry.generation
            && descriptor.container_hash() == entry.fingerprint
            && descriptor.layout().chunk_entry_count as usize == entry.chunks.len())
    }
}

/// Maximum concurrent resume operations; each worker issues one blocking read at a time.
pub const SCRUB_RESUME_MAX_IOS: usize = 32;

/// Dedicated persistent workers for bounded asynchronous scrub I/O.
/// Envelope and payload batches share workers; coverage is merged serially.
pub struct ScrubResumePool(rayon::ThreadPool);

impl ScrubResumePool {
    /// Fully verifies up to 32 Containers concurrently, then merges coverage.
    /// Image lengths further bound each submitted group to 64 MiB in total.
    /// Each worker issues one storage operation at a time, including Base reads.
    /// All submitted work is joined even on error; no failed group adds coverage.
    /// # Errors
    /// Returns invalid batch, full verification, allocation or storage errors.
    pub fn verify<I: StorageIo + Sync, X: StorageIo + Sync>(
        &self,
        repository: &ContainerRepository<I>,
        ids: &[ContainerId],
        index: Option<&crate::ActivatedExactIndex<X>>,
        coverage: &mut ScrubCoverage,
        checked_at: u64,
        cache: &crate::VerifiedReadCache,
    ) -> Result<Vec<ScrubCertificate>, StoreError> {
        if ids.len() > SCRUB_RESUME_MAX_IOS {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "scrub batch exceeds 32 I/Os").into(),
            );
        }
        let lengths = ids
            .iter()
            .map(|id| {
                let length = repository.storage.object_len(&crate::published_name(*id))?;
                if !(8192..=MAX_CONTAINER_BYTES).contains(&length) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid scrub Container length",
                    ));
                }
                Ok(length)
            })
            .collect::<io::Result<Vec<_>>>()?;
        let mut entries = Vec::new();
        let mut start = 0;
        while start < ids.len() {
            let mut end = start;
            let mut bytes = 0;
            while end < ids.len() && bytes + lengths[end] <= MAX_CONTAINER_BYTES {
                bytes += lengths[end];
                end += 1;
            }
            let mut outcomes: Vec<Result<ScrubCertificate, StoreError>> = self.0.install(|| {
                ids[start..end]
                    .par_iter()
                    .map(|id| {
                        let _reason = crate::MetadataReadScope::enter(
                            crate::MetadataReadReason::RecoveryScrub,
                        );
                        repository.scrub_certificate_with_cache(*id, index, checked_at, cache)
                    })
                    .collect()
            });
            // Cancellation must not mask corruption from another submitted read.
            if let Some(position) = outcomes.iter().position(|outcome| match outcome {
                Err(StoreError::Io(error)) => error.kind() != io::ErrorKind::Interrupted,
                Err(_) => true,
                Ok(_) => false,
            }) {
                return Err(outcomes
                    .swap_remove(position)
                    .expect_err("selected failure"));
            }
            entries.extend(outcomes.into_iter().collect::<Result<Vec<_>, _>>()?);
            start = end;
        }
        for entry in &entries {
            if repository.selectable_container(entry.id) {
                coverage.observe(entry);
            }
        }
        Ok(entries)
    }

    /// Creates workers independent of frontend CPU/encoding pools.
    /// # Errors
    /// Returns worker creation or idle I/O priority setup failures.
    pub fn new() -> io::Result<Self> {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(SCRUB_RESUME_MAX_IOS)
            .thread_name(|index| format!("scrub-resume-{index}"))
            .build()
            .map_err(io::Error::other)?;
        for result in pool.broadcast(|_| crate::set_background_io_priority()) {
            result?;
        }
        Ok(Self(pool))
    }

    /// Checks at most 32 saved envelopes, then merges successful coverage serially.
    /// Every submitted task has completed before this returns, including on failure.
    /// # Errors
    /// Returns oversized batch, current envelope, or storage errors. Failed batches
    /// contribute no coverage; saved history never becomes a payload proof.
    pub fn resume<I: StorageIo + Sync>(
        &self,
        repository: &ContainerRepository<I>,
        entries: &[ScrubCertificate],
        coverage: &mut ScrubCoverage,
    ) -> Result<Vec<bool>, StoreError> {
        if entries.len() > SCRUB_RESUME_MAX_IOS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "scrub resume batch exceeds 32 I/Os",
            )
            .into());
        }
        let mut outcomes: Vec<Result<bool, StoreError>> = self.0.install(|| {
            entries
                .par_iter()
                .map(|entry| {
                    let _reason =
                        crate::MetadataReadScope::enter(crate::MetadataReadReason::RecoveryScrub);
                    repository.matches_scrub_envelope(entry)
                })
                .collect()
        });
        // A concurrent stop must not hide a damaged envelope or real I/O error
        // returned by another member of the same batch.
        if let Some(position) = outcomes.iter().position(|outcome| match outcome {
            Err(StoreError::Io(error)) => error.kind() != io::ErrorKind::Interrupted,
            Err(_) => true,
            Ok(_) => false,
        }) {
            return Err(outcomes
                .swap_remove(position)
                .expect_err("selected failure"));
        }
        let outcomes = outcomes.into_iter().collect::<Result<Vec<_>, _>>()?;
        for (entry, matched) in entries.iter().zip(&outcomes) {
            if *matched && repository.selectable_container(entry.id) {
                coverage.observe(entry);
            }
        }
        Ok(outcomes)
    }
}

/// Single-writer, checksummed append journal in the Metadata pool. The caller
/// holds the appliance lease. Only a recent round with the exact
/// pool binding is resumable. The in-memory index stores offsets, not Chunk maps.
pub struct ScrubProgress<I> {
    storage: I,
    header_hash: [u8; 32],
    started: u64,
    end: u64,
    flushed_end: u64,
    pending: Vec<u8>,
    entries: BTreeMap<[u8; 16], (u64, usize)>,
}

impl<I: StorageIo> ScrubProgress<I> {
    /// Opens the accepted prefix; a torn suffix is discarded before appending.
    /// Invalid/foreign/expired headers start a new pass. Completion retains checks
    /// for current-envelope reconciliation; it never proves today's graph healthy.
    /// # Errors
    /// Returns storage failures. Callers may fall back to a full scrub.
    pub fn open(storage: I, binding: [u8; 32], now: u64) -> io::Result<Self> {
        let mut this = Self {
            storage,
            header_hash: [0; 32],
            started: now,
            end: 0,
            flushed_end: 0,
            pending: Vec::new(),
            entries: BTreeMap::new(),
        };
        if this.storage.exists(NAME)? && this.load(binding, now)? {
            return Ok(this);
        }
        this.reset(binding, now)?;
        Ok(this)
    }

    fn load(&mut self, binding: [u8; 32], now: u64) -> io::Result<bool> {
        let length = self.storage.object_len(NAME)?;
        if length < HEADER_LEN as u64 {
            return Ok(false);
        }
        let header = self.storage.read_exact_at(NAME, 0, HEADER_LEN)?;
        if &header[..8] != MAGIC
            || header[8..40] != binding
            || header[48..] != *blake3::hash(&header[..48]).as_bytes()
        {
            return Ok(false);
        }
        self.started = u64::from_le_bytes(header[40..48].try_into().expect("fixed header"));
        if now < self.started || now - self.started >= MAX_ROUND_AGE {
            return Ok(false);
        }
        self.header_hash.copy_from_slice(&header[48..]);
        self.end = HEADER_LEN as u64;
        self.flushed_end = self.end;
        self.pending.clear();
        while self.end < length {
            if length - self.end < 4 {
                break;
            }
            let prefix = self.storage.read_exact_at(NAME, self.end, 4)?;
            let size = u32::from_le_bytes(prefix.try_into().expect("frame length")) as usize;
            if !(37..=MAX_CONTAINER_BYTES).contains(&(size as u64))
                || size as u64 > length - self.end
            {
                break;
            }
            let bytes = self.read_frame(self.end, size)?;
            if !valid_frame(&bytes, &self.header_hash) {
                break;
            }
            if bytes[4] == 2 && bytes.len() == 37 {
                // A successful pass does not invalidate its immutable checks.
                // Later mounts may append checks for new/changed Containers and
                // another completion, without extending the original round age.
                self.end += size as u64;
                continue;
            }
            let Some(entry) = decode_entry(&bytes, self.started, now) else {
                break;
            };
            self.entries.insert(entry.id.bytes(), (self.end, size));
            self.end += size as u64;
        }
        // Only auxiliary work is lost on a crash here; prior accepted entries
        // are immutable and checksum-bound to this round's header.
        if self.end != length {
            self.storage.set_len(NAME, self.end)?;
            self.storage.sync_file(NAME)?;
        }
        self.flushed_end = self.end;
        self.pending.clear();
        Ok(true)
    }

    fn reset(&mut self, binding: [u8; 32], now: u64) -> io::Result<()> {
        if self.storage.exists(NAME)? {
            self.storage.set_len(NAME, 0)?;
            self.storage.sync_file(NAME)?;
        } else {
            self.storage.create_new(NAME)?;
        }
        let mut header = Vec::from(MAGIC.as_slice());
        header.extend_from_slice(&binding);
        header.extend_from_slice(&now.to_le_bytes());
        self.header_hash = *blake3::hash(&header).as_bytes();
        header.extend_from_slice(&self.header_hash);
        self.storage.write_at(NAME, 0, &header)?;
        if self.storage.read_exact_at(NAME, 0, HEADER_LEN)? != header {
            return Err(invalid());
        }
        self.storage.sync_file(NAME)?;
        self.storage.sync_root()?;
        self.entries.clear();
        self.pending.clear();
        self.started = now;
        self.end = HEADER_LEN as u64;
        self.flushed_end = self.end;
        Ok(())
    }

    /// Chooses a bounded prefetch batch without loading its Chunk maps.
    /// At most one storage-range worth of encoded certificates is grouped;
    /// a larger single entry retains the pre-existing one-entry format bound.
    #[must_use]
    pub fn resume_batch_len(&self, ids: &[ContainerId], max_entries: usize) -> usize {
        let mut bytes = 0_usize;
        let mut count = 0;
        for id in ids.iter().take(max_entries.min(SCRUB_RESUME_MAX_IOS)) {
            let size = self.entries.get(&id.bytes()).map_or(0, |(_, size)| *size);
            if count != 0
                && (bytes >= crate::MAX_STORAGE_RANGE_BYTES
                    || size > crate::MAX_STORAGE_RANGE_BYTES.saturating_sub(bytes))
            {
                break;
            }
            bytes = bytes.saturating_add(size);
            count += 1;
        }
        count
    }

    /// Loads only the requested entry's Chunk map from Metadata storage.
    /// # Errors
    /// Returns I/O or checksum failures; never returns an unchecked entry.
    pub fn lookup(&self, id: ContainerId, now: u64) -> io::Result<Option<ScrubCertificate>> {
        let Some(&(offset, size)) = self.entries.get(&id.bytes()) else {
            return Ok(None);
        };
        let bytes = self.read_visible_frame(offset, size)?;
        if !valid_frame(&bytes, &self.header_hash) {
            return Err(invalid());
        }
        let entry = decode_entry(&bytes, self.started, now).ok_or_else(invalid)?;
        if entry.id != id {
            return Err(invalid());
        }
        Ok(Some(entry))
    }

    fn read_frame(&self, offset: u64, size: usize) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(size)?;
        while bytes.len() < size {
            let count = (size - bytes.len()).min(crate::MAX_STORAGE_RANGE_BYTES);
            bytes.extend_from_slice(&self.storage.read_exact_at(
                NAME,
                offset + bytes.len() as u64,
                count,
            )?);
        }
        Ok(bytes)
    }

    fn read_visible_frame(&self, offset: u64, size: usize) -> io::Result<Vec<u8>> {
        if offset >= self.flushed_end {
            let start = usize::try_from(offset - self.flushed_end).map_err(|_| invalid())?;
            let end = start.checked_add(size).ok_or_else(invalid)?;
            return self
                .pending
                .get(start..end)
                .map(<[u8]>::to_vec)
                .ok_or_else(invalid);
        }
        self.read_frame(offset, size)
    }

    /// Appends only an entry minted by full verification. Frames are buffered
    /// and flushed by `sync`, clean cancellation, or the bounded pending limit;
    /// unflushed suffixes may be repeated.
    /// # Errors
    /// Returns storage/size errors. Stop using this writer after any failure.
    pub fn record(&mut self, entry: &ScrubCertificate) -> io::Result<()> {
        if entry.checked_at < self.started {
            return Err(invalid());
        }
        let mut payload = vec![1];
        payload.extend_from_slice(&entry.id.bytes());
        payload.extend_from_slice(&entry.generation.to_le_bytes());
        payload.extend_from_slice(&entry.length.to_le_bytes());
        payload.extend_from_slice(&entry.fingerprint);
        payload.extend_from_slice(&entry.checked_at.to_le_bytes());
        payload.extend_from_slice(
            &u32::try_from(entry.chunks.len())
                .map_err(|_| invalid())?
                .to_le_bytes(),
        );
        for chunk in &entry.chunks {
            payload.extend_from_slice(&chunk.chunk_id.bytes());
            payload.extend_from_slice(&chunk.logical_length.to_le_bytes());
            if let Some((base, length)) = chunk.dependency {
                payload.push(1);
                payload.extend_from_slice(&base.bytes());
                payload.extend_from_slice(&length.to_le_bytes());
            } else {
                payload.push(0);
            }
        }
        let offset = self.end;
        let size = self.append(&payload)?;
        self.entries.insert(entry.id.bytes(), (offset, size));
        Ok(())
    }

    fn append(&mut self, payload: &[u8]) -> io::Result<usize> {
        let size = payload
            .len()
            .checked_add(36)
            .filter(|n| *n as u64 <= MAX_CONTAINER_BYTES)
            .ok_or_else(invalid)?;
        let mut bytes = u32::try_from(size)
            .map_err(|_| invalid())?
            .to_le_bytes()
            .to_vec();
        bytes.extend_from_slice(payload);
        let hash = frame_hash(&bytes, &self.header_hash);
        bytes.extend_from_slice(&hash);
        if self.pending.len() + bytes.len() >= PENDING_FLUSH_BYTES && !self.pending.is_empty() {
            self.flush_frames()?;
        }
        self.pending.extend_from_slice(&bytes);
        self.end += size as u64;
        if self.pending.len() >= PENDING_FLUSH_BYTES {
            self.flush_frames()?;
        }
        Ok(size)
    }

    /// Persists the accepted work prefix, including after clean cancellation.
    /// # Errors
    /// Returns the Metadata storage sync error.
    pub fn sync(&mut self) -> io::Result<()> {
        self.flush_frames()?;
        self.storage.sync_file(NAME)
    }

    fn flush_frames(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let offset = self.flushed_end;
        let mut written = 0_u64;
        for chunk in self.pending.chunks(crate::MAX_STORAGE_RANGE_BYTES) {
            self.storage.write_at(NAME, offset + written, chunk)?;
            written += u64::try_from(chunk.len()).map_err(|_| invalid())?;
        }
        self.flushed_end = self.end;
        self.pending.clear();
        Ok(())
    }

    /// Records successful coverage durably. Recent checks remain resumable;
    /// every next start must reconcile current envelopes and rebuild coverage.
    /// # Errors
    /// Returns storage errors; a lost completion repeats only scheduling work.
    pub fn complete(&mut self) -> io::Result<()> {
        self.append(&[2])?;
        self.sync()
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid scrub progress")
}
fn frame_hash(bytes: &[u8], header: &[u8; 32]) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(header);
    hash.update(bytes);
    *hash.finalize().as_bytes()
}
fn valid_frame(bytes: &[u8], header: &[u8; 32]) -> bool {
    bytes.len() >= 37 && bytes[bytes.len() - 32..] == frame_hash(&bytes[..bytes.len() - 32], header)
}
fn decode_entry(bytes: &[u8], started: u64, now: u64) -> Option<ScrubCertificate> {
    if bytes.len() < 121 || bytes[4] != 1 {
        return None;
    }
    let mut reader = Reader(&bytes[5..bytes.len() - 32]);
    let id = ContainerId::new(reader.take()?).ok()?;
    let generation = u64::from_le_bytes(reader.take()?);
    let length = u64::from_le_bytes(reader.take()?);
    let fingerprint = reader.take()?;
    let checked_at = u64::from_le_bytes(reader.take()?);
    let count = u32::from_le_bytes(reader.take()?) as usize;
    if generation == 0
        || !(8192..=MAX_CONTAINER_BYTES).contains(&length)
        || checked_at < started
        || checked_at > now
        || count > reader.0.len() / 37
    {
        return None;
    }
    let mut chunks = Vec::new();
    chunks.try_reserve_exact(count).ok()?;
    for _ in 0..count {
        let chunk_id = ChunkId::from_bytes(reader.take()?);
        let logical_length = u32::from_le_bytes(reader.take()?);
        if logical_length == 0 || logical_length as usize > MAX_LOGICAL_CHUNK_BYTES {
            return None;
        }
        let dependency = match reader.take::<1>()?[0] {
            0 => None,
            1 => {
                let base = ChunkId::from_bytes(reader.take()?);
                // The Base is named with its own logical length; flex
                // (codec 5) dependents legitimately differ from the target
                // length, so only the format bound applies here.
                let length = u32::from_le_bytes(reader.take()?);
                if length == 0 || length as usize > MAX_LOGICAL_CHUNK_BYTES {
                    return None;
                }
                Some((base, length))
            }
            _ => return None,
        };
        chunks.push(StructuralChunk {
            chunk_id,
            logical_length,
            dependency,
        });
    }
    if !reader.0.is_empty() {
        return None;
    }
    Some(ScrubCertificate {
        id,
        generation,
        length,
        fingerprint,
        checked_at,
        chunks,
    })
}
struct Reader<'a>(&'a [u8]);
impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let value = self.0.get(..N)?.try_into().ok()?;
        self.0 = &self.0[N..];
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fastdup_format::{HEADER_BYTES, SealedContainer};

    fn structure(image: &[u8]) -> ContainerStructure {
        ContainerStructure::read(
            &image[..HEADER_BYTES],
            &image[image.len() - 4096..],
            image.len() as u64,
            |offset, length| {
                Ok::<_, fastdup_format::FormatError>(
                    image[usize::try_from(offset).unwrap()
                        ..usize::try_from(offset).unwrap() + length]
                        .to_vec(),
                )
            },
        )
        .expect("fixture structure")
    }

    fn flex_certificate(container_byte: u8, checked_at: u64) -> ScrubCertificate {
        let base = vec![b'A'; 65_536];
        let mut target = base.clone();
        target[177] = b'B';
        target.extend_from_slice(&[b'C'; 4_464]);
        let id = ContainerId::new([container_byte; 16]).expect("fixture container id");
        let image = SealedContainer::encode_zstd_prefix_pairs(id, 1, &[(&base, &target)])
            .expect("flex fixture encodes")
            .into_bytes();
        ScrubCertificate::new(&structure(&image), checked_at)
    }

    #[test]
    fn flex_dependent_certificates_survive_journal_reopen() {
        // Flex (codec 5) dependents name their Base with the Base's own
        // length, which differs from the target length. The journal reader
        // once rejected exactly those entries, truncated the accepted
        // prefix there, and silently disabled resume for every later mount.
        let binding = [7; 32];
        let first = flex_certificate(41, 100);
        let second = flex_certificate(42, 100);
        let dependency = first.chunks[0]
            .dependency
            .expect("flex fixture chunk is dependent");
        assert_eq!(dependency.1, 65_536);
        assert_eq!(first.chunks[0].logical_length, 70_000);

        let root = std::path::PathBuf::from(std::env::var_os("TMPDIR").unwrap())
            .join(format!("scrub-journal-flex-{}", std::process::id()));
        let first_id = first.id;
        let second_id = second.id;
        {
            let storage = crate::FsStorageIo::open(&root).unwrap();
            let mut journal = ScrubProgress::open(storage, binding, 100).unwrap();
            journal.record(&first).unwrap();
            journal.record(&second).unwrap();
            journal.sync().unwrap();
        }
        let storage = crate::FsStorageIo::open(&root).unwrap();
        let journal = ScrubProgress::open(storage, binding, 101).unwrap();
        let resumed = journal
            .lookup(first_id, 101)
            .unwrap()
            .expect("flex certificate must decode after reopen");
        assert_eq!(resumed.chunks[0].dependency, Some(dependency));
        assert!(
            journal.lookup(second_id, 101).unwrap().is_some(),
            "entries after a flex certificate must not be truncated away"
        );
        drop(journal);
        std::fs::remove_dir_all(root).unwrap();
    }
}
