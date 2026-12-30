#![forbid(unsafe_code)]

//! Deterministic corpora and fault-injection adapters for public store seams.

mod corpus;
mod full_tier_harness;
mod sigkill_harness;

pub use corpus::{ByteMutation, generate_structured_corpus, minimal_variant_plan};
pub use full_tier_harness::{FullTierEnospcConfig, FullTierEnospcError, FullTierEnospcReport};
pub use sigkill_harness::{
    RandomizedSigkillCaseReport, RandomizedSigkillConfig, RandomizedSigkillReport,
    SigkillCaseReport, SigkillHarnessError, SigkillRemountConfig, SigkillRemountReport,
};

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use fastdup_store::{MAX_STORAGE_RANGE_BYTES, StorageIo};

/// The operation attempted at one deterministic fault-injection position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageOperation {
    CreateNew,
    Exists,
    WriteAt,
    SetLen,
    Read,
    ObjectLen,
    ReadExactAt,
    ListNames,
    SyncFile,
    PublishNoreplace,
    RemoveFile,
    SyncRoot,
}

/// In-memory storage with independently modeled live and durable state.
///
/// Operation positions are zero based. A configured fault is returned either
/// before that operation changes state or after its complete effect. `crash`
/// discards live file contents and directory entries that were not made durable.
#[derive(Clone, Debug)]
pub struct MemoryStorageIo {
    state: Arc<Mutex<StorageState>>,
}

/// Storage adapter that pauses before one selected operation until resumed.
///
/// This is a scheduling test adapter, not a durability model. All storage
/// semantics remain delegated to the wrapped [`MemoryStorageIo`].
#[derive(Clone, Debug)]
pub struct PausedStorageIo {
    inner: MemoryStorageIo,
    control: Arc<PauseControl>,
}

#[derive(Debug)]
struct PauseControl {
    operation: StorageOperation,
    name_prefix: Option<String>,
    state: Mutex<PauseState>,
    changed: Condvar,
}

#[derive(Clone, Copy, Debug, Default)]
struct PauseState {
    reached: usize,
    armed: bool,
    resumed: bool,
}

impl PausedStorageIo {
    #[must_use]
    pub fn before(inner: MemoryStorageIo, operation: StorageOperation) -> Self {
        Self::configured(inner, operation, None, true)
    }

    #[must_use]
    pub fn disarmed_before_name_prefix(
        inner: MemoryStorageIo,
        operation: StorageOperation,
        name_prefix: impl Into<String>,
    ) -> Self {
        Self::configured(inner, operation, Some(name_prefix.into()), false)
    }

    fn configured(
        inner: MemoryStorageIo,
        operation: StorageOperation,
        name_prefix: Option<String>,
        armed: bool,
    ) -> Self {
        Self {
            inner,
            control: Arc::new(PauseControl {
                operation,
                name_prefix,
                state: Mutex::new(PauseState {
                    armed,
                    ..PauseState::default()
                }),
                changed: Condvar::new(),
            }),
        }
    }

    /// Arms a name-filtered scheduling pause after fixture setup has finished.
    ///
    /// # Panics
    ///
    /// Panics if the adapter was already armed or resumed, or if another test
    /// thread poisoned its pause-state lock.
    pub fn arm(&self) {
        let mut state = self
            .control
            .state
            .lock()
            .expect("ASSERT: pause control lock poisoned while arming");
        assert!(
            !state.armed,
            "ASSERT: a paused storage adapter is armed once"
        );
        assert!(
            !state.resumed,
            "ASSERT: a resumed pause cannot be armed again"
        );
        state.armed = true;
    }

    #[must_use]
    /// Waits until the selected operation reaches the pause point.
    ///
    /// # Panics
    ///
    /// Panics if an earlier test-thread panic poisoned the pause control.
    pub fn wait_until_reached(&self, timeout: Duration) -> bool {
        let state = self
            .control
            .state
            .lock()
            .expect("ASSERT: pause control lock poisoned");
        let (state, _) = self
            .control
            .changed
            .wait_timeout_while(state, timeout, |state| state.reached == 0)
            .expect("ASSERT: pause control lock poisoned while waiting");
        state.reached != 0
    }

    /// Waits until at least `count` callers concurrently reach the pause.
    ///
    /// # Panics
    ///
    /// Panics if an earlier test-thread panic poisoned the pause control.
    #[must_use]
    pub fn wait_until_reached_count(&self, count: usize, timeout: Duration) -> bool {
        let state = self
            .control
            .state
            .lock()
            .expect("ASSERT: pause control lock poisoned");
        let (state, _) = self
            .control
            .changed
            .wait_timeout_while(state, timeout, |state| state.reached < count)
            .expect("ASSERT: pause control lock poisoned while waiting");
        state.reached >= count
    }

    /// Permanently releases the selected operation and all later callers.
    ///
    /// # Panics
    ///
    /// Panics if an earlier test-thread panic poisoned the pause control.
    pub fn resume(&self) {
        let mut state = self
            .control
            .state
            .lock()
            .expect("ASSERT: pause control lock poisoned");
        state.resumed = true;
        self.control.changed.notify_all();
    }

    fn pause_before(&self, operation: StorageOperation, name: Option<&str>) {
        if operation != self.control.operation
            || self
                .control
                .name_prefix
                .as_deref()
                .is_some_and(|prefix| name.is_none_or(|name| !name.starts_with(prefix)))
        {
            return;
        }
        let mut state = self
            .control
            .state
            .lock()
            .expect("ASSERT: pause control lock poisoned");
        if !state.armed {
            return;
        }
        state.reached = state
            .reached
            .checked_add(1)
            .expect("ASSERT: paused caller count cannot overflow");
        self.control.changed.notify_all();
        while !state.resumed {
            state = self
                .control
                .changed
                .wait(state)
                .expect("ASSERT: pause control lock poisoned while paused");
        }
    }
}

impl MemoryStorageIo {
    #[must_use]
    pub fn new() -> Self {
        Self::configured(None, None, None)
    }

    #[must_use]
    pub fn with_fail_before(operation_position: usize) -> Self {
        Self::configured(Some(operation_position), None, None)
    }

    /// Creates a backend that applies the selected operation completely and
    /// then reports an injected error to its caller.
    #[must_use]
    pub fn with_fail_after(operation_position: usize) -> Self {
        Self::configured(None, Some(operation_position), None)
    }

    /// Creates a backend whose reads return another independently supplied byte
    /// sequence, modeling a wrong-object or misdirected-I/O integrity fault.
    #[must_use]
    pub fn with_read_substitution(bytes: Vec<u8>) -> Self {
        Self::configured(None, None, Some(bytes))
    }

    fn configured(
        fail_before: Option<usize>,
        fail_after: Option<usize>,
        read_substitution: Option<Vec<u8>>,
    ) -> Self {
        Self {
            state: Arc::new(Mutex::new(StorageState {
                fail_before,
                fail_after,
                read_substitution,
                ..StorageState::default()
            })),
        }
    }

    /// Discard every mutation not represented by durable file and directory
    /// state, as a process or appliance crash would.
    pub fn crash(&self) {
        let mut state = self.lock();
        state.live_directory = state.durable_directory.clone();
        let durable_files = state
            .durable_directory
            .values()
            .copied()
            .collect::<BTreeSet<_>>();
        state.files.retain(|id, _| durable_files.contains(id));
        for file in state.files.values_mut() {
            file.live.clone_from(&file.durable);
        }
    }

    /// Truncates only the durable image of one already published object before
    /// the next modeled power loss. This represents a block-device torn write,
    /// not an orderly filesystem `set_len` operation, and deliberately bypasses
    /// the normal [`StorageIo`] operation log.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` for an absent durable object or `InvalidInput` when
    /// the retained prefix exceeds its durable length.
    pub fn inject_durable_torn_write(
        &self,
        name: &str,
        retained_prefix_bytes: usize,
    ) -> io::Result<()> {
        validate_name(name)?;
        let mut state = self.lock();
        let file_id = state.durable_directory.get(name).copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "durable fault target does not exist",
            )
        })?;
        let file = state
            .files
            .get_mut(&file_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "durable inode is absent"))?;
        if retained_prefix_bytes >= file.durable.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "torn-write prefix must remove at least one durable byte",
            ));
        }
        file.durable.truncate(retained_prefix_bytes);
        Ok(())
    }

    /// Clears any scheduled injection so a retry uses ordinary storage.
    pub fn clear_faults(&self) {
        let mut state = self.lock();
        state.fail_before = None;
        state.fail_after = None;
        state.selected_fault = None;
    }

    /// Arms one fault position after fixture setup has finished. Cache-resident
    /// reads can shorten an operation sequence, so a replay must arm against its
    /// own baseline rather than a position recorded by another storage.
    pub fn arm_failpoint(&self, fail_after: bool, operation_position: usize) {
        self.lock().arm_position(fail_after, operation_position);
    }

    /// Fails one operation of the selected kind after skipping `skip` such
    /// operations from this point. Cache hits can omit intervening reads.
    pub fn arm_operation_failpoint(
        &self,
        fail_after: bool,
        operation: StorageOperation,
        skip: usize,
    ) {
        let mut state = self.lock();
        state.fail_before = None;
        state.fail_after = None;
        state.selected_fault = Some(SelectedFault {
            fail_after,
            operation,
            skip,
        });
    }

    #[must_use]
    pub fn operation_count(&self) -> usize {
        self.lock().operations.len()
    }

    #[must_use]
    pub fn operations(&self) -> Vec<StorageOperation> {
        self.lock().operations.clone()
    }

    /// Successful whole-object reads since the given operation count, in
    /// order. A missing slot probe or rejected oversize object has no payload.
    #[must_use]
    pub fn whole_reads_since(&self, baseline: usize) -> Vec<String> {
        let state = self.lock();
        let reads = &state.whole_reads;
        reads[reads.partition_point(|(position, _)| *position < baseline)..]
            .iter()
            .map(|(_, name)| name.clone())
            .collect()
    }

    fn lock(&self) -> MutexGuard<'_, StorageState> {
        self.state
            .lock()
            .expect("ASSERT: fault-model state was poisoned by an earlier invariant failure")
    }
}

impl Default for MemoryStorageIo {
    fn default() -> Self {
        Self::new()
    }
}

impl StorageIo for MemoryStorageIo {
    fn create_new(&self, name: &str) -> io::Result<()> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::CreateNew)?;
        validate_name(name)?;
        if state.live_directory.contains_key(name) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "file already exists",
            ));
        }
        let file_id = state.allocate_file_id()?;
        state.files.insert(file_id, MemoryFile::default());
        state.live_directory.insert(name.to_owned(), file_id);
        state.finish(position)
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::Exists)?;
        validate_name(name)?;
        let exists = state.live_directory.contains_key(name);
        state.finish(position)?;
        Ok(exists)
    }

    fn write_at(&self, name: &str, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::WriteAt)?;
        validate_name(name)?;
        let offset = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset is too large"))?;
        let end = offset
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "write range overflows"))?;
        let file_id = state.file_id(name)?;
        let file = state
            .files
            .get_mut(&file_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file inode does not exist"))?;
        if end > file.live.len() {
            // Only a hole needs zeroes. The new bytes replace the entire old
            // suffix on an extending write, including a partial overlap.
            file.live.resize(offset, 0);
            file.live.extend_from_slice(bytes);
        } else {
            file.live[offset..end].copy_from_slice(bytes);
        }
        state.finish(position)
    }

    fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        self.read_bounded(name, u64::MAX)?
            .ok_or_else(|| io::ErrorKind::InvalidData.into())
    }

    fn read_bounded(&self, name: &str, maximum: u64) -> io::Result<Option<Vec<u8>>> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::Read)?;
        validate_name(name)?;
        let file_id = state.file_id(name)?;
        let bytes = if let Some(substitution) = &state.read_substitution {
            substitution
        } else {
            &state
                .files
                .get(&file_id)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotFound, "file inode does not exist")
                })?
                .live
        };
        let result = (bytes.len() as u64 <= maximum).then(|| bytes.clone());
        state.finish(position)?;
        if result.is_some() {
            state.whole_reads.push((position, name.to_owned()));
        }
        Ok(result)
    }

    fn object_len(&self, name: &str) -> io::Result<u64> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::ObjectLen)?;
        validate_name(name)?;
        let file_id = state.file_id(name)?;
        let length = state
            .files
            .get(&file_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file inode does not exist"))?
            .live
            .len();
        state.finish(position)?;
        u64::try_from(length).map_err(|_| io::Error::other("in-memory file length exceeds u64"))
    }

    fn read_exact_at(&self, name: &str, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::ReadExactAt)?;
        validate_name(name)?;
        if length > MAX_STORAGE_RANGE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bounded storage read exceeds the hard allocation limit",
            ));
        }
        let offset = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset is too large"))?;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "read range overflows"))?;
        let file_id = state.file_id(name)?;
        let source = if let Some(substitution) = &state.read_substitution {
            substitution
        } else {
            &state
                .files
                .get(&file_id)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotFound, "file inode does not exist")
                })?
                .live
        };
        let bytes = source.get(offset..end).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "bounded storage read exceeds the current object length",
            )
        })?;
        let bytes = bytes.to_vec();
        state.finish(position)?;
        Ok(bytes)
    }

    fn list_names(&self) -> io::Result<Vec<String>> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::ListNames)?;
        let names = state.live_directory.keys().cloned().collect();
        state.finish(position)?;
        Ok(names)
    }

    fn set_len(&self, name: &str, length: u64) -> io::Result<()> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::SetLen)?;
        validate_name(name)?;
        let length = usize::try_from(length)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "length is too large"))?;
        let file_id = state.file_id(name)?;
        let file = state
            .files
            .get_mut(&file_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file inode does not exist"))?;
        file.live.resize(length, 0);
        state.finish(position)
    }

    fn sync_file(&self, name: &str) -> io::Result<()> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::SyncFile)?;
        validate_name(name)?;
        let file_id = state.file_id(name)?;
        let file = state
            .files
            .get_mut(&file_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file inode does not exist"))?;
        file.durable.clone_from(&file.live);
        state.finish(position)
    }

    fn publish_noreplace(&self, temporary_name: &str, published_name: &str) -> io::Result<()> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::PublishNoreplace)?;
        validate_name(temporary_name)?;
        validate_name(published_name)?;
        if state.live_directory.contains_key(published_name) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "published file already exists",
            ));
        }
        let file_id = state.file_id(temporary_name)?;
        state.live_directory.remove(temporary_name);
        state
            .live_directory
            .insert(published_name.to_owned(), file_id);
        state.finish(position)
    }

    fn remove_file(&self, name: &str) -> io::Result<()> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::RemoveFile)?;
        validate_name(name)?;
        if state.live_directory.remove(name).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "file does not exist",
            ));
        }
        state.finish(position)
    }

    fn sync_root(&self) -> io::Result<()> {
        let mut state = self.lock();
        let position = state.begin(StorageOperation::SyncRoot)?;
        state.durable_directory = state.live_directory.clone();
        state.finish(position)
    }
}

impl StorageIo for PausedStorageIo {
    fn create_new(&self, name: &str) -> io::Result<()> {
        self.pause_before(StorageOperation::CreateNew, Some(name));
        self.inner.create_new(name)
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.pause_before(StorageOperation::Exists, Some(name));
        self.inner.exists(name)
    }

    fn write_at(&self, name: &str, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.pause_before(StorageOperation::WriteAt, Some(name));
        self.inner.write_at(name, offset, bytes)
    }

    fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        self.pause_before(StorageOperation::Read, Some(name));
        self.inner.read(name)
    }

    fn read_bounded(&self, name: &str, maximum: u64) -> io::Result<Option<Vec<u8>>> {
        self.pause_before(StorageOperation::Read, Some(name));
        self.inner.read_bounded(name, maximum)
    }

    fn object_len(&self, name: &str) -> io::Result<u64> {
        self.pause_before(StorageOperation::ObjectLen, Some(name));
        self.inner.object_len(name)
    }

    fn read_exact_at(&self, name: &str, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.pause_before(StorageOperation::ReadExactAt, Some(name));
        self.inner.read_exact_at(name, offset, length)
    }

    fn list_names(&self) -> io::Result<Vec<String>> {
        self.pause_before(StorageOperation::ListNames, None);
        self.inner.list_names()
    }

    fn set_len(&self, name: &str, length: u64) -> io::Result<()> {
        self.pause_before(StorageOperation::SetLen, Some(name));
        self.inner.set_len(name, length)
    }

    fn sync_file(&self, name: &str) -> io::Result<()> {
        self.pause_before(StorageOperation::SyncFile, Some(name));
        self.inner.sync_file(name)
    }

    fn publish_noreplace(&self, temporary_name: &str, published_name: &str) -> io::Result<()> {
        self.pause_before(StorageOperation::PublishNoreplace, Some(published_name));
        self.inner.publish_noreplace(temporary_name, published_name)
    }

    fn remove_file(&self, name: &str) -> io::Result<()> {
        self.pause_before(StorageOperation::RemoveFile, Some(name));
        self.inner.remove_file(name)
    }

    fn sync_root(&self) -> io::Result<()> {
        self.pause_before(StorageOperation::SyncRoot, None);
        self.inner.sync_root()
    }
}

#[derive(Debug, Default)]
struct StorageState {
    next_file_id: u64,
    live_directory: BTreeMap<String, u64>,
    durable_directory: BTreeMap<String, u64>,
    files: BTreeMap<u64, MemoryFile>,
    operations: Vec<StorageOperation>,
    whole_reads: Vec<(usize, String)>,
    fail_before: Option<usize>,
    fail_after: Option<usize>,
    selected_fault: Option<SelectedFault>,
    read_substitution: Option<Vec<u8>>,
}

#[derive(Clone, Copy, Debug)]
struct SelectedFault {
    fail_after: bool,
    operation: StorageOperation,
    skip: usize,
}

impl StorageState {
    fn arm_position(&mut self, fail_after: bool, position: usize) {
        self.selected_fault = None;
        self.fail_before = (!fail_after).then_some(position);
        self.fail_after = fail_after.then_some(position);
    }

    fn begin(&mut self, operation: StorageOperation) -> io::Result<usize> {
        let position = self.operations.len();
        self.operations.push(operation);
        if let Some(fault) = self.selected_fault.as_mut()
            && fault.operation == operation
        {
            if fault.skip == 0 {
                let fail_after = fault.fail_after;
                self.arm_position(fail_after, position);
            } else {
                fault.skip -= 1;
            }
        }
        if self.fail_before == Some(position) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                format!("injected failure before storage operation {position}"),
            ));
        }
        Ok(position)
    }

    fn finish(&self, position: usize) -> io::Result<()> {
        if self.fail_after == Some(position) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                format!("injected failure after storage operation {position}"),
            ));
        }
        Ok(())
    }

    fn allocate_file_id(&mut self) -> io::Result<u64> {
        self.next_file_id = self
            .next_file_id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("in-memory file ID space exhausted"))?;
        Ok(self.next_file_id)
    }

    fn file_id(&self, name: &str) -> io::Result<u64> {
        self.live_directory.get(name).copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("file {name:?} does not exist"),
            )
        })
    }
}

#[derive(Debug, Default)]
struct MemoryFile {
    live: Vec<u8>,
    durable: Vec<u8>,
}

fn validate_name(name: &str) -> io::Result<()> {
    if name.is_empty() || name.contains('/') || name == "." || name == ".." {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "file name is not one path component",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_fault_counts_matching_operations_from_arming_only() {
        for fail_after in [false, true] {
            let io = MemoryStorageIo::new();
            io.create_new("file").unwrap();
            io.write_at("file", 0, b"a").unwrap();
            io.arm_operation_failpoint(fail_after, StorageOperation::WriteAt, 1);
            io.write_at("file", 1, b"b").unwrap();
            assert_eq!(io.read("file").unwrap(), b"ab");
            let error = io.write_at("file", 2, b"c").unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Interrupted);
            assert_eq!(
                io.read("file").unwrap(),
                if fail_after { b"abc".as_slice() } else { b"ab" }
            );
            io.write_at("file", 2, b"d").unwrap();
            assert_eq!(io.read("file").unwrap(), b"abd");
        }
    }

    #[test]
    fn extending_writes_preserve_overlaps_and_zero_only_holes() {
        let io = MemoryStorageIo::new();
        io.create_new("file").unwrap();
        io.write_at("file", 0, b"abc").unwrap();
        io.write_at("file", 3, b"de").unwrap();
        io.write_at("file", 2, b"XYZ!").unwrap();
        io.write_at("file", 1, b"B").unwrap();
        io.write_at("file", 8, b"+").unwrap();
        assert_eq!(io.read("file").unwrap(), b"aBXYZ!\0\0+");
    }
}
