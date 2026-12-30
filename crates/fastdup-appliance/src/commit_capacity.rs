use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Mutex, OnceLock};

use fastdup_posix::{CommitCapacityAdmission, CommitCapacityClaim, CommitToken, PosixError};
use tokio::sync::Notify;

/// Capacity permanently withheld for one bounded Metadata commit and cleanup.
pub const COMMIT_METADATA_FLOOR_BYTES_V1: u64 = 64 * 1_024 * 1_024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(clippy::struct_field_names)]
pub struct CommitCapacitySnapshot {
    metadata_available_bytes: u64,
    data_available_bytes: u64,
    small_file_available_bytes: u64,
}

impl CommitCapacitySnapshot {
    #[must_use]
    pub const fn new(metadata_available_bytes: u64, data_available_bytes: u64) -> Self {
        Self {
            metadata_available_bytes,
            data_available_bytes,
            small_file_available_bytes: u64::MAX,
        }
    }

    #[must_use]
    pub const fn with_small_file_available_bytes(mut self, available_bytes: u64) -> Self {
        self.small_file_available_bytes = available_bytes;
        self
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitCapacityConfigurationError;

impl fmt::Display for CommitCapacityConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Metadata capacity cannot protect one bounded commit floor")
    }
}

impl std::error::Error for CommitCapacityConfigurationError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FrozenClaim {
    metadata_bytes: u64,
    data_bytes: u64,
    small_file_bytes: u64,
    completed_after_observation: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct UncheckpointedPhysicalClaim {
    data_bytes: u64,
    small_file_bytes: u64,
    completed_after_observation: Option<u64>,
}

/// Lock-free request-path admission against cached physical tier headroom.
///
/// Only Commit Cut rotation and capacity observation take the generation
/// mutex. A write performs bounded compare/exchange accounting and no syscall.
#[derive(Debug)]
pub struct CommitCapacityGovernor {
    metadata_limit: AtomicU64,
    data_limit: AtomicU64,
    small_file_limit: AtomicU64,
    metadata_reserved: AtomicU64,
    data_reserved: AtomicU64,
    small_file_reserved: AtomicU64,
    active_metadata: AtomicU64,
    active_data: AtomicU64,
    active_small_file: AtomicU64,
    observation_epoch: AtomicU64,
    refresh: OnceLock<SyncSender<()>>,
    metadata_pressure: Notify,
    frozen: Mutex<BTreeMap<CommitToken, FrozenClaim>>,
    uncheckpointed_physical: Mutex<UncheckpointedPhysicalClaim>,
}

impl CommitCapacityGovernor {
    /// Creates admission state from one physical, post-operating-reserve
    /// observation.
    ///
    /// # Errors
    ///
    /// Rejects a Metadata tier that cannot retain the permanent bounded-commit
    /// floor. DATA may start exhausted; reads and cleanup still remain useful.
    pub fn new(snapshot: CommitCapacitySnapshot) -> Result<Self, CommitCapacityConfigurationError> {
        if snapshot.metadata_available_bytes < COMMIT_METADATA_FLOOR_BYTES_V1 {
            return Err(CommitCapacityConfigurationError);
        }
        Ok(Self {
            metadata_limit: AtomicU64::new(snapshot.metadata_available_bytes),
            data_limit: AtomicU64::new(snapshot.data_available_bytes),
            small_file_limit: AtomicU64::new(snapshot.small_file_available_bytes),
            metadata_reserved: AtomicU64::new(COMMIT_METADATA_FLOOR_BYTES_V1),
            data_reserved: AtomicU64::new(0),
            small_file_reserved: AtomicU64::new(0),
            active_metadata: AtomicU64::new(0),
            active_data: AtomicU64::new(0),
            active_small_file: AtomicU64::new(0),
            observation_epoch: AtomicU64::new(0),
            refresh: OnceLock::new(),
            metadata_pressure: Notify::new(),
            frozen: Mutex::new(BTreeMap::new()),
            uncheckpointed_physical: Mutex::new(UncheckpointedPhysicalClaim::default()),
        })
    }

    pub(crate) fn subscribe_refresh(&self) -> Receiver<()> {
        let (sender, receiver) = mpsc::sync_channel(1);
        self.refresh
            .set(sender)
            .expect("ASSERT: exactly one physical capacity sampler");
        receiver
    }

    // A write-through extent can leave dirty RAM while still needing a
    // Manifest path. Count the frozen generation as well as current writes,
    // leaving a quarter of the budget for in-flight requests. With no active
    // claim a new cut cannot help. Completed claims await the sampler.
    fn pressured_metadata_bytes(&self) -> Option<u64> {
        let limit = self.metadata_limit.load(Ordering::Acquire);
        let reserved = self.metadata_reserved.load(Ordering::Acquire);
        let usable = limit.saturating_sub(COMMIT_METADATA_FLOOR_BYTES_V1);
        (usable > 0
            && reserved >= limit - usable / 4
            && self.active_metadata.load(Ordering::Acquire) > 0)
            .then_some(reserved)
    }

    /// Waits for the durability scheduler to need a cut for Metadata
    /// capacity. The single scheduler can switch between its idle and
    /// running-checkpoint waits without depending on a particular wake.
    pub async fn wait_for_metadata_pressure(&self) -> u64 {
        loop {
            if let Some(reserved) = self.pressured_metadata_bytes() {
                return reserved;
            }
            self.metadata_pressure.notified().await;
        }
    }

    // At high ingest rates several completed generations can fill the
    // pessimistic reservation budget between periodic statfs samples. Wake
    // the existing sampler once a tier is a quarter claimed. A wake is never
    // a release: only a successful observation *started after* completion
    // may retire claims. No sampling or waiting on individual FUSE writes.
    fn refresh_under_pressure(&self) {
        let Some(refresh) = self.refresh.get() else {
            return;
        };
        let pressured = |reserved: &AtomicU64, limit: &AtomicU64, floor| {
            let used = reserved.load(Ordering::Relaxed).saturating_sub(floor);
            let available = limit.load(Ordering::Relaxed).saturating_sub(floor);
            used > 0 && used >= available.div_ceil(4)
        };
        if pressured(
            &self.metadata_reserved,
            &self.metadata_limit,
            COMMIT_METADATA_FLOOR_BYTES_V1,
        ) || pressured(&self.data_reserved, &self.data_limit, 0)
            || pressured(&self.small_file_reserved, &self.small_file_limit, 0)
        {
            // A full channel already has a pending refresh.
            let _ = refresh.try_send(());
        }
    }

    /// Starts one physical observation before its filesystem calls execute.
    ///
    /// # Panics
    ///
    /// Panics only after exhausting every `u64` observation epoch.
    #[must_use]
    pub fn begin_observation(&self) -> u64 {
        self.observation_epoch
            .fetch_add(1, Ordering::AcqRel)
            .checked_add(1)
            .expect("ASSERT: physical observation epoch cannot wrap")
    }

    /// Publishes a fresh physical observation and retires only commits that
    /// completed before this observation began.
    ///
    /// # Panics
    ///
    /// Panics when observations overlap, arrive out of order, or an internal
    /// reservation invariant was previously violated.
    pub fn finish_observation(&self, epoch: u64, snapshot: CommitCapacitySnapshot) {
        assert_eq!(
            self.observation_epoch.load(Ordering::Acquire),
            epoch,
            "ASSERT: physical capacity observations are serialized"
        );
        self.metadata_limit
            .store(snapshot.metadata_available_bytes, Ordering::Release);
        self.data_limit
            .store(snapshot.data_available_bytes, Ordering::Release);
        self.small_file_limit
            .store(snapshot.small_file_available_bytes, Ordering::Release);

        let mut frozen = self
            .frozen
            .lock()
            .expect("ASSERT: commit-capacity generation lock poisoned");
        let mut released_metadata = 0_u64;
        let mut released_data = 0_u64;
        let mut released_small_file = 0_u64;
        frozen.retain(|_, claim| {
            if claim
                .completed_after_observation
                .is_some_and(|completed_epoch| completed_epoch < epoch)
            {
                released_metadata = released_metadata
                    .checked_add(claim.metadata_bytes)
                    .expect("ASSERT: frozen Metadata claims fit reserved total");
                released_data = released_data
                    .checked_add(claim.data_bytes)
                    .expect("ASSERT: frozen DATA claims fit reserved total");
                released_small_file = released_small_file
                    .checked_add(claim.small_file_bytes)
                    .expect("ASSERT: frozen Small-File claims fit reserved total");
                false
            } else {
                true
            }
        });
        subtract_reserved(&self.metadata_reserved, released_metadata);
        subtract_reserved(&self.data_reserved, released_data);
        subtract_reserved(&self.small_file_reserved, released_small_file);

        let mut uncheckpointed = self
            .uncheckpointed_physical
            .lock()
            .expect("ASSERT: uncheckpointed physical claim lock poisoned");
        let released_uncheckpointed = if uncheckpointed
            .completed_after_observation
            .is_some_and(|completed_epoch| completed_epoch < epoch)
        {
            let released = (uncheckpointed.data_bytes, uncheckpointed.small_file_bytes);
            *uncheckpointed = UncheckpointedPhysicalClaim::default();
            released
        } else {
            (0, 0)
        };
        subtract_reserved(&self.data_reserved, released_uncheckpointed.0);
        subtract_reserved(&self.small_file_reserved, released_uncheckpointed.1);
        subtract_reserved(&self.metadata_reserved, released_uncheckpointed.1);
        if self.pressured_metadata_bytes().is_some() {
            self.metadata_pressure.notify_one();
        }
    }

    /// Closes new capacity admission after an observation failure while
    /// retaining every outstanding claim.
    ///
    /// # Panics
    ///
    /// Panics when observations overlap or arrive out of order.
    pub fn observation_failed(&self, epoch: u64) {
        assert_eq!(
            self.observation_epoch.load(Ordering::Acquire),
            epoch,
            "ASSERT: physical capacity observations are serialized"
        );
        self.metadata_limit.store(0, Ordering::Release);
        self.data_limit.store(0, Ordering::Release);
        self.small_file_limit.store(0, Ordering::Release);
    }

    #[must_use]
    /// Returns one diagnostic snapshot.
    ///
    /// # Panics
    ///
    /// Panics when an impossible prior failure poisoned the generation lock.
    pub fn status(&self) -> CommitCapacityStatus {
        CommitCapacityStatus {
            metadata_limit_bytes: self.metadata_limit.load(Ordering::Acquire),
            data_limit_bytes: self.data_limit.load(Ordering::Acquire),
            small_file_limit_bytes: self.small_file_limit.load(Ordering::Acquire),
            reserved_metadata_bytes: self.metadata_reserved.load(Ordering::Acquire),
            reserved_data_bytes: self.data_reserved.load(Ordering::Acquire),
            reserved_small_file_bytes: self.small_file_reserved.load(Ordering::Acquire),
            active_metadata_bytes: self.active_metadata.load(Ordering::Acquire),
            active_data_bytes: self.active_data.load(Ordering::Acquire),
            active_small_file_bytes: self.active_small_file.load(Ordering::Acquire),
            frozen_generations: self
                .frozen
                .lock()
                .expect("ASSERT: commit-capacity generation lock poisoned")
                .len(),
        }
    }
}

impl CommitCapacityAdmission for CommitCapacityGovernor {
    fn try_reserve(&self, claim: CommitCapacityClaim) -> Result<(), PosixError> {
        reserve_bounded(
            &self.metadata_reserved,
            &self.metadata_limit,
            claim.metadata_bytes(),
        )?;
        if let Err(error) =
            reserve_bounded(&self.data_reserved, &self.data_limit, claim.data_bytes())
        {
            subtract_reserved(&self.metadata_reserved, claim.metadata_bytes());
            return Err(error);
        }
        if let Err(error) = reserve_bounded(
            &self.small_file_reserved,
            &self.small_file_limit,
            claim.small_file_bytes(),
        ) {
            subtract_reserved(&self.data_reserved, claim.data_bytes());
            subtract_reserved(&self.metadata_reserved, claim.metadata_bytes());
            return Err(error);
        }
        Ok(())
    }

    fn cancel(&self, claim: CommitCapacityClaim) {
        subtract_reserved(&self.metadata_reserved, claim.metadata_bytes());
        subtract_reserved(&self.data_reserved, claim.data_bytes());
        subtract_reserved(&self.small_file_reserved, claim.small_file_bytes());
    }

    fn accept(&self, claim: CommitCapacityClaim) {
        self.active_metadata
            .fetch_add(claim.metadata_bytes(), Ordering::AcqRel);
        self.active_data
            .fetch_add(claim.data_bytes(), Ordering::AcqRel);
        self.active_small_file
            .fetch_add(claim.small_file_bytes(), Ordering::AcqRel);
        if claim.metadata_bytes() != 0 && self.pressured_metadata_bytes().is_some() {
            self.metadata_pressure.notify_one();
        }
    }

    fn release_active_metadata(&self, bytes: u64) {
        subtract_reserved(&self.active_metadata, bytes);
        subtract_reserved(&self.metadata_reserved, bytes);
    }

    fn freeze(&self, token: CommitToken) {
        let claim = FrozenClaim {
            metadata_bytes: self.active_metadata.swap(0, Ordering::AcqRel),
            data_bytes: self.active_data.swap(0, Ordering::AcqRel),
            small_file_bytes: self.active_small_file.swap(0, Ordering::AcqRel),
            completed_after_observation: None,
        };
        let replaced = self
            .frozen
            .lock()
            .expect("ASSERT: commit-capacity generation lock poisoned")
            .insert(token, claim);
        assert!(
            replaced.is_none(),
            "ASSERT: a Commit token freezes capacity exactly once"
        );
    }

    fn complete(&self, token: CommitToken) {
        let mut frozen = self
            .frozen
            .lock()
            .expect("ASSERT: commit-capacity generation lock poisoned");
        let claim = frozen
            .get_mut(&token)
            .expect("ASSERT: completed Commit capacity must be frozen");
        assert!(
            claim.completed_after_observation.is_none(),
            "ASSERT: Commit capacity completes once"
        );
        claim.completed_after_observation = Some(self.observation_epoch.load(Ordering::Acquire));
        drop(frozen);
        self.refresh_under_pressure();
    }

    fn finish_uncheckpointed_active(&self) {
        let metadata = self.active_metadata.swap(0, Ordering::AcqRel);
        let data = self.active_data.swap(0, Ordering::AcqRel);
        let small_file = self.active_small_file.swap(0, Ordering::AcqRel);
        assert!(
            metadata >= small_file,
            "ASSERT: Small-File physical claims are also Metadata claims"
        );
        subtract_reserved(&self.metadata_reserved, metadata - small_file);
        if data == 0 && small_file == 0 {
            return;
        }
        let completed_epoch = self.observation_epoch.load(Ordering::Acquire);
        let mut uncheckpointed = self
            .uncheckpointed_physical
            .lock()
            .expect("ASSERT: uncheckpointed physical claim lock poisoned");
        uncheckpointed.data_bytes = uncheckpointed
            .data_bytes
            .checked_add(data)
            .expect("ASSERT: uncheckpointed DATA claims fit reserved total");
        uncheckpointed.small_file_bytes = uncheckpointed
            .small_file_bytes
            .checked_add(small_file)
            .expect("ASSERT: uncheckpointed Small-File claims fit reserved total");
        uncheckpointed.completed_after_observation = Some(
            uncheckpointed
                .completed_after_observation
                .map_or(completed_epoch, |previous| previous.max(completed_epoch)),
        );
        drop(uncheckpointed);
        self.refresh_under_pressure();
    }
}

fn reserve_bounded(reserved: &AtomicU64, limit: &AtomicU64, bytes: u64) -> Result<(), PosixError> {
    if bytes == 0 {
        return Ok(());
    }
    let mut current = reserved.load(Ordering::Acquire);
    loop {
        let next = current.checked_add(bytes).ok_or(PosixError::NoSpace)?;
        if next > limit.load(Ordering::Acquire) {
            return Err(PosixError::NoSpace);
        }
        match reserved.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(()),
            Err(observed) => current = observed,
        }
    }
}

fn subtract_reserved(reserved: &AtomicU64, bytes: u64) {
    if bytes == 0 {
        return;
    }
    let previous = reserved.fetch_sub(bytes, Ordering::AcqRel);
    assert!(
        previous >= bytes,
        "ASSERT: released capacity must have been reserved"
    );
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitCapacityStatus {
    metadata_limit_bytes: u64,
    data_limit_bytes: u64,
    small_file_limit_bytes: u64,
    reserved_metadata_bytes: u64,
    reserved_data_bytes: u64,
    reserved_small_file_bytes: u64,
    active_metadata_bytes: u64,
    active_data_bytes: u64,
    active_small_file_bytes: u64,
    frozen_generations: usize,
}

impl CommitCapacityStatus {
    #[must_use]
    pub const fn metadata_limit_bytes(self) -> u64 {
        self.metadata_limit_bytes
    }
    #[must_use]
    pub const fn data_limit_bytes(self) -> u64 {
        self.data_limit_bytes
    }
    #[must_use]
    pub const fn small_file_limit_bytes(self) -> u64 {
        self.small_file_limit_bytes
    }
    #[must_use]
    pub const fn reserved_metadata_bytes(self) -> u64 {
        self.reserved_metadata_bytes
    }
    #[must_use]
    pub const fn reserved_data_bytes(self) -> u64 {
        self.reserved_data_bytes
    }
    #[must_use]
    pub const fn reserved_small_file_bytes(self) -> u64 {
        self.reserved_small_file_bytes
    }
    #[must_use]
    pub const fn active_metadata_bytes(self) -> u64 {
        self.active_metadata_bytes
    }
    #[must_use]
    pub const fn active_data_bytes(self) -> u64 {
        self.active_data_bytes
    }
    #[must_use]
    pub const fn active_small_file_bytes(self) -> u64 {
        self.active_small_file_bytes
    }
    #[must_use]
    pub const fn frozen_generations(self) -> usize {
        self.frozen_generations
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::mpsc::TryRecvError;

    use fastdup_posix::{Namespace, NamespaceConfig, Operation, ROOT_INODE, RequestContext};

    use super::*;

    const MIB: u64 = 1 << 20;

    #[tokio::test]
    async fn a_frozen_manifest_and_new_overwrites_trigger_a_cut_before_exhaustion() {
        let floor = COMMIT_METADATA_FLOOR_BYTES_V1;
        let snapshot = CommitCapacitySnapshot::new(floor + 16 * MIB, 32 * MIB);
        let governor = Arc::new(CommitCapacityGovernor::new(snapshot).unwrap());
        let namespace = Namespace::new_volatile(NamespaceConfig::default());
        namespace.install_commit_capacity_admission(governor.clone());
        let caller = RequestContext {
            uid: 1000,
            gid: 1000,
            pid: 7,
        };
        for name in [b"one", b"two", b"old", b"new"] {
            namespace
                .dispatch(
                    caller,
                    Operation::Mkdir {
                        parent: ROOT_INODE,
                        name,
                        mode: 0o700,
                    },
                )
                .unwrap();
        }
        let frozen = namespace.begin_commit().unwrap().unwrap();
        assert_eq!(governor.status().active_metadata_bytes(), 0);
        let overwrite = CommitCapacityClaim::new(2 * MIB, MIB);
        governor.try_reserve(overwrite).unwrap();
        governor.accept(overwrite);
        assert_eq!(governor.pressured_metadata_bytes(), None);
        let wait = governor.wait_for_metadata_pressure();
        tokio::pin!(wait);
        tokio::select! {
            biased;
            _ = &mut wait => panic!("ten of sixteen MiB is below pressure"),
            () = std::future::ready(()) => {}
        }
        governor.try_reserve(overwrite).unwrap();
        governor.accept(overwrite);
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), wait)
                .await
                .unwrap(),
            floor + 12 * MIB
        );
        // A scheduler arriving after the crossing must observe the same
        // condition, even if the notification itself was already consumed.
        assert_eq!(
            governor.wait_for_metadata_pressure().await,
            floor + 12 * MIB
        );
        governor.try_reserve(overwrite).unwrap();
        governor.cancel(overwrite);
        namespace.complete_commit(&frozen, Vec::new()).unwrap();
        governor.finish_observation(governor.begin_observation(), snapshot);
        assert_eq!(governor.pressured_metadata_bytes(), None);
        assert_eq!(governor.status().reserved_metadata_bytes(), floor + 4 * MIB);
        governor.finish_uncheckpointed_active();
    }

    #[test]
    fn completed_generations_request_one_fresh_observation_without_releasing_early() {
        let limit = COMMIT_METADATA_FLOOR_BYTES_V1 + 8 * MIB;
        let capacity = CommitCapacitySnapshot::new(limit, 16 * MIB);
        let governor = Arc::new(CommitCapacityGovernor::new(capacity).unwrap());
        let refresh = governor.subscribe_refresh();
        let namespace = Namespace::new_volatile(NamespaceConfig::default());
        namespace.install_commit_capacity_admission(governor.clone());
        let stale = governor.begin_observation();
        for name in [b"one", b"two", b"old", b"new"] {
            namespace
                .dispatch(
                    RequestContext {
                        uid: 1000,
                        gid: 1000,
                        pid: 7,
                    },
                    Operation::Mkdir {
                        parent: ROOT_INODE,
                        name,
                        mode: 0o700,
                    },
                )
                .unwrap();
            let cut = namespace.begin_commit().unwrap().unwrap();
            if name == b"one" {
                assert_eq!(refresh.try_recv(), Err(TryRecvError::Empty));
            }
            namespace.complete_commit(&cut, Vec::new()).unwrap();
        }
        // One wake covers all four generations. An observation already in
        // progress when they completed still cannot reclaim their capacity.
        assert_eq!(refresh.try_recv(), Ok(()));
        assert_eq!(refresh.try_recv(), Err(TryRecvError::Empty));
        governor.finish_observation(stale, capacity);
        assert_eq!(governor.status().reserved_metadata_bytes(), limit);
        let next = CommitCapacityClaim::new(2 * MIB, MIB);
        assert_eq!(governor.try_reserve(next), Err(PosixError::NoSpace));
        governor.observation_failed(governor.begin_observation());
        assert_eq!(governor.status().frozen_generations(), 4);
        assert_eq!(governor.try_reserve(next), Err(PosixError::NoSpace));
        governor.finish_observation(governor.begin_observation(), capacity);
        assert_eq!(
            governor.status().reserved_metadata_bytes(),
            COMMIT_METADATA_FLOOR_BYTES_V1
        );
        governor.try_reserve(next).unwrap();
        governor.cancel(next);
    }

    #[test]
    fn small_claims_wait_for_periodic_refresh_but_each_physical_tier_can_wake_it() {
        let capacity =
            CommitCapacitySnapshot::new(COMMIT_METADATA_FLOOR_BYTES_V1 + 64 * MIB, 16 * MIB)
                .with_small_file_available_bytes(8 * MIB);
        let governor = CommitCapacityGovernor::new(capacity).unwrap();
        let refresh = governor.subscribe_refresh();
        for (claim, wake) in [
            (CommitCapacityClaim::new(0, MIB), false),
            (CommitCapacityClaim::new(0, 4 * MIB), true),
            (
                CommitCapacityClaim::with_small_file_bytes(2 * MIB, 2 * MIB),
                true,
            ),
        ] {
            governor.try_reserve(claim).unwrap();
            governor.accept(claim);
            governor.finish_uncheckpointed_active();
            assert_eq!(refresh.try_recv().is_ok(), wake);
            governor.finish_observation(governor.begin_observation(), capacity);
            assert_eq!(
                governor.status().reserved_metadata_bytes(),
                COMMIT_METADATA_FLOOR_BYTES_V1
            );
            assert_eq!(governor.status().reserved_data_bytes(), 0);
            assert_eq!(governor.status().reserved_small_file_bytes(), 0);
        }
    }
}
