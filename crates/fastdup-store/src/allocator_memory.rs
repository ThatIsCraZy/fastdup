//! glibc free-arena reclamation, sampled off the storage/cache hot paths.
//! Qualification: docs/benchmarks/allocator-reclaim-2026-09-12.md.
use crate::MemoryPressureSnapshot;
use crate::cache_budget::{anticipate_peer_memory, cache_growth_watermark, cache_memory_reserve};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Allocator counters are not cache occupancy. Free arena blocks may already
/// have been discarded from RSS; allocated bytes include all malloc users.
#[derive(Clone, Copy, Debug, Default)]
pub struct AllocatorMemoryStatus {
    pub arena_bytes: u64,
    pub allocated_bytes: u64,
    pub free_bytes: u64,
    pub anonymous_resident_bytes: u64,
    pub trim_attempts: u64,
    pub last_trim_micros: u64,
}
static STATUS: Mutex<Option<AllocatorMemoryStatus>> = Mutex::new(None);
static RUNNING: AtomicBool = AtomicBool::new(false);

/// Returns the last background observation without walking allocator lists.
#[must_use]
pub fn allocator_memory_status() -> Option<AllocatorMemoryStatus> {
    STATUS.lock().ok().and_then(|status| *status)
}

/// One daemon-owned worker. Drop wakes it and waits for the current probe/trim;
/// no callback survives daemon shutdown or touches a durable storage object.
pub struct AllocatorReclaimer {
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}
impl AllocatorReclaimer {
    /// Starts housekeeping on glibc/Linux. Other targets have no allocator hook.
    /// # Errors
    /// Returns thread creation failure or an already-running owner.
    pub fn start() -> std::io::Result<Self> {
        Self::start_with_peer_demand(|_| 0)
    }

    /// Also sample expected growth of another service on this host. The
    /// callback runs on this worker, outside cache and allocator locks. It
    /// receives the effective memory limit and returns additional bytes.
    /// # Errors
    /// Returns thread creation failure or an already-running owner.
    pub fn start_with_peer_demand(peer_demand: fn(u64) -> u64) -> std::io::Result<Self> {
        if RUNNING.swap(true, Ordering::AcqRel) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "allocator housekeeping already started",
            ));
        }
        let stop = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&stop);
        let worker = std::thread::Builder::new()
            .name("allocator-reclaim".into())
            .spawn(move || run(&signal, peer_demand));
        match worker {
            Ok(worker) => Ok(Self {
                stop,
                worker: Some(worker),
            }),
            Err(error) => {
                RUNNING.store(false, Ordering::Release);
                Err(error)
            }
        }
    }
}
impl Drop for AllocatorReclaimer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            worker.thread().unpark();
            let _ = worker.join();
        }
        RUNNING.store(false, Ordering::Release);
    }
}
const CHECK_INTERVAL: Duration = Duration::from_secs(2);

fn run(stop: &AtomicBool, peer_demand: fn(u64) -> u64) {
    let mut last = Instant::now();
    let mut regular = Duration::ZERO;
    let mut earliest = Duration::ZERO;
    let mut had_forecast = false;
    while !stop.load(Ordering::Acquire) {
        let pressure = MemoryPressureSnapshot::read_system().ok();
        let pending = pressure.map_or(0, |p| {
            let limit = p.effective_limit_bytes();
            peer_demand(limit).min(limit / 3)
        });
        if pending > 0 || had_forecast {
            anticipate_peer_memory(pressure, pending);
            had_forecast = pending > 0;
        }
        let near_reserve = pressure.is_some_and(|p| {
            p.available_bytes()
                <= cache_growth_watermark(p.effective_limit_bytes()).saturating_add(pending)
        });
        // Continue sampling demand even while an expensive arena walk is
        // cooling down. Spurious wakeups cannot bypass the backoff.
        if last.elapsed() >= earliest && (near_reserve || last.elapsed() >= regular) {
            let started = Instant::now();
            let threshold = pressure.map_or(0, |p| reclaim_threshold(p, pending));
            let outcome = probe(threshold);
            let cost = started.elapsed();
            last = Instant::now();
            regular = cooldown(cost);
            earliest = pressure_cooldown(cost, outcome);
        }
        std::thread::park_timeout(CHECK_INTERVAL);
    }
    if had_forecast {
        anticipate_peer_memory(None, 0);
    }
}

fn reclaim_threshold(pressure: MemoryPressureSnapshot, pending: u64) -> u64 {
    let reserve = cache_memory_reserve(pressure.effective_limit_bytes());
    // Let planned evictions accumulate for a single useful trim. Under real
    // pressure, do not delay reclaim waiting for a forecast to materialize.
    if pressure.available_bytes() <= reserve {
        return reserve;
    }
    reserve.max(
        reserve
            .saturating_add(pending)
            .saturating_sub(pressure.available_bytes()),
    )
}

#[derive(Clone, Copy)]
enum Probe {
    Sampled,
    Reclaimed,
    BackOff,
}

fn probe(reserve: u64) -> Probe {
    let Some(mut status) = observe() else {
        return Probe::BackOff;
    };
    let previous = allocator_memory_status().unwrap_or_default();
    status.trim_attempts = previous.trim_attempts;
    status.last_trim_micros = previous.last_trim_micros;
    let mut outcome = Probe::Sampled;
    if should_reclaim(status, reserve) {
        let before = status.anonymous_resident_bytes;
        let at = Instant::now();
        reclaim();
        let cost = at.elapsed();
        status = observe().unwrap_or(status);
        status.trim_attempts = previous.trim_attempts.saturating_add(1);
        status.last_trim_micros = u64::try_from(cost.as_micros()).unwrap_or(u64::MAX);
        // Do not repeatedly lock the arenas if pages could not be returned.
        outcome = if before.saturating_sub(status.anonymous_resident_bytes) >= reserve.div_ceil(4) {
            Probe::Reclaimed
        } else {
            Probe::BackOff
        };
    }
    if let Ok(mut latest) = STATUS.lock() {
        *latest = Some(status);
    }
    outcome
}

fn pressure_cooldown(cost: Duration, outcome: Probe) -> Duration {
    match outcome {
        Probe::Sampled => CHECK_INTERVAL.max(cost.saturating_mul(100)),
        // Permit an earlier retry only under pressure and after measurable
        // relief. Bound successful reclaim work to at most 1/25 of wall time.
        Probe::Reclaimed => Duration::from_secs(15).max(cost.saturating_mul(25)),
        Probe::BackOff => cooldown(cost),
    }
}

fn cooldown(cost: Duration) -> Duration {
    Duration::from_secs(30).max(cost.saturating_mul(100))
}
fn should_reclaim(status: AllocatorMemoryStatus, reserve: u64) -> bool {
    reserve != 0
        && status.free_bytes >= reserve
        && status
            .anonymous_resident_bytes
            .saturating_sub(status.allocated_bytes)
            >= reserve
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[allow(unsafe_code)]
fn observe() -> Option<AllocatorMemoryStatus> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let anonymous = status
        .lines()
        .find_map(|line| line.strip_prefix("RssAnon:"))?
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()?
        .checked_mul(1024)?;
    // SAFETY: glibc's thread-safe mallinfo2 accepts no pointers, acquires its
    // own arena locks, and returns counters by value. No Rust allocation is
    // borrowed or invalidated. Restrict the ABI to Linux GNU targets.
    let info = unsafe { libc::mallinfo2() };
    Some(AllocatorMemoryStatus {
        arena_bytes: info.arena as u64,
        allocated_bytes: (info.uordblks as u64).saturating_add(info.hblkhd as u64),
        free_bytes: info.fordblks as u64,
        anonymous_resident_bytes: anonymous,
        ..AllocatorMemoryStatus::default()
    })
}
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn observe() -> Option<AllocatorMemoryStatus> {
    None
}
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[allow(unsafe_code)]
fn reclaim() {
    // SAFETY: malloc_trim operates only on allocator-owned free pages while
    // holding its internal locks. Zero is a valid pad; live Rust allocations,
    // cache views and foreign malloc users retain their bytes and addresses.
    // No concurrent mallopt/allocator replacement is introduced by this module.
    unsafe {
        libc::malloc_trim(0);
    }
}
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn reclaim() {}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_forecast_batches_trim_only_while_real_pressure_is_low() {
        let plenty = MemoryPressureSnapshot::new(100_000, 10_000, 0);
        let scarce = MemoryPressureSnapshot::new(100_000, 7_000, 0);
        assert_eq!(reclaim_threshold(plenty, 0), 8_000);
        assert_eq!(reclaim_threshold(plenty, 30_000), 28_000);
        assert_eq!(reclaim_threshold(scarce, 30_000), 8_000);
    }

    #[test]
    fn pressure_shortens_only_cheap_observations_and_effective_reclaim() {
        let fast = Duration::from_millis(10);
        let slow = Duration::from_secs(2);
        assert_eq!(pressure_cooldown(fast, Probe::Sampled), CHECK_INTERVAL);
        assert_eq!(pressure_cooldown(slow, Probe::Sampled), cooldown(slow));
        assert_eq!(
            pressure_cooldown(fast, Probe::Reclaimed),
            Duration::from_secs(15)
        );
        assert_eq!(
            pressure_cooldown(slow, Probe::Reclaimed),
            Duration::from_secs(50)
        );
        assert_eq!(pressure_cooldown(fast, Probe::BackOff), cooldown(fast));
        assert_eq!(pressure_cooldown(slow, Probe::BackOff), cooldown(slow));
    }

    #[test]
    fn reclaim_requires_free_resident_slack_not_just_a_large_heap() {
        let mut state = AllocatorMemoryStatus {
            allocated_bytes: 300,
            free_bytes: 600,
            anonymous_resident_bytes: 900,
            ..AllocatorMemoryStatus::default()
        };
        assert!(should_reclaim(state, 80));
        state.anonymous_resident_bytes = 320;
        assert!(
            !should_reclaim(state, 80),
            "already discarded free blocks do not trigger another trim"
        );
        state.anonymous_resident_bytes = 900;
        state.free_bytes = 40;
        assert!(
            !should_reclaim(state, 80),
            "live anonymous mappings are not allocator garbage"
        );
        assert!(!should_reclaim(state, 0));
    }
    #[test]
    fn costly_housekeeping_backs_off_and_shutdown_interrupts_the_wait() {
        assert_eq!(
            cooldown(Duration::from_millis(100)),
            Duration::from_secs(30)
        );
        assert_eq!(cooldown(Duration::from_secs(2)), Duration::from_secs(200));
        let started = Instant::now();
        let worker = AllocatorReclaimer::start().unwrap();
        assert!(AllocatorReclaimer::start().is_err());
        drop(worker);
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
