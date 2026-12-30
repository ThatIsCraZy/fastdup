use std::io;
use std::os::unix::fs::MetadataExt as _;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use fastdup_appliance::OnlineGcSchedulerStatus;
use fastdup_appliance::{
    ApplianceLease, ApplianceLeaseOwner, AppliancePoolBinding, ApplianceRecoveryLatch,
    CHECKPOINT_DIRTY_PAYLOAD_BYTES_V1, CheckpointAction, CheckpointProgressAction,
    DurabilityObservation, DurabilitySupervisor, DurableNamespace, INODE_RESERVATION_SPAN_V1,
    ONLINE_GC_CONTROL_REQUEST, OnlineGcPolicy, OnlineGcScheduler, PhysicalPoolIsolation,
    PoolIsolationPolicy, ProfiledCheckpoint, SMALL_FILE_PROJECT_ID_ENV, SMALL_FILE_QUOTA_BYTES_ENV,
    STATFS_RESERVE_BASIS_POINTS, SmallFileTierIsolation, StatFsOverride, TieredStatFsSource,
    bind_online_gc_control_socket, checkpoint_exact_index_profile_v1, checkpoint_policy_set,
    online_gc_control_path,
};
use fastdup_posix::{
    FuseFilesystem, Namespace, NamespaceConfig, PosixError, ProtectionCommitFence,
    volatile_mount_options,
};
use fastdup_store::{
    ContainerRepository, DataPoolUsage, ExactIndexRunRepository, FsStorageIo,
    GcCandidateCatalogRepository, GcPhaseRequest, GenerationRepository, MaintenanceCancellation,
    MaintenanceRepository, OnlineGcCycleOutcome, OnlineGcCycleReport, OnlineGcRecoveryReport,
    OnlineGcRunMode, RecoveryCheckpointRepository, SimilarityIndexRepository, TieredStorageIo,
    allocator_memory_status, cache_budget_status, system_memory_budget_governor,
};

mod common;
#[path = "../data_io_telemetry.rs"]
mod data_io_telemetry;
#[path = "../mount_recovery.rs"]
mod mount_recovery;
#[path = "../runtime_exact_warm.rs"]
mod runtime_exact_warm;
#[path = "../runtime_management.rs"]
mod runtime_management;
#[path = "../runtime_scrub.rs"]
mod runtime_scrub;
#[path = "../runtime_telemetry.rs"]
mod runtime_telemetry;
#[path = "../share_backend.rs"]
mod share_backend;

use common::metadata_gc_status_fields;
use data_io_telemetry::TelemetryStorageIo;
use fuse3::raw::Session;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};

const SCHEDULER_RESOLUTION: Duration = Duration::from_millis(50);
const CHECKPOINT_WARNING: Duration = Duration::from_secs(5);
const CHECKPOINT_MAINTENANCE_GRACE: Duration = Duration::from_secs(1);
const ONLINE_GC_SCHEDULER_RESOLUTION: Duration = Duration::from_secs(5);
const RECOVERY_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(90);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AdvancedReductionPolicy {
    Off,
    DependentV1,
}

struct StartupPolicies {
    statfs_override: Option<StatFsOverride>,
    online_gc: OnlineGcPolicy,
    exact_cache_warm: runtime_exact_warm::ExactCacheWarmRuntimePolicy,
    advanced_reduction: AdvancedReductionPolicy,
    pool_isolation: PoolIsolationPolicy,
    small_file_policy_revision: String,
    small_file_extensions: Vec<String>,
}

type FrontendContainerStorage = TieredStorageIo<TelemetryStorageIo, FsStorageIo>;
type MaintenanceContainerStorage = TieredStorageIo<FsStorageIo, FsStorageIo>;
type FsAppliance = DurableNamespace<FsStorageIo, FrontendContainerStorage>;
type FsOnlineMaintenance =
    MaintenanceRepository<FsStorageIo, MaintenanceContainerStorage, FsStorageIo>;
type FsGcCatalog = GcCandidateCatalogRepository<FsStorageIo>;

struct DurableProtectionCommitFence {
    appliance: Weak<FsAppliance>,
}

impl std::fmt::Debug for DurableProtectionCommitFence {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("DurableProtectionCommitFence")
    }
}

impl ProtectionCommitFence for DurableProtectionCommitFence {
    fn commit_through(&self, sequence: u64) -> Result<(), PosixError> {
        let appliance = self.appliance.upgrade().ok_or(PosixError::Io)?;
        appliance
            .checkpoint_profiled()
            .map_err(|_| PosixError::Io)?;
        if appliance
            .namespace()
            .committed_namespace_mutation_sequence()
            < sequence
        {
            return Err(PosixError::Io);
        }
        Ok(())
    }
}

struct RecoveredAppliance {
    startup_data_verification: fastdup_store::PendingDataVerification,
    appliance: FsAppliance,
    online_gc_recovery: OnlineGcRecoveryReport,
    online_maintenance: FsOnlineMaintenance,
    gc_catalog: FsGcCatalog,
    recovery_generations: GenerationRepository<FsStorageIo>,
    recovery_containers: ContainerRepository<MaintenanceContainerStorage>,
    recovery_indexes: ExactIndexRunRepository<FsStorageIo>,
    recovery_checkpoints: RecoveryCheckpointRepository<FsStorageIo>,
}

struct OnlineGcControlRequest {
    response: oneshot::Sender<String>,
}

struct OnlineGcSocketGuard {
    path: PathBuf,
}

struct OnlineGcRuntimeHandle {
    requests: mpsc::Sender<OnlineGcControlRequest>,
    configuration: watch::Sender<OnlineGcRuntimeConfiguration>,
    shutdown: watch::Sender<bool>,
    cancellation: MaintenanceCancellation,
    worker: JoinHandle<Result<(), String>>,
}

#[derive(Clone, Copy, Debug)]
struct OnlineGcRuntimeConfiguration {
    enabled: bool,
    policy: OnlineGcPolicy,
}

struct RecoveryCheckpointRuntimeHandle {
    shutdown: watch::Sender<bool>,
    worker: JoinHandle<Result<(), String>>,
    generations: GenerationRepository<FsStorageIo>,
    checkpoints: RecoveryCheckpointRepository<FsStorageIo>,
}

impl OnlineGcRuntimeHandle {
    fn request_stop(&self) {
        self.cancellation.cancel();
        let _ = self.shutdown.send(true);
    }

    async fn stop(self) -> Result<(), String> {
        self.request_stop();
        self.worker
            .await
            .map_err(|error| format!("Online-GC runtime join failed: {error}"))?
    }
}

impl RecoveryCheckpointRuntimeHandle {
    fn request_stop(&self) {
        let _ = self.shutdown.send(true);
    }

    async fn stop(self) -> Result<(), String> {
        self.request_stop();
        let wait_started = Instant::now();
        let worker_result = self
            .worker
            .await
            .map_err(|error| format!("Recovery-Checkpoint runtime join failed: {error}"))
            .and_then(|result| result);
        eprintln!(
            "shutdown_phase=recovery_checkpoint_worker elapsed_ms={} ok={}",
            wait_started.elapsed().as_millis(),
            worker_result.is_ok(),
        );
        let publish_started = Instant::now();
        let publish_result = publish_recovery_checkpoint_once(self.generations, self.checkpoints)
            .await
            .map(drop);
        eprintln!(
            "shutdown_phase=recovery_checkpoint_final_copy elapsed_ms={} ok={}",
            publish_started.elapsed().as_millis(),
            publish_result.is_ok(),
        );
        match (worker_result, publish_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(worker), Ok(())) => Err(worker),
            (Ok(()), Err(publish)) => Err(publish),
            (Err(worker), Err(publish)) => Err(format!(
                "{worker}; final Recovery Checkpoint failed: {publish}"
            )),
        }
    }
}

impl Drop for OnlineGcSocketGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[tokio::main(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (mount_path, metadata_root, container_root) = parse_mount_arguments()?;
    let policies = validated_startup_policies()?;
    let statfs_override = policies.statfs_override;
    let online_gc_policy = policies.online_gc;
    let advanced_reduction = policies.advanced_reduction;
    let pool_isolation_policy = policies.pool_isolation;
    let small_file_policy_revision = policies.small_file_policy_revision;
    let small_file_extensions = policies.small_file_extensions;
    std::fs::create_dir_all(&metadata_root)?;
    let _appliance_lease =
        ApplianceLease::acquire(&metadata_root, ApplianceLeaseOwner::WritableDaemon)?;
    mount_recovery::ensure_mount_directory(&mount_path)?;
    let _allocator_reclaimer =
        fastdup_store::AllocatorReclaimer::start_with_peer_demand(veeam_transport_demand)?;
    let recovery_latch = arm_recovery_latch(&metadata_root)?;
    let metadata_pool = FsStorageIo::open(&metadata_root)?.with_metadata_read_telemetry();
    let data_pool = FsStorageIo::open(&container_root)?;
    if metadata_pool.root() == data_pool.root() {
        return Err("metadata and DATA roots must resolve to distinct directories".into());
    }
    let isolation = PhysicalPoolIsolation::audit(
        &PhysicalPoolIsolation::observe_paths(metadata_pool.root(), data_pool.root())?,
        pool_isolation_policy,
    )?;
    if isolation == PhysicalPoolIsolation::LabBypass {
        eprintln!(
            "WARNING: physical pool isolation bypassed for LAB; this configuration is not production-safe"
        );
    }
    let pool_binding =
        AppliancePoolBinding::initialize_or_open_filesystem(&metadata_pool, &data_pool)?;
    let mut scrub_binding_hash = blake3::Hasher::new();
    scrub_binding_hash.update(&pool_binding.metadata().encode());
    scrub_binding_hash.update(&pool_binding.data().encode());
    // A restored/copied pool pair must not inherit old scrub observations merely
    // because its durable pool IDs were copied along with the data.
    for root in [metadata_pool.root(), data_pool.root()] {
        let metadata = std::fs::metadata(root)?;
        scrub_binding_hash.update(&metadata.dev().to_le_bytes());
        scrub_binding_hash.update(&metadata.ino().to_le_bytes());
    }
    let scrub_binding = *scrub_binding_hash.finalize().as_bytes();
    let small_file_isolation =
        SmallFileTierIsolation::prepare(&metadata_root, pool_isolation_policy)?;
    emit_small_file_tier(&small_file_isolation);
    if let Some(path) = std::env::var_os("FASTDUP_SMALL_FILE_QUOTA_STATUS") {
        let path = PathBuf::from(path);
        let status = serde_json::json!({
            "requestedBytes": small_file_isolation.requested_limit_bytes(),
            "effectiveBytes": small_file_isolation.hard_limit_bytes(),
        });
        let staged = path.with_extension("json.staged");
        // Ephemeral, derived management information; never recovery authority.
        if let Err(error) = std::fs::write(&staged, status.to_string())
            .and_then(|()| std::fs::rename(&staged, &path))
        {
            eprintln!("warning=small_file_quota_status_unavailable error={error}");
        }
    }
    let small_file_root = small_file_isolation.root().to_path_buf();
    let capacity_source = TieredStatFsSource::open_with_small_file_tier(
        &container_root,
        &metadata_root,
        &small_file_root,
        small_file_isolation.hard_limit_bytes(),
        statfs_override,
    )?;
    let (control_listener, _control_guard) = bind_online_gc_control(&metadata_root)?;
    let management_listener = runtime_management::ManagementListener::bind(&metadata_root)?;

    let io_telemetry_enabled = std::env::var_os("FASTDUP_IO_TELEMETRY").is_some();
    let data_storage = TelemetryStorageIo::open(&container_root, io_telemetry_enabled)?;
    let small_file_storage = FsStorageIo::open(&small_file_root)?.with_metadata_read_telemetry();
    let recovered = recover_appliance(
        &metadata_root,
        &data_storage,
        &small_file_storage,
        advanced_reduction,
    )?;
    emit_online_gc_recovery(recovered.online_gc_recovery);
    let appliance = Arc::new(recovered.appliance);
    let namespace = appliance.namespace_arc();
    namespace.install_protection_commit_fence(Arc::new(DurableProtectionCommitFence {
        appliance: Arc::downgrade(&appliance),
    }));
    namespace
        .set_advanced_reduction_default(advanced_reduction == AdvancedReductionPolicy::DependentV1);
    namespace.replace_small_file_extensions(small_file_policy_revision, small_file_extensions)?;
    let presented_capacity_control = runtime_management::PresentedCapacityControl::configure(
        capacity_source.clone(),
        Arc::clone(&namespace),
    )?;
    let filesystem = configured_filesystem(&appliance, capacity_source.clone());
    let frontend_telemetry = filesystem.frontend_telemetry();
    let session = Session::new(volatile_mount_options());
    let mount = session.mount(filesystem, &mount_path).await?;
    tokio::spawn(async {
        let outcome = share_backend::start_after_mount().await;
        eprintln!("share_backend_start outcome={}", outcome.as_str());
    });
    let scrub_runtime = runtime_scrub::start(
        recovered.startup_data_verification,
        recovered.recovery_containers.clone(),
        recovered.recovery_indexes.clone(),
        data_storage.clone(),
        Arc::clone(&namespace),
        (metadata_pool.clone(), scrub_binding),
        appliance.verified_read_cache(),
        recovered.online_maintenance.dependent_base_pins(),
    )?;
    let gc_runtime = start_online_gc_runtime(
        Arc::clone(&namespace),
        recovered.online_maintenance,
        recovered.gc_catalog,
        data_storage.clone(),
        container_root.clone(),
        online_gc_policy,
        online_gc_enabled(),
        scrub_runtime.gate.clone(),
    );
    let recovery_checkpoint_runtime = start_recovery_checkpoint_runtime(
        recovered.recovery_generations,
        recovered.recovery_checkpoints,
    );
    runtime_exact_warm::emit_policy(policies.exact_cache_warm);
    let exact_warm_frontend = Arc::clone(&frontend_telemetry);
    let exact_warm_runtime = runtime_exact_warm::start(
        recovered.recovery_indexes.clone(),
        policies.exact_cache_warm,
        Arc::new(move || {
            let frontend = exact_warm_frontend.snapshot();
            frontend
                .read_operations
                .saturating_add(frontend.write_operations)
        }),
        Arc::clone(&namespace),
        scrub_runtime.gate.clone(),
    );
    emit_mount_state(
        &appliance,
        &mount_path,
        &metadata_root,
        &container_root,
        &data_storage,
        io_telemetry_enabled,
        statfs_override,
        advanced_reduction,
    );

    let management_server = management_listener.start(
        frontend_telemetry,
        gc_runtime.configuration.clone(),
        presented_capacity_control,
        Arc::clone(&namespace),
        Arc::clone(&appliance),
        data_storage.clone(),
    );

    let mut shutdown_signal = ShutdownSignal::new()?;
    let mut ticks = interval(SCHEDULER_RESOLUTION);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticks.tick().await;
    let supervisor_epoch = Instant::now();
    let mut durability = DurabilitySupervisor::new(Duration::ZERO);
    loop {
        tokio::select! {
            () = shutdown_signal.recv() => break,
            _ = ticks.tick() => {
                let action = observe_durability(
                    &appliance,
                    &mut durability,
                    supervisor_epoch.elapsed(),
                );
                if !matches!(action, CheckpointAction::Wait(_)) {
                    if matches!(action, CheckpointAction::PauseAndCommit(_)) {
                        appliance.namespace().pause_mutation_admission_for(fastdup_posix::AdmissionPauseReason::DurabilityLag);
                    }
                    let checkpoint_started = supervisor_epoch.elapsed();
                    if let Err(error) = checkpoint_cycle(
                        Arc::clone(&appliance),
                        gc_runtime.cancellation.clone(),
                        &capacity_source,
                    )
                    .await
                    {
                        appliance.namespace().pause_mutation_admission_for(fastdup_posix::AdmissionPauseReason::ProgressFailure);
                        eprintln!(
                            "CRITICAL: durable progress failed; mutation admission remains closed: {error}"
                        );
                    }
                    record_checkpoint_attempt(&appliance, &mut durability, checkpoint_started);
                }
            }
            () = pause_for_checkpoint_pressure(&appliance, &capacity_source, false) => {
                if let Err(error) = checkpoint_cycle(
                    Arc::clone(&appliance),
                    gc_runtime.cancellation.clone(),
                    &capacity_source,
                )
                .await
                {
                    eprintln!(
                        "CRITICAL: pressure checkpoint failed; mutation admission remains closed: {error}"
                    );
                }
                record_checkpoint_attempt(
                    &appliance,
                    &mut durability,
                    supervisor_epoch.elapsed(),
                );
            }
            accepted = control_listener.accept() => {
                let (stream, _) = accepted?;
                let requests = gc_runtime.requests.clone();
                tokio::spawn(async move {
                    if let Err(error) = handle_online_gc_control(stream, requests).await {
                        eprintln!("online_gc_control_error={error}");
                    }
                });
            }

        }
    }

    namespace.pause_mutation_admission_for(fastdup_posix::AdmissionPauseReason::Shutdown);
    let backend_started = Instant::now();
    let backend_result = share_backend::stop_for_unmount().await;
    eprintln!(
        "shutdown_phase=share_backend_stop elapsed_ms={} outcome={}",
        backend_started.elapsed().as_millis(),
        backend_result.as_str(),
    );
    gc_runtime.request_stop();
    recovery_checkpoint_runtime.request_stop();
    exact_warm_runtime.request_stop();
    scrub_runtime.request_stop();
    management_server.stop().await;
    let scrub_started = Instant::now();
    let scrub_result = scrub_runtime.stop().await;
    eprintln!(
        "shutdown_phase=background_scrub elapsed_ms={} ok={}",
        scrub_started.elapsed().as_millis(),
        scrub_result.is_ok(),
    );
    let warm_started = Instant::now();
    let warm_result = exact_warm_runtime.stop().await;
    eprintln!(
        "shutdown_phase=exact_cache_warmer elapsed_ms={} ok={}",
        warm_started.elapsed().as_millis(),
        warm_result.is_ok(),
    );
    let background_result = stop_background_and_catch_up(
        Arc::clone(&appliance),
        gc_runtime,
        recovery_checkpoint_runtime,
    )
    .await;
    let unmount_started = Instant::now();
    let mut unmount_ok = mount.unmount().await.is_ok();
    for attempt in 1..=2 {
        if unmount_ok {
            break;
        }
        let retry_backend = share_backend::stop_for_unmount().await;
        eprintln!(
            "shutdown_phase=share_backend_retry_unmount attempt={} outcome={}",
            attempt,
            retry_backend.as_str(),
        );
        sleep(Duration::from_secs(1)).await;
        unmount_ok = share_backend::force_unmount(&mount_path).await;
    }
    eprintln!(
        "shutdown_phase=unmount elapsed_ms={} ok={}",
        unmount_started.elapsed().as_millis(),
        unmount_ok,
    );
    let clean_shutdown = scrub_result.is_ok()
        && warm_result.is_ok()
        && background_result.is_ok()
        && unmount_ok
        && !namespace.integrity_failed();
    if clean_shutdown {
        recovery_latch.mark_clean()?;
    }
    emit_verified_read_cache(&appliance);
    data_storage.emit();
    data_storage.emit_backend_state();
    scrub_result?;
    warm_result?;
    background_result?;
    if !unmount_ok {
        return Err(io::Error::other("repository mount could not be released").into());
    }
    Ok(())
}

// Keep the registration alive while another supervisor branch is running.
// Recreating ctrl_c() in select! loses SIGINT delivered between receive waits.
struct ShutdownSignal(tokio::signal::unix::Signal);

impl ShutdownSignal {
    fn new() -> io::Result<Self> {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).map(Self)
    }

    async fn recv(&mut self) {
        self.0.recv().await;
    }
}

fn arm_recovery_latch(
    metadata_root: &std::path::Path,
) -> io::Result<ApplianceRecoveryLatch<FsStorageIo>> {
    let latch = ApplianceRecoveryLatch::arm_filesystem(
        FsStorageIo::open(metadata_root)?.with_metadata_read_telemetry(),
    )?;
    if latch.prior_recovery_required() {
        eprintln!(
            "appliance_recovery_required=true action=verify_generation_before_mutation_admission"
        );
    }
    Ok(latch)
}

async fn stop_background_and_catch_up(
    appliance: Arc<FsAppliance>,
    gc_runtime: OnlineGcRuntimeHandle,
    recovery_checkpoint_runtime: RecoveryCheckpointRuntimeHandle,
) -> Result<(), String> {
    appliance
        .namespace()
        .pause_mutation_admission_for(fastdup_posix::AdmissionPauseReason::Shutdown);
    let gc_started = Instant::now();
    let gc_result = gc_runtime.stop().await;
    eprintln!(
        "shutdown_phase=online_gc elapsed_ms={} ok={}",
        gc_started.elapsed().as_millis(),
        gc_result.is_ok(),
    );
    let catch_up_started = Instant::now();
    let catch_up_result = match catch_up(appliance).await {
        Ok(()) => {
            eprintln!(
                "shutdown_phase=final_catch_up elapsed_ms={} ok=true",
                catch_up_started.elapsed().as_millis(),
            );
            Ok(())
        }
        Err(error) => {
            eprintln!(
                "shutdown_phase=final_catch_up elapsed_ms={} ok=false",
                catch_up_started.elapsed().as_millis(),
            );
            eprintln!("CRITICAL: final checkpoint failed during shutdown: {error}");
            Err(format!("final checkpoint failed during shutdown: {error}"))
        }
    };
    let recovery_result = recovery_checkpoint_runtime.stop().await;
    let errors = [gc_result, catch_up_result, recovery_result]
        .into_iter()
        .filter_map(Result::err)
        .collect::<Vec<_>>();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

fn parse_mount_arguments() -> Result<(PathBuf, PathBuf, PathBuf), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args_os().skip(1).map(PathBuf::from);
    let mount_path = arguments
        .next()
        .ok_or("usage: fastdup-durable-fuse MOUNT_PATH METADATA_ROOT CONTAINER_ROOT")?;
    let metadata_root = arguments
        .next()
        .ok_or("usage: fastdup-durable-fuse MOUNT_PATH METADATA_ROOT CONTAINER_ROOT")?;
    let container_root = arguments
        .next()
        .ok_or("usage: fastdup-durable-fuse MOUNT_PATH METADATA_ROOT CONTAINER_ROOT")?;
    if arguments.next().is_some() {
        return Err("usage: fastdup-durable-fuse MOUNT_PATH METADATA_ROOT CONTAINER_ROOT".into());
    }
    if metadata_root == container_root {
        return Err("metadata and container roots must be distinct".into());
    }
    Ok((mount_path, metadata_root, container_root))
}

// The native transport starts one process per task before allocating its
// buffers. Only inspect the dedicated service cgroup, never unrelated tasks.
// Without a live container or readable counters, use normal host pressure.
fn veeam_transport_demand(effective: u64) -> u64 {
    let group = std::path::Path::new(
        "/sys/fs/cgroup/system.slice/fastdup-veeam.service/payload/system.slice/veeamtransport.service",
    );
    transport_demand(group, effective).unwrap_or(0)
}

fn transport_demand(group: &std::path::Path, effective: u64) -> Option<u64> {
    // A native full measured 840–935 MiB per worker, including swapped
    // pages. One process is the idle daemon. Bound the total forecast and
    // subtract existing charges already reflected in MemAvailable.
    const WORKER_BYTES: u64 = 1 << 30;
    let procs = std::fs::read_to_string(group.join("cgroup.procs")).ok()?;
    let workers = procs.lines().count().saturating_sub(1) as u64;
    if workers == 0 {
        return Some(0);
    }
    let used = std::fs::read_to_string(group.join("memory.current"))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    Some(
        workers
            .saturating_mul(WORKER_BYTES)
            .min(effective / 3)
            .saturating_sub(used),
    )
}

fn validate_memory_budget_policy() -> Result<(), Box<dyn std::error::Error>> {
    const REQUIRE_NO_SWAP: &str = "FASTDUP_REQUIRE_CGROUP_NO_SWAP";
    let required = match std::env::var(REQUIRE_NO_SWAP) {
        Ok(value) if value == "1" => true,
        Ok(value) if value == "0" => false,
        Ok(value) => {
            return Err(format!("{REQUIRE_NO_SWAP} must be 0 or 1, got {value:?}").into());
        }
        Err(std::env::VarError::NotPresent) => false,
        Err(error) => return Err(error.into()),
    };
    let governor = system_memory_budget_governor();
    if required {
        governor.require_no_swap()?;
    } else if governor
        .snapshot()
        .is_ok_and(|snapshot| !snapshot.swap_protection_enforced())
    {
        eprintln!(
            "WARNING: fastdup cgroup can swap; production requires MemorySwapMax=0 and FASTDUP_REQUIRE_CGROUP_NO_SWAP=1"
        );
    }
    Ok(())
}

fn validated_startup_policies() -> Result<StartupPolicies, Box<dyn std::error::Error>> {
    let statfs_override = statfs_override_from_environment()?;
    let online_gc_policy = OnlineGcPolicy::from_environment()?;
    let exact_cache_warm = runtime_exact_warm::ExactCacheWarmRuntimePolicy::from_environment()?;
    let advanced_reduction = advanced_reduction_policy_from_environment()?;
    let pool_isolation = PoolIsolationPolicy::from_environment()?;
    let (small_file_policy_revision, small_file_extensions) = small_file_policy_from_environment()?;
    validate_memory_budget_policy()?;
    Ok(StartupPolicies {
        statfs_override,
        online_gc: online_gc_policy,
        exact_cache_warm,
        advanced_reduction,
        pool_isolation,
        small_file_policy_revision,
        small_file_extensions,
    })
}

fn small_file_policy_from_environment() -> Result<(String, Vec<String>), Box<dyn std::error::Error>>
{
    const REVISION: &str = "FASTDUP_SMALL_FILE_POLICY_REVISION";
    const EXTENSIONS: &str = "FASTDUP_SMALL_FILE_EXTENSIONS";
    let revision = match std::env::var(REVISION) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => "default-v1".to_owned(),
        Err(error) => return Err(error.into()),
    };
    let extensions = match std::env::var(EXTENSIONS) {
        Ok(value) if value.is_empty() => Vec::new(),
        Ok(value) => value.split(',').map(str::to_owned).collect(),
        Err(std::env::VarError::NotPresent) => fastdup_posix::DEFAULT_SMALL_FILE_EXTENSIONS
            .map(str::to_owned)
            .to_vec(),
        Err(error) => return Err(error.into()),
    };
    let canonical = fastdup_posix::validate_small_file_extensions(&extensions)?;
    if revision.is_empty() || revision.len() > fastdup_posix::MAX_SMALL_FILE_POLICY_REVISION_BYTES {
        return Err(format!("{REVISION} is invalid").into());
    }
    Ok((revision, canonical))
}

fn advanced_reduction_policy_from_environment()
-> Result<AdvancedReductionPolicy, Box<dyn std::error::Error>> {
    const NAME: &str = "FASTDUP_ADVANCED_REDUCTION";
    match std::env::var(NAME) {
        Ok(value) if value == "off" => Ok(AdvancedReductionPolicy::Off),
        Ok(value) if value == "dependent-v1" => Ok(AdvancedReductionPolicy::DependentV1),
        Ok(value) => Err(format!("{NAME} must be off or dependent-v1, got {value:?}").into()),
        Err(std::env::VarError::NotPresent) => Ok(AdvancedReductionPolicy::Off),
        Err(error) => Err(error.into()),
    }
}

fn recover_appliance(
    metadata_root: &std::path::Path,
    data_storage: &TelemetryStorageIo,
    small_file_storage: &FsStorageIo,
    advanced_reduction: AdvancedReductionPolicy,
) -> Result<RecoveredAppliance, Box<dyn std::error::Error>> {
    let metadata_storage = FsStorageIo::open(metadata_root)?.with_metadata_read_telemetry();
    let generations = GenerationRepository::new(metadata_storage.clone(), checkpoint_policy_set());
    let containers = ContainerRepository::new(TieredStorageIo::new(
        data_storage.clone(),
        small_file_storage.clone(),
    ));
    let indexes = ExactIndexRunRepository::new(metadata_storage.clone());
    let maintenance_containers = containers.with_maintenance_storage(TieredStorageIo::new(
        FsStorageIo::open(data_storage.inner.root())?,
        small_file_storage.clone(),
    ));
    let recovery_checkpoints =
        RecoveryCheckpointRepository::new(FsStorageIo::open(data_storage.inner.root())?);
    let restored_from_data_tier = if generations.has_committed_generation()? {
        None
    } else {
        let recovered =
            recovery_checkpoints.recover_latest(&generations, &maintenance_containers)?;
        if recovered.is_none() && containers.audit_generation_high_water(None)?.is_some() {
            return Err(
                "Metadata tier is empty but initialized DATA has no complete Recovery Checkpoint"
                    .into(),
            );
        }
        recovered
    };
    if let Some(recovered) = &restored_from_data_tier {
        eprintln!(
            "data_tier_recovery_checkpoint_ok=true generation={} metadata_objects_restored=true",
            recovered.record().generation()
        );
    }
    let online_maintenance = MaintenanceRepository::new(
        generations.clone(),
        maintenance_containers.clone(),
        indexes.clone(),
        checkpoint_exact_index_profile_v1(),
    );
    let gc_recovery_started = Instant::now();
    let online_gc_recovery = online_maintenance.finalize_recovered_online_gc()?;
    eprintln!(
        "recovery_phase=online_gc_finalization state=complete elapsed_ms={} retiring_containers={} containers_removed={} bytes_removed={} locations_finalized={}",
        gc_recovery_started.elapsed().as_millis(),
        online_gc_recovery.retiring_containers(),
        online_gc_recovery.containers_removed(),
        online_gc_recovery.bytes_removed(),
        online_gc_recovery.retiring_locations_finalized()
    );
    let gc_catalog = GcCandidateCatalogRepository::new(
        FsStorageIo::open(metadata_root)?.with_metadata_read_telemetry(),
    );
    let similarities = Some(SimilarityIndexRepository::new(metadata_storage));
    if restored_from_data_tier.is_some() {
        if advanced_reduction == AdvancedReductionPolicy::DependentV1 {
            let similarities = similarities.as_ref().expect("Similarity repository exists");
            let rebuilt = online_maintenance.rebuild_pool_indexes(similarities)?;
            eprintln!(
                "data_tier_recovery_indexes_ok=true exact_generation={} similarity_generation={}",
                rebuilt.exact().activation_generation(),
                rebuilt.similarity_generation(),
            );
        } else {
            let rebuilt = online_maintenance.rebuild_exact_index()?;
            eprintln!(
                "data_tier_recovery_indexes_ok=true exact_generation={}",
                rebuilt.activation_generation(),
            );
        }
    }
    let mut appliance = DurableNamespace::open_with_committed_recovery(
        NamespaceConfig::default(),
        generations.clone(),
        containers.clone(),
        &indexes,
        similarities
            .as_ref()
            .expect("ASSERT: Prefix policy constructs Similarity repository"),
        INODE_RESERVATION_SPAN_V1,
    )?;
    appliance
        .namespace_arc()
        .set_advanced_reduction_default(advanced_reduction == AdvancedReductionPolicy::DependentV1);
    let startup_data_verification = appliance
        .take_startup_data_verification()
        .expect("committed startup supplies its DATA verification work");
    Ok(RecoveredAppliance {
        startup_data_verification,
        appliance,
        online_gc_recovery,
        online_maintenance,
        gc_catalog,
        recovery_generations: generations,
        recovery_containers: maintenance_containers,
        recovery_indexes: indexes,
        recovery_checkpoints,
    })
}

fn start_recovery_checkpoint_runtime(
    generations: GenerationRepository<FsStorageIo>,
    checkpoints: RecoveryCheckpointRepository<FsStorageIo>,
) -> RecoveryCheckpointRuntimeHandle {
    let (shutdown, mut shutdown_rx) = watch::channel(false);
    let worker_generations = generations.clone();
    let worker_checkpoints = checkpoints.clone();
    let worker = tokio::spawn(async move {
        let mut ticks = interval(RECOVERY_CHECKPOINT_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            tokio::select! {
                biased;
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = ticks.tick() => {
                    publish_recovery_checkpoint_background(
                        worker_generations.clone(),
                        worker_checkpoints.clone(),
                    ).await;
                }
            }
        }
        Ok(())
    });
    RecoveryCheckpointRuntimeHandle {
        shutdown,
        worker,
        generations,
        checkpoints,
    }
}

async fn publish_recovery_checkpoint_background(
    generations: GenerationRepository<FsStorageIo>,
    checkpoints: RecoveryCheckpointRepository<FsStorageIo>,
) {
    match publish_recovery_checkpoint_once(generations, checkpoints).await {
        Ok(Some(summary)) => eprintln!(
            "data_tier_recovery_checkpoint_ok=true generation={} base={} metadata_objects={} metadata_bytes={} required_chunks={} file_bytes={} chain_files={} chain_metadata_bytes={}",
            summary.generation(),
            summary.is_base(),
            summary.metadata_object_count(),
            summary.metadata_payload_bytes(),
            summary.required_chunk_count(),
            summary.file_length(),
            summary.chain_file_count(),
            summary.chain_metadata_payload_bytes(),
        ),
        Ok(None) => {}
        Err(error) => eprintln!("data_tier_recovery_checkpoint_error={error}"),
    }
}

async fn publish_recovery_checkpoint_once(
    generations: GenerationRepository<FsStorageIo>,
    checkpoints: RecoveryCheckpointRepository<FsStorageIo>,
) -> Result<Option<fastdup_store::RecoveryCheckpointSummary>, String> {
    tokio::task::spawn_blocking(move || checkpoints.publish_committed(&generations))
        .await
        .map_err(|error| format!("Recovery-Checkpoint worker join failed: {error}"))?
        .map_err(|error| error.to_string())
}

fn emit_online_gc_recovery(report: OnlineGcRecoveryReport) {
    if report.retiring_containers() == 0 {
        return;
    }
    eprintln!(
        "online_gc_recovery_ok=true retiring_containers={} containers_removed={} containers_already_absent={} bytes_removed={} retiring_locations_finalized={} activation_generation={}",
        report.retiring_containers(),
        report.containers_removed(),
        report.containers_already_absent(),
        report.bytes_removed(),
        report.retiring_locations_finalized(),
        report
            .activation_generation()
            .expect("ASSERT: nonempty recovery publishes one Exact activation"),
    );
}

fn bind_online_gc_control(
    metadata_root: &std::path::Path,
) -> io::Result<(UnixListener, OnlineGcSocketGuard)> {
    let path = online_gc_control_path(metadata_root);
    let listener = bind_online_gc_control_socket(metadata_root)?;
    let guard = OnlineGcSocketGuard { path: path.clone() };
    listener.set_nonblocking(true)?;
    let listener = UnixListener::from_std(listener)?;
    Ok((listener, guard))
}

fn online_gc_enabled() -> bool {
    std::env::var("FASTDUP_ONLINE_GC_ENABLED").map_or(true, |value| value != "0")
}

async fn handle_online_gc_control(
    mut stream: UnixStream,
    requests: mpsc::Sender<OnlineGcControlRequest>,
) -> Result<(), String> {
    let mut request = Vec::new();
    timeout(
        Duration::from_secs(5),
        (&mut stream).take(65).read_to_end(&mut request),
    )
    .await
    .map_err(|_| "control request timed out".to_owned())?
    .map_err(|error| format!("control request read failed: {error}"))?;
    if request.is_empty() {
        return Ok(());
    }
    if request.as_slice() != ONLINE_GC_CONTROL_REQUEST {
        stream
            .write_all(b"online_gc_ok=false error=invalid_request\n")
            .await
            .map_err(|error| format!("control rejection write failed: {error}"))?;
        return Ok(());
    }
    let (response_tx, response_rx) = oneshot::channel();
    if let Err(error) = requests.try_send(OnlineGcControlRequest {
        response: response_tx,
    }) {
        let status = match error {
            mpsc::error::TrySendError::Full(_) => "busy",
            mpsc::error::TrySendError::Closed(_) => "unavailable",
        };
        stream
            .write_all(format!("online_gc_ok=false error={status}\n").as_bytes())
            .await
            .map_err(|error| format!("control busy response failed: {error}"))?;
        return Ok(());
    }
    let response = response_rx
        .await
        .map_err(|_| "Online-GC runtime dropped its response".to_owned())?;
    stream
        .write_all(response.as_bytes())
        .await
        .map_err(|error| format!("control response write failed: {error}"))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn start_online_gc_runtime(
    namespace: Arc<Namespace>,
    maintenance: FsOnlineMaintenance,
    catalog: FsGcCatalog,
    frontend_storage: TelemetryStorageIo,
    container_root: PathBuf,
    policy: OnlineGcPolicy,
    enabled: bool,
    scrub_gate: runtime_scrub::ScrubGate,
) -> OnlineGcRuntimeHandle {
    let (requests, control) = mpsc::channel(1);
    let (configuration, configuration_rx) =
        watch::channel(OnlineGcRuntimeConfiguration { enabled, policy });
    let (shutdown, shutdown_rx) = watch::channel(false);
    let cancellation = MaintenanceCancellation::new();
    let worker = tokio::spawn(run_online_gc_runtime(
        namespace,
        maintenance,
        catalog,
        frontend_storage,
        container_root,
        policy,
        enabled,
        control,
        configuration_rx,
        shutdown_rx,
        cancellation.clone(),
        scrub_gate,
    ));
    OnlineGcRuntimeHandle {
        requests,
        configuration,
        shutdown,
        cancellation,
        worker,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_online_gc_runtime(
    namespace: Arc<Namespace>,
    maintenance: FsOnlineMaintenance,
    catalog: FsGcCatalog,
    frontend_storage: TelemetryStorageIo,
    container_root: PathBuf,
    policy: OnlineGcPolicy,
    mut enabled: bool,
    mut control: mpsc::Receiver<OnlineGcControlRequest>,
    mut configuration: watch::Receiver<OnlineGcRuntimeConfiguration>,
    mut shutdown: watch::Receiver<bool>,
    cancellation: MaintenanceCancellation,
    scrub_gate: runtime_scrub::ScrubGate,
) -> Result<(), String> {
    let now = Instant::now();
    let mut scheduler = OnlineGcScheduler::with_policy(
        now,
        frontend_storage.inner.status().submitted_operations(),
        policy,
    );
    let mut ticks = interval(ONLINE_GC_SCHEDULER_RESOLUTION);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticks.tick().await;
    loop {
        tokio::select! {
            changed = configuration.changed() => {
                changed.map_err(|_| "Online-GC configuration channel closed".to_owned())?;
                let replacement = *configuration.borrow_and_update();
                enabled = replacement.enabled;
                scheduler = OnlineGcScheduler::with_policy(
                    Instant::now(),
                    frontend_storage.inner.status().submitted_operations(),
                    replacement.policy,
                );
            }
            changed = shutdown.changed() => {
                changed.map_err(|_| "Online-GC shutdown channel closed".to_owned())?;
                if *shutdown.borrow() {
                    return Ok(());
                }
            }
            request = control.recv() => {
                let Some(request) = request else {
                    return Ok(());
                };
                if !scrub_gate.permits_gc() {
                    let _ = request
                        .response
                        .send("online_gc_ok=false error=scrub_gate_pending\n".to_owned());
                    continue;
                }
                scheduler.record_immediate_start(Instant::now());
                let relocation_workers = scheduler.relocation_workers(OnlineGcRunMode::Urgent);
                let response = run_online_gc_quantum(
                    maintenance.clone(),
                    catalog.clone(),
                    data_pool_usage(&container_root).map_err(|error| error.to_string()),
                    OnlineGcRunMode::Urgent,
                    GcPhaseRequest::both(),
                    true,
                    relocation_workers,
                    "control",
                    &mut scheduler,
                    cancellation.clone(),
                ).await;
                let Some(response) = response else {
                    return Ok(());
                };
                let _ = request.response.send(response);
            }
            _ = ticks.tick() => {
                if !enabled
                    || !scrub_gate.permits_gc()
                    || !namespace.mutation_admission_open()
                    || cancellation.check().is_err()
                {
                    continue;
                }
                let usage = match data_pool_usage(&container_root) {
                    Ok(usage) => usage,
                    Err(error) => {
                        eprintln!("online_gc_scheduler_error={error}");
                        continue;
                    }
                };
                let operations = frontend_storage.inner.status().submitted_operations();
                let deletes = namespace.frontend_delete_count();
                if let Some(quantum) =
                    scheduler.poll(Instant::now(), operations, deletes, usage)
                {
                    let relocation_workers = scheduler.relocation_workers(quantum.mode);
                    let status = run_online_gc_quantum(
                        maintenance.clone(),
                        catalog.clone(),
                        Ok(usage),
                        quantum.mode,
                        quantum.phases,
                        false,
                        relocation_workers,
                        "scheduler",
                        &mut scheduler,
                        cancellation.clone(),
                    ).await;
                    let Some(status) = status else {
                        return Ok(());
                    };
                    eprint!("{status}");
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_online_gc_quantum(
    maintenance: FsOnlineMaintenance,
    catalog: FsGcCatalog,
    usage: Result<DataPoolUsage, String>,
    mode: OnlineGcRunMode,
    phases: GcPhaseRequest,
    forced: bool,
    relocation_workers: std::num::NonZeroUsize,
    source: &'static str,
    scheduler: &mut OnlineGcScheduler,
    cancellation: MaintenanceCancellation,
) -> Option<String> {
    runtime_telemetry::gc_started();
    let worker_cancellation = cancellation.clone();
    let result = match usage {
        Ok(usage) => match tokio::task::spawn_blocking(move || {
            maintenance.run_adaptive_online_gc_cycle_cancellable_with_phases(
                &catalog,
                usage,
                mode,
                phases,
                relocation_workers,
                &worker_cancellation,
            )
        })
        .await
        {
            Ok(Ok(report)) => Ok(report),
            Ok(Err(error)) if error.is_cancelled() => {
                runtime_telemetry::gc_cancelled();
                if cancellation.is_shutdown() {
                    return None;
                }
                if phases.metadata {
                    scheduler.record_metadata_run(Instant::now(), 0, forced);
                }
                if phases.data {
                    scheduler.record_data_run(Instant::now(), 0, forced);
                }
                return Some(format!(
                    "online_gc_ok=false source={source} mode={mode:?} relocation_workers={relocation_workers} error=contention_cancelled\n"
                ));
            }
            Ok(Err(error)) => Err(format!("{error}")),
            Err(error) => Err(format!("worker_join_failed:{error}")),
        },
        Err(error) => Err(error),
    };
    runtime_telemetry::gc_finished(&result);
    let now = Instant::now();
    if let Ok(report) = &result {
        if phases.metadata {
            scheduler.record_metadata_run(now, metadata_saved_basis_points(report), forced);
        }
        if phases.data {
            scheduler.record_data_run(now, report.metrics().unlinked_bytes(), forced);
        }
    }
    Some(match result {
        Ok(report) => online_gc_status_line(
            source,
            mode,
            relocation_workers,
            &report,
            scheduler.status(),
        ),
        Err(error) => format!(
            "online_gc_ok=false source={source} mode={mode:?} relocation_workers={} error={}\n",
            relocation_workers,
            error.replace(['\n', '\r'], " ")
        ),
    })
}

#[allow(clippy::too_many_lines)]
/// Metadata savings basis points of the bytes the run inspected: removed
/// object bytes over the sum of inspected reachable and candidate bytes.
fn metadata_saved_basis_points(report: &OnlineGcCycleReport) -> u64 {
    let metadata = report.metadata_gc();
    let removed = metadata.bytes_removed();
    let touched = removed.saturating_add(metadata.metrics().object_graph_read_bytes());
    if touched == 0 {
        return 0;
    }
    removed.saturating_mul(10_000) / touched
}

#[allow(clippy::too_many_lines)]
fn online_gc_status_line(
    source: &str,
    mode: OnlineGcRunMode,
    relocation_workers: std::num::NonZeroUsize,
    report: &OnlineGcCycleReport,
    scheduler: OnlineGcSchedulerStatus,
) -> String {
    let catalog_generation = report.catalog().map_or_else(
        || "none".to_owned(),
        |descriptor| descriptor.generation().to_string(),
    );
    let metadata = report.metadata_gc();
    let metrics = report.metrics();
    let metadata_status = format!(" {}", metadata_gc_status_fields(metadata, "metadata_"));
    let work_status = format!(
        concat!(
            " total_wall_us={} recovery_wall_us={} candidate_catalog_wall_us={} ",
            "metadata_gc_wall_us={} candidate_proof_wall_us={} relocation_wall_us={} ",
            "retiring_activation_wall_us={} pin_drain_wall_us={} victim_verify_wall_us={} ",
            "unlink_wall_us={} data_sync_wall_us={} removed_activation_wall_us={} ",
            "post_catalog_wall_us={} ",
            "catalog_examined_bytes={} catalog_write_bytes={} catalog_files_retired={} ",
            "exact_retirement_wall_us={} exact_runs_retired={} exact_run_sets_retired={} ",
            "candidate_proof_read_bytes={} ",
            "relocation_read_bytes={} relocation_write_bytes={} unlinked_bytes={} ",
            "shortlisted_candidates={} proved_victims={} aborted_candidates={} ",
            "candidate_queue_retained={} candidate_queue_scanned_rows={} catalog_pending_updates={} ",
            "reverse_dependency_edges={} reverse_dependency_required_chunks={} ",
            "scheduler_polls={} scheduler_deferred_polls={} scheduler_frontend_activity_changes={} ",
            "scheduler_background_admissions={} scheduler_idle_admissions={} ",
            "scheduler_urgent_admissions={} scheduler_scheduled_admissions={} ",
            "scheduler_immediate_requests={} relocation_workers={} ",
            "scheduler_metadata_wait_seconds={} scheduler_data_wait_seconds={} ",
            "scheduler_metadata_saved_basis_points={} scheduler_data_saved_basis_points={} ",
            "scheduler_data_delete_resets={}"
        ),
        metrics.total_wall().as_micros(),
        metrics.recovery_wall().as_micros(),
        metrics.candidate_catalog_wall().as_micros(),
        metrics.metadata_gc_wall().as_micros(),
        metrics.candidate_proof_wall().as_micros(),
        metrics.relocation_wall().as_micros(),
        metrics.retiring_activation_wall().as_micros(),
        metrics.pin_drain_wall().as_micros(),
        metrics.victim_verify_wall().as_micros(),
        metrics.unlink_wall().as_micros(),
        metrics.data_sync_wall().as_micros(),
        metrics.removed_activation_wall().as_micros(),
        metrics.post_collection_catalog_wall().as_micros(),
        metrics.catalog_examined_bytes(),
        metrics.catalog_write_bytes(),
        metrics.catalog_files_retired(),
        metrics.exact_retirement_wall().as_micros(),
        metrics.exact_runs_retired(),
        metrics.exact_run_sets_retired(),
        metrics.candidate_proof_read_bytes(),
        metrics.relocation_read_bytes(),
        metrics.relocation_write_bytes(),
        metrics.unlinked_bytes(),
        metrics.shortlisted_candidates(),
        metrics.proved_victims(),
        metrics.aborted_candidates(),
        metrics.candidate_queue_retained(),
        metrics.candidate_queue_scanned_rows(),
        metrics.catalog_pending_updates(),
        metrics.reverse_dependency_edges(),
        metrics.reverse_dependency_required_chunks(),
        scheduler.polls(),
        scheduler.deferred_polls(),
        scheduler.frontend_activity_changes(),
        scheduler.background_admissions(),
        scheduler.idle_admissions(),
        scheduler.urgent_admissions(),
        scheduler.scheduled_admissions(),
        scheduler.immediate_requests(),
        relocation_workers,
        scheduler.metadata_wait_seconds(),
        scheduler.data_wait_seconds(),
        scheduler.metadata_saved_basis_points(),
        scheduler.data_saved_basis_points(),
        scheduler.data_delete_resets(),
    );
    match report.outcome() {
        OnlineGcCycleOutcome::MetadataOnly => format!(
            "online_gc_ok=true source={source} mode={mode:?} outcome=metadata_only phases=metadata catalog_generation={catalog_generation}{work_status}{metadata_status}\n"
        ),
        OnlineGcCycleOutcome::DataOnly => format!(
            "online_gc_ok=true source={source} mode={mode:?} outcome=data_only catalog_generation={catalog_generation}{work_status}{metadata_status}\n"
        ),
        OnlineGcCycleOutcome::NoCandidates => format!(
            "online_gc_ok=true source={source} mode={mode:?} outcome=no_candidates catalog_generation={catalog_generation}{work_status}{metadata_status}\n"
        ),
        OnlineGcCycleOutcome::NoProfitableCandidates => format!(
            "online_gc_ok=true source={source} mode={mode:?} outcome=no_profitable_candidates catalog_generation={catalog_generation}{work_status}{metadata_status}\n"
        ),
        OnlineGcCycleOutcome::CatalogRebuilt => format!(
            "online_gc_ok=true source={source} mode={mode:?} outcome=catalog_rebuilt catalog_generation={catalog_generation}{work_status}{metadata_status}\n"
        ),
        OnlineGcCycleOutcome::Collected(gc) => format!(
            "online_gc_ok=true source={source} mode={mode:?} outcome=collected catalog_generation={catalog_generation} containers_removed={} bytes_removed={} replacement_containers={} replacement_bytes={} chunks_relocated={} bytes_reclaimed={}{work_status}{metadata_status}\n",
            gc.containers_removed(),
            gc.bytes_removed(),
            gc.replacement_containers(),
            gc.replacement_bytes(),
            gc.chunks_relocated(),
            gc.bytes_reclaimed(),
        ),
    }
}

fn data_pool_usage(path: &std::path::Path) -> io::Result<DataPoolUsage> {
    let statistics = rustix::fs::statvfs(path)?;
    let fragment_bytes = statistics.f_frsize.max(1);
    let capacity = statistics
        .f_blocks
        .checked_mul(fragment_bytes)
        .ok_or_else(|| io::Error::other("data-pool capacity overflows u64"))?;
    let available = statistics
        .f_bavail
        .checked_mul(fragment_bytes)
        .ok_or_else(|| io::Error::other("data-pool availability overflows u64"))?;
    let used = capacity
        .checked_sub(available)
        .ok_or_else(|| io::Error::other("data-pool availability exceeds capacity"))?;
    DataPoolUsage::new(used, capacity)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

#[allow(clippy::too_many_arguments)]
fn emit_mount_state(
    appliance: &FsAppliance,
    mount_path: &std::path::Path,
    metadata_root: &std::path::Path,
    container_root: &std::path::Path,
    data_storage: &TelemetryStorageIo,
    io_telemetry_enabled: bool,
    statfs_override: Option<StatFsOverride>,
    advanced_reduction: AdvancedReductionPolicy,
) {
    let reduction = appliance.write_through_status().advanced_reduction();
    eprintln!(
        "fastdup durable checkpoint mount at {}; metadata+exact-index={}, containers={}, exact-index-runs={}, checkpoint-workers={}, dirty-checkpoint-bytes={}, exact-index-degraded={}",
        mount_path.display(),
        metadata_root.display(),
        container_root.display(),
        appliance.exact_index_run_count(),
        appliance.checkpoint_worker_limit(),
        CHECKPOINT_DIRTY_PAYLOAD_BYTES_V1,
        appliance.exact_index_degraded(),
    );
    eprintln!(
        "advanced_reduction_configured={advanced_reduction:?} active={}",
        reduction.enabled(),
    );
    emit_io_telemetry_state(io_telemetry_enabled);
    emit_statfs_state(statfs_override);
    data_storage.emit_backend_state();
    emit_verified_read_cache(appliance);
}

fn configured_filesystem(appliance: &FsAppliance, source: TieredStatFsSource) -> FuseFilesystem {
    appliance
        .namespace()
        .install_commit_capacity_admission(source.commit_capacity_governor());
    FuseFilesystem::new(appliance.namespace_arc()).with_statfs_source(Arc::new(source))
}

fn statfs_override_from_environment() -> Result<Option<StatFsOverride>, Box<dyn std::error::Error>>
{
    const CAPACITY: &str = "FASTDUP_STATFS_FAKE_CAPACITY_BYTES";
    const AVAILABLE: &str = "FASTDUP_STATFS_FAKE_AVAILABLE_BYTES";
    let capacity = std::env::var_os(CAPACITY);
    let available = std::env::var_os(AVAILABLE);
    statfs_override_from_values(capacity.as_deref(), available.as_deref())
}

fn statfs_override_from_values(
    capacity: Option<&std::ffi::OsStr>,
    available: Option<&std::ffi::OsStr>,
) -> Result<Option<StatFsOverride>, Box<dyn std::error::Error>> {
    const CAPACITY: &str = "FASTDUP_STATFS_FAKE_CAPACITY_BYTES";
    const AVAILABLE: &str = "FASTDUP_STATFS_FAKE_AVAILABLE_BYTES";
    match (capacity, available) {
        (None, None) => Ok(None),
        (Some(capacity), Some(available)) => {
            let capacity = parse_environment_bytes(CAPACITY, capacity)?;
            let available = parse_environment_bytes(AVAILABLE, available)?;
            Ok(Some(StatFsOverride::new(capacity, available)?))
        }
        _ => Err(format!("{CAPACITY} and {AVAILABLE} must be set together").into()),
    }
}

fn parse_environment_bytes(
    name: &str,
    value: &std::ffi::OsStr,
) -> Result<u64, Box<dyn std::error::Error>> {
    let value = value
        .to_str()
        .ok_or_else(|| format!("{name} must contain decimal ASCII bytes"))?;
    value
        .parse::<u64>()
        .map_err(|error| format!("invalid {name}={value:?}: {error}").into())
}

fn emit_statfs_state(capacity_override: Option<StatFsOverride>) {
    if let Some(capacity_override) = capacity_override {
        eprintln!(
            "statfs_capacity mode=fake capacity_bytes={} available_bytes={}",
            capacity_override.capacity_bytes(),
            capacity_override.available_bytes(),
        );
    } else {
        eprintln!(
            "statfs_capacity mode=physical reserve_basis_points={STATFS_RESERVE_BASIS_POINTS}"
        );
    }
}

fn emit_small_file_tier(isolation: &SmallFileTierIsolation) {
    eprintln!(
        "small_file_tier enabled=true enforced={} project_id={} hard_limit_bytes={} root={} quota_env={} project_env={}",
        isolation.enforced(),
        isolation.project_id(),
        isolation.hard_limit_bytes(),
        isolation.root().display(),
        SMALL_FILE_QUOTA_BYTES_ENV,
        SMALL_FILE_PROJECT_ID_ENV,
    );
}

fn emit_io_telemetry_state(enabled: bool) {
    if enabled {
        eprintln!("data-tier StorageIo telemetry is enabled for this mount");
    }
}

fn emit_write_through_cpu_state(appliance: &FsAppliance) {
    let status = appliance.write_through_status();
    eprintln!(
        "write_through_cpu hash_batches={} maximum_hash_workers={}",
        status.hash_batches(),
        status.maximum_hash_workers(),
    );
    eprintln!(
        concat!(
            "write_through_ingest_ring batches={} fragments={} maximum_batch_bytes={} ",
            "minimum_batch_target_bytes={} maximum_batch_target_bytes={} ",
            "maximum_slots={} full_wait_ns={} ",
            "pending_region_bytes={} pending_residue_bytes={} pending_gate_bytes={}"
        ),
        status.ingest_batches(),
        status.ingest_fragments(),
        status.maximum_ingest_batch_bytes(),
        status.minimum_ingest_batch_target_bytes(),
        status.maximum_ingest_batch_target_bytes(),
        status.maximum_ingest_ring_slots(),
        status.ingest_ring_wait_ns(),
        status.pending_region_bytes(),
        status.pending_residue_bytes(),
        fastdup_appliance::INGEST_PENDING_GATE_BYTES_V1,
    );
    emit_cpu_phase_state("write_through_hash_cpu", status.hash_cpu());
    emit_cpu_phase_state("write_through_encode_cpu", status.encode_cpu());
    emit_cpu_phase_state("write_through_planning", status.planning_cpu());
    eprintln!(
        "write_through_materialization wall_ns={}",
        status.materialization_wall_ns()
    );
    let reduction = status.advanced_reduction();
    eprintln!(
        "advanced_reduction_timing fingerprint_ns={} candidate_lookup_ns={} base_read_ns={} codec_trial_ns={}",
        reduction.fingerprint_ns(),
        reduction.candidate_lookup_ns(),
        reduction.base_read_ns(),
        reduction.codec_trial_ns()
    );
    let online = reduction.online();
    eprintln!(
        "online_similarity families={} batches={} compactions={} skipped_entries={} errors={}",
        online.active_families,
        online.published_batches,
        online.compactions,
        online.skipped_entries,
        online.errors
    );
    eprintln!(
        concat!(
            "advanced_reduction enabled={} queries={} candidates={} base_reads={} ",
            "base_read_bytes={} sparse_xor_trials={} dense_xor_skips={} prefix_trials={} ",
            "accepted_sparse_xor={} accepted_prefixes={} ",
            "independent_fallbacks={} no_candidate_fallbacks={} ",
            "saved_payload_bytes={} errors={}"
        ),
        reduction.enabled(),
        reduction.queries(),
        reduction.candidates(),
        reduction.base_reads(),
        reduction.base_read_bytes(),
        reduction.sparse_xor_trials(),
        reduction.dense_xor_skips(),
        reduction.prefix_trials(),
        reduction.accepted_sparse_xor(),
        reduction.accepted_prefixes(),
        reduction.independent_fallbacks(),
        reduction.no_candidate_fallbacks(),
        reduction.saved_payload_bytes(),
        reduction.errors(),
    );
}

fn emit_cpu_phase_state(label: &str, status: fastdup_appliance::CpuPhaseStatus) {
    eprintln!(
        concat!(
            "{} phases={} active={} maximum_active={} runnable_wall_ns={} ",
            "permit_blocked_phases={} permit_wait_ns={} maximum_permit_wait_ns={} ",
            "requested_workers={} granted_workers={} partial_grants={}"
        ),
        label,
        status.phases(),
        status.active(),
        status.maximum_active(),
        status.runnable_wall_ns(),
        status.permit_blocked_phases(),
        status.permit_wait_ns(),
        status.maximum_permit_wait_ns(),
        status.requested_workers(),
        status.granted_workers(),
        status.partial_grants(),
    );
}

async fn pause_for_checkpoint_pressure(
    appliance: &FsAppliance,
    capacity_source: &TieredStatFsSource,
    running: bool,
) {
    let capacity = capacity_source.commit_capacity_governor();
    let (bytes, source) = tokio::select! {
        dirty = appliance.namespace().wait_for_checkpointable_dirty_payload(CHECKPOINT_DIRTY_PAYLOAD_BYTES_V1) =>
            (dirty, "active dirty"),
        reserved = capacity.wait_for_metadata_pressure() =>
            (reserved, "reserved metadata"),
    };
    appliance
        .namespace()
        .pause_mutation_admission_for(fastdup_posix::AdmissionPauseReason::DirtyPressure);
    let staged = appliance.write_through_status();
    let context = if running {
        " while a checkpoint was running"
    } else {
        ""
    };
    eprintln!(
        "checkpoint pressure reached {bytes} {source} bytes{context}; mutation admission is closed; active_lanes={} buffered_bytes={} sealed={} degraded={}",
        staged.active_lanes(),
        staged.buffered_bytes(),
        staged.sealed_uncommitted_containers(),
        staged.degraded(),
    );
}

fn observe_durability(
    appliance: &FsAppliance,
    supervisor: &mut DurabilitySupervisor,
    now: Duration,
) -> CheckpointAction {
    let staged = appliance.write_through_status();
    supervisor.observe(
        now,
        DurabilityObservation {
            has_checkpointable_dirty_payload: appliance
                .namespace()
                .checkpointable_dirty_payload_bytes()
                != 0,
            oldest_sealed_container_age: staged.oldest_sealed_age(),
            sealed_uncommitted_containers: staged.sealed_uncommitted_containers(),
        },
    )
}

fn record_checkpoint_attempt(
    appliance: &FsAppliance,
    supervisor: &mut DurabilitySupervisor,
    started: Duration,
) {
    supervisor.record_checkpoint_attempt(
        started,
        appliance.namespace().checkpointable_dirty_payload_bytes() != 0,
    );
}

struct CheckpointContentionGuard(MaintenanceCancellation);

async fn prioritize_checkpoint<T>(
    worker: impl std::future::Future<Output = T>,
    cancellation: &MaintenanceCancellation,
    grace: Duration,
) -> T {
    tokio::pin!(worker);
    tokio::select! {
        result = &mut worker => return result,
        () = sleep(grace) => cancellation.cancel_contention(),
    }
    worker.await
}

impl Drop for CheckpointContentionGuard {
    fn drop(&mut self) {
        self.0.clear_contention();
    }
}

fn force_transient_checkpoint_staging_gate(appliance: &FsAppliance) -> bool {
    let reason = appliance.namespace().admission_status().reason;
    let forced = appliance.force_checkpoint_staging_gate_for_transient_pause();
    if forced {
        eprintln!(
            "write_through_staging_gate_forced=true reason={} forced_staging_batches={}",
            reason.map_or("none", |reason| reason.name()),
            appliance.forced_staging_batches()
        );
    }
    forced
}

fn emit_commit_capacity(source: &TieredStatFsSource) {
    let status = source.commit_capacity_governor().status();
    eprintln!(
        concat!(
            "commit_capacity metadata_limit_bytes={} data_limit_bytes={} ",
            "small_file_limit_bytes={} reserved_metadata_bytes={} reserved_data_bytes={} ",
            "reserved_small_file_bytes={} active_metadata_bytes={} active_data_bytes={} ",
            "active_small_file_bytes={} frozen_generations={}"
        ),
        status.metadata_limit_bytes(),
        status.data_limit_bytes(),
        status.small_file_limit_bytes(),
        status.reserved_metadata_bytes(),
        status.reserved_data_bytes(),
        status.reserved_small_file_bytes(),
        status.active_metadata_bytes(),
        status.active_data_bytes(),
        status.active_small_file_bytes(),
        status.frozen_generations(),
    );
}

async fn checkpoint_cycle(
    appliance: Arc<FsAppliance>,
    gc_cancellation: MaintenanceCancellation,
    capacity_source: &TieredStatFsSource,
) -> Result<(), String> {
    let already_paused = !appliance.namespace().mutation_admission_open();
    if already_paused {
        gc_cancellation.cancel_contention();
        force_transient_checkpoint_staging_gate(&appliance);
    }
    let _contention_guard = CheckpointContentionGuard(gc_cancellation.clone());
    let worker_appliance = Arc::clone(&appliance);
    let worker = tokio::task::spawn_blocking(move || worker_appliance.checkpoint_profiled());
    // Yield maintenance before the durability watchdog has to close frontend
    // admission. Keep the original five-second deadline and error handling.
    let worker = prioritize_checkpoint(
        await_worker(worker),
        &gc_cancellation,
        CHECKPOINT_MAINTENANCE_GRACE,
    );
    tokio::pin!(worker);
    let result = if already_paused {
        worker.await?
    } else {
        tokio::select! {
            result = &mut worker => result?,
            () = sleep(CHECKPOINT_WARNING) => {
                gc_cancellation.cancel_contention();
                if DurabilitySupervisor::checkpoint_progress(CHECKPOINT_WARNING)
                    == CheckpointProgressAction::CloseAdmission
                {
                    appliance.namespace().pause_mutation_admission_for(fastdup_posix::AdmissionPauseReason::CheckpointTimeout);
                    eprintln!(
                        "CRITICAL: checkpoint exceeded five seconds; mutation admission is closed; online GC contention is cancelled"
                    );
                    force_transient_checkpoint_staging_gate(&appliance);
                }
                worker.await?
            }
            () = pause_for_checkpoint_pressure(&appliance, capacity_source, true) => {
                force_transient_checkpoint_staging_gate(&appliance);
                worker.await?
            }
        }
    };
    if let Some(profiled) = result {
        emit_checkpoint_metrics(&profiled);
    }
    emit_verified_read_cache(&appliance);
    emit_commit_capacity(capacity_source);
    if !appliance.namespace().mutation_admission_open() {
        catch_up(Arc::clone(&appliance)).await?;
        appliance.namespace().resume_mutation_admission();
        eprintln!("durable progress caught up; mutation admission reopened");
    }
    Ok(())
}

/// Drains the remaining durable backlog while mutation admission stays closed.
///
/// Every committed generation clears the staging escape hatch, so the policy has
/// to be re-applied before each attempt. Otherwise a catch-up checkpoint freezes
/// its commit cut and then waits in the Ingest Queue for a batch that is itself
/// blocked on the closed pending-region gate, which only that same cut releases.
async fn catch_up(appliance: Arc<FsAppliance>) -> Result<(), String> {
    loop {
        force_transient_checkpoint_staging_gate(&appliance);
        let worker_appliance = Arc::clone(&appliance);
        let worker = tokio::task::spawn_blocking(move || worker_appliance.checkpoint_profiled());
        match await_worker(worker).await? {
            Some(profiled) => {
                emit_checkpoint_metrics(&profiled);
                emit_verified_read_cache(&appliance);
            }
            None => return Ok(()),
        }
    }
}

#[allow(clippy::too_many_lines, reason = "read cache status projection")]
fn emit_verified_read_cache(appliance: &FsAppliance) {
    emit_write_through_cpu_state(appliance);
    emit_memory_budget_governor();
    let membership = appliance.exact_run_membership_status();
    eprintln!(
        concat!(
            "exact_run_membership leased_runs={} positional_runs={} leased_page_bounds_bytes={} ",
            "filters={} allocated_bytes={} ",
            "huge_page_advised_filters={} huge_page_advised_bytes={} probes={} ",
            "constructed_filters={} missing_filters={} missing_page_bounds={} ",
            "definitely_absent={} requires_exact_lookup={} ",
            "page_physical_reads={} page_distinct={} page_rereads={} ",
            "page_demand_reads={} page_scan_reads={} page_independent_reads={} ",
            "page_distinct_compaction_born={} page_bounds_miss_reads={} page_bounds_writer_fallbacks={} active_page_count={}"
        ),
        membership.leased_run_count(),
        membership.positional_run_count(),
        membership.leased_page_bounds_bytes(),
        membership.filter_count(),
        membership.allocated_bytes(),
        membership.huge_page_advised_filter_count(),
        membership.huge_page_advised_bytes(),
        membership.probes(),
        membership.constructed_filter_count(),
        membership.missing_filter_count(),
        membership.missing_page_bounds_count(),
        membership.definitely_absent(),
        membership.requires_exact_lookup(),
        membership.page_physical_reads(),
        membership.page_distinct(),
        membership.page_rereads(),
        membership.page_demand_reads(),
        membership.page_scan_reads(),
        membership.page_independent_reads(),
        membership.page_distinct_compaction_born(),
        membership.page_bounds_miss_reads(),
        membership.page_bounds_writer_fallbacks(),
        membership.active_page_count(),
    );
    let exact = appliance.exact_index_page_cache_status();
    eprintln!(
        concat!(
            "exact_index_page_cache hits={} misses={} hit_rate_basis_points={} ",
            "resident_pages={} target_pages={} capacity_pages={} evictions={} ",
            "pressure_evictions={} admission_evictions={} removals={} ",
            "pressure_rejections={} protected_limit_bytes={} protected_resident_bytes={} ",
            "reserve_bytes={} effective_limit_bytes={} available_bytes={} swap_used_bytes={}"
        ),
        exact.hits(),
        exact.misses(),
        exact.hit_rate_basis_points(),
        exact.resident_pages(),
        exact.target_pages(),
        exact.capacity_pages(),
        exact.evictions(),
        exact.pressure_evictions(),
        exact.admission_evictions(),
        exact.removals(),
        exact.pressure_rejections(),
        exact.protected_limit_bytes(),
        exact.protected_resident_bytes(),
        exact.reserve_bytes(),
        exact.effective_limit_bytes(),
        exact.available_bytes(),
        exact.swap_used_bytes(),
    );
    emit_similarity_index_page_cache(appliance);
    emit_cache_budget();
    emit_allocator_memory();
    let descriptors = appliance.container_descriptor_cache_status();
    eprintln!(
        concat!(
            "container_descriptor_cache hits={} misses={} hit_rate_basis_points={} ",
            "admissions={} evictions={} pressure_rejections={} allocation_rejections={} ",
            "capacity={} target_entries={} entries={} resident_bytes={} metadata_bytes={} ",
            "hard_coverage_bytes={} target_coverage_bytes={} effective_limit_bytes={} ",
            "available_bytes={} swap_used_bytes={}"
        ),
        descriptors.hits(),
        descriptors.misses(),
        descriptors.hit_rate_basis_points(),
        descriptors.admissions(),
        descriptors.evictions(),
        descriptors.pressure_rejections(),
        descriptors.allocation_rejections(),
        descriptors.capacity(),
        descriptors.target_entries(),
        descriptors.entry_count(),
        descriptors.resident_bytes(),
        descriptors.metadata_bytes(),
        descriptors.hard_coverage_bytes(),
        descriptors.target_coverage_bytes(),
        descriptors.effective_limit_bytes(),
        descriptors.available_bytes(),
        descriptors.swap_used_bytes(),
    );
    emit_dependency_proof_caches(appliance);
    let cache = appliance.verified_read_cache_status();
    eprintln!(
        concat!(
            "verified_read_cache hits={} misses={} admissions={} evictions={} ",
            "pressure_evictions={} admission_evictions={} removals={} ",
            "pressure_rejections={} oversized_rejections={} entries={} resident_bytes={} ",
            "target_bytes={} verified_share_limit_bytes={} metadata_bytes={} ",
            "hard_limit_bytes={} reserve_bytes={} ",
            "effective_limit_bytes={} available_bytes={} swap_used_bytes={}"
        ),
        cache.hits(),
        cache.misses(),
        cache.admissions(),
        cache.evictions(),
        cache.pressure_evictions(),
        cache.admission_evictions(),
        cache.removals(),
        cache.pressure_rejections(),
        cache.oversized_rejections(),
        cache.entry_count(),
        cache.resident_bytes(),
        cache.target_bytes(),
        cache.verified_share_limit_bytes(),
        cache.metadata_bytes(),
        cache.hard_limit_bytes(),
        cache.reserve_bytes(),
        cache.effective_limit_bytes(),
        cache.available_bytes(),
        cache.swap_used_bytes(),
    );
}

fn emit_similarity_index_page_cache(appliance: &FsAppliance) {
    let similarity = appliance.similarity_index_page_cache_status();
    eprintln!(
        concat!(
            "similarity_index_page_cache hits={} misses={} hit_rate_basis_points={} ",
            "entry_hits={} entry_misses={} bucket_hits={} bucket_misses={} ",
            "resident_pages={} target_pages={} capacity_pages={} evictions={} ",
            "pressure_evictions={} admission_evictions={} removals={} ",
            "pressure_rejections={} reserve_bytes={} effective_limit_bytes={} ",
            "available_bytes={} swap_used_bytes={} presence_skips={} ",
            "presence_false_positives={} presence_declined={} presence_bytes={} ",
            "presence_filters={}"
        ),
        similarity.hits(),
        similarity.misses(),
        similarity.hit_rate_basis_points(),
        similarity.entry_hits(),
        similarity.entry_misses(),
        similarity.bucket_hits(),
        similarity.bucket_misses(),
        similarity.resident_pages(),
        similarity.target_pages(),
        similarity.capacity_pages(),
        similarity.evictions(),
        similarity.pressure_evictions(),
        similarity.admission_evictions(),
        similarity.removals(),
        similarity.pressure_rejections(),
        similarity.reserve_bytes(),
        similarity.effective_limit_bytes(),
        similarity.available_bytes(),
        similarity.swap_used_bytes(),
        similarity.presence_skips(),
        similarity.presence_false_positives(),
        similarity.presence_declined(),
        similarity.presence_bytes(),
        similarity.presence_filters(),
    );
}

fn emit_cache_budget() {
    let status = cache_budget_status();
    let resident: u64 = status.pools.iter().map(|pool| pool.resident_bytes).sum();
    eprintln!(
        concat!(
            "cache_budget budget_bytes={} raw_budget_bytes={} resident_bytes={} ",
            "available_bytes={} effective_limit_bytes={} psi_bps={} hard_pressure={}"
        ),
        status.budget_bytes,
        status.raw_budget_bytes,
        resident,
        status.available_bytes,
        status.effective_limit_bytes,
        status.psi_bps,
        status.hard_pressure,
    );
    for pool in &status.pools {
        eprintln!(
            concat!(
                "cache_budget_pool name={} resident_bytes={} target_bytes={} ",
                "leased_bytes={} hits={} misses={} evictions={}"
            ),
            pool.name,
            pool.resident_bytes,
            pool.target_bytes,
            pool.leased_bytes,
            pool.hits,
            pool.misses,
            pool.evictions,
        );
    }
}

fn emit_allocator_memory() {
    if let Some(status) = allocator_memory_status() {
        eprintln!(
            concat!(
                "allocator_memory arena_bytes={} allocated_bytes={} free_bytes={} ",
                "anonymous_resident_bytes={} trim_attempts={} last_trim_micros={}"
            ),
            status.arena_bytes,
            status.allocated_bytes,
            status.free_bytes,
            status.anonymous_resident_bytes,
            status.trim_attempts,
            status.last_trim_micros,
        );
    }
}

fn emit_memory_budget_governor() {
    let status = system_memory_budget_governor().status();
    if let Some(snapshot) = status.snapshot() {
        let swap_limit = snapshot
            .cgroup_swap_limit_bytes()
            .map_or_else(|| "max".to_owned(), |limit| limit.to_string());
        eprintln!(
            concat!(
                "memory_budget_governor samples={} sample_failures={} ",
                "effective_limit_bytes={} available_bytes={} process_swap_used_bytes={} ",
                "host_swap_used_bytes={} ",
                "cgroup_swap_used_bytes={} cgroup_swap_limit_bytes={} swap_protected={} ",
                "psi_memory_some_avg10_bps={}"
            ),
            status.samples(),
            status.sample_failures(),
            snapshot.effective_limit_bytes(),
            snapshot.available_bytes(),
            snapshot.process_swap_used_bytes(),
            snapshot.host_swap_used_bytes(),
            snapshot.cgroup_swap_used_bytes(),
            swap_limit,
            snapshot.swap_protection_enforced(),
            snapshot.psi_memory_some_avg10_bps(),
        );
    } else {
        eprintln!(
            "memory_budget_governor samples={} sample_failures={} admission=closed",
            status.samples(),
            status.sample_failures(),
        );
    }
}

fn emit_dependency_proof_caches(appliance: &FsAppliance) {
    let proofs = appliance.historical_proof_cache_status();
    eprintln!(
        concat!(
            "historical_proof_cache policy=unified-clock hits={} misses={} ",
            "hit_rate_basis_points={} admissions={} admission_rejections={} ",
            "allocation_rejections={} evictions={} ghost_hits={} entries={} ",
            "target_entries={} resident_bytes={} metadata_bytes={} hard_limit_bytes={} ",
            "reserve_bytes={} maximum_eviction_steps={} effective_limit_bytes={} ",
            "available_bytes={} swap_used_bytes={}"
        ),
        proofs.hits(),
        proofs.misses(),
        proofs.hit_rate_basis_points(),
        proofs.admissions(),
        proofs.admission_rejections(),
        proofs.allocation_rejections(),
        proofs.evictions(),
        proofs.ghost_hits(),
        proofs.entry_count(),
        proofs.target_entries(),
        proofs.resident_bytes(),
        proofs.metadata_bytes(),
        proofs.hard_limit_bytes(),
        proofs.reserve_bytes(),
        proofs.maximum_eviction_steps(),
        proofs.effective_limit_bytes(),
        proofs.available_bytes(),
        proofs.swap_used_bytes(),
    );
    let generation_proofs = appliance.generation_proof_set_status();
    eprintln!(
        "generation_proof_set active={} frozen={} accounted_bytes={}",
        generation_proofs.active_proofs(),
        generation_proofs.frozen_proofs(),
        generation_proofs.accounted_bytes(),
    );
}

async fn await_worker(
    worker: JoinHandle<
        Result<Option<ProfiledCheckpoint>, fastdup_appliance::DurableNamespaceError>,
    >,
) -> Result<Option<ProfiledCheckpoint>, String> {
    map_worker_result(worker.await)
}

fn map_worker_result(
    result: Result<
        Result<Option<ProfiledCheckpoint>, fastdup_appliance::DurableNamespaceError>,
        tokio::task::JoinError,
    >,
) -> Result<Option<ProfiledCheckpoint>, String> {
    result
        .map_err(|error| format!("checkpoint worker failed: {error}"))?
        .map_err(|error| format!("checkpoint failed: {error}"))
}

fn emit_checkpoint_wait_metrics(profiled: &ProfiledCheckpoint) {
    let metrics = profiled.metrics();
    eprintln!(
        concat!(
            "checkpoint_wait_metrics generation={} ",
            "checkpoint_lock_wall_ns={} ",
            "proof_freeze_wall_ns={} ",
            "cut_capture_wall_ns={} ",
            "ingest_wait_wall_ns={} ",
            "publication_wait_wall_ns={} ",
            "lane_lock_wall_ns={} ",
            "stable_extract_wall_ns={} ",
            "drain_residue_wall_ns={} ",
            "publication_retire_wall_ns={} ",
            "recipe_attach_wall_ns={} ",
            "writer_setup_wall_ns={} ",
            "unattributed_wall_ns={}"
        ),
        profiled.record().generation(),
        metrics.checkpoint_lock().wall().as_nanos(),
        metrics.proof_freeze().wall().as_nanos(),
        metrics.cut_capture().wall().as_nanos(),
        metrics.ingest_wait().wall().as_nanos(),
        metrics.publication_wait().wall().as_nanos(),
        metrics.lane_lock().wall().as_nanos(),
        metrics.stable_extract().wall().as_nanos(),
        metrics.drain_residue().wall().as_nanos(),
        metrics.publication_retire().wall().as_nanos(),
        metrics.recipe_attach().wall().as_nanos(),
        metrics.writer_setup().wall().as_nanos(),
        metrics.unattributed().as_nanos(),
    );
}

fn emit_checkpoint_metrics(profiled: &ProfiledCheckpoint) {
    runtime_telemetry::record_checkpoint(profiled);
    let metrics = profiled.metrics();
    let gate = metrics.incompressibility_gate();
    emit_checkpoint_wait_metrics(profiled);
    eprintln!(
        concat!(
            "checkpoint_metrics generation={} ",
            "total_wall_ns={} total_cpu_ns={} freeze_wall_ns={} freeze_cpu_ns={} ",
            "plan_wall_ns={} plan_cpu_ns={} cdc_wall_ns={} cdc_cpu_ns={} ",
            "hash_fill_wall_ns={} hash_fill_cpu_ns={} exact_wall_ns={} exact_cpu_ns={} ",
            "encode_wall_ns={} encode_cpu_ns={} container_publish_wall_ns={} ",
            "container_publish_cpu_ns={} index_wall_ns={} index_cpu_ns={} ",
            "metadata_wall_ns={} metadata_cpu_ns={} logical_chunks={} logical_bytes={} ",
            "fill_chunks={} fill_bytes={} exact_hit_chunks={} exact_hit_bytes={} ",
            "new_chunks={} new_bytes={} container_file_bytes={} raw_records={} ",
            "zstd_records={} containers={} peak_buffered_bytes={} peak_buffered_chunks={} ",
            "recipe_reuse_chunks={} recipe_reuse_bytes={} checkpoint_rechunk_bytes={} ",
            "gate_policy=off gate_disabled={} gate_eligible={} gate_size_bypass={} ",
            "gate_lz4_allowed={} ",
            "gate_lz4_rejected={} ",
            "gate_zstd1_allowed={} gate_zstd1_rejected={} gate_target_trials={} ",
            "gate_target_accepted={} gate_target_rejected={} gate_raw={} gate_scratch_hwm={}"
        ),
        profiled.record().generation(),
        metrics.total().wall().as_nanos(),
        metrics.total().process_cpu().as_nanos(),
        metrics.freeze().wall().as_nanos(),
        metrics.freeze().process_cpu().as_nanos(),
        metrics.manifest_plan().wall().as_nanos(),
        metrics.manifest_plan().process_cpu().as_nanos(),
        metrics.cdc().wall().as_nanos(),
        metrics.cdc().process_cpu().as_nanos(),
        metrics.hash_and_fill().wall().as_nanos(),
        metrics.hash_and_fill().process_cpu().as_nanos(),
        metrics.exact_lookup().wall().as_nanos(),
        metrics.exact_lookup().process_cpu().as_nanos(),
        metrics.compression_encode().wall().as_nanos(),
        metrics.compression_encode().process_cpu().as_nanos(),
        metrics.container_publish().wall().as_nanos(),
        metrics.container_publish().process_cpu().as_nanos(),
        metrics.exact_index_publish().wall().as_nanos(),
        metrics.exact_index_publish().process_cpu().as_nanos(),
        metrics.metadata_commit().wall().as_nanos(),
        metrics.metadata_commit().process_cpu().as_nanos(),
        metrics.logical_chunks(),
        metrics.logical_chunk_bytes(),
        metrics.fill_chunks(),
        metrics.fill_bytes(),
        metrics.exact_hit_chunks(),
        metrics.exact_hit_bytes(),
        metrics.new_chunks(),
        metrics.new_chunk_bytes(),
        metrics.container_file_bytes(),
        metrics.raw_records(),
        metrics.zstd_records(),
        metrics.containers(),
        metrics.peak_buffered_chunk_bytes(),
        metrics.peak_buffered_chunks(),
        metrics.recipe_reuse_chunks(),
        metrics.recipe_reuse_bytes(),
        metrics.checkpoint_rechunk_bytes(),
        gate.disabled_regions(),
        gate.eligible_regions(),
        gate.size_bypassed_regions(),
        gate.lz4_allowed_regions(),
        gate.lz4_rejected_regions(),
        gate.zstd1_allowed_regions(),
        gate.zstd1_rejected_regions(),
        gate.target_zstd_trials(),
        gate.target_zstd_accepted(),
        gate.target_zstd_rejected(),
        gate.raw_regions_after_gate(),
        gate.scratch_high_water_bytes(),
    );
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::os::unix::fs::PermissionsExt;

    use fastdup_appliance::request_online_gc_now;

    use super::*;

    #[test]
    fn transport_forecast_tracks_live_workers_and_subtracts_charged_ram() {
        const GIB: u64 = 1 << 30;
        let group = PathBuf::from(std::env::var_os("TMPDIR").expect("workspace test directory"))
            .join(format!("fastdup-transport-{}", std::process::id()));
        std::fs::create_dir(&group).unwrap();
        let procs = group.join("cgroup.procs");
        let charged = group.join("memory.current");
        assert_eq!(transport_demand(&group, 12 * GIB), None);
        std::fs::write(&procs, "41\n").unwrap();
        assert_eq!(transport_demand(&group, 12 * GIB), Some(0));
        std::fs::write(&procs, "41\n42\n43\n").unwrap();
        assert_eq!(transport_demand(&group, 12 * GIB), None);
        std::fs::write(&charged, "unknown\n").unwrap();
        assert_eq!(transport_demand(&group, 12 * GIB), None);
        std::fs::write(&charged, format!("{}\n", GIB / 2)).unwrap();
        assert_eq!(transport_demand(&group, 12 * GIB), Some(3 * GIB / 2));
        assert_eq!(transport_demand(&group, 3 * GIB), Some(GIB / 2));
        std::fs::write(&charged, (3 * GIB).to_string()).unwrap();
        assert_eq!(transport_demand(&group, 12 * GIB), Some(0));
        std::fs::remove_dir_all(group).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_checkpoint_releases_maintenance_before_admission_timeout() {
        let cancellation = MaintenanceCancellation::new();
        let maintenance_token = cancellation.clone();
        let (released, wait_for_lock) = oneshot::channel();
        let maintenance = tokio::task::spawn_blocking(move || {
            while !maintenance_token.is_cancelled() {
                std::thread::sleep(Duration::from_millis(1));
            }
            let _ = released.send(());
        });
        let result = timeout(
            Duration::from_millis(500),
            prioritize_checkpoint(wait_for_lock, &cancellation, Duration::from_millis(20)),
        )
        .await;
        cancellation.cancel();
        maintenance.await.unwrap();
        assert!(
            matches!(result, Ok(Ok(()))),
            "a checkpoint waiting on maintenance must request yield before the admission deadline"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn online_gc_stop_cancels_blocking_worker_before_join() {
        let cancellation = MaintenanceCancellation::new();
        let worker_cancellation = cancellation.clone();
        let cleanup_cancellation = cancellation.clone();
        let (entered, entered_rx) = oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let _ = entered.send(());
            while worker_cancellation.check().is_ok() {
                std::thread::yield_now();
            }
            Ok(())
        });
        let (requests, _control) = mpsc::channel(1);
        let (configuration, _configuration) = watch::channel(OnlineGcRuntimeConfiguration {
            enabled: true,
            policy: OnlineGcPolicy::default(),
        });
        let (shutdown, _shutdown_rx) = watch::channel(false);
        let handle = OnlineGcRuntimeHandle {
            requests,
            configuration,
            shutdown,
            cancellation,
            worker,
        };
        entered_rx.await.expect("blocking worker starts");

        handle.request_stop();
        let stopped = timeout(Duration::from_millis(200), handle.stop()).await;
        if stopped.is_err() {
            cleanup_cancellation.cancel();
        }
        assert!(
            stopped.is_ok(),
            "request_stop must cancel blocking Online-GC work before stop awaits its join"
        );
    }

    #[test]
    fn shutdown_signal_survives_busy_supervisor_branch() {
        const CHILD: &str = "FASTDUP_SHUTDOWN_SIGNAL_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::shutdown_signal_survives_busy_supervisor_branch",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "signal child failed: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        // Process isolation keeps SIGINT away from unrelated parallel tests.
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for cancel_wait in [true, false] {
                    let mut signal = ShutdownSignal::new().unwrap();
                    let mut witness =
                        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
                            .unwrap();
                    if cancel_wait {
                        tokio::select! {
                            biased;
                            () = signal.recv() => panic!("no interrupt sent yet"),
                            () = std::future::ready(()) => {}
                        }
                    }
                    assert!(
                        std::process::Command::new("kill")
                            .args(["-INT", &std::process::id().to_string()])
                            .status()
                            .unwrap()
                            .success()
                    );
                    // Wait until Tokio dispatched the real signal while the
                    // supervisor was handling a different branch, without sleeps.
                    tokio::time::timeout(Duration::from_secs(2), witness.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    tokio::time::timeout(Duration::from_millis(200), signal.recv())
                        .await
                        .expect(
                            "SIGINT received during a busy supervisor branch must remain pending",
                        );
                }
            });
    }

    #[test]
    fn statfs_override_requires_a_complete_bounded_decimal_pair() {
        assert_eq!(
            statfs_override_from_values(None, None).expect("no override"),
            None
        );
        assert!(statfs_override_from_values(Some(OsStr::new("1")), None).is_err());
        assert!(statfs_override_from_values(Some(OsStr::new("x")), Some(OsStr::new("1"))).is_err());
        assert!(
            statfs_override_from_values(Some(OsStr::new("9")), Some(OsStr::new("10"))).is_err()
        );
        assert_eq!(
            statfs_override_from_values(Some(OsStr::new("1000")), Some(OsStr::new("750")))
                .expect("valid override"),
            Some(StatFsOverride::new(1_000, 750).expect("valid fixture"))
        );
    }

    #[tokio::test]
    async fn local_control_socket_admits_one_bounded_gc_now_request_from_a_long_metadata_path() {
        let owner = PathBuf::from(
            std::env::var_os("TMPDIR").expect("workspace test TMPDIR must be configured"),
        )
        .join(format!("fastdup-online-gc-control-{}", std::process::id()));
        let root = owner.join("metadata-path-".repeat(7));
        std::fs::create_dir_all(&root).expect("create unique long control root");
        assert!(
            online_gc_control_path(&root)
                .as_os_str()
                .as_encoded_bytes()
                .len()
                > 108,
            "fixture must exceed Linux sockaddr_un.sun_path"
        );
        let (listener, guard) = bind_online_gc_control(&root).expect("bind control socket");
        let mode = std::fs::metadata(online_gc_control_path(&root))
            .expect("read socket metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        let Err(second_owner) = bind_online_gc_control(&root) else {
            panic!("ASSERT: a live control owner cannot be replaced");
        };
        assert_eq!(second_owner.kind(), io::ErrorKind::AddrInUse);
        assert!(
            online_gc_control_path(&root).exists(),
            "a rejected second owner must not unlink the live socket"
        );
        let (requests, mut received) = mpsc::channel(1);
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.expect("accept control client");
                handle_online_gc_control(stream, requests.clone())
                    .await
                    .expect("serve owner probe or control request");
            }
        });
        let responder = tokio::spawn(async move {
            let request = received.recv().await.expect("receive GC request");
            request
                .response
                .send("online_gc_ok=true outcome=no_candidates\n".to_owned())
                .expect("return GC response");
        });
        let client_root = root.clone();
        let response = tokio::task::spawn_blocking(move || request_online_gc_now(&client_root))
            .await
            .expect("join control client")
            .expect("control request succeeds");
        assert_eq!(response, "online_gc_ok=true outcome=no_candidates\n");
        server.await.expect("join control server");
        responder.await.expect("join control responder");
        drop(guard);
        std::fs::remove_dir_all(owner).expect("remove control root");
    }
}
