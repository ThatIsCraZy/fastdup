use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::{Read as _, Write as _};
use std::net::Shutdown;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use fastdup_appliance::AppliancePoolBinding;
use fastdup_store::FsStorageIo;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixStream;
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

use crate::{
    AGENT_PROTOCOL_VERSION, AdvancedReduction, AgentOperation, AgentRequest, AgentResponse,
    AgentResult, ApplianceSnapshot, BlockInventory, Command, ControlEvent, ControlProblem,
    ControlStore, JobState, JobStatus, RepositoryBinding, RepositoryState, SambaConfig,
    ShareSettings, SystemSampler, TelemetrySnapshot, TelemetryStore, unix_seconds,
};

const METADATA_ROOT: &str = "/var/lib/fastdup/repository/metadata";
const DATA_ROOT: &str = "/var/lib/fastdup/repository/data";
const POSIX_MOUNT: &str = "/srv/fastdup/repository";
const RUNTIME_ENV: &str = "/etc/fastdup/repository.env";
const SHARE_CAPACITY_MANIFEST: &str = "/etc/fastdup/share-capacities.json";
const REPOSITORY_UNIT: &str = "fastdup-repository.service";
const SCRUB_UNIT: &str = "fastdup-maintenance@scrub.service";
const MANAGEMENT_SOCKET: &str = "/var/lib/fastdup/repository/metadata/.fastdup-management.sock";
// Type=simple becomes active before recovery has verified and mounted the pool.
// Bound the synchronous management wait, not the lifetime of healthy recovery.
// A deadline leaves a still-active Runtime Mounting; sampling completes activation.
const REPOSITORY_START_TIMEOUT: Duration = Duration::from_mins(5);

#[derive(Debug)]
struct RuntimeFrontendCounters {
    integrity_failed: bool,
    logical_allocated_bytes: Option<u64>,
    logical_observed_at: Option<u64>,
    details: crate::DetailTelemetry,
    read_bytes: u64,
    write_bytes: u64,
    exact_hit_bytes: u64,
    new_chunk_bytes: u64,
    ingest_reduction: Option<crate::IngestReductionTelemetry>,
    presented_capacity_revision: String,
}

#[async_trait]
pub trait ApplianceControl: Send + Sync {
    async fn inspect(&self) -> Result<ApplianceSnapshot, ControlProblem>;
    async fn submit(
        &self,
        command: Command,
        idempotency_key: String,
    ) -> Result<JobStatus, ControlProblem>;
    async fn samba_users(&self) -> Result<Vec<String>, ControlProblem> {
        Err(ControlProblem::new(
            "unsupported",
            "SMB account management is unavailable",
        ))
    }
    async fn create_samba_user(
        &self,
        _request: crate::SambaUserRequest,
    ) -> Result<(), ControlProblem> {
        Err(ControlProblem::new(
            "unsupported",
            "SMB account management is unavailable",
        ))
    }
    fn subscribe(&self) -> broadcast::Receiver<ControlEvent>;
}

#[derive(Debug)]
pub struct AgentControl {
    socket_path: PathBuf,
    events: broadcast::Sender<ControlEvent>,
}

impl AgentControl {
    #[must_use]
    pub fn new(socket_path: impl Into<PathBuf>) -> Arc<Self> {
        let (events, _) = broadcast::channel(256);
        let control = Arc::new(Self {
            socket_path: socket_path.into(),
            events,
        });
        let polling = Arc::clone(&control);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            let mut known_jobs = BTreeMap::<String, (JobState, i64)>::new();
            let mut known_issue = None;
            loop {
                interval.tick().await;
                if let Ok(snapshot) = polling.inspect_remote().await {
                    if snapshot.telemetry.runtime_issue != known_issue {
                        known_issue = snapshot.telemetry.runtime_issue;
                        if let Some(issue) = known_issue {
                            let _ = polling.events.send(ControlEvent::Alert {
                                code: "repository_health".to_owned(),
                                message: issue.message().to_owned(),
                            });
                        }
                    }
                    for job in &snapshot.jobs {
                        let revision = (job.state, job.updated_at);
                        if known_jobs.get(&job.id) != Some(&revision) {
                            known_jobs.insert(job.id.clone(), revision);
                            let _ = polling.events.send(ControlEvent::Job { job: job.clone() });
                        }
                    }
                    let _ = polling.events.send(ControlEvent::Snapshot {
                        snapshot: snapshot.telemetry,
                    });
                }
            }
        });
        control
    }

    async fn request(&self, operation: AgentOperation) -> Result<AgentResult, ControlProblem> {
        let mut stream = UnixStream::connect(&self.socket_path)
            .await
            .map_err(|error| ControlProblem::new("agent_unavailable", error.to_string()))?;
        let request = AgentRequest {
            version: AGENT_PROTOCOL_VERSION,
            request_id: Uuid::new_v4().to_string(),
            operation,
        };
        let mut body = serde_json::to_vec(&request)
            .map_err(|error| ControlProblem::new("protocol_encode", error.to_string()))?;
        body.push(b'\n');
        stream
            .write_all(&body)
            .await
            .map_err(|error| ControlProblem::new("agent_write", error.to_string()))?;
        let mut response = String::new();
        BufReader::new(stream)
            .read_line(&mut response)
            .await
            .map_err(|error| ControlProblem::new("agent_read", error.to_string()))?;
        let response: AgentResponse = serde_json::from_str(&response)
            .map_err(|error| ControlProblem::new("protocol_decode", error.to_string()))?;
        if response.version != AGENT_PROTOCOL_VERSION || response.request_id != request.request_id {
            return Err(ControlProblem::new(
                "protocol_mismatch",
                "Agent response does not match request",
            ));
        }
        response.result
    }

    async fn inspect_remote(&self) -> Result<ApplianceSnapshot, ControlProblem> {
        match self.request(AgentOperation::Inspect).await? {
            AgentResult::Snapshot { snapshot } => Ok(*snapshot),
            _ => Err(ControlProblem::new(
                "protocol_mismatch",
                "Expected snapshot",
            )),
        }
    }
}

#[async_trait]
impl ApplianceControl for AgentControl {
    async fn samba_users(&self) -> Result<Vec<String>, ControlProblem> {
        match self.request(AgentOperation::SambaUsers).await? {
            AgentResult::SambaUsers { users } => Ok(users),
            _ => Err(ControlProblem::new(
                "protocol_mismatch",
                "Expected SMB users",
            )),
        }
    }
    async fn create_samba_user(
        &self,
        request: crate::SambaUserRequest,
    ) -> Result<(), ControlProblem> {
        match self
            .request(AgentOperation::CreateSambaUser { request })
            .await?
        {
            AgentResult::SambaUserCreated => Ok(()),
            _ => Err(ControlProblem::new(
                "protocol_mismatch",
                "Expected SMB account result",
            )),
        }
    }

    async fn inspect(&self) -> Result<ApplianceSnapshot, ControlProblem> {
        self.inspect_remote().await
    }

    async fn submit(
        &self,
        command: Command,
        idempotency_key: String,
    ) -> Result<JobStatus, ControlProblem> {
        match self
            .request(AgentOperation::Submit {
                command,
                idempotency_key,
            })
            .await?
        {
            AgentResult::Job { job } => Ok(job),
            _ => Err(ControlProblem::new("protocol_mismatch", "Expected job")),
        }
    }

    fn subscribe(&self) -> broadcast::Receiver<ControlEvent> {
        self.events.subscribe()
    }
}

#[derive(Debug)]
pub struct InMemoryControl {
    snapshot: RwLock<ApplianceSnapshot>,
    events: broadcast::Sender<ControlEvent>,
}

impl InMemoryControl {
    #[must_use]
    pub fn new(snapshot: ApplianceSnapshot) -> Arc<Self> {
        let (events, _) = broadcast::channel(64);
        Arc::new(Self {
            snapshot: RwLock::new(snapshot),
            events,
        })
    }
}

#[async_trait]
impl ApplianceControl for InMemoryControl {
    async fn inspect(&self) -> Result<ApplianceSnapshot, ControlProblem> {
        self.snapshot
            .read()
            .map(|snapshot| snapshot.clone())
            .map_err(|_| ControlProblem::new("state_poisoned", "In-memory state lock is poisoned"))
    }

    async fn submit(
        &self,
        command: Command,
        _idempotency_key: String,
    ) -> Result<JobStatus, ControlProblem> {
        let now = unix_seconds();
        let job = JobStatus {
            id: Uuid::new_v4().to_string(),
            kind: command_name(&command).to_owned(),
            state: JobState::Succeeded,
            progress_basis_points: 10_000,
            message: "Abgeschlossen".to_owned(),
            created_at: now,
            updated_at: now,
        };
        let _ = self.events.send(ControlEvent::Job { job: job.clone() });
        Ok(job)
    }

    fn subscribe(&self) -> broadcast::Receiver<ControlEvent> {
        self.events.subscribe()
    }
}

#[derive(Debug)]
pub struct AgentRuntime {
    store: ControlStore,
    telemetry_store: TelemetryStore,
    inventory: BlockInventory,
    samba: SambaConfig,
    fingerprint: String,
    latest: RwLock<TelemetrySnapshot>,
    sampler: Mutex<SystemSampler>,
    cache_window: Mutex<crate::cache_window::CacheWindow>,
    latency_sampler: Mutex<crate::telemetry::latency::LatencySampler>,
    workloads: RwLock<Option<crate::WorkloadContext>>,
    events: broadcast::Sender<ControlEvent>,
    shutdown: watch::Sender<bool>,
    /// Ids of the Jobs this process is executing right now.
    ///
    /// A Job has no durable progress, so the only thing that can finish one is
    /// the task that started it. Anything the store still calls open that is
    /// absent here is therefore dead, and the sampler fails it. Without that,
    /// one stranded record blocks every later action: the submit guard and the
    /// management surface both treat an open Job as an operation in progress.
    executing_jobs: Mutex<BTreeSet<String>>,
    configuration_lock: Mutex<()>,
}

impl AgentRuntime {
    #[must_use]
    pub fn new(
        store: ControlStore,
        telemetry_store: TelemetryStore,
        samba: SambaConfig,
        fingerprint: String,
    ) -> Arc<Self> {
        let (events, _) = broadcast::channel(512);
        let (shutdown, _) = watch::channel(false);
        Arc::new(Self {
            store,
            telemetry_store,
            inventory: BlockInventory,
            samba,
            fingerprint,
            latest: RwLock::new(TelemetrySnapshot::default()),
            sampler: Mutex::new(SystemSampler::default()),
            cache_window: Mutex::default(),
            latency_sampler: Mutex::default(),
            workloads: RwLock::default(),
            events,
            shutdown,
            executing_jobs: Mutex::new(BTreeSet::new()),
            configuration_lock: Mutex::new(()),
        })
    }

    fn enter_job(&self, id: &str) {
        self.executing_jobs
            .lock()
            .expect("ASSERT: executing job set poisoned")
            .insert(id.to_owned());
    }

    fn leave_job(&self, id: &str) {
        self.executing_jobs
            .lock()
            .expect("ASSERT: executing job set poisoned")
            .remove(id);
    }

    /// Fails Jobs the store still calls open that no task is executing.
    fn fail_abandoned_jobs(&self) {
        let Ok(open) = self.store.open_jobs() else {
            return;
        };
        if open.is_empty() {
            return;
        }
        let executing = self
            .executing_jobs
            .lock()
            .expect("ASSERT: executing job set poisoned")
            .clone();
        for mut job in open {
            if executing.contains(&job.id) {
                continue;
            }
            let progress = job.progress_basis_points;
            update_job(
                self,
                &mut job,
                JobState::Failed,
                progress,
                "Aktion wurde unterbrochen und ist nicht mehr aktiv",
            );
        }
    }

    pub fn start_sampler(self: &Arc<Self>) {
        let runtime = Arc::clone(self);
        let mut shutdown = self.shutdown.subscribe();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(10));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let context = crate::telemetry::workloads::sample(&runtime.store).await;
                        if let Ok(mut latest) = runtime.workloads.write() { *latest = Some(context); }
                    }
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { break; }
                    }
                }
            }
        });
        let runtime = Arc::clone(self);
        let mut shutdown = self.shutdown.subscribe();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let runtime = Arc::clone(&runtime);
                        // procfs, SQLite and local management sockets are blocking I/O.
                        if let Err(error) = tokio::task::spawn_blocking(move || runtime.sample_once()).await {
                            tracing::warn!(%error, "telemetry sampler failed");
                        }
                    }
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { break; }
                    }
                }
            }
        });
        let runtime = Arc::clone(self);
        let mut shutdown = self.shutdown.subscribe();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_hours(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await; // First maintenance pass is due in one hour.
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let store = runtime.telemetry_store.clone();
                        match tokio::task::spawn_blocking(move || store.retain_and_roll_up(unix_seconds())).await {
                            Ok(Ok(())) => {}
                            result => tracing::warn!(?result, "telemetry maintenance failed"),
                        }
                    }
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { break; }
                    }
                }
            }
        });
    }

    /// Reconciles persisted Auto-Mount policy with the host-visible Runtime.
    /// The resulting mount is submitted as a normal serialized Job so the UI
    /// and Audit trail report the automatic action exactly like an operator
    /// action.
    pub fn reconcile_startup(self: &Arc<Self>) {
        if dry_run() {
            return;
        }
        let runtime = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            if let Ok(shares) = runtime.store.shares()
                && let Err(error) = crate::firewall::ensure_smb(shares.len())
            {
                tracing::warn!(?error, "SMB firewall reconciliation failed");
            }
        });
        let Ok(Some(binding)) = self.store.repository_binding() else {
            return;
        };
        let health = crate::runtime_health::RuntimeHealth::read(POSIX_MOUNT, REPOSITORY_UNIT);
        if health.mounted == Some(true)
            && health.process == crate::runtime_health::ProcessState::Running
        {
            if binding.state != RepositoryState::Online && read_frontend_counters().is_none() {
                return;
            }
            if binding.state != RepositoryState::Online {
                let _ = self.set_state(RepositoryState::Online);
            }
            return;
        }
        // An agent restart must not retry a failed/provisioning repository.
        // Recovery remains an explicit operator action.
        if matches!(
            binding.state,
            RepositoryState::Error | RepositoryState::Provisioning | RepositoryState::Uninitialized
        ) {
            return;
        }
        let Ok(settings) = self.store.settings() else {
            return;
        };
        if settings.auto_mount {
            let _ = self.submit(
                Command::Mount,
                &format!("startup-auto-mount-{}", Uuid::new_v4()),
            );
        } else if binding.state != RepositoryState::Unmounted {
            let _ = self.set_state(RepositoryState::Unmounted);
        }
    }

    fn sample_once(&self) {
        self.fail_abandoned_jobs();
        let frontend = read_frontend_counters();
        let health = crate::runtime_health::RuntimeHealth::read(POSIX_MOUNT, REPOSITORY_UNIT);
        self.sample_frontend(frontend.as_ref(), health);
    }

    #[allow(clippy::too_many_lines)]
    fn sample_frontend(
        &self,
        frontend: Option<&RuntimeFrontendCounters>,
        health: crate::runtime_health::RuntimeHealth,
    ) {
        let policy_guard = self.configuration_lock.try_lock().ok();
        let binding = self.store.repository_binding().ok().flatten();
        let state = binding
            .as_ref()
            .map_or(RepositoryState::Uninitialized, |binding| {
                binding.state.clone()
            });
        let state = if policy_guard.is_some()
            && state == RepositoryState::Mounting
            && health.mounted == Some(true)
            && health.process == crate::runtime_health::ProcessState::Running
            && frontend.is_some()
            && let Ok(shares) = self.store.shares()
            && let Ok(veeam) = self.store.veeam()
            && sync_share_capacities(&shares, veeam.as_ref()).is_ok()
            && apply_samba(&self.samba, &shares).is_ok()
            && self.set_state(RepositoryState::Online).is_ok()
        {
            RepositoryState::Online
        } else {
            state
        };
        let previous = self
            .latest
            .read()
            .ok()
            .and_then(|latest| latest.runtime_issue);
        let runtime_issue = health.issue(&state, frontend.map(|f| f.integrity_failed), previous);
        let state = if runtime_issue.is_some() {
            RepositoryState::Error
        } else {
            state
        };
        let mut snapshot = {
            let Ok(mut sampler) = self.sampler.lock() else {
                return;
            };
            sampler.configure_repository(
                state,
                binding
                    .as_ref()
                    .map(|binding| binding.metadata_kernel_name.clone()),
                binding
                    .as_ref()
                    .map(|binding| binding.data_kernel_name.clone()),
                binding.as_ref().map(|_| PathBuf::from(DATA_ROOT)),
            );
            if let Some(frontend) = frontend {
                sampler.update_frontend_counters(frontend.read_bytes, frontend.write_bytes);
                sampler.update_dedup(frontend.exact_hit_bytes, frontend.new_chunk_bytes);
            } else {
                sampler.clear_frontend_counters();
            }
            sampler.sample()
        };
        snapshot.runtime_issue = runtime_issue;
        snapshot.workloads = self
            .workloads
            .read()
            .ok()
            .and_then(|context| context.clone())
            .map(Box::new);
        snapshot.small_file_quota = if frontend.is_some() {
            std::fs::read("/run/fastdup/small-file-quota.json")
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        } else {
            None
        };
        snapshot.details = frontend.map(|frontend| Box::new(frontend.details.clone()));
        if let Ok(mut sampler) = self.latency_sampler.lock() {
            sampler.observe(
                u64::try_from(unix_seconds()).unwrap_or_default(),
                snapshot.details.as_deref_mut(),
            );
        }
        snapshot.ingest_reduction = frontend.and_then(|frontend| frontend.ingest_reduction);
        if let Some(runtime) = snapshot.details.as_mut().and_then(|d| d.runtime.as_mut())
            && let Ok(mut window) = self.cache_window.lock()
        {
            window.observe(u64::try_from(unix_seconds()).unwrap_or_default(), runtime);
        }
        if binding.is_some() {
            let metadata = mounted_pool_usage(METADATA_ROOT);
            let data = mounted_pool_usage(DATA_ROOT);
            snapshot.storage_usage = Some(Box::new(crate::StorageUsageTelemetry {
                logical_allocated_bytes: frontend.and_then(|f| f.logical_allocated_bytes),
                logical_observed_at: frontend.and_then(|f| f.logical_observed_at),
                metadata_used_bytes: metadata.map(|value| value.0),
                metadata_capacity_bytes: metadata.map(|value| value.1),
                data_used_bytes: data.map(|value| value.0),
                data_capacity_bytes: data.map(|value| value.1),
            }));
        }

        snapshot.reduction_ratio = snapshot
            .storage_usage
            .as_deref()
            .and_then(crate::StorageUsageTelemetry::reduction_ratio);

        if let Some(checkpoint) = snapshot
            .details
            .as_ref()
            .and_then(|d| d.runtime.as_ref())
            .and_then(|r| r.checkpoint.as_ref())
        {
            snapshot.commit_generation = Some(checkpoint.generation);
            snapshot.last_checkpoint_seconds = Some(
                u64::try_from(unix_seconds())
                    .unwrap_or_default()
                    .saturating_sub(checkpoint.completed_at),
            );
        }
        if policy_guard.is_some()
            && let Some(frontend) = frontend
            && let Ok(shares) = self.store.shares()
            && let Ok(veeam) = self.store.veeam()
            && let handoff = resolved_veeam_handoff(veeam.as_ref())
            && frontend.presented_capacity_revision
                != share_capacity_revision(&shares, veeam.as_ref(), handoff)
        {
            let _ = sync_share_capacities_with_handoff(&shares, veeam.as_ref(), handoff);
        }
        if let Ok(mut latest) = self.latest.write() {
            if latest.runtime_issue != snapshot.runtime_issue {
                if let Some(issue) = snapshot.runtime_issue {
                    let _ =
                        self.store
                            .audit("runtime", "repository_health", "failed", issue.message());
                } else if latest.runtime_issue.is_some()
                    && snapshot.repository_state == RepositoryState::Online
                {
                    let _ = self.store.audit(
                        "runtime",
                        "repository_health",
                        "recovered",
                        "Repository-Mount und Runtime-Prozess sind wieder aktiv",
                    );
                }
            }
            latest.clone_from(&snapshot);
        }
        let _ = self.telemetry_store.insert(unix_seconds(), &snapshot);
        let _ = self.events.send(ControlEvent::Snapshot { snapshot });
    }

    pub fn inspect(&self) -> Result<ApplianceSnapshot, ControlProblem> {
        let telemetry = self
            .latest
            .read()
            .map(|snapshot| snapshot.clone())
            .map_err(|_| ControlProblem::new("state_poisoned", "Telemetry state is unavailable"))?;
        let mut repository = self
            .store
            .repository_binding()
            .map_err(problem("binding_failed"))?;
        if telemetry.sequence != 0
            && let Some(binding) = repository.as_mut()
        {
            binding.state.clone_from(&telemetry.repository_state);
        }
        Ok(ApplianceSnapshot {
            telemetry,
            targets: self
                .inventory
                .discover()
                .map_err(problem("inventory_failed"))?,
            repository,
            settings: self.store.settings().map_err(problem("settings_failed"))?,
            shares: self.store.shares().map_err(problem("shares_failed"))?,
            veeam: self.store.veeam().map_err(problem("veeam_settings"))?,
            veeam_active: run_process("systemctl", &["is-active", "--quiet", crate::veeam::UNIT])
                .is_ok(),
            jobs: self.store.recent_jobs(20).map_err(problem("jobs_failed"))?,
            certificate_fingerprint: self.fingerprint.clone(),
        })
    }

    pub fn submit(
        self: &Arc<Self>,
        command: Command,
        key: &str,
    ) -> Result<JobStatus, ControlProblem> {
        if let Some(existing) = self
            .store
            .job_for_idempotency(key)
            .map_err(problem("job_failed"))?
        {
            return Ok(existing);
        }
        if self
            .store
            .recent_jobs(1)
            .map_err(problem("job_failed"))?
            .first()
            .is_some_and(|job| matches!(job.state, JobState::Queued | JobState::Running))
        {
            return Err(ControlProblem::new(
                "operation_in_progress",
                "Eine Appliance-Aktion läuft bereits",
            ));
        }
        let now = unix_seconds();
        let job = JobStatus {
            id: Uuid::new_v4().to_string(),
            kind: command_name(&command).to_owned(),
            state: JobState::Queued,
            progress_basis_points: 0,
            message: "Wartet auf Ausführung".to_owned(),
            created_at: now,
            updated_at: now,
        };
        self.store
            .insert_job(key, &job)
            .map_err(problem("job_failed"))?;
        let runtime = Arc::clone(self);
        let job_for_task = job.clone();
        tokio::task::spawn_blocking(move || runtime.execute_job(job_for_task, command));
        Ok(job)
    }

    fn execute_job(&self, mut job: JobStatus, command: Command) {
        self.enter_job(&job.id);
        update_job(
            self,
            &mut job,
            JobState::Running,
            500,
            "Aktion wird ausgeführt",
        );
        let result = self.execute_command(command);
        self.leave_job(&job.id);
        match result {
            Ok(message) => update_job(self, &mut job, JobState::Succeeded, 10_000, &message),
            Err(error) => {
                let progress = job.progress_basis_points;
                update_job(self, &mut job, JobState::Failed, progress, &error.message);
                let _ = self.events.send(ControlEvent::Alert {
                    code: error.code,
                    message: error.message,
                });
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn execute_command(&self, command: Command) -> Result<String, ControlProblem> {
        let _configuration = self
            .configuration_lock
            .lock()
            .map_err(problem("configuration_lock"))?;
        match command {
            Command::ConfigureVeeam {
                settings,
                bootstrap_password,
            } => self.configure_veeam(&settings, bootstrap_password.as_ref()),
            Command::StartVeeam => {
                let settings = self
                    .store
                    .veeam()
                    .map_err(problem("veeam_settings"))?
                    .ok_or_else(|| {
                        ControlProblem::new("veeam_missing", "Veeam wurde noch nicht provisioniert")
                    })?;
                self.configure_veeam(&settings, None)
            }
            Command::StopVeeam => {
                run_process("systemctl", &["disable", "--now", crate::veeam::UNIT])?;
                Ok("Veeam-Servicecontainer wurde gestoppt; Daten und Dienstzustand bleiben erhalten".into())
            }
            Command::Provision {
                metadata_target,
                data_target,
                inventory_revision,
                confirmed,
            } => {
                if !confirmed {
                    return Err(ControlProblem::new(
                        "confirmation_required",
                        "Die Datenlöschung wurde nicht bestätigt",
                    ));
                }
                self.provision(&metadata_target, &data_target, &inventory_revision)?;
                Ok("Repository wurde provisioniert und gestartet".to_owned())
            }
            Command::Adopt {
                metadata_target,
                data_target,
                inventory_revision,
            } => {
                self.adopt(&metadata_target, &data_target, &inventory_revision)?;
                Ok("Vorhandenes Repository wurde übernommen".to_owned())
            }
            Command::Mount => {
                self.set_state(RepositoryState::Mounting)?;
                if let Err(error) = self.start_repository() {
                    let _ = self.set_state(repository_start_error_state(&error));
                    return Err(error);
                }
                self.set_state(RepositoryState::Online)?;
                // A successful Runtime health check also completes a
                // provisioning attempt that reached durable Pool identity but
                // was interrupted before its final journal deletion.
                self.store
                    .finish_provisioning()
                    .map_err(problem("provisioning_journal"))?;
                Ok("Repository ist online".to_owned())
            }
            Command::Unmount => {
                self.set_state(RepositoryState::Unmounting)?;
                stop_share_backend_best_effort();
                if let Err(error) = systemctl("stop", REPOSITORY_UNIT) {
                    let _ = self.set_state(RepositoryState::Error);
                    return Err(error);
                }
                self.set_state(RepositoryState::Unmounted)?;
                Ok("Repository wurde sauber ausgehängt".to_owned())
            }
            Command::OfflineScrub => self.offline_scrub(),
            Command::GcNow => self.online_gc_now(),
            Command::UpdateSettings {
                expected_revision,
                mut settings,
            } => {
                validate_settings(&mut settings)?;
                let current = self.store.settings().map_err(problem("settings_failed"))?;
                if current.revision != expected_revision {
                    return Err(ControlProblem::new(
                        "settings_conflict",
                        "Die Einstellungen wurden zwischenzeitlich geändert",
                    ));
                }
                settings.revision = expected_revision.saturating_add(1);
                let was_online = self
                    .store
                    .repository_binding()
                    .ok()
                    .flatten()
                    .is_some_and(|binding| binding.state == RepositoryState::Online);
                write_runtime_environment(&settings)?;
                if was_online && let Err(error) = send_hot_settings_configuration(&settings) {
                    let _ = write_runtime_environment(&current);
                    let _ = send_hot_settings_configuration(&current);
                    return Err(error);
                }
                if let Err(error) = self.store.update_settings(expected_revision, settings) {
                    let _ = write_runtime_environment(&current);
                    if was_online {
                        let _ = send_hot_settings_configuration(&current);
                    }
                    return Err(ControlProblem::new("settings_conflict", error.to_string()));
                }
                Ok("Einstellungen sind aktiv".to_owned())
            }
            Command::UpsertShare {
                expected_revision,
                share,
            } => {
                let binding = self
                    .store
                    .repository_binding()
                    .map_err(problem("binding_failed"))?;
                require_share_repository(binding.as_ref())?;
                let current = self.store.shares().map_err(problem("shares_failed"))?;
                let mut candidate = current.clone();
                if let Some(existing) = candidate
                    .iter_mut()
                    .find(|existing| existing.id == share.id)
                {
                    existing.clone_from(&share);
                } else {
                    candidate.push(share.clone());
                }
                if let Err(error) = self.activate_share_configuration(&candidate) {
                    let _ = self.activate_share_configuration(&current);
                    return Err(error);
                }
                if let Err(error) = self.store.upsert_share(expected_revision, share) {
                    let _ = self.activate_share_configuration(&current);
                    return Err(ControlProblem::new("share_conflict", error.to_string()));
                }
                Ok("SMB-Freigabe ist aktiv".to_owned())
            }
            Command::DeleteShare {
                id,
                expected_revision,
            } => {
                let current = self.store.shares().map_err(problem("shares_failed"))?;
                let mut candidate = current.clone();
                let name = current
                    .iter()
                    .find(|share| share.id == id)
                    .map(|share| share.name.clone());
                candidate.retain(|share| share.id != id);
                if let Err(error) = self.activate_share_configuration(&candidate) {
                    let _ = self.activate_share_configuration(&current);
                    return Err(error);
                }
                if let Err(error) = self.store.delete_share(&id, expected_revision) {
                    let _ = self.activate_share_configuration(&current);
                    return Err(ControlProblem::new("share_conflict", error.to_string()));
                }
                if let Some(name) = name {
                    let _ = SambaConfig::close_share(&name);
                }
                Ok("SMB-Freigabe wurde entfernt; Daten blieben erhalten".to_owned())
            }
        }
    }

    fn configure_veeam(
        &self,
        settings: &crate::VeeamSettings,
        password: Option<&crate::BootstrapPassword>,
    ) -> Result<String, ControlProblem> {
        settings.validate()?;
        if let Some(password) = password {
            password.validate()?;
            if !settings.ssh_enabled {
                return Err(ControlProblem::new(
                    "veeam_ssh_disabled",
                    "Passwort kann nur bei aktivem Installationszugang gesetzt werden",
                ));
            }
        }
        let current = self.store.veeam().map_err(problem("veeam_settings"))?;
        if current.as_ref().map_or(0, |value| value.revision) != settings.revision {
            return Err(ControlProblem::new(
                "veeam_conflict",
                "Veeam-Konfiguration wurde zwischenzeitlich geändert",
            ));
        }
        if current.is_none()
            && !dry_run()
            && Path::new(crate::veeam::DIRECTORY)
                .symlink_metadata()
                .is_ok()
        {
            return Err(ControlProblem::new(
                "veeam_directory_conflict",
                "Der Ordner veeam existiert bereits und wird nicht übernommen",
            ));
        }
        let shares = self.store.shares().map_err(problem("shares_failed"))?;
        if shares.iter().any(|share| {
            share
                .name
                .trim_end_matches('$')
                .eq_ignore_ascii_case("veeam")
        }) {
            return Err(ControlProblem::new(
                "veeam_name_conflict",
                "Die bestehende SMB-Freigabe veeam muss zuerst umbenannt werden",
            ));
        }
        if !dry_run() {
            if !repository_mount_is_active() {
                return Err(ControlProblem::new(
                    "repository_mount_unavailable",
                    "Veeam benötigt ein gemountetes Repository",
                ));
            }
            if !Path::new("/usr/share/fastdup/veeam-rootfs.tar.gz").is_file() {
                return Err(ControlProblem::new(
                    "veeam_image_missing",
                    "Das lokal gebaute Veeam-Containerimage fehlt",
                ));
            }
            run_process("systemctl", &["stop", crate::veeam::UNIT])?;
            if let Err(error) = sync_share_capacities(&shares, Some(settings)) {
                let _ = sync_share_capacities(&shares, current.as_ref());
                return Err(error);
            }
        }
        if let Err(error) = self.store.save_veeam(settings) {
            if !dry_run() {
                let _ = sync_share_capacities(&shares, current.as_ref());
            }
            return Err(ControlProblem::new("veeam_conflict", error.to_string()));
        }
        if !dry_run() {
            crate::veeam::provision(settings, password)?;
        }
        Ok(if settings.hardened_immutability {
            "Veeam-Servicecontainer mit Fast Clone und Hardened-Immutability-Autorität provisioniert."
        } else {
            "Veeam-Servicecontainer mit Fast-Clone-Adapter provisioniert."
        }
        .into())
    }

    fn start_repository(&self) -> Result<(), ControlProblem> {
        if dry_run() {
            return Ok(());
        }
        let binding = self
            .store
            .repository_binding()
            .map_err(problem("binding_failed"))?
            .ok_or_else(|| {
                ControlProblem::new(
                    "repository_uninitialized",
                    "Repository ist nicht initialisiert",
                )
            })?;
        ensure_filesystem_mounted(&binding.metadata_uuid, Path::new(METADATA_ROOT))?;
        ensure_filesystem_mounted(&binding.data_uuid, Path::new(DATA_ROOT))?;
        systemctl("start", REPOSITORY_UNIT)?;
        let shares = self.store.shares().map_err(problem("shares_failed"))?;
        let deadline = std::time::Instant::now() + REPOSITORY_START_TIMEOUT;
        loop {
            match sync_share_capacities(
                &shares,
                self.store
                    .veeam()
                    .map_err(problem("veeam_settings"))?
                    .as_ref(),
            ) {
                Ok(()) => {
                    apply_samba(&self.samba, &shares)?;
                    return Ok(());
                }
                Err(_) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(error) => {
                    // A response deadline is not evidence of failed recovery.
                    // Keep a still-running Runtime alive so a large repository
                    // can finish its independent proof after this Job returns.
                    if !repository_mount_is_active()
                        && run_process("systemctl", &["is-active", REPOSITORY_UNIT]).is_ok()
                    {
                        return Err(ControlProblem::new(
                            "repository_start_pending",
                            "Repository-Recovery läuft weiter; der Mount wird nach Abschluss automatisch verfügbar",
                        ));
                    }
                    return Err(error);
                }
            }
        }
    }

    fn activate_share_configuration(&self, shares: &[ShareSettings]) -> Result<(), ControlProblem> {
        // Rendering validates every identifier before it becomes a directory
        // name, a management-socket policy, or Samba configuration.
        SambaConfig::render(shares).map_err(problem("samba_invalid"))?;
        let online = self
            .store
            .repository_binding()
            .map_err(problem("binding_failed"))?
            .is_some_and(|binding| binding.state == RepositoryState::Online);
        if online && !dry_run() {
            sync_share_capacities(
                shares,
                self.store
                    .veeam()
                    .map_err(problem("veeam_settings"))?
                    .as_ref(),
            )?;
        }
        apply_samba(&self.samba, shares)
    }

    fn resolve_pair(
        &self,
        metadata_id: &str,
        data_id: &str,
        revision: &str,
    ) -> Result<(crate::BlockTarget, crate::BlockTarget), ControlProblem> {
        let targets = self
            .inventory
            .discover()
            .map_err(problem("inventory_failed"))?;
        if targets
            .first()
            .is_none_or(|target| target.inventory_revision != revision)
        {
            return Err(ControlProblem::new(
                "inventory_changed",
                "Die Laufwerksliste hat sich geändert; bitte neu auswählen",
            ));
        }
        let metadata = targets
            .iter()
            .find(|target| target.stable_id == metadata_id)
            .cloned()
            .ok_or_else(|| {
                ControlProblem::new("target_missing", "Metadata-Target ist nicht mehr vorhanden")
            })?;
        let data = targets
            .iter()
            .find(|target| target.stable_id == data_id)
            .cloned()
            .ok_or_else(|| {
                ControlProblem::new("target_missing", "DATA-Target ist nicht mehr vorhanden")
            })?;
        if metadata.stable_id == data.stable_id || !metadata.eligible || !data.eligible {
            return Err(ControlProblem::new(
                "target_ineligible",
                "Targets sind nicht getrennt und frei verwendbar",
            ));
        }
        let metadata_backing = metadata
            .backing_disks
            .iter()
            .map(|disk| &disk.stable_id)
            .collect::<BTreeSet<_>>();
        if data
            .backing_disks
            .iter()
            .any(|disk| metadata_backing.contains(&disk.stable_id))
        {
            return Err(ControlProblem::new(
                "shared_backing_disk",
                "Metadata und DATA teilen ein physisches Backing Device",
            ));
        }
        Ok((metadata, data))
    }

    fn provision(
        &self,
        metadata_id: &str,
        data_id: &str,
        revision: &str,
    ) -> Result<(), ControlProblem> {
        let (metadata, data) = self.resolve_pair(metadata_id, data_id, revision)?;
        if dry_run() {
            let binding = RepositoryBinding {
                metadata_target: metadata.stable_id,
                data_target: data.stable_id,
                metadata_uuid: "dry-run-metadata".to_owned(),
                data_uuid: "dry-run-data".to_owned(),
                metadata_kernel_name: metadata.kernel_name,
                data_kernel_name: data.kernel_name,
                state: RepositoryState::Online,
            };
            return self
                .store
                .set_repository_binding(&binding)
                .map_err(problem("binding_failed"));
        }
        self.store
            .audit(
                "admin",
                "provision",
                "started",
                "destructive target initialization",
            )
            .map_err(problem("audit_failed"))?;
        self.store
            .begin_provisioning(&metadata.stable_id, &data.stable_id)
            .map_err(problem("provisioning_incomplete"))?;
        let metadata_partition = format_target(&metadata.path, "FASTDUP_META")?;
        self.store
            .advance_provisioning("metadata_formatted")
            .map_err(problem("provisioning_journal"))?;
        let data_partition = format_target(&data.path, "FASTDUP_DATA")?;
        self.store
            .advance_provisioning("data_formatted")
            .map_err(problem("provisioning_journal"))?;
        let metadata_uuid = block_uuid(&metadata_partition)?;
        let data_uuid = block_uuid(&data_partition)?;
        mount_filesystem(&metadata_uuid, Path::new(METADATA_ROOT))?;
        mount_filesystem(&data_uuid, Path::new(DATA_ROOT))?;
        self.store
            .advance_provisioning("filesystems_mounted")
            .map_err(problem("provisioning_journal"))?;
        std::fs::create_dir_all(POSIX_MOUNT).map_err(problem("mount_directory"))?;
        let metadata_storage =
            FsStorageIo::open(METADATA_ROOT).map_err(problem("metadata_open"))?;
        let data_storage = FsStorageIo::open(DATA_ROOT).map_err(problem("data_open"))?;
        AppliancePoolBinding::initialize_or_open_filesystem(&metadata_storage, &data_storage)
            .map_err(problem("pool_identity"))?;
        self.store
            .advance_provisioning("pool_identity_initialized")
            .map_err(problem("provisioning_journal"))?;
        let binding = RepositoryBinding {
            metadata_target: metadata.stable_id,
            data_target: data.stable_id,
            metadata_uuid,
            data_uuid,
            metadata_kernel_name: metadata.kernel_name,
            data_kernel_name: data.kernel_name,
            state: RepositoryState::Unmounted,
        };
        self.store
            .set_repository_binding(&binding)
            .map_err(problem("binding_failed"))?;
        write_runtime_environment(&self.store.settings().map_err(problem("settings_failed"))?)?;
        if let Err(error) = self.start_repository() {
            let _ = self.set_state(repository_start_error_state(&error));
            return Err(error);
        }
        self.set_state(RepositoryState::Online)?;
        self.store
            .finish_provisioning()
            .map_err(problem("provisioning_journal"))
    }

    fn adopt(
        &self,
        metadata_id: &str,
        data_id: &str,
        revision: &str,
    ) -> Result<(), ControlProblem> {
        let (metadata, data) = self.resolve_pair(metadata_id, data_id, revision)?;
        if metadata.filesystem.as_deref() != Some("xfs")
            || data.filesystem.as_deref() != Some("xfs")
        {
            return Err(ControlProblem::new(
                "unsupported_filesystem",
                "Beide vorhandenen Pools müssen XFS verwenden",
            ));
        }
        let metadata_uuid = block_uuid(Path::new(&metadata.path))?;
        let data_uuid = block_uuid(Path::new(&data.path))?;
        if !dry_run() {
            mount_filesystem(&metadata_uuid, Path::new(METADATA_ROOT))?;
            mount_filesystem(&data_uuid, Path::new(DATA_ROOT))?;
            let metadata_storage =
                FsStorageIo::open(METADATA_ROOT).map_err(problem("metadata_open"))?;
            let data_storage = FsStorageIo::open(DATA_ROOT).map_err(problem("data_open"))?;
            AppliancePoolBinding::audit_filesystem(&metadata_storage, &data_storage)
                .map_err(problem("pool_identity"))?;
        }
        self.store
            .set_repository_binding(&RepositoryBinding {
                metadata_target: metadata.stable_id,
                data_target: data.stable_id,
                metadata_uuid,
                data_uuid,
                metadata_kernel_name: metadata.kernel_name,
                data_kernel_name: data.kernel_name,
                state: RepositoryState::Unmounted,
            })
            .map_err(problem("binding_failed"))?;
        Ok(())
    }

    fn offline_scrub(&self) -> Result<String, ControlProblem> {
        let was_online = self
            .store
            .repository_binding()
            .map_err(problem("binding_failed"))?
            .is_some_and(|binding| binding.state == RepositoryState::Online);
        if was_online {
            stop_share_backend_best_effort();
            systemctl("stop", REPOSITORY_UNIT)?;
        }
        self.set_state(RepositoryState::Scrubbing)?;
        if let Err(error) = maintenance("scrub") {
            self.set_state(RepositoryState::Error)?;
            return Err(error);
        }
        if was_online {
            if let Err(error) = self.start_repository() {
                let _ = self.set_state(repository_start_error_state(&error));
                return Err(error);
            }
            self.set_state(RepositoryState::Online)?;
        } else {
            self.set_state(RepositoryState::Unmounted)?;
        }
        Ok("Offline-Scrub erfolgreich abgeschlossen".to_owned())
    }

    fn online_gc_now(&self) -> Result<String, ControlProblem> {
        let online = self
            .store
            .repository_binding()
            .map_err(problem("binding_failed"))?
            .is_some_and(|binding| binding.state == RepositoryState::Online);
        if !online {
            return Err(ControlProblem::new(
                "repository_not_online",
                "Online-GC benötigt ein online Repository",
            ));
        }
        let response = fastdup_appliance::request_online_gc_now(Path::new(METADATA_ROOT))
            .map_err(problem("online_gc_failed"))?
            .trim_end()
            .to_owned();
        if response.contains("online_gc_ok=false") {
            return Err(ControlProblem::new("online_gc_failed", response));
        }
        Ok(response)
    }

    fn set_state(&self, state: RepositoryState) -> Result<(), ControlProblem> {
        let mut binding = self
            .store
            .repository_binding()
            .map_err(problem("binding_failed"))?
            .ok_or_else(|| {
                ControlProblem::new(
                    "repository_uninitialized",
                    "Repository ist nicht initialisiert",
                )
            })?;
        binding.state = state;
        self.store
            .set_repository_binding(&binding)
            .map_err(problem("binding_failed"))
    }

    pub fn handle_request(self: &Arc<Self>, request: AgentRequest) -> AgentResponse {
        let request_id = request.request_id.clone();
        let result = if request.version == AGENT_PROTOCOL_VERSION {
            match request.operation {
                AgentOperation::SambaUsers => {
                    crate::samba_users::list().map(|users| AgentResult::SambaUsers { users })
                }
                AgentOperation::CreateSambaUser { request } => {
                    static ACCOUNTS: Mutex<()> = Mutex::new(());
                    let _guard = ACCOUNTS
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    crate::samba_users::create(&request).map(|()| AgentResult::SambaUserCreated)
                }

                AgentOperation::Inspect => self.inspect().map(|snapshot| AgentResult::Snapshot {
                    snapshot: Box::new(snapshot),
                }),
                AgentOperation::Submit {
                    command,
                    idempotency_key,
                } => self
                    .submit(command, &idempotency_key)
                    .map(|job| AgentResult::Job { job }),
            }
        } else {
            Err(ControlProblem::new(
                "protocol_version",
                "Unsupported agent protocol version",
            ))
        };
        AgentResponse {
            version: AGENT_PROTOCOL_VERSION,
            request_id,
            result,
        }
    }
}

impl Drop for AgentRuntime {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
    }
}

fn update_job(
    runtime: &AgentRuntime,
    job: &mut JobStatus,
    state: JobState,
    progress: u16,
    message: &str,
) {
    job.state = state;
    job.progress_basis_points = progress;
    message.clone_into(&mut job.message);
    job.updated_at = unix_seconds();
    let _ = runtime.store.update_job(job);
    let _ = runtime.events.send(ControlEvent::Job { job: job.clone() });
}

fn command_name(command: &Command) -> &'static str {
    match command {
        Command::ConfigureVeeam { .. } => "configure_veeam",
        Command::StartVeeam => "start_veeam",
        Command::StopVeeam => "stop_veeam",
        Command::Provision { .. } => "provision",
        Command::Adopt { .. } => "adopt",
        Command::Mount => "mount",
        Command::Unmount => "unmount",
        Command::OfflineScrub => "offline_scrub",
        Command::GcNow => "gc_now",
        Command::UpdateSettings { .. } => "update_settings",
        Command::UpsertShare { .. } => "upsert_share",
        Command::DeleteShare { .. } => "delete_share",
    }
}

fn validate_settings(settings: &mut crate::RepositorySettings) -> Result<(), ControlProblem> {
    if settings.pressure_low_basis_points >= settings.pressure_high_basis_points
        || settings.pressure_high_basis_points > 10_000
    {
        return Err(ControlProblem::new(
            "invalid_gc_pressure",
            "GC Low Watermark muss unter High Watermark liegen",
        ));
    }
    if settings
        .maintenance_window_utc
        .as_ref()
        .is_some_and(|window| window.len() != 11 || window.as_bytes().get(5) != Some(&b'-'))
    {
        return Err(ControlProblem::new(
            "invalid_gc_window",
            "Wartungsfenster muss HH:MM-HH:MM verwenden",
        ));
    }
    settings.small_file_extensions = fastdup_posix::validate_small_file_extensions(
        &settings.small_file_extensions,
    )
    .map_err(|error| {
        ControlProblem::new(
            "invalid_small_file_extension",
            format!("Ungültige Small-File-Endung: {error}"),
        )
    })?;
    Ok(())
}

fn apply_samba(samba: &SambaConfig, shares: &[ShareSettings]) -> Result<(), ControlProblem> {
    if dry_run() {
        SambaConfig::render(shares)
            .map(|_| ())
            .map_err(problem("samba_invalid"))
    } else {
        crate::firewall::ensure_smb(shares.len())?;
        samba.apply(shares).map_err(problem("samba_apply"))
    }
}

fn dry_run() -> bool {
    std::env::var_os("FASTDUP_AGENT_DRY_RUN").is_some()
}

fn systemctl(action: &str, unit: &str) -> Result<(), ControlProblem> {
    if dry_run() {
        return Ok(());
    }
    run_process("systemctl", &[action, unit]).map(|_| ())
}

fn stop_share_backend_best_effort() {
    let _ = run_process("systemctl", &["stop", crate::veeam::UNIT]);
    if dry_run() {
        return;
    }
    if let Err(error) = SambaConfig::stop_service() {
        eprintln!("warning=smb_backend_stop_failed error={error}");
    }
}

fn maintenance(operation: &str) -> Result<(), ControlProblem> {
    let unit = maintenance_unit(operation)?;
    if dry_run() {
        return Ok(());
    }
    // Offline repository work belongs to the storage slice.  Running it as an
    // agent child would charge it to the management plane's 1 GiB and one-CPU
    // budget and turn a UI containment policy into a scrub limit.
    systemctl("start", unit)
}

fn maintenance_unit(operation: &str) -> Result<&'static str, ControlProblem> {
    match operation {
        "scrub" => Ok(SCRUB_UNIT),
        "rebuild-pool-indexes" => Ok("fastdup-maintenance@rebuild-pool-indexes.service"),
        _ => Err(ControlProblem::new(
            "unsupported_maintenance",
            "Nicht unterstützte Offline-Wartung",
        )),
    }
}

fn format_target(target: &str, label: &str) -> Result<PathBuf, ControlProblem> {
    run_process("wipefs", &["--all", "--force", target])?;
    let mut child = ProcessCommand::new("sfdisk")
        .args(["--wipe", "always", target])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(problem("sfdisk_start"))?;
    child
        .stdin
        .take()
        .ok_or_else(|| ControlProblem::new("sfdisk_stdin", "sfdisk stdin unavailable"))?
        .write_all(b"label: gpt\n,;\n")
        .map_err(problem("sfdisk_write"))?;
    let output = child.wait_with_output().map_err(problem("sfdisk_wait"))?;
    if !output.status.success() {
        return Err(ControlProblem::new(
            "sfdisk_failed",
            String::from_utf8_lossy(&output.stderr).trim(),
        ));
    }
    run_process("udevadm", &["settle"])?;
    let listing = run_process("lsblk", &["-nrpo", "PATH,TYPE", target])?;
    let partition = listing
        .lines()
        .filter_map(|line| line.split_once(' '))
        .find_map(|(path, kind)| (kind.trim() == "part").then(|| PathBuf::from(path)))
        .ok_or_else(|| {
            ControlProblem::new("partition_missing", "Neue Partition wurde nicht erkannt")
        })?;
    let path = partition.to_string_lossy().into_owned();
    run_process("mkfs.xfs", &["-f", "-L", label, &path])?;
    Ok(partition)
}

fn block_uuid(path: &Path) -> Result<String, ControlProblem> {
    let path = path.to_string_lossy();
    let value = run_process("blkid", &["-s", "UUID", "-o", "value", &path])?;
    let value = value.trim();
    if value.is_empty() {
        Err(ControlProblem::new(
            "uuid_missing",
            "Blockgerät besitzt keine UUID",
        ))
    } else {
        Ok(value.to_owned())
    }
}

fn mount_filesystem(uuid: &str, target: &Path) -> Result<(), ControlProblem> {
    std::fs::create_dir_all(target).map_err(problem("mount_directory"))?;
    let target = target.to_string_lossy();
    run_process(
        "mount",
        &[
            "-t",
            "xfs",
            "-o",
            "noatime,nodev,nosuid,prjquota",
            &format!("UUID={uuid}"),
            &target,
        ],
    )?;
    Ok(())
}

fn ensure_filesystem_mounted(uuid: &str, target: &Path) -> Result<(), ControlProblem> {
    if filesystem_mount_uuid(target).as_deref() == Some(uuid) {
        return Ok(());
    }
    if filesystem_mount_uuid(target).is_some() {
        return Err(ControlProblem::new(
            "mount_target_occupied",
            format!(
                "Der Mountpoint {} ist bereits mit einem anderen Dateisystem belegt",
                target.display()
            ),
        ));
    }
    mount_filesystem(uuid, target)?;
    if filesystem_mount_uuid(target).as_deref() != Some(uuid) {
        return Err(ControlProblem::new(
            "mount_not_visible",
            format!(
                "XFS-Mount {} ist im Host-Mount-Namespace nicht sichtbar",
                target.display()
            ),
        ));
    }
    Ok(())
}

fn filesystem_mount_uuid(target: &Path) -> Option<String> {
    let target = target.to_string_lossy();
    let output = run_process("findmnt", &["-rn", "-T", &target, "-o", "UUID,TARGET"]).ok()?;
    output.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        let uuid = fields.next()?;
        let mounted_target = fields.next()?;
        (mounted_target == target && uuid != "-").then(|| uuid.to_owned())
    })
}

fn write_runtime_environment(settings: &crate::RepositorySettings) -> Result<(), ControlProblem> {
    if dry_run() {
        return Ok(());
    }
    let path = Path::new(RUNTIME_ENV);
    let parent = path
        .parent()
        .ok_or_else(|| ControlProblem::new("runtime_path", "Runtime environment has no parent"))?;
    std::fs::create_dir_all(parent).map_err(problem("runtime_directory"))?;
    let stage = path.with_extension("staged");
    let reduction = match settings.advanced_reduction {
        AdvancedReduction::Off => "off",
        AdvancedReduction::DependentV1 => "dependent-v1",
    };
    let mut file = std::fs::File::create(&stage).map_err(problem("runtime_write"))?;
    writeln!(file, "FASTDUP_ADVANCED_REDUCTION={reduction}").map_err(problem("runtime_write"))?;
    writeln!(
        file,
        "FASTDUP_ONLINE_GC_ENABLED={}",
        u8::from(settings.online_gc_enabled)
    )
    .map_err(problem("runtime_write"))?;
    writeln!(
        file,
        "FASTDUP_ONLINE_GC_PRESSURE_LOW_BASIS_POINTS={}",
        settings.pressure_low_basis_points
    )
    .map_err(problem("runtime_write"))?;
    writeln!(
        file,
        "FASTDUP_ONLINE_GC_PRESSURE_HIGH_BASIS_POINTS={}",
        settings.pressure_high_basis_points
    )
    .map_err(problem("runtime_write"))?;
    writeln!(
        file,
        "FASTDUP_SMALL_FILE_POLICY_REVISION=settings-{}",
        settings.revision
    )
    .map_err(problem("runtime_write"))?;
    writeln!(
        file,
        "FASTDUP_SMALL_FILE_EXTENSIONS={}",
        settings.small_file_extensions.join(",")
    )
    .map_err(problem("runtime_write"))?;
    if let Some(window) = &settings.maintenance_window_utc {
        writeln!(file, "FASTDUP_ONLINE_GC_DAILY_WINDOW_UTC={window}")
            .map_err(problem("runtime_write"))?;
    }
    file.sync_all().map_err(problem("runtime_sync"))?;
    std::fs::rename(stage, path).map_err(problem("runtime_publish"))?;
    std::fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(problem("runtime_sync"))
}

fn mounted_pool_usage(root: &str) -> Option<(u64, u64)> {
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    if !mounts
        .lines()
        .any(|line| line.split_whitespace().nth(4) == Some(root))
    {
        return None;
    }
    crate::telemetry::filesystem_usage(Path::new(root))
}

fn read_frontend_counters() -> Option<RuntimeFrontendCounters> {
    let mut stream = StdUnixStream::connect(MANAGEMENT_SOCKET).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_millis(400)))
        .ok()?;
    stream
        .set_write_timeout(Some(Duration::from_millis(400)))
        .ok()?;
    stream
        .write_all(br#"{"version":1,"operation":{"kind":"inspect"}}"#)
        .ok()?;
    stream.shutdown(Shutdown::Write).ok()?;
    let mut response = Vec::new();
    stream.take(64 * 1_024).read_to_end(&mut response).ok()?;
    let response: serde_json::Value = serde_json::from_slice(&response).ok()?;
    parse_frontend_counters(&response)
}

fn parse_frontend_counters(response: &serde_json::Value) -> Option<RuntimeFrontendCounters> {
    if response.get("ok")?.as_bool()? {
        Some(RuntimeFrontendCounters {
            integrity_failed: response
                .pointer("/frontend/integrity_failed")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            logical_allocated_bytes: response
                .pointer("/frontend/logical_allocated_bytes")
                .and_then(serde_json::Value::as_u64),
            logical_observed_at: response
                .pointer("/frontend/logical_allocated_observed_at")
                .and_then(serde_json::Value::as_u64),
            details: crate::detail_telemetry::parse_details(response.get("frontend")?),
            read_bytes: response.pointer("/frontend/read_bytes")?.as_u64()?,
            write_bytes: response.pointer("/frontend/write_bytes")?.as_u64()?,
            exact_hit_bytes: response.pointer("/frontend/exact_hit_bytes")?.as_u64()?,
            new_chunk_bytes: response.pointer("/frontend/new_chunk_bytes")?.as_u64()?,
            // Older runtimes omit the ingest counters; that stays unavailable, not zero.
            ingest_reduction: response
                .pointer("/frontend/logical_chunk_bytes")
                .and_then(serde_json::Value::as_u64)
                .zip(
                    response
                        .pointer("/frontend/physical_container_bytes")
                        .and_then(serde_json::Value::as_u64),
                )
                .map(|(logical_chunk_bytes, physical_container_bytes)| {
                    crate::IngestReductionTelemetry {
                        logical_chunk_bytes,
                        physical_container_bytes,
                    }
                }),
            presented_capacity_revision: response
                .get("presented_capacity_revision")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        })
    } else {
        None
    }
}

fn share_capacity_revision(
    shares: &[ShareSettings],
    veeam: Option<&crate::VeeamSettings>,
    identity: Option<crate::veeam::ImmutabilityIdentity>,
) -> String {
    let mut shares = shares.iter().collect::<Vec<_>>();
    shares.sort_by(|left, right| left.id.cmp(&right.id));
    let mut digest = Sha256::new();
    digest.update(b"fastdup-presented-capacity-v1\0");
    for share in shares {
        digest.update(share.id.as_bytes());
        digest.update([0]);
        digest.update([match share.advanced_reduction {
            None => 0,
            Some(AdvancedReduction::Off) => 1,
            Some(AdvancedReduction::DependentV1) => 2,
        }]);
        if let Some(capacity) = share.logical_quota {
            digest.update(capacity.bytes().unwrap_or_default().to_le_bytes());
        } else {
            digest.update(0_u64.to_le_bytes());
        }
    }
    if let Some(veeam) = veeam {
        digest.update(b"\0veeam-root-v6\0");
        digest.update([u8::from(
            veeam.advanced_reduction == AdvancedReduction::DependentV1,
        )]);
        digest.update([u8::from(veeam.hardened_immutability)]);
        digest.update(
            veeam
                .logical_quota
                .and_then(crate::LogicalQuota::bytes)
                .unwrap_or_default()
                .to_le_bytes(),
        );
        digest.update(
            identity
                .map_or(0, |value| value.authority_uid)
                .to_le_bytes(),
        );
        digest.update(
            identity
                .map_or(0, |value| value.authority_gid)
                .to_le_bytes(),
        );
        digest.update(identity.map_or(0, |value| value.writer_uid).to_le_bytes());
        digest.update(identity.map_or(0, |value| value.writer_gid).to_le_bytes());
        digest.update(identity.map_or(0, |value| value.handoff_uid).to_le_bytes());
        digest.update(identity.map_or(0, |value| value.handoff_gid).to_le_bytes());
    }
    let mut revision = String::with_capacity(64);
    for byte in digest.finalize() {
        write!(&mut revision, "{byte:02x}").expect("writing to a String is infallible");
    }
    revision
}

fn sync_share_capacities(
    shares: &[ShareSettings],
    veeam: Option<&crate::VeeamSettings>,
) -> Result<(), ControlProblem> {
    sync_share_capacities_with_handoff(shares, veeam, resolved_veeam_handoff(veeam))
}

fn resolved_veeam_handoff(
    veeam: Option<&crate::VeeamSettings>,
) -> Option<crate::veeam::ImmutabilityIdentity> {
    veeam
        .filter(|settings| settings.hardened_immutability)
        .and_then(|_| crate::veeam::immutability_identity())
}

fn sync_share_capacities_with_handoff(
    shares: &[ShareSettings],
    veeam: Option<&crate::VeeamSettings>,
    identity: Option<crate::veeam::ImmutabilityIdentity>,
) -> Result<(), ControlProblem> {
    if !repository_mount_is_active() {
        return Err(ControlProblem::new(
            "repository_mount_unavailable",
            "Repository-Mount ist für die Share-Aktivierung nicht verfügbar",
        ));
    }
    let mut rules = Vec::new();
    let mut reduction_rules = Vec::new();
    let mut immutability_rules = Vec::new();
    for share in shares {
        let path = SambaConfig::share_path(share);
        SambaConfig::prepare_share_directory(share).map_err(problem("share_directory"))?;
        if let Some(policy) = share.advanced_reduction {
            reduction_rules.push(serde_json::json!({
                "inode": std::fs::metadata(&path).map_err(problem("share_directory"))?.ino(),
                "enabled": policy == AdvancedReduction::DependentV1,
            }));
        }
        if let Some(capacity) = share.logical_quota {
            let capacity_bytes = capacity.bytes().ok_or_else(|| {
                ControlProblem::new(
                    "share_capacity_invalid",
                    "Share-Kapazität überschreitet den unterstützten Bereich",
                )
            })?;
            let inode = std::fs::metadata(&path)
                .map_err(problem("share_directory"))?
                .ino();
            rules.push(serde_json::json!({
                "inode": inode,
                "capacity_bytes": capacity_bytes,
            }));
        }
    }
    if let Some(veeam) = veeam {
        veeam.validate()?;
        crate::veeam::prepare_directory().map_err(problem("veeam_directory"))?;
        let inode = std::fs::metadata(crate::veeam::DIRECTORY)
            .map_err(problem("veeam_directory"))?
            .ino();
        reduction_rules.push(serde_json::json!({"inode": inode, "enabled": veeam.advanced_reduction == AdvancedReduction::DependentV1}));
        if veeam.hardened_immutability
            && let Some(identity) = identity
        {
            for protected_root in [
                crate::veeam::DIRECTORY,
                crate::veeam::IMMUTABILITY_STATE_DIRECTORY,
            ] {
                let protected_inode = std::fs::metadata(protected_root)
                    .map_err(problem("veeam_directory"))?
                    .ino();
                immutability_rules.push(serde_json::json!({
                    "inode": protected_inode,
                    "authority_uid": identity.authority_uid,
                    "authority_gid": identity.authority_gid,
                    "writer_uid": identity.writer_uid,
                    "writer_gid": identity.writer_gid,
                    "handoff_uid": identity.handoff_uid,
                    "handoff_gid": identity.handoff_gid,
                }));
            }
        }
        if let Some(quota) = veeam.logical_quota {
            rules.push(serde_json::json!({"inode":inode, "capacity_bytes":quota.bytes()}));
        }
    }
    let revision = share_capacity_revision(shares, veeam, identity);
    send_management_operation(&serde_json::json!({
        "kind": "update_presented_capacities",
        "revision": revision,
        "rules": rules,
        "reduction_rules": reduction_rules,
        "immutability_rules": immutability_rules,
    }))?;
    persist_share_capacity_manifest(&revision, &rules, &reduction_rules, &immutability_rules)?;
    Ok(())
}

fn persist_share_capacity_manifest(
    revision: &str,
    rules: &[serde_json::Value],
    reduction_rules: &[serde_json::Value],
    immutability_rules: &[serde_json::Value],
) -> Result<(), ControlProblem> {
    if dry_run() {
        return Ok(());
    }
    let path = Path::new(SHARE_CAPACITY_MANIFEST);
    let parent = path.parent().ok_or_else(|| {
        ControlProblem::new(
            "share_capacity_manifest_path",
            "Share-Kapazitätsmanifest besitzt kein Elternverzeichnis",
        )
    })?;
    std::fs::create_dir_all(parent).map_err(problem("share_capacity_manifest_directory"))?;
    let stage = path.with_extension("staged");
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(&stage)
        .map_err(problem("share_capacity_manifest_write"))?;
    serde_json::to_writer(
        &mut file,
        &serde_json::json!({
            "version": 1,
            "revision": revision,
            "rules": rules,
            "reduction_rules": reduction_rules,
            "immutability_rules": immutability_rules,
        }),
    )
    .map_err(problem("share_capacity_manifest_write"))?;
    file.write_all(b"\n")
        .map_err(problem("share_capacity_manifest_write"))?;
    file.sync_all()
        .map_err(problem("share_capacity_manifest_sync"))?;
    std::fs::rename(&stage, path).map_err(problem("share_capacity_manifest_publish"))?;
    std::fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(problem("share_capacity_manifest_sync"))
}

fn repository_mount_is_active() -> bool {
    let mount = std::fs::metadata(POSIX_MOUNT);
    let parent = Path::new(POSIX_MOUNT).parent().map(std::fs::metadata);
    matches!((mount, parent), (Ok(mount), Some(Ok(parent))) if mount.dev() != parent.dev())
}

fn send_management_operation(
    operation: &serde_json::Value,
) -> Result<serde_json::Value, ControlProblem> {
    let mut stream =
        StdUnixStream::connect(MANAGEMENT_SOCKET).map_err(problem("management_socket"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(problem("management_socket"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .map_err(problem("management_socket"))?;
    let request = serde_json::json!({ "version": 1, "operation": operation });
    serde_json::to_writer(&mut stream, &request).map_err(problem("management_encode"))?;
    stream
        .shutdown(Shutdown::Write)
        .map_err(problem("management_socket"))?;
    let response: serde_json::Value =
        serde_json::from_reader(stream).map_err(problem("management_decode"))?;
    if response.get("ok").and_then(serde_json::Value::as_bool) == Some(true) {
        Ok(response)
    } else {
        Err(ControlProblem::new(
            "management_rejected",
            response
                .get("error")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("FastDup runtime rejected the setting"),
        ))
    }
}

fn send_online_gc_configuration(
    settings: &crate::RepositorySettings,
) -> Result<(), ControlProblem> {
    if dry_run() {
        return Ok(());
    }
    send_management_operation(&serde_json::json!({
        "kind": "update_online_gc",
        "enabled": settings.online_gc_enabled,
        "pressure_low_basis_points": settings.pressure_low_basis_points,
        "pressure_high_basis_points": settings.pressure_high_basis_points,
    }))
    .map(|_| ())
}

fn send_hot_settings_configuration(
    settings: &crate::RepositorySettings,
) -> Result<(), ControlProblem> {
    send_online_gc_configuration(settings)?;
    if dry_run() {
        return Ok(());
    }
    send_management_operation(&serde_json::json!({
        "kind": "update_advanced_reduction_default",
        "enabled": settings.advanced_reduction == AdvancedReduction::DependentV1,
    }))?;
    send_management_operation(&serde_json::json!({
        "kind": "update_small_file_extensions",
        "revision": format!("settings-{}", settings.revision),
        "extensions": settings.small_file_extensions,
    }))
    .map(|_| ())
}

pub(crate) fn run_process(program: &str, arguments: &[&str]) -> Result<String, ControlProblem> {
    let output = ProcessCommand::new(program)
        .args(arguments)
        .output()
        .map_err(problem("command_start"))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(ControlProblem::new(
            "command_failed",
            format!(
                "{program} failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        ))
    }
}

fn problem<E: std::fmt::Display>(code: &'static str) -> impl FnOnce(E) -> ControlProblem {
    move |error| ControlProblem::new(code, error.to_string())
}

fn repository_start_error_state(error: &ControlProblem) -> RepositoryState {
    if error.code == "repository_start_pending" {
        RepositoryState::Mounting
    } else {
        RepositoryState::Error
    }
}

fn require_share_repository(binding: Option<&RepositoryBinding>) -> Result<(), ControlProblem> {
    if binding.is_none_or(|binding| {
        !matches!(
            binding.state,
            RepositoryState::Online | RepositoryState::Unmounted
        )
    }) {
        return Err(ControlProblem::new(
            "repository_uninitialized",
            "Vor dem Anlegen einer Freigabe muss ein Repository eingerichtet werden",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_runtime_clears_online_state_and_stale_throughput() {
        let directory = tempfile::tempdir().unwrap();
        let store = ControlStore::open(&directory.path().join("control.db")).unwrap();
        store
            .set_repository_binding(&RepositoryBinding {
                metadata_target: "meta".into(),
                data_target: "data".into(),
                metadata_uuid: "meta-uuid".into(),
                data_uuid: "data-uuid".into(),
                metadata_kernel_name: "absent-meta".into(),
                data_kernel_name: "absent-data".into(),
                state: RepositoryState::Online,
            })
            .unwrap();
        let runtime = AgentRuntime::new(
            store,
            TelemetryStore::open(&directory.path().join("telemetry.db")).unwrap(),
            SambaConfig::new(directory.path().join("shares.conf")),
            String::new(),
        );
        {
            let mut sampler = runtime.sampler.lock().unwrap();
            sampler.update_frontend_counters(0, 0);
            sampler.update_frontend_counters(1_000_000, 4_000_000);
            assert!(sampler.sample().frontend_write_mbps > 0.0);
        }
        let present = crate::runtime_health::RuntimeHealth {
            mounted: Some(true),
            process: crate::runtime_health::ProcessState::Running,
        };
        let absent = crate::runtime_health::RuntimeHealth {
            mounted: Some(false),
            ..present
        };
        runtime.sample_frontend(None, present);
        assert_eq!(
            runtime.inspect().unwrap().telemetry.repository_state,
            RepositoryState::Online,
            "a missed metrics sample is not mount failure"
        );
        assert!(runtime.inspect().unwrap().telemetry.runtime_issue.is_none());
        runtime.sample_frontend(None, absent);
        let snapshot = runtime.inspect().unwrap();
        assert_eq!(snapshot.telemetry.repository_state, RepositoryState::Error);
        assert_eq!(snapshot.repository.unwrap().state, RepositoryState::Error);
        assert_eq!(snapshot.telemetry.frontend_write_mbps, 0.0);
        assert_eq!(snapshot.telemetry.frontend_read_mbps, 0.0);
        assert!(snapshot.telemetry.details.is_none());
        assert_eq!(
            snapshot.telemetry.runtime_issue,
            Some(crate::RuntimeIssue::Unavailable)
        );
        runtime.sample_frontend(None, absent);
        assert_eq!(
            runtime.store.recent_audit(20).unwrap().len(),
            1,
            "a continuing outage is one event"
        );
        let frontend = |open, failed| {
            parse_frontend_counters(&serde_json::json!({
                "ok":true, "presented_capacity_revision":share_capacity_revision(&[], None, None),
                "frontend": {"mutation_admission_open":open,"integrity_failed":failed,
                    "read_bytes":8_000_000,"write_bytes":10_000_000,
                    "exact_hit_bytes":0,"new_chunk_bytes":0}
            }))
            .unwrap()
        };
        runtime.sample_frontend(Some(&frontend(true, false)), present);
        let recovered = runtime.inspect().unwrap();
        assert_eq!(
            recovered.telemetry.repository_state,
            RepositoryState::Online
        );
        assert_eq!(recovered.repository.unwrap().state, RepositoryState::Online);
        assert_eq!(
            recovered.telemetry.frontend_write_mbps, 0.0,
            "first observation after loss establishes a new baseline"
        );
        assert!(recovered.telemetry.runtime_issue.is_none());
        runtime.sample_frontend(Some(&frontend(false, false)), present);
        let paused = runtime.inspect().unwrap();
        assert_eq!(
            paused.telemetry.repository_state,
            RepositoryState::Online,
            "ordinary write backpressure is not a repository failure"
        );
        assert!(paused.telemetry.runtime_issue.is_none());
        runtime.sample_frontend(Some(&frontend(false, true)), present);
        assert_eq!(
            runtime.inspect().unwrap().telemetry.runtime_issue,
            Some(crate::RuntimeIssue::IntegrityFailed)
        );
        runtime.set_state(RepositoryState::Unmounted).unwrap();
        runtime.sample_frontend(None, absent);
        let unmounted = runtime.inspect().unwrap();
        assert_eq!(
            unmounted.telemetry.repository_state,
            RepositoryState::Unmounted
        );
        assert!(unmounted.telemetry.runtime_issue.is_none());
    }

    #[test]
    fn startup_deadline_keeps_pending_recovery_distinct_from_failure() {
        let pending = ControlProblem::new("repository_start_pending", "still verifying");
        assert_eq!(
            repository_start_error_state(&pending),
            RepositoryState::Mounting
        );
        let failure = ControlProblem::new("command_failed", "runtime exited");
        assert_eq!(
            repository_start_error_state(&failure),
            RepositoryState::Error
        );
    }

    #[test]
    fn share_creation_requires_a_repository() {
        let directory = tempfile::tempdir().unwrap();
        let store = ControlStore::open(&directory.path().join("control.db")).unwrap();
        let runtime = AgentRuntime::new(
            store.clone(),
            TelemetryStore::open(&directory.path().join("telemetry.db")).unwrap(),
            SambaConfig::new(directory.path().join("shares.conf")),
            String::new(),
        );
        let share: ShareSettings = serde_json::from_value(serde_json::json!({
            "id":"test", "revision":0, "name":"test", "description":"", "enabled":true,
            "hidden":false, "readOnly":false, "guestAccess":false, "encryption":"desired",
            "accessBasedEnumeration":true, "allowedUsers":[], "allowedGroups":[]
        }))
        .unwrap();
        let error = runtime
            .execute_command(Command::UpsertShare {
                expected_revision: None,
                share,
            })
            .unwrap_err();
        assert_eq!(error.code, "repository_uninitialized");
        assert_eq!(
            store.shares().unwrap(),
            [] as [crate::shares::ShareSettings; 0]
        );
        assert!(!directory.path().join("shares.conf").exists());
    }

    #[test]
    fn mount_owners_share_the_host_mount_namespace() {
        const AGENT_UNIT: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../packaging/systemd/fastdup-agent.service"
        ));
        const REPOSITORY_UNIT: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../packaging/systemd/fastdup-repository.service"
        ));

        for (name, unit) in [("agent", AGENT_UNIT), ("repository", REPOSITORY_UNIT)] {
            for isolation in [
                "ProtectSystem=",
                "ProtectHome=",
                "PrivateTmp=",
                "ReadWritePaths=",
            ] {
                assert!(
                    !unit.lines().any(|line| line.starts_with(isolation)),
                    "{name} creates or consumes host-visible mounts and cannot use {isolation}"
                );
            }
        }
    }

    #[test]
    fn repository_stop_releases_smb_before_the_runtime_unmounts() {
        const REPOSITORY_UNIT: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../packaging/systemd/fastdup-repository.service"
        ));
        const SMB_DEPENDENCY: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../packaging/systemd/smb.service.d/20-fastdup.conf"
        ));
        assert!(
            REPOSITORY_UNIT
                .lines()
                .any(|line| line == "Before=smb.service")
        );
        assert!(
            !REPOSITORY_UNIT
                .lines()
                .any(|line| line.starts_with("ExecStopPre=")),
            "this systemd release does not recognize ExecStopPre"
        );
        assert!(
            SMB_DEPENDENCY
                .lines()
                .any(|line| line == "PartOf=fastdup-repository.service")
        );
        assert!(
            SMB_DEPENDENCY
                .lines()
                .any(|line| line == "After=fastdup-repository.service")
        );
        assert!(
            SMB_DEPENDENCY
                .lines()
                .any(|line| line == "ConditionPathIsMountPoint=/srv/fastdup/repository")
        );
        assert!(
            SMB_DEPENDENCY
                .lines()
                .any(|line| line == "TimeoutStopSec=30s")
        );
    }

    #[test]
    fn gc_pressure_is_fail_closed() {
        let mut settings = crate::RepositorySettings {
            pressure_low_basis_points: 9_500,
            pressure_high_basis_points: 9_000,
            ..crate::RepositorySettings::default()
        };
        assert!(validate_settings(&mut settings).is_err());
    }

    #[test]
    fn small_file_extensions_are_canonicalized_and_bounded() {
        let mut settings = crate::RepositorySettings {
            small_file_extensions: vec![".XML".to_owned(), ".tar.gz".to_owned(), ".xml".to_owned()],
            ..crate::RepositorySettings::default()
        };
        validate_settings(&mut settings).expect("valid suffix settings");
        assert_eq!(settings.small_file_extensions, [".tar.gz", ".xml"]);

        settings.small_file_extensions = vec!["xml".to_owned()];
        assert!(validate_settings(&mut settings).is_err());
    }

    #[test]
    fn offline_maintenance_is_a_fixed_storage_job() {
        assert_eq!(maintenance_unit("scrub").unwrap(), SCRUB_UNIT);
        assert_eq!(
            maintenance_unit("rebuild-pool-indexes").unwrap(),
            "fastdup-maintenance@rebuild-pool-indexes.service"
        );
        assert!(maintenance_unit("arbitrary-command").is_err());
    }

    #[test]
    fn share_capacity_revision_is_order_independent_and_capacity_sensitive() {
        assert_eq!(
            share_capacity_revision(&[], None, None),
            "070924b5f1601bc8cffce2155058c45eaba1e5bf6aa60ecce50d3cbd21908383"
        );
        let mut first = test_share("one");
        let second = test_share("two");
        let initial = share_capacity_revision(&[first.clone(), second.clone()], None, None);
        assert_eq!(
            initial,
            share_capacity_revision(&[second.clone(), first.clone()], None, None)
        );
        first.logical_quota = Some(crate::LogicalQuota {
            value: 10,
            unit: crate::CapacityUnit::Tb,
        });
        assert_ne!(
            initial,
            share_capacity_revision(&[first, second], None, None)
        );
    }

    fn test_share(id: &str) -> ShareSettings {
        ShareSettings {
            advanced_reduction: None,
            id: id.to_owned(),
            revision: 1,
            name: id.to_owned(),
            description: String::new(),
            enabled: true,
            hidden: false,
            read_only: false,
            guest_access: false,
            encryption: crate::SmbEncryption::Desired,
            access_based_enumeration: true,
            allowed_users: Vec::new(),
            allowed_groups: Vec::new(),
            logical_quota: None,
        }
    }
}
