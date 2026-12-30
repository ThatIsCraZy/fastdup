use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::time::Instant;

use crate::{DiskTelemetry, RepositoryState, SeriesPoint, TelemetrySnapshot};

#[derive(Clone, Copy, Debug, Default)]
struct CpuCounters {
    busy: u64,
    total: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct DiskCounters {
    reads: u64,
    read_sectors: u64,
    writes: u64,
    write_sectors: u64,
    outstanding: u64,
    io_millis: u64,
    weighted_io_millis: Option<u64>,
}

#[derive(Debug)]
pub struct SystemSampler {
    proc_root: PathBuf,
    sys_root: PathBuf,
    previous_cpu: CpuCounters,
    previous_disks: BTreeMap<String, DiskCounters>,
    previous_at: Instant,
    sequence: u64,
    series: VecDeque<SeriesPoint>,
    frontend_read_mbps: f64,
    frontend_write_mbps: f64,
    previous_frontend_bytes: Option<(u64, u64)>,
    previous_frontend_at: Instant,
    exact_hit_bytes: u64,
    new_chunk_bytes: u64,
    repository_state: RepositoryState,
    metadata_kernel_name: Option<String>,
    data_kernel_name: Option<String>,
    data_path: Option<PathBuf>,
}

impl Default for SystemSampler {
    fn default() -> Self {
        Self::new("/proc", "/sys/class/block")
    }
}

impl SystemSampler {
    #[must_use]
    pub fn new(proc_root: impl Into<PathBuf>, sys_root: impl Into<PathBuf>) -> Self {
        Self {
            proc_root: proc_root.into(),
            sys_root: sys_root.into(),
            previous_cpu: CpuCounters::default(),
            previous_disks: BTreeMap::new(),
            previous_at: Instant::now(),
            sequence: 0,
            series: VecDeque::with_capacity(900),
            frontend_read_mbps: 0.0,
            frontend_write_mbps: 0.0,
            previous_frontend_bytes: None,
            previous_frontend_at: Instant::now(),
            exact_hit_bytes: 0,
            new_chunk_bytes: 0,
            repository_state: RepositoryState::Uninitialized,
            metadata_kernel_name: None,
            data_kernel_name: None,
            data_path: None,
        }
    }

    pub fn configure_repository(
        &mut self,
        state: RepositoryState,
        metadata_kernel_name: Option<String>,
        data_kernel_name: Option<String>,
        data_path: Option<PathBuf>,
    ) {
        self.repository_state = state;
        self.metadata_kernel_name = metadata_kernel_name;
        self.data_kernel_name = data_kernel_name;
        self.data_path = data_path;
    }

    pub fn update_frontend_counters(&mut self, read_bytes: u64, write_bytes: u64) {
        let now = Instant::now();
        if let Some((previous_read, previous_write)) = self.previous_frontend_bytes {
            let elapsed = now
                .duration_since(self.previous_frontend_at)
                .as_secs_f64()
                .max(0.001);
            self.frontend_read_mbps =
                read_bytes.saturating_sub(previous_read) as f64 / 1_000_000.0 / elapsed;
            self.frontend_write_mbps =
                write_bytes.saturating_sub(previous_write) as f64 / 1_000_000.0 / elapsed;
        }
        self.previous_frontend_bytes = Some((read_bytes, write_bytes));
        self.previous_frontend_at = now;
    }

    /// A lost Runtime observation invalidates the rate and its counter baseline.
    pub fn clear_frontend_counters(&mut self) {
        self.previous_frontend_bytes = None;
        self.frontend_read_mbps = 0.0;
        self.frontend_write_mbps = 0.0;
        self.exact_hit_bytes = 0;
        self.new_chunk_bytes = 0;
    }

    pub fn update_dedup(&mut self, exact_hit_bytes: u64, new_chunk_bytes: u64) {
        self.exact_hit_bytes = exact_hit_bytes;
        self.new_chunk_bytes = new_chunk_bytes;
    }

    pub fn sample(&mut self) -> TelemetrySnapshot {
        let now = Instant::now();
        let elapsed = now
            .duration_since(self.previous_at)
            .as_secs_f64()
            .max(0.001);
        self.previous_at = now;
        self.sequence = self.sequence.saturating_add(1);
        let observed_at = timestamp();
        let cpu = read_cpu(&self.proc_root.join("stat"));
        let cpu_percent = cpu_percent(self.previous_cpu, cpu);
        self.previous_cpu = cpu;
        let ram_percent = read_ram_percent(&self.proc_root.join("meminfo"));
        let mut disks = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.sys_root) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with("loop") || name.starts_with("ram") || name.starts_with("sr") {
                    continue;
                }
                let current = read_disk_counters(&entry.path().join("stat"));
                let previous = self.previous_disks.insert(name.clone(), current);
                disks.push(disk_telemetry(
                    &entry.path(),
                    &name,
                    role_for(
                        &name,
                        self.metadata_kernel_name.as_deref(),
                        self.data_kernel_name.as_deref(),
                    ),
                    previous,
                    current,
                    elapsed,
                ));
            }
        }
        let point = SeriesPoint {
            time: observed_at.clone(),
            read: self.frontend_read_mbps,
            write: self.frontend_write_mbps,
        };
        if self.series.len() == 900 {
            self.series.pop_front();
        }
        self.series.push_back(point);
        let (data_used_bytes, data_capacity_bytes) = self
            .data_path
            .as_deref()
            .and_then(filesystem_usage)
            .unwrap_or((0, 0));
        TelemetrySnapshot {
            history: None,
            workloads: None,
            runtime_issue: None,
            small_file_quota: None,
            storage_usage: None,
            details: None,
            ingest_reduction: None,
            sequence: self.sequence,
            observed_at,
            repository_state: self.repository_state.clone(),
            commit_generation: None,
            frontend_read_mbps: self.frontend_read_mbps,
            frontend_write_mbps: self.frontend_write_mbps,
            dedup_rate: dedup_rate(self.exact_hit_bytes, self.new_chunk_bytes),
            reduction_ratio: None,
            cpu_percent,
            ram_percent,
            data_used_bytes,
            data_capacity_bytes,
            last_checkpoint_seconds: None,
            disks,
            series: self.series.iter().cloned().collect(),
        }
    }
}

#[must_use]
pub fn dedup_rate(exact_hit_bytes: u64, new_chunk_bytes: u64) -> f64 {
    let total = exact_hit_bytes.saturating_add(new_chunk_bytes);
    if total == 0 {
        0.0
    } else {
        exact_hit_bytes as f64 * 100.0 / total as f64
    }
}

fn read_cpu(path: &Path) -> CpuCounters {
    let Ok(contents) = std::fs::read_to_string(path) else {
        return CpuCounters::default();
    };
    let Some(line) = contents.lines().find(|line| line.starts_with("cpu ")) else {
        return CpuCounters::default();
    };
    let values = line
        .split_ascii_whitespace()
        .skip(1)
        .filter_map(|value| value.parse::<u64>().ok())
        .collect::<Vec<_>>();
    let total = values.iter().copied().fold(0_u64, u64::saturating_add);
    let idle = values
        .get(3)
        .copied()
        .unwrap_or(0)
        .saturating_add(values.get(4).copied().unwrap_or(0));
    CpuCounters {
        busy: total.saturating_sub(idle),
        total,
    }
}

fn cpu_percent(previous: CpuCounters, current: CpuCounters) -> f64 {
    let total = current.total.saturating_sub(previous.total);
    if total == 0 {
        0.0
    } else {
        current.busy.saturating_sub(previous.busy) as f64 * 100.0 / total as f64
    }
}

fn read_ram_percent(path: &Path) -> f64 {
    let Ok(contents) = std::fs::read_to_string(path) else {
        return 0.0;
    };
    let values = contents
        .lines()
        .filter_map(|line| {
            let (name, rest) = line.split_once(':')?;
            let value = rest.split_ascii_whitespace().next()?.parse::<u64>().ok()?;
            Some((name, value))
        })
        .collect::<BTreeMap<_, _>>();
    let total = values.get("MemTotal").copied().unwrap_or(0);
    let available = values.get("MemAvailable").copied().unwrap_or(0);
    if total == 0 {
        0.0
    } else {
        total.saturating_sub(available) as f64 * 100.0 / total as f64
    }
}

fn read_disk_counters(path: &Path) -> DiskCounters {
    let Ok(contents) = std::fs::read_to_string(path) else {
        return DiskCounters::default();
    };
    let values = contents
        .split_ascii_whitespace()
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>();
    let Ok(values) = values else {
        return DiskCounters::default();
    };
    DiskCounters {
        reads: values.first().copied().unwrap_or(0),
        read_sectors: values.get(2).copied().unwrap_or(0),
        writes: values.get(4).copied().unwrap_or(0),
        write_sectors: values.get(6).copied().unwrap_or(0),
        outstanding: values.get(8).copied().unwrap_or(0),
        io_millis: values.get(9).copied().unwrap_or(0),
        weighted_io_millis: values.get(10).copied(),
    }
}

fn disk_telemetry(
    path: &Path,
    name: &str,
    role: String,
    previous: Option<DiskCounters>,
    current: DiskCounters,
    elapsed: f64,
) -> DiskTelemetry {
    // Linux stat field 11 integrates queue occupancy in milliseconds. Unlike
    // field 9, its delta includes requests completed between sampler ticks.
    // https://docs.kernel.org/admin-guide/iostats.html
    let average_outstanding_io = previous.and_then(|previous| {
        if !elapsed.is_finite() || elapsed <= 0.0 {
            return None;
        }
        let delta = current
            .weighted_io_millis?
            .checked_sub(previous.weighted_io_millis?)?;
        Some(delta as f64 / (elapsed * 1000.0))
    });
    let previous = previous.unwrap_or(current);
    let read_sectors = current.read_sectors.saturating_sub(previous.read_sectors);
    let write_sectors = current.write_sectors.saturating_sub(previous.write_sectors);
    let read_mbps = read_sectors as f64 * 512.0 / 1_000_000.0 / elapsed;
    let write_mbps = write_sectors as f64 * 512.0 / 1_000_000.0 / elapsed;
    let utilization =
        current.io_millis.saturating_sub(previous.io_millis) as f64 / (elapsed * 10.0);
    let capacity_sectors = read_u64(&path.join("size"));
    let rotational = read_u64(&path.join("queue/rotational")) == 1;
    DiskTelemetry {
        id: name.to_owned(),
        role,
        model: read_trimmed(&path.join("device/model")).unwrap_or_else(|| name.to_owned()),
        kind: if name.starts_with("nvme") {
            "NVMe SSD"
        } else if rotational {
            "HDD"
        } else {
            "SSD"
        }
        .to_owned(),
        capacity_bytes: capacity_sectors.saturating_mul(512),
        hba_port: "nicht verfügbar".to_owned(),
        outstanding_io: current.outstanding,
        average_outstanding_io,
        read_mbps,
        write_mbps,
        read_iops: current.reads.saturating_sub(previous.reads) as f64 / elapsed,
        write_iops: current.writes.saturating_sub(previous.writes) as f64 / elapsed,
        utilization: utilization.clamp(0.0, 100.0),
    }
}

fn role_for(name: &str, metadata: Option<&str>, data: Option<&str>) -> String {
    if Some(name) == metadata {
        "Metadata".to_owned()
    } else if Some(name) == data {
        "DATA".to_owned()
    } else {
        "System".to_owned()
    }
}

fn read_u64(path: &Path) -> u64 {
    read_trimmed(path)
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

fn read_trimmed(path: &Path) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|value| value.trim().to_owned())
}

pub(crate) fn filesystem_usage(path: &Path) -> Option<(u64, u64)> {
    let statistics = rustix::fs::statvfs(path).ok()?;
    let fragment = statistics.f_frsize.max(1);
    let capacity = statistics.f_blocks.checked_mul(fragment)?;
    let available = statistics.f_bfree.checked_mul(fragment)?;
    Some((capacity.saturating_sub(available), capacity))
}

fn timestamp() -> String {
    let now = time::OffsetDateTime::now_utc();
    now.format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| crate::unix_seconds().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_io_between_ticks_has_nonzero_average_with_zero_in_flight() {
        let directory = tempfile::tempdir().unwrap();
        let stat = directory.path().join("stat");
        std::fs::write(&stat, "100 0 200 0 10 0 20 0 0 100 1000").unwrap();
        let previous = read_disk_counters(&stat);
        // 1,931 reads complete during the next second, before the next poll.
        std::fs::write(&stat, "2031 0 33404 420 10 0 20 0 0 520 1420").unwrap();
        let current = read_disk_counters(&stat);
        let row = disk_telemetry(
            directory.path(),
            "sdc",
            "DATA".into(),
            Some(previous),
            current,
            1.0,
        );
        assert_eq!(row.outstanding_io, 0);
        assert_eq!(row.average_outstanding_io, Some(0.42));
        assert_eq!(row.read_iops, 1931.0);
        assert!(row.read_mbps > 17.0);
        // Queue depth is neither a percentage nor clamped to one request.
        let concurrent = DiskCounters {
            outstanding: 7,
            weighted_io_millis: Some(64500),
            ..current
        };
        let row = disk_telemetry(
            directory.path(),
            "sdc",
            "DATA".into(),
            Some(previous),
            concurrent,
            2.0,
        );
        assert_eq!(row.average_outstanding_io, Some(31.75));
        assert_eq!(row.outstanding_io, 7);
        let json = serde_json::to_value(row).unwrap();
        assert_eq!(json["averageOutstandingIo"], 31.75);
        assert_eq!(json["outstandingIo"], 7);
    }

    #[test]
    fn queue_average_requires_valid_baseline_and_handles_reset() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let current = DiskCounters {
            weighted_io_millis: Some(1000),
            ..DiskCounters::default()
        };
        let average = |previous, current, elapsed| {
            disk_telemetry(path, "sdc", "DATA".into(), previous, current, elapsed)
                .average_outstanding_io
        };
        assert_eq!(average(None, current, 1.0), None);
        assert_eq!(average(Some(current), current, 1.0), Some(0.0));
        let reset = DiskCounters {
            weighted_io_millis: Some(0),
            ..current
        };
        assert_eq!(average(Some(current), reset, 1.0), None);
        assert_eq!(average(Some(reset), current, 2.0), Some(0.5));
        assert_eq!(average(Some(reset), current, 0.0), None);
        assert_eq!(average(Some(reset), current, f64::NAN), None);
        let stat = path.join("stat");
        for text in ["", "1 2 3", "1 2 3 4 5 6 7 8 bad 10 11 12"] {
            std::fs::write(&stat, text).unwrap();
            let invalid = read_disk_counters(&stat);
            assert_eq!(average(Some(current), invalid, 1.0), None);
            assert_eq!(average(Some(invalid), current, 1.0), None);
        }
        std::fs::remove_file(&stat).unwrap();
        assert_eq!(average(Some(current), read_disk_counters(&stat), 1.0), None);
        // Saved telemetry from previous packages does not fabricate an average.
        let mut old = serde_json::to_value(DiskTelemetry::default()).unwrap();
        old.as_object_mut().unwrap().remove("averageOutstandingIo");
        assert_eq!(
            serde_json::from_value::<DiskTelemetry>(old)
                .unwrap()
                .average_outstanding_io,
            None
        );
    }

    #[test]
    fn physical_reduction_uses_live_allocation_and_both_pools() {
        let mut usage = crate::StorageUsageTelemetry {
            logical_allocated_bytes: Some(678_870_599_109),
            data_used_bytes: Some(76_671_565_824),
            metadata_used_bytes: Some(5_906_501_632),
            ..crate::StorageUsageTelemetry::default()
        };
        assert!((usage.reduction_ratio().unwrap() - 8.220_955_273_3).abs() < 1e-9);
        usage.logical_allocated_bytes = Some(0);
        assert_eq!(usage.reduction_ratio(), Some(0.0));
        usage.data_used_bytes = None;
        assert_eq!(usage.reduction_ratio(), None);
        usage.data_used_bytes = Some(0);
        usage.metadata_used_bytes = Some(0);
        assert_eq!(usage.reduction_ratio(), None);
        usage.data_used_bytes = Some(u64::MAX);
        usage.metadata_used_bytes = Some(1);
        assert_eq!(usage.reduction_ratio(), None);
        usage.logical_allocated_bytes = None;
        assert_eq!(usage.reduction_ratio(), None);
    }

    #[test]
    fn dedup_rate_excludes_fill_and_recipe_reuse_by_construction() {
        assert!((dedup_rate(750, 250) - 75.0).abs() < f64::EPSILON);
        assert!(dedup_rate(0, 0).abs() < f64::EPSILON);
    }
}
