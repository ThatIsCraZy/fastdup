# fastdup

<p align="center">
  <strong>Less storage for the same files. A Rust storage appliance for x86-64, managed in your browser.</strong>
</p>

<p align="center">
  English · <a href="README.de.md">Deutsch</a>
</p>

<p align="center">
  <a href="https://github.com/ThatIsCraZy/fastdup/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/ThatIsCraZy/fastdup"></a>
  <a href="LICENSE"><img alt="Apache-2.0 license" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
  <img alt="Rocky Linux 10 x86-64" src="https://img.shields.io/badge/platform-Rocky%20Linux%2010%20x86--64-lightgrey">
</p>

<p align="center">
  <strong><a href="https://github.com/ThatIsCraZy/fastdup/releases/download/v0.8.1/fastdup-0.8.1-1.el10.x86_64.rpm">Download the RPM</a></strong>
  · <a href="https://thatiscrazy.github.io/fastdup/">Product page</a>
  · <a href="https://github.com/ThatIsCraZy/fastdup/releases/tag/v0.8.1">Release notes</a>
</p>

fastdup is an experimental, software-defined single-node storage appliance for
Linux. Install one RPM on suitable x86-64 hardware, attach separate metadata
and DATA tiers, and expose normal files and directories through FUSE and
SMB/Samba. A multi-stage reduction pipeline and optimized Rust data path target
high throughput, while the embedded HTTPS WebUI keeps administration simple.

> [!WARNING]
> fastdup is a research prototype, not a production backup product. Do not use
> it as the only copy of important data. Current limitations are listed below.

## Current development · 30 December 2026

On `main`, Veeam can write directly to a **Linux repository in a system
container**. The WebUI provisions it at `/repository`. This integration is
experimental. The [public download](https://github.com/ThatIsCraZy/fastdup/releases/tag/v0.8.1)
remains **v0.8.1 / RPM 0.8.1-1** from 19 September. R56 through R64 are
development builds.

FastDup keeps verified index pages in memory and limits how much a long
sequential read can evict. The payload cache releases memory when Veeam
transport workers start. Batching index lookups saves small reads. Checksum
verification, XFS and the on-disk format remain in place.

### Native Veeam repository measurements

| Measurement on one test appliance | Comparison | Result |
| --- | --- | ---: |
| Reads and writes across both volumes per GiB written | R57 → R63 | 484.8 → 308.3 I/Os (−36.4%) |
| Writes alone per GiB | R57 → R63 | 51.0 → 44.2 (−13.3%) |
| Full readback of the same eight VBK files | R56 → R64 | 330.0 → 378.5 MiB/s (+14.7%) |

The first two rows compare the 8–272 GiB interval of two Active Fulls with
about 0.63% new data each. Five afternoon Active Fulls completed successfully
with eight tasks each and a 4 MB block setting. The two R64 runs averaged
732.5 and 698.1 MiB/s at the FastDup mount. The proportion of new data and
the cache state varied between runs.

All eight SHA-256 digests matched the reference when reading 295.61 GiB
through the mount. The test did not include a VM restore. All 40 new afternoon
VBKs had the immutable flag. The eight morning files still lacked it after
Veeam detected a time jump.

- [Cache, device I/O and immutability](docs/testing/native-cache-2026-12-30.md) ·
  [Veeam block sizes from 512 KB to 4 MB](docs/testing/native-io-2026-12-30.md) ·
  [XFS assessment](docs/testing/xfs-vs-block-store-2026-12-30.md) (in German)
- [Setup and operations](docs/operations/veeam-service-container.md) ·
  [Fast Clone and Backup Validator](docs/testing/veeam-service-container-2026-09-20.md)
- [Parallel commit planning](docs/testing/commit-similarity-batch-2026-10-23.md) ·
  [Batched scrub lookups](docs/testing/scrub-metadata-reads-2026-10-23.md)

**Before downgrading** — Similarity profile v3 finds candidates across chunk
lengths. Older binaries without v3 support cannot read these index families,
even if they share the 0.8.1 version number.

## New in v0.8.1 · 19 September 2026

- **A warm cache no longer shrinks between jobs.** The shared memory budget
  scored each cache pool from recent hits, misses and evictions. Between two
  backup jobs the counters go quiet, the score decays, and the target fell back
  toward whatever was resident — so the next job started against a cold cache
  the appliance had already earned and had room to keep. A hit-only phase had
  the same effect: class ceilings dropped below residency and the cache evicted
  useful entries, manufacturing the misses the score had not seen. A disk-backed
  pool now retains its granted target out of headroom no other pool wants. It
  never grows an idle target, yields as soon as pools genuinely compete, and is
  skipped entirely under hard memory pressure.

No format change: v0.8.1 reads and writes the same epoch-3 repository as v0.8.0,
and upgrading from v0.8.0 needs no repository work.

[Release notes v0.8.1](docs/releases/v0.8.1.md) · RPM version **0.8.1-1**.

## New in v0.8.0 · 19 September 2026

> [!IMPORTANT]
> **Repository format epoch 3. Existing pools are not migrated.** A repository
> written by 0.7.x is refused at mount, not converted. Plan a re-provision and
> a re-ingest before installing 0.8.0 on an appliance holding data you need.

- **Veeam backup over SMB is confirmed on the test appliance.** Five consecutive
  Veeam Backup & Replication VMware sessions completed with result `Success`. In
  the session recorded in detail, all eight tasks succeeded with Veeam reporting
  the target as the bottleneck, 283.4 GiB transferred in a 465.8 s task window,
  and 74,710 SMB writes, 768 flushes and 803 closes with zero failures.
- **SMB Fast Clone is confirmed** with the 4 KiB clone geometry from v0.7.1:
  aligned clones, partial clone lengths and consecutive clones against the same
  source.
- **Ingest no longer degrades with uptime.** Three compounding defects — a
  commit cut waiting on the mutation-admission fence, the cut then waiting on
  the pending-region gate, and a pending-region ledger that leaked roughly a
  third of every ingested byte — made the write path monotonically slower under
  sustained load. Steady-state dedup ingest on an aged pool went from 61 MB/s
  and falling to 224–256 MB/s and stable; `freeze` from 5,001 ms to 0.93 ms per
  generation (ADRs 0096, 0097, 0098).
- **The Namespace is published as a content-addressed tree** of record-range
  shards whose boundaries derive from the record keys alone. Changing one inode
  retires exactly one shard instead of republishing the whole Namespace;
  `encode_graph` at 120,000 entries went from 29.3 ms to 13.7 ms (ADR 0095).
  This is what moves the format to epoch 3.
- **Mount audits are bounded.** Similarity and Exact Index runs are audited in
  256 KiB range reads instead of one 4 KiB Direct-I/O read per page, removing a
  22-second single-threaded audit from every mount. Measured: 22 s → 3 s.
- **A stranded job can no longer disable every repository action.** Open jobs
  are failed at control-plane startup and orphans are closed within one sampler
  tick, both by exact checks rather than timeouts, so a long offline scrub is
  never reaped.

This is a working configuration measured on one appliance. It is **not** a
Veeam-certified or Veeam-qualified integration and carries no support statement
or performance SLA. The Linux repository integration described under current
development is not part of this release.

Workspace suite: 1,111 tests passed, 0 failed.

[Release notes v0.8.0](docs/releases/v0.8.md) · RPM version **0.8.0-1**.
[Veeam backup qualification](docs/testing/veeam-backup-2026-09-19.md) ·
[Fast Clone qualification](docs/testing/veeam-consecutive-clones-2026-09-09.md).

## New in v0.7.4 · 12 September 2026

- Missing Exact-index hints now fall back through each Container's compact
  Recovery Index and verify only the required Records and independent Bases.
  Full scrub continues to verify complete Containers.
- Repository availability now follows the FUSE mount and systemd service state.
  Missing telemetry and ordinary write backpressure no longer report a false
  outage, while confirmed process and integrity failures remain latched.
- A bounded background worker returns free glibc arena pages when allocator
  slack still occupies anonymous RSS. It does not discard live objects or cache
  entries; allocator usage and trim activity are visible in Telemetry.
- Disk activity and the Storage overview show measured read/write IOPS next to
  MB/s, preserving the distinction between an unavailable sample and zero.

The fallback-read regression performs no whole-Container payload reads for its
8-KiB target and requests 50,560 bytes through bounded reads. The allocator A/B
reduced retained RSS by about 96% in its synthetic workload. Neither result is
an end-to-end Veeam throughput measurement; v0.7.4 had not yet been measured on
the test appliance when these release notes were prepared.

[Release notes v0.7.4](docs/releases/v0.7.4.md) · RPM version **0.7.4-1**.
[Fallback-read qualification](docs/testing/bounded-fallback-reads-2026-09-12.md) ·
[Health and allocator qualification](docs/testing/runtime-health-and-allocator-2026-09-12.md).

## New in v0.7.3 · 9 September 2026

- Verified Read retains less frequently reused payloads independently compressed
  with LZ4 when that saves RAM. Frequently reused data can remain decoded; both
  representations compete within the existing adaptive cache budget.
- Cache telemetry shows decoded and compressed RAM, represented payload bytes,
  saved memory, codec costs and bounded workspace use.
- Fix a Metadata-GC crash when collected content is published again after a
  concurrent pin release or an interrupted exact collection.
- Runtime loss and paused writes appear persistently in the WebUI top bar.
  Live agent telemetry no longer implies a healthy repository, and missing
  Runtime samples clear stale throughput.
- Startup reclaims a disconnected FUSE mount after acquiring the repository
  lease, then performs normal recovery.

[Release notes v0.7.3](docs/releases/v0.7.3.md) · RPM version **0.7.3-1**.
[Cache qualification](docs/testing/compressed-read-cache-2026-09-09.md) ·
[Crash and Runtime-health qualification](docs/testing/metadata-gc-crash-2026-09-09.md).

## New in v0.7.2 · 9 September 2026

- Verified Manifest nodes share the adaptive RAM budget and avoid repeated
  metadata reads, CRC checks and decoding during clones and range reads.
- Samba dispatches independent file clones asynchronously with bounded workers,
  ordered conflicting clones and source/target CLOSE fences.
- Physical total reduction uses **current logical allocation / occupied DATA +
  Metadata bytes**. Exact Dedup remains an explicitly labeled since-mount hit rate.
  Unavailable occupancy has no invented ratio; historical samples are corrected
  from their recorded storage measurements.

- Telemetry opens on cache effectiveness, including Manifest Nodes and a
  five-minute/lifetime switch. Separate read-avoidance, GC/scrub, latency, I/O and
  checkpoint tabs expose detailed counters. Historical metrics and disks use
  the selected sample; missing observations stay unavailable.

[Release notes v0.7.2](docs/releases/v0.7.2.md) · RPM version **0.7.2-1**.
[Validation](docs/testing/clone-optimization-2026-09-09.md).

## New in v0.7.1 · 9 September 2026

- Fix Veeam 8 KiB block clones with consistent 4 KiB SMB alignment and
  compatible interpretation of existing native-integrity-enabled files.
- Avoid unprofitable cold Base reads using Similarity Sketches and learned
  savings/read-cost feedback, with continued exploration and verified RAM reuse.
- Expose skipped candidates, backend attempts, exploration and useful trials
  in **GC & Reduction**.

[Release notes v0.7.1](docs/releases/v0.7.1.md) · RPM version **0.7.1-1**.

## New in v0.7 · 7 September 2026

- Initialized repositories show logical versus physical usage, Metadata/DATA
  assignments and current device I/O under **Drives**.
- Switch cache hit rates between **Last 5 minutes** and **Total since mount**.
  Historical samples preserve their corresponding counter window.
- Fast mounts from committed metadata, with DATA verification in the background.
- Interrupted scrubs resume durable completed checks after reconciling current
  containers and independent bases, instead of rereading every checked payload.

[Release notes v0.7](docs/releases/v0.7.md) · RPM version **0.7.0-1**.

## New in v0.6.4 · 6 September 2026

- Share free space now equals logical quota minus logically allocated bytes.
  Empty thin-provisioned shares no longer appear partly used by the physical
  storage limit. Physical write admission remains independent.
- Fix nested SMB directory creation for guest sessions (including VeeamZIP).
- Add measured runtime AVX-512 acceleration with AVX2/scalar fallback.

Guest and authenticated SMB access now use a dedicated storage identity and the
required SELinux FUSE permission. Create SMB credentials under **Settings → SMB
users**, then allow the user in the share settings. WebUI and Linux passwords do
not automatically create SMB credentials. Windows guest restrictions remain a
client policy; use an SMB account for authenticated access.

Drive inventory loads immediately after login or the initial password change.
On small Metadata volumes, an oversized Small-File quota is reduced automatically
and a warning shows the requested and effective limits. The Metadata commit
reserve remains protected. See [release notes](docs/releases/v0.6.4.md).

## New in v0.6.1 · 6 September 2026

This patch improves ingest and read hot paths, preserves rechunk work, and fixes
shutdown signal loss and Metadata-I/O failure handling during Commit completion
and fallocate. See the [release notes](docs/releases/v0.6.1.md) and
[crash-consistency results](docs/research/crash-consistency-round-2026-09-06.md).

The source tree supports **persistent online similarity**: new independent
chunks become compression-base candidates during the same mount, without an
offline rebuild. Advanced Reduction can be disabled, enabled, or inherited per
SMB share; newly created WebUI shares default to disabled. Previously stored
dependent data remains readable when the policy is turned off.

The current data path also includes bounded parallel chunk preparation, fewer
read-buffer copies, and finer-grained file locking. Telemetry aggregation now
streams history with bounded memory so management remains responsive.
See the [online similarity implementation](docs/benchmarks/online-similarity-share-policy-2026-09-05.md),
[current SMB measurements](docs/benchmarks/smb-v0.6.1-2026-09-06.md),
and [control-plane measurements](docs/benchmarks/control-plane-memory-2026-09-05.md).

The v0.6.1 release packages version **0.6.1** for Rocky Linux 10 x86-64.
The following benchmarks document the development builds leading to this
release; binary hashes and measurement limits are recorded with each run.

## Measured performance and storage reduction

The [current Veeam measurements](docs/testing/native-cache-2026-12-30.md)
cover the native Linux repository. The earlier tests below compare reduction
modes using ISO uploads over SMB and Linux archives.

| Workload | Normal reduction | Advanced Reduction |
| --- | ---: | ---: |
| Three identical ISO uploads over SMB, median throughput | **1,489.4 MiB/s** | **1,313.6 MiB/s** |
| Same SMB series, storage saved including metadata | **67.828%** | **67.913%** |
| 50 Linux 6.12 TAR versions, total repository allocation | **10.93 GiB** | **3.02 GiB** |
| Same Linux corpus, total reduction factor | **6.59:1** | **23.84:1** |
| Same Linux corpus, copy + fsync throughput | **202.48 MiB/s** | **116.92 MiB/s** |

**SMB v0.6.1 (6 September 2026):** medians of three runs per mode on ten
vCPUs, separate XFS metadata and DATA tiers, loopback with signing and encryption
disabled. Each run uploads the same Rocky ISO three times in sequence to a fresh
repository. Storage is measured after 12 seconds with all three files live.
Advanced is **11.8% slower** in this workload and saves an additional **5.0 MiB**;
identical copies mainly benefit from Exact Dedup. Peak observed RSS was
**542.0 / 655.4 MiB** (Normal / Advanced). All six runs passed with zero daemon
swap and successful cleanup; no full hash readback was performed.
[Setup and all six runs](docs/benchmarks/smb-v0.6.1-2026-09-06.md).

**Online similarity:** 72.05 GiB of uncompressed Linux 6.12.1–6.12.50 TAR
streams, two fresh repositories, one uninterrupted mount per mode. Advanced
Reduction used **72.35% less total space**, at **42.25% lower write throughput**.
This run measured allocation and write completion without target readbacks.
It used an earlier development binary than the SMB series above.
[Complete A/B evidence](docs/benchmarks/linux-6.12-online-similarity-2026-09-05.md).

Choose the policy for your workload: identical copies mostly benefit from
Exact Dedup; similar, changed versions can benefit substantially from Advanced
Reduction. These are workload- and host-specific results, not an SLA or a
network throughput guarantee. The earlier synthetic 50-ISO test remains
available separately: [46.87:1 including metadata, with full BLAKE3 readback](docs/benchmarks/iso50-live-reduction-2026-09-02.md).

## Reduction in the write path

The default combines SeqCDC content-defined chunking, BLAKE3-verified Exact
Dedup, sparse HOLE and constant-byte FILL extents, and adaptive grouped
RAW/Zstd compression. `copy_file_range` supports metadata-only Fast Clone.
Opt-in Advanced Reduction trials `ZSTD_PREFIX` and Sparse-XOR against verified,
independently decodable bases, with dependency depth limited to one. Its
persistent online index is rebuildable acceleration; missing candidates lose
an optimization opportunity without changing file contents.

Content-identified Zstd dictionaries remain research. Similarity-based
reordering was rejected in favor of restore locality.

## Why Rust

fastdup's storage core and management services are written in Rust. Safe Rust
prevents classes of memory errors such as use-after-free and out-of-bounds
memory access, reducing a major source of security vulnerabilities in C/C++
systems. Google reported **over 1,000× lower memory-safety vulnerability density**
in Android's Rust code compared with its historical C/C++ code in November
2025. [Google's data and methodology](https://blog.google/security/rust-in-android-move-fast-fix-things/).

That is evidence for the language choice, not a measured security multiplier
for fastdup or a comparison with a specific legacy appliance. fastdup uses
narrow `unsafe` interfaces and native dependencies, including Samba and codec
libraries. Memory safety does not establish overall security or production
readiness. The [measured unsafe boundaries](docs/benchmarks/hotpath-implementation3-2026-09-05.md#reproduktion-und-unsafe-nachweis)
document the implementation approach.

## Install on Rocky Linux 10

You need:

- Rocky Linux 10 on x86-64
- root access for the RPM installation
- two empty, physically separate block devices: one for metadata and one for DATA
- TCP 8080 reachable from your management network

Download and install the current binary package:

```bash
curl -LO https://github.com/ThatIsCraZy/fastdup/releases/download/v0.8.1/fastdup-0.8.1-1.el10.x86_64.rpm
curl -LO https://github.com/ThatIsCraZy/fastdup/releases/download/v0.8.1/SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS

sudo dnf install ./fastdup-0.8.1-1.el10.x86_64.rpm
sudo systemctl enable --now fastdup-agent.service fastdup-control.service
```

Then open:

```text
https://<appliance-host>:8080/
```

The first certificate is self-signed. Sign in with `admin` / `fastdup01.` and
replace the initial password immediately; the WebUI enforces a minimum of twelve
characters before it accepts any management change.

The package deliberately starts only the management services. It does **not**
format disks or mount a repository automatically.

> [!CAUTION]
> Repository provisioning erases the partition tables and all data on both
> selected devices. Confirm model, serial number, WWN, capacity, and HBA path in
> the WebUI before you continue.

## Simple administration through the WebUI

The WebUI is included in the RPM and served by the local control plane. From a
single browser interface, an administrator can:

- select and provision the metadata and DATA devices with destructive-action guards
- mount, unmount, recover, and offline-scrub the repository
- create and edit SMB shares, access rules, encryption requirements, and quotas
- monitor throughput, capacity, deduplication, CPU/RAM use, disk I/O, and checkpoints
- configure online GC, pressure thresholds, auto-mount, maintenance windows,
  small-file placement, and optional advanced reduction
- inspect jobs and alarms, export the audit history, rotate TLS, and change passwords

![fastdup WebUI overview with sample data](docs/assets/webui-overview.png)

<p align="center"><em>WebUI preview with sample data: repository health, throughput, reduction, capacity, and disk I/O.</em></p>

| Logical/physical usage and drive roles | SMB shares and logical quotas |
| --- | --- |
| ![Repository storage usage in the fastdup WebUI](docs/assets/webui-drives.png) | ![SMB share management in the fastdup WebUI](docs/assets/webui-shares.png) |

<p align="center"><em>WebUI preview with synthetic sample data.</em></p>

![Five-minute cache hit rates and Verified Read RAM compression with sample data](docs/assets/webui-cache.png)

## First-time setup

1. **Install the RPM** and start `fastdup-agent` plus `fastdup-control` as shown above.
2. **Open the WebUI**, accept or locally trust the initial certificate, sign in,
   and set a new administrator password.
3. **Choose “Laufwerke”** and select one eligible metadata device and one eligible
   DATA device. The WebUI excludes root, boot, swap, mounted, holder, and
   physically overlapping targets.
4. **Review the destructive confirmation** and initialize the repository. fastdup
   creates and mounts the required XFS pools with their storage roles.
5. **Mount the repository** from the “Repository” page.
6. **Create an SMB share** under “SMB-Freigaben”; choose users/groups, read-only
   state, encryption, access-based enumeration, and an optional logical quota.
7. **Monitor the system** on “Übersicht”, “Telemetrie”, and “Ereignisse”.

For firewalling, expose TCP 8080 only to the intended management network. SMB
client access follows the host's Samba/firewall policy.

## Everyday administration

| Task | WebUI location | Notes |
| --- | --- | --- |
| Check health and capacity | **Übersicht** | Live frontend throughput, reduction, reserve, and disk I/O |
| Mount or cleanly unmount | **Repository** | Unmount stops new mutations and checkpoints first |
| Run an integrity check | **Repository → Offline-Scrub** | Requires an offline repository |
| Manage physical targets | **Laufwerke** | Uses stable device identities; no free-form device paths |
| Create or restrict SMB shares | **SMB-Freigaben** | Users/groups, read-only, encryption, ABE, and logical quota |
| Inspect historical metrics | **Telemetrie** | Throughput, latency/resource and reduction views |
| Review work and alarms | **Ereignisse** | Job progress, failures, alerts, and CSV audit export |
| Change runtime policy | **Einstellungen** | GC, pressure, placement, maintenance, TLS, and password |

The repository process is isolated from the management plane by systemd slices.
Restarting the WebUI or its agent does not stop the mounted repository. The
repository runtime itself runs with swap disabled and performs a checkpointed
shutdown through `SIGINT`.

## What fastdup stores

Applications see a mutable POSIX filesystem; fastdup stores immutable,
content-identified containers and manifests underneath it:

```text
POSIX / FUSE / SMB write
          │
          ▼
   live namespace ──► SeqCDC-v1 ──► BLAKE3-256 ──► exact lookup
                                                        │
                              existing verified chunk ◄─┤
                                                        │ new
                                                        ▼
                                                   RAW or Zstd
                                                        │
                                                        ▼
                                  container ──► manifest ──► commit WAL
```

The durable formats remain authoritative. Exact/similarity indexes, Bloom
filters, and read caches are only acceleration and can be rebuilt. Recovery,
offline scrub, and writers verify the same versioned invariants.

Current filesystem support includes random writes, sparse files, hardlinks,
symlinks, xattrs/ACLs, record locks, metadata-only `copy_file_range` clones,
crash recovery, DATA-tier recovery checkpoints, adaptive garbage collection,
per-share logical quotas, and policy-selected small-file placement.

## Command-line maintenance

Most routine work belongs in the WebUI. For recovery or scripted offline
maintenance, stop and unmount the repository before using `--offline`:

```bash
fastdup-maintenance --offline scrub METADATA_ROOT DATA_ROOT
fastdup-maintenance --offline metadata-gc METADATA_ROOT DATA_ROOT
fastdup-maintenance --offline rebuild-exact METADATA_ROOT DATA_ROOT
fastdup-maintenance --offline rebuild-pool-indexes METADATA_ROOT DATA_ROOT
fastdup-maintenance --offline scrub-gc METADATA_ROOT DATA_ROOT
```

See the [maintenance guide](docs/operations/scrub-and-exact-index-rebuild.md)
for the exact recovery, scrub, index rebuild, and GC semantics.

To remove the software while intentionally retaining repository data:

```bash
sudo dnf remove fastdup
```

## Current limits

- Linux x86-64 only; the published RPM targets Rocky Linux 10
- requires honest stable storage and two physically separate XFS-backed tiers
- no built-in device redundancy, replication, WORM, encryption-at-rest policy,
  cloud tier, or device-loss protection
- incomplete POSIX and broad Samba/client conformance coverage
- Veeam backup, native Fast Clone and scoped hardened immutability are qualified
  on one lab appliance; the Linux repository integration remains experimental,
  is not real XFS and carries no Veeam certification or support statement
- advanced similarity reduction remains opt-in pending broader workload evidence
- no production support, performance SLA, or capacity commitment

Commercial backup appliances such as Dell PowerProtect Data Domain and HPE
StoreOnce provide mature integrations, retention, cyber-resilience, and support
that fastdup does not. fastdup is an open implementation for evaluation and
storage research, not a drop-in replacement.

## For developers

The project uses Rust 1.101.0 and Node.js 26. With rustup and npm installed,
run the same checks as CI from the checkout root. Repeat the two install
commands when the toolchain or UI dependencies change.

```bash
rustup toolchain install --no-self-update
npm --prefix web/fastdup-ui ci
./scripts/verify.sh
```

The script runs the Rust and UI checks in parallel. By default it runs Rust
library tests. Use `./scripts/verify.sh --full` to include integration, binary
and documentation tests. Both modes check formatting, architecture and Clippy,
and build the UI in a temporary directory. To refresh the embedded UI assets,
run `npm --prefix web/fastdup-ui run build`.

Cargo uses `.artifacts/target` and `.artifacts/tmp`. Before invoking Cargo
directly on a fresh checkout, run `mkdir -p .artifacts/tmp`. Local development
and test builds are incremental. Use `CARGO_INCREMENTAL=0` for one-off builds
with less disk space, or `CARGO_PROFILE_TEST_DEBUG=line-tables-only` for source
locations in test backtraces.

The standalone commands below also cover test and example targets in Clippy
and build the release binary.

```bash
cargo test --locked --workspace --all-targets
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo build --locked --release -p fastdup-appliance
```

- [Domain language](CONTEXT.md)
- [Durable format specifications](docs/specs/)
- [Test plans](docs/testing/)
- [Build and test timings](docs/testing/build-time-2026-12-30.md)
- [Operations guides](docs/operations/)
- [Reproducible benchmarks](docs/benchmarks/)
- [Control-plane architecture](docs/operations/control-plane.md)
- [Samba VFS status and limits](samba/vfs_fastdup/README.md)

## License

The Rust workspace and project documentation are licensed under
[Apache License 2.0](LICENSE). The in-process Samba module under
[`samba/vfs_fastdup`](samba/vfs_fastdup/README.md) is licensed separately under
GPL-3.0-or-later, as required for a Samba VFS module.
