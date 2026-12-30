%global debug_package %{nil}

Name:           fastdup
Version:        0.8.1
Release:        64%{?dist}
Summary:        Deduplicating POSIX storage appliance with an embedded WebUI
License:        Apache-2.0 AND GPL-3.0-or-later
URL:            https://github.com/ThatIsCraZy/fastdup
Source0:        %{name}-%{version}-%{_arch}.tar.gz
ExclusiveArch:  x86_64

Requires:       fuse3
Requires:       samba = 4.23.5
Requires:       samba-common-tools
Requires:       systemd
Requires:       systemd-container
Requires:       python3
Requires:       iputils
Requires:       systemd-udev
Requires:       util-linux
Requires:       xfsprogs
Requires:       openssl
Requires:       policycoreutils
Requires:       shadow-utils
Requires:       findutils

%description
fastdup is an experimental single-node POSIX storage appliance. This package
contains its FUSE repository runtime, offline maintenance tool, HTTPS control
plane with embedded WebUI, privileged provisioning agent, systemd resource
policy, and required Linux runtime configuration.

%prep
%setup -q

%build
# Release binaries and the WebUI are built by packaging/build-rpm.sh before
# rpmbuild is invoked. Keeping that build in the repository script guarantees
# that all Cargo/npm output remains below .artifacts as required by the project.

%install
install -d \
    %{buildroot}%{_libexecdir}/fastdup \
    %{buildroot}%{_libdir}/samba/vfs \
    %{buildroot}%{_bindir} \
    %{buildroot}%{_unitdir}/smb.service.d \
    %{buildroot}%{_sysusersdir} \
    %{buildroot}%{_tmpfilesdir} \
    %{buildroot}%{_sysctldir} \
    %{buildroot}%{_sysconfdir}/fastdup \
    %{buildroot}%{_sysconfdir}/samba

install -d %{buildroot}%{_datadir}/fastdup
install -m 0755 veeam/veeam-provision %{buildroot}%{_libexecdir}/fastdup/
install -d %{buildroot}%{_libexecdir}/fastdup/veeam
install -m 0755 veeam/libfastdup-reflink.so veeam/xfs_info %{buildroot}%{_libexecdir}/fastdup/veeam/
install -m 0644 veeam/rootfs.tar.gz %{buildroot}%{_datadir}/fastdup/veeam-rootfs.tar.gz
install -m 0644 systemd/fastdup-veeam.service systemd/fastdup-veeam-provision.service %{buildroot}%{_unitdir}/
install -m 0755 bin/fastdup-durable-fuse %{buildroot}%{_libexecdir}/fastdup/
install -m 0755 bin/fastdup-control %{buildroot}%{_libexecdir}/fastdup/
install -m 0755 bin/fastdup-agent %{buildroot}%{_libexecdir}/fastdup/
install -m 0755 bin/fastdup-maintenance %{buildroot}%{_bindir}/
install -m 0755 samba-vfs/fastdup.so %{buildroot}%{_libdir}/samba/vfs/
install -m 0644 systemd/fastdup-agent.service systemd/fastdup-control.service systemd/fastdup-maintenance@.service systemd/fastdup-management.slice systemd/fastdup-repository.service systemd/fastdup-storage.slice %{buildroot}%{_unitdir}/
install -m 0644 systemd/smb.service.d/20-fastdup.conf %{buildroot}%{_unitdir}/smb.service.d/
install -m 0644 sysusers.d/fastdup-control.conf %{buildroot}%{_sysusersdir}/
install -m 0644 tmpfiles.d/fastdup.conf %{buildroot}%{_tmpfilesdir}/
install -m 0644 sysctl.d/90-fastdup-io-uring.conf %{buildroot}%{_sysctldir}/
install -m 0640 fastdup/repository.env %{buildroot}%{_sysconfdir}/fastdup/
install -m 0644 samba/fastdup.conf %{buildroot}%{_sysconfdir}/samba/
install -m 0644 samba/fastdup-shares.conf %{buildroot}%{_sysconfdir}/samba/

%post
systemd-sysusers %{_sysusersdir}/fastdup-control.conf >/dev/null 2>&1 || :
systemd-tmpfiles --create %{_tmpfilesdir}/fastdup.conf >/dev/null 2>&1 || :
%{_prefix}/lib/systemd/systemd-sysctl %{_sysctldir}/90-fastdup-io-uring.conf >/dev/null 2>&1 || :
if [ -f %{_sysconfdir}/samba/smb.conf ] \
    && ! grep -Fq '%{_sysconfdir}/samba/fastdup-shares.conf' %{_sysconfdir}/samba/smb.conf; then
    sed -i '/^[[:space:]]*\[global\][[:space:]]*$/a\# BEGIN fastdup managed include\n\tinclude = %{_sysconfdir}/samba/fastdup-shares.conf\n# END fastdup managed include' \
        %{_sysconfdir}/samba/smb.conf
fi
# Enable the narrow SELinux permission needed for Samba exports of FUSE.
if selinuxenabled; then
    setsebool -P samba_share_fusefs on || exit 1
fi
systemctl daemon-reload >/dev/null 2>&1 || :

%preun
if [ "$1" -eq 0 ]; then
    systemctl --no-reload disable --now fastdup-control.service fastdup-agent.service >/dev/null 2>&1 || :
    if [ -f %{_sysconfdir}/samba/smb.conf ]; then
        sed -i '/^# BEGIN fastdup managed include$/,/^# END fastdup managed include$/d' \
            %{_sysconfdir}/samba/smb.conf
    fi
fi

%postun
systemctl daemon-reload >/dev/null 2>&1 || :

%files
%doc README.md
%{_libexecdir}/fastdup/fastdup-durable-fuse
%{_libexecdir}/fastdup/veeam-provision
%{_libexecdir}/fastdup/veeam/
%{_datadir}/fastdup/veeam-rootfs.tar.gz
%{_unitdir}/fastdup-veeam.service
%{_unitdir}/fastdup-veeam-provision.service
%{_libexecdir}/fastdup/fastdup-control
%{_libexecdir}/fastdup/fastdup-agent
%{_bindir}/fastdup-maintenance
%{_libdir}/samba/vfs/fastdup.so
%{_unitdir}/fastdup-agent.service
%{_unitdir}/fastdup-control.service
%{_unitdir}/fastdup-maintenance@.service
%{_unitdir}/fastdup-repository.service
%{_unitdir}/fastdup-management.slice
%{_unitdir}/fastdup-storage.slice
%{_unitdir}/smb.service.d/20-fastdup.conf
%{_sysusersdir}/fastdup-control.conf
%{_tmpfilesdir}/fastdup.conf
%{_sysctldir}/90-fastdup-io-uring.conf
%config(noreplace) %attr(0640,root,fastdup-control) %{_sysconfdir}/fastdup/repository.env
%config(noreplace) %{_sysconfdir}/samba/fastdup.conf
%config(noreplace) %{_sysconfdir}/samba/fastdup-shares.conf

%changelog
* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-64
- Retain audited index partitions in idle memory and batch cold verification reads

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-63
- Rotate idle Container descriptors and reuse one stat snapshot per read

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-62
- Make room for the native transport working set before its buffers fill

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-61
- Retain Similarity pages in unused Exact capacity across streaming reads

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-60
- Give fully consumed stream Chunks lower priority until demand repeats

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-59
- Avoid a second physical page cache for large batches of verified Chunks

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-58
- Skip synchronous read-ahead for large batches and avoid repeated cache probes

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-57
- Stop growing cache leases before reaching the memory reserve
- Recheck allocator retention under pressure and back off after ineffective trims

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-56
- Use an idle overflow lane before evicting staged bytes from a delayed writer

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-55
- Bound concurrent Manifest reservations by requesting a checkpoint under pressure
- Receive FUSE requests directly into spare capacity and expose only the completed read

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-54
- Refresh capacity after high-pressure commits before stale reservations fill a tier
- Recycle bounded bursts of FUSE request buffers after the last owner releases them

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-53
- Reuse prepared Zstandard tables for hot verified Bases within the cache budget
- Stream Container commitments and check payloads against the same inspected image
- Reuse independent Base readers during scrub and track cache residency incrementally

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-52
- Include pre-checkpoint write-through publications and Exact reuse in runtime counters

* Wed Dec 30 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-51
- Write sealed Containers in one pass and batch immutable metadata I/O
- Share verified Bases, combine index reads and limit speculative cache use
- Build with Rust 1.101.0 and updated dependencies

* Fri Oct 23 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-50
- Resolve online GC Bases through pinned Exact hints with verified scan fallback
- Reuse verified Bases within each victim decode to avoid repeated pool scans

* Fri Oct 23 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-49
- Ship historical diagnostics, interval latency evidence, workload context and
  JSON export together with freshly built German/English WebUI assets.
- Include the verified commit-planning and independent scrub read optimizations.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.1-1
- Keep a warm disk-backed cache at its granted target while the shared memory
  headroom is uncontested. The budget shrank a cache back toward residency
  whenever hits and misses stopped between jobs, which discarded the next job's
  warm working set and pushed class ceilings below what was already resident.
- Real memory pressure and a competing pool still reclaim the payload, and an
  idle target is never grown.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.8.0-1
- Release the record-range Namespace, the Ingest gate accounting and the
  bounded mount audits as 0.8.0. Repository format epoch 3: pools written by
  0.7.x are refused, not migrated, and have to be re-ingested.
- Veeam backup over SMB is confirmed on the test appliance. Five consecutive
  VMware backup job sessions completed with result Success, all eight tasks
  Target-bottlenecked, 74,710 SMB writes and 768 flushes with zero failures.
- Fast Clone over SMB is confirmed with the 4 KiB clone geometry from 0.7.1.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-77
- Keep the commit-cut hatch and the watchdog hatch independent so a long cut
  wait can no longer close the hatch the supervisor still holds.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-76
- Emit Namespace shards in graph order instead of object-id order, so the
  durable operation sequence stays a function of the work performed.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-75
- Bound a Namespace shard by payload bytes as well as record count, so inodes
  carrying large xattr sets cannot exceed the Metadata Object limit.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-74
- Name the Share capacity manifest and what is wrong with it when its Share
  inodes do not exist, instead of failing the mount with a bare NoEntry. A
  re-provisioned pool keeps the manifest but not the inodes it names.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-73
- Publish the Namespace as record-range shards whose boundaries come from the
  record keys, so one changed inode replaces exactly one shard instead of
  re-encoding and republishing the whole Namespace (ADR 0095).
- Repository format epoch 3. Pools written by an earlier release are refused,
  not migrated; they have to be re-ingested.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-72
- Charge the Ingest pending-region gate only for bytes the live Lanes hold.
  Lane eviction and the commit-cut drain detached payload without settling it,
  which retired the whole gate over time and collapsed steady-state ingest from
  224 MB/s to 61 MB/s and falling (ADR 0098).
- Report pending_region_bytes and pending_residue_bytes with the gate size.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-71
- Audit Similarity and Exact Index runs in bounded range reads instead of one
  read per page, which removed a 22 second single-threaded page-at-a-time
  audit from every mount.
- Fail Jobs that no task is executing, so one stranded record can no longer
  disable every repository action for good.
- Account a writer's ingest-capacity wait on every release path, including the
  announced commit cut that almost every stall actually takes.

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-70
- Admit the Ingest backlog a commit cut is waiting for through the
  pending-region gate for exactly that window, so a saturated gate no longer
  needs the five-second watchdog to release the cut (ADR 0097).

* Sat Sep 19 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-69
- Release writers parked on the multi-stream ingest budget when a commit cut is
  announced, which the single-stream ring wait already honoured.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-68
- Rebuild from the current working tree after a forced rebuild of the runtime and
  control-plane packages, and add concurrent write/checkpoint acceptance coverage.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-67
- Announce commit cuts before requesting the admission fence, releasing parked
  write-through writers without waiting for the five-second checkpoint watchdog.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-66
- Hash Namespace shards concurrently, reuse Container entropy, and skip an
  unusable pool-wide content-dirty probe while recording the Namespace-tree plan.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-65
- Prove each Namespace once during construction, encode proven roots without a
  second graph walk, and allocate the proof from bounded vectors.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-64
- Verify published Metadata objects from their durable header, omit redundant
  GC payload reads, and cover metadata publication and single-stream SMB I/O.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-63
- Share verified Container images across readers, reuse freshly sealed envelope
  views, and keep maintenance scans from consuming resident Container images.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-62
- Reapply the transient checkpoint staging escape hatch before every catch-up
  attempt and preserve metadata GC reachability.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-61
- Rebuild the repository runtime, checkpoint staging watchdog, and regression
  tests from the current working tree.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-60
- Keep the checkpoint staging escape hatch policy centralized and cover the
  frozen-cut staging deadlock, including its transient-pause restrictions,
  with executable regression tests.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-59
- Break the checkpoint staging deadlock in which a full pending-region gate
  blocked frozen commit-cut Ingest while drain absorption waited on that same
  gate; transient admission closure now opens a bounded one-generation escape
  hatch and clears it after successful commit or an empty checkpoint.

* Fri Sep 18 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-58
- Decode exact Metadata-GC namespace graphs through a lightweight inode-transition
  and Manifest-root view, reducing a 100k-file exact mark from 1469 ms to 132 ms.
- Reuse one consecutive Namespace graph across exact metadata marks.

* Thu Sep 17 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-57
- Add an online-GC run-now action to the Control Plane UI and agent command
  surface, with machine-readable runtime gate responses and an online repository
  precondition.

* Thu Sep 17 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-56
- Wake mutation-admission waiters when the final commit-cut or administrative
  fence releases, removing a rare FUSE direct-write stall.
- Compact Metadata Mark Catalogs at the 32-run chain limit from retained catalog
  and Commit authority, covering publication, old-run retirement, and the final
  directory sync with fault-injection regressions.
- Merge frozen-cut drain residue into the checkpoint writer and refresh read and
  cache telemetry boundaries.

* Thu Sep 17 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-53
- Close mutation admission atomically and notify the write-through observer so a
  checkpoint timeout releases already admitted writers instead of deadlocking
  against Ingest backpressure. Management and Online-GC state reads no longer
  queue behind the draining admission fence.

* Thu Sep 17 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-52
- Rebuild from the current tree with checkpoint cut, generation, metadata cache,
  and durable read-path updates.

* Thu Sep 17 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-51
- Rebuild from the current tree with the underfilled Container fill-compaction
  ranking, bounded ContainerImage cache, and stale-candidate recovery changes.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-50
- Treat a missing Container in the advisory GC candidate queue as an absent hint
  instead of a proof failure, so fill-compaction shortlists cannot block Online-GC
  behind stale catalog rows.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-49
- Rank aged, active, sub-4 MiB Containers as fill-compaction candidates and retain
  their Demand-published images in the unified cache. Independent maintenance proof
  reads remain independent of the image pool.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-48
- Cancel Online-GC contention only when durable progress is stalled or
  mutation admission is closed, so healthy background GC is not aborted by every
  short checkpoint cycle.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-47
- Give each shared-publication member its own retirement fence. A shared group
  now blocks only through its group barrier; members no longer wait for the
  highest ordinal among unrelated group participants.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-46
- Cancel Online-GC contention while checkpoint work owns durable progress and
  back off canceled quanta, while reporting repeated publication-retirement
  waits with bounded queue-state diagnostics.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-43
- Charge pinned ExactMembership against shared cache headroom without counting
  it toward the evictable unified-cache target, preventing the recovery lease
  assertion introduced by Build 41.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-42
- Populate pinned ExactMembership during Independent and Scan recovery by
  exempting only that class from ordinary admission bypass; all other cache
  intents remain unchanged.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-41
- Keep active-Run ExactMembership filters pinned in the unified read cache:
  pressure, swap and class ceilings cannot evict them, while Exact pages and
  page bounds remain reclaimable. Construct missing filters during publication
  and audit without waiting for an evictable-budget window.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-40
- Let bounded Exact-cache warming overlap Online GC without waiting for GC
  quiescence, and base its frontend-idle gate on POSIX read/write activity.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-39
- Deploy the latest metadata-read cache, Exact-index read, and Unified Cache
  changes together with the validated repository/SMB lifecycle.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-38
- Replace the unsupported repository stop hook with a supported SMB dependency
  drop-in. The Runtime now bounds every systemctl request externally, rechecks
  activation after a timed-out request, repeats forced termination while needed,
  and uses lazy unmount only after confirming a remaining FUSE mount.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-37
- Coordinate the SMB frontend with the repository mount: stop and, if necessary,
  force-close SMB before orderly unmount, retry mount release after clients
  exit, and restore an enabled SMB unit only after a new Runtime has mounted.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-36
- Add a bounded, pressure-aware Exact-Index warm worker behind the single
  verified-cache owner, enforce a protected 70% Exact acceleration ceiling, and
  expose adaptive Exact-cache status and configuration through appliance telemetry.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-35
- Serialize tracked cache ownership release with admission accounting so an
  ephemeral namespace drop cannot expose charged entries without a clock owner;
  keep production cache pressure graceful instead of aborting if that invariant
  is ever violated again.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-34
- Set the controller deadband below the demand-growth step so a cache can expand
  from its cold target while alternating live-memory candidates still remain
  suppressed by the consecutive-period streak.

* Wed Sep 16 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-33
- Damp the shared cache-budget target and its candidate headroom so alternating
  live-memory samples stay inside a hysteretic deadband instead of producing
  one-sample GiB target swings; sustained trends and safety pressure still move
  admission immediately.
- Round Verified DATA, Exact membership, and Historical Proof class targets to
  a stable granularity, and suppress repeated cache-pressure refresh atomics on
  the read hot path.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-32
- Release short-lived Exact writer and bounds cache namespaces by the keys they
  actually admitted, instead of scanning every shard clock at namespace drop.
- Defer stale FIFO-key compaction until enough removals can pay for the scan,
  removing repeated exact publication and recovery cache-ownership stalls.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-31
- Buffer scrub-progress frames in a bounded pending writer and flush them at the
  1 MiB limit or the existing batch-sync boundary, removing one storage write and
  writer readback from every scrub certificate.
- Preserve crash-safe scrub resume by validating only complete durable frames on
  load, making unflushed suffixes repeatable, and covering buffer visibility,
  partial-flush loss, and cooperative-stop behavior with structural tests.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-30
- Defer intermediate Direct-I/O length-head synchronization for unpublished
  immutable temporary objects, including Exact Runs, Run Sets, streamed partitions,
  and staged metadata. The final file synchronization before rename remains the
  publication barrier.
- Keep authoritative WAL and published-object length-head barriers synchronous,
  and cover the deferred temporary path with a Direct-I/O regression test.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-29
- Reuse the independently recovered Exact Run Set when deriving startup RETIRING
  entries, and let that immutable Run Set seed the bounded RETIRING projection.
- Rebind namespace startup to the prepared Exact generation without reloading its
  Activation Log when the recovery writer snapshot is still synchronized.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-28
- Reuse an already installed Exact generation for repeated in-process recovery,
  avoiding a redundant complete audit of unchanged immutable Runs.
- Report startup timings for Exact activation recovery and Online-GC finalization.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-27
- Make Online-GC manifest, Metadata-GC, liveness, Exact-retirement and generation-drain
  waits honor cooperative shutdown cancellation, allowing a long maintenance cycle to
  stop promptly without SIGKILL.
- Preserve durable RETIRING recovery points when a stop interrupts retirement.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-26
- Bound Verified DATA read-cache share to 20 percent of the Unified Read Cache and
  protect Exact cache pages from ordinary Verified-DATA displacement.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-24
- Track Recovery Checkpoint protection by root identity instead of transient
  refcount, so unchanged checkpoint pins no longer invalidate the clean Metadata
  mark and force an exact scan every maintenance quantum.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-23
- Reuse the process-local audit proof for an unchanged immutable GC candidate
  catalog, avoiding its complete row-hash reread every online GC quantum while
  preserving a fresh lease and a full audit after publication or restart.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-22
- Cache a converged Exact Run-reference window while the Activation Log and
  installed/retired generation set are unchanged; deferred unlinks still force
  the next idle sweep to retry from durable references.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-21
- Carry a bounded process-local Exact RETIRING projection across normal L0
  appends, so idle Online-GC quanta no longer merge every active Exact Run.
- Rebuild RETIRING authority independently after fresh recovery or audit, and
  force full durable scans whenever compaction invalidates the projection.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-20
- Drive Online-GC through a bounded candidate queue and collect each proven
  victim set once, publishing retired candidates without a pool-sized rebuild.
- Bound victim proof by candidate Chunk and dependent-target budgets; remove
  the process-wide reverse-dependency cache and its pool-sized full scans.

* Tue Sep 15 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-19
- Retire superseded GC candidate catalog generations every Online-GC quantum.
- Retire Exact Runs and Run Sets outside the paired Activation-Log window and
  live generation pins; an idle repository now converges to bounded on-disk
  Exact and hint-object counts.

* Sat Sep 12 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.4-1
- Bound missing-Exact-index fallback to required Records and dependencies.
- Separate mount health from telemetry gaps and ordinary write backpressure.
- Reclaim resident free allocator arenas on a bounded background cadence.
- Display disk read and write IOPS alongside throughput in the WebUI.

* Wed Sep 09 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.3-1
- Release compressed Verified Read caching, Metadata GC crash fixes and live Runtime health.
- Refresh bilingual README, product page, screenshots and release documentation.

* Wed Sep 09 2026 fastdup maintainers <noreply@fastdup.local> - 0.7.2-2
- Retire Metadata GC journals before exact collection and safe content republication.
- Reflect Runtime loss and closed write admission in live UI state and audit events.
- Recover disconnected FUSE mountpoints after a daemon crash.
- Compress cold Verified Read entries within the adaptive shared RAM budget.

* Wed Sep 09 2026 fastdup contributors - 0.7.2-1
- Cache verified Manifest nodes and dispatch independent Samba clones asynchronously
- Include exact byte-granular Veeam clone continuation fixes
- Correct physical reduction and reorganize cache/read-avoidance telemetry

* Wed Sep 09 2026 fastdup contributors - 0.7.1-3
- Accept consecutive byte-granular Veeam clones without cluster alignment limits

* Wed Sep 09 2026 fastdup contributors - 0.7.1-2
- Clone exact partial-cluster lengths from Veeam without DATA I/O or rounding

* Wed Sep 09 2026 fastdup contributors - 0.7.1-1
- Accept Veeam 4 KiB-aligned clones and reconcile legacy native Integrity flags
- Learn admission for speculative cold Base reads and expose decision counters

* Mon Sep 07 2026 fastdup maintainers - 0.7.0-1
- Repository usage overview and five-minute cache counter windows.
- Durable resume of incomplete background scrub rounds.

* Mon Sep 07 2026 fastdup contributors <fastdup@localhost> - 0.6.4-14
- Mount from the committed Metadata graph without scanning Container storage.
- Detect missing committed Chunks during paced initial scrub before allowing GC.
- Resume after a damaged WAL suffix while preserving its validated prefix.

* Mon Sep 07 2026 fastdup contributors <fastdup@localhost> - 0.6.4-13
- Mount after structural verification and scrub payloads in the background.
- Bound scrub I/O, gate GC, latch integrity failures and show scrub telemetry.
- Copy committed recovery metadata without repeated full DATA verification.

* Mon Sep 07 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.4-12
- Share cache RAM by measured benefit with a 92-percent operating ceiling.
- Expose cache budgets, tier priorities and reservations in the WebUI.
- Partition large logical Manifest layouts and keep mixed shrink updates path-local.
- Bind GC catalog bootstrap counts to one concurrent-publication name snapshot.

* Sun Sep 06 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.4-8
- Serve management requests independently of checkpoint waits.
- Read reduction telemetry without locking ingest lanes.

* Sun Sep 06 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.4-7
- Preserve shared ingest lane ownership across truncate and checkpoint overlap.
- Keep detached publication failure handling independent of producer lane locks.

* Sun Sep 06 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.4-4
- Treat a full Zstd trial output at a Chunk boundary as RAW fallback.
- Prevent checkpoint failure and blocked SMB writes on incompressible tails.

* Sun Sep 06 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.4-3
- Keep checkpoint and recovered readers on the current Exact index after activation.
- Avoid repeated full Container scans while retaining bounded GC operation pins.
- Allow repository recovery to finish before startup share activation times out.

* Sun Sep 06 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.4-2
- Fix Veeam ReFs.SetFileIntegrity: persist and report enabled SMB integrity policy.
- Validate handle permissions and clone integrity-policy compatibility.

* Sun Sep 06 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.4-1
- Fix guest and authenticated SMB filesystem access and SELinux FUSE policy.
- Create separate SMB accounts through the authenticated WebUI and root agent.
- Refresh inventory after login and adapt oversized Small-File quotas with warnings.

* Sun Sep 06 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.1-1
- Optimize ingest, reads, rechunking, and bounded worker/cache coordination.
- Retain SIGINT notifications during supervisor work for reliable shutdown.
- Fix post-commit and fallocate Metadata-I/O failure handling.

* Sat Sep 05 2026 fastdup maintainers <noreply@fastdup.local> - 0.6.0-1
- Add persistent online similarity, per-share reduction policy, and Sparse-XOR.
- Optimize storage hot paths and bound telemetry history aggregation memory.
- Refresh bilingual documentation and the GitHub Pages product page.

* Tue Sep 01 2026 fastdup maintainers <noreply@fastdup.local> - 0.5.0-1
- Package the FUSE runtime, WebUI control plane, systemd policy, and io_uring setup.
