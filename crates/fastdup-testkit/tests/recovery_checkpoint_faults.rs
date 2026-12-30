use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use fastdup_format::{
    ChunkId, ContainerId, DurableInode, DurableXattr, ManifestExtent, ManifestLeaf, NamespaceEntry,
    NamespaceRoot, PolicySetId,
};
use fastdup_store::{
    ContainerRepository, GenerationRepository, RecoveryCheckpointRepository, RequiredChunkVerifier,
    StorageIo, StoreError,
};
use fastdup_testkit::{MemoryStorageIo, PausedStorageIo, StorageOperation};

#[derive(Clone, Debug)]
struct ReadRecordingStorage {
    inner: MemoryStorageIo,
    reads: Arc<Mutex<Vec<(StorageOperation, String)>>>,
    ranges: Arc<Mutex<Vec<(String, u64, usize)>>>,
}

impl ReadRecordingStorage {
    fn new() -> Self {
        Self {
            inner: MemoryStorageIo::new(),
            reads: Arc::new(Mutex::new(Vec::new())),
            ranges: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn read_ranges(&self) -> Vec<(String, u64, usize)> {
        self.ranges
            .lock()
            .expect("range recording lock is valid")
            .clone()
    }

    fn read_names(&self) -> Vec<(StorageOperation, String)> {
        self.reads
            .lock()
            .expect("read recording lock is valid")
            .clone()
    }

    fn crash(&self) {
        self.inner.crash();
    }

    fn record_read(&self, operation: StorageOperation, name: &str) {
        self.reads
            .lock()
            .expect("read recording lock is valid")
            .push((operation, name.to_owned()));
    }
}

impl StorageIo for ReadRecordingStorage {
    fn create_new(&self, name: &str) -> io::Result<()> {
        self.inner.create_new(name)
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.inner.exists(name)
    }

    fn write_at(&self, name: &str, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.inner.write_at(name, offset, bytes)
    }

    fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        self.record_read(StorageOperation::Read, name);
        self.inner.read(name)
    }

    fn object_len(&self, name: &str) -> io::Result<u64> {
        self.inner.object_len(name)
    }

    fn read_exact_at(&self, name: &str, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.record_read(StorageOperation::ReadExactAt, name);
        self.ranges
            .lock()
            .expect("range recording lock is valid")
            .push((name.to_owned(), offset, length));
        self.inner.read_exact_at(name, offset, length)
    }

    fn list_names(&self) -> io::Result<Vec<String>> {
        self.inner.list_names()
    }

    fn set_len(&self, name: &str, length: u64) -> io::Result<()> {
        self.inner.set_len(name, length)
    }

    fn sync_file(&self, name: &str) -> io::Result<()> {
        self.inner.sync_file(name)
    }

    fn publish_noreplace(&self, temporary_name: &str, published_name: &str) -> io::Result<()> {
        self.inner.publish_noreplace(temporary_name, published_name)
    }

    fn remove_file(&self, name: &str) -> io::Result<()> {
        self.inner.remove_file(name)
    }

    fn sync_root(&self) -> io::Result<()> {
        self.inner.sync_root()
    }
}

#[derive(Debug)]
struct CountingRequiredChunkVerifier<I> {
    containers: ContainerRepository<I>,
    calls: Arc<AtomicUsize>,
}

impl<I: StorageIo> RequiredChunkVerifier for CountingRequiredChunkVerifier<I> {
    fn verify_required_chunks(&self, required: &BTreeMap<ChunkId, u64>) -> Result<(), StoreError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        RequiredChunkVerifier::verify_required_chunks(&self.containers, required)
    }
}

#[derive(Debug)]
struct AcceptAllRequiredChunks;

impl RequiredChunkVerifier for AcceptAllRequiredChunks {
    fn verify_required_chunks(&self, _required: &BTreeMap<ChunkId, u64>) -> Result<(), StoreError> {
        Ok(())
    }
}

#[derive(Debug)]
struct RejectingRequiredChunks {
    rejected: ChunkId,
    calls: Mutex<u64>,
}

impl RejectingRequiredChunks {
    fn new(rejected: ChunkId) -> Self {
        Self {
            rejected,
            calls: Mutex::new(0),
        }
    }

    fn calls(&self) -> u64 {
        *self.calls.lock().expect("recording verifier lock is valid")
    }
}

impl RequiredChunkVerifier for RejectingRequiredChunks {
    fn verify_required_chunks(&self, required: &BTreeMap<ChunkId, u64>) -> Result<(), StoreError> {
        *self.calls.lock().expect("recording verifier lock is valid") += 1;
        if let Some(logical_length) = required.get(&self.rejected) {
            return Err(StoreError::MissingVerifiedChunk {
                chunk_id: self.rejected,
                logical_length: *logical_length,
            });
        }
        Ok(())
    }
}

fn policy() -> PolicySetId {
    PolicySetId::new([0xd1; 32]).expect("fixture policy is nonzero")
}

fn reservation_root() -> NamespaceRoot {
    NamespaceRoot::new(1_024, 2, 0, Vec::new(), Vec::new())
        .expect("empty reservation root is valid")
}

fn visible_root(manifest_root: fastdup_format::MetadataObjectId) -> NamespaceRoot {
    visible_root_at(manifest_root, 64 * 1_024, 1)
}

fn visible_root_at(
    manifest_root: fastdup_format::MetadataObjectId,
    logical_size: u64,
    mutation_sequence: u64,
) -> NamespaceRoot {
    NamespaceRoot::new(
        1_024,
        3,
        mutation_sequence,
        vec![
            DurableInode::new(
                2,
                0o640,
                1_000,
                1_001,
                1,
                mutation_sequence,
                logical_size,
                manifest_root,
            )
            .expect("regular inode is valid"),
        ],
        vec![NamespaceEntry::new(1, 2, b"backup.img".to_vec()).expect("namespace entry is valid")],
    )
    .expect("namespace graph is valid")
}

fn seed_source() -> (
    GenerationRepository<MemoryStorageIo>,
    fastdup_format::CommitRecord,
    NamespaceRoot,
) {
    let (source, committed, namespace, _metadata) = seed_source_with_storage();
    (source, committed, namespace)
}

fn seed_source_with_storage() -> (
    GenerationRepository<MemoryStorageIo>,
    fastdup_format::CommitRecord,
    NamespaceRoot,
    MemoryStorageIo,
) {
    let metadata = MemoryStorageIo::new();
    let source_metadata = metadata.clone();
    let (source, committed, namespace) = seed_source_into(metadata);
    (source, committed, namespace, source_metadata)
}

fn seed_source_into<I: StorageIo>(
    metadata: I,
) -> (
    GenerationRepository<I>,
    fastdup_format::CommitRecord,
    NamespaceRoot,
) {
    let source = GenerationRepository::new(metadata, policy());
    source
        .commit_namespace(&reservation_root())
        .expect("reserve inode identities before visibility");
    let manifest = ManifestLeaf::new(
        64 * 1_024,
        vec![ManifestExtent::Hole {
            logical_length: 64 * 1_024,
        }],
    )
    .expect("hole Manifest is valid");
    let manifest_root = source
        .publish_manifest(&manifest)
        .expect("publish source Manifest");
    let namespace = visible_root(manifest_root);
    let committed = source
        .commit_namespace(&namespace)
        .expect("commit source generation");
    (source, committed, namespace)
}

fn metadata_name(object_id: fastdup_format::MetadataObjectId) -> String {
    let mut name = String::with_capacity(68);
    for byte in object_id.bytes() {
        use std::fmt::Write as _;
        write!(&mut name, "{byte:02x}").expect("writing to a String is infallible");
    }
    name.push_str(".fdm");
    name
}

/// Every object name one of the two seeded Commit Records authorizes for the
/// recovery-side Namespace revalidation: descriptor plus bound shards.
fn authorized_namespace_names(root: &NamespaceRoot) -> Vec<String> {
    let graph = root.encode_graph().expect("seed Namespace encodes");
    let mut names = vec![metadata_name(
        fastdup_format::MetadataObjectId::from_encoded(graph.root())
            .expect("root descriptor is content-identified"),
    )];
    for shard in graph.shards() {
        names.push(metadata_name(shard.object_id()));
    }
    names
}

#[test]
fn metadata_tier_loss_recovers_the_latest_self_contained_checkpoint() {
    let (source, committed, namespace) = seed_source();

    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    let published = checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish one self-contained DATA-tier checkpoint")
        .expect("one committed source generation exists");
    assert_eq!(published.generation(), committed.generation());
    // Graph root, one inode shard, one entry shard, one Manifest: the Namespace
    // publishes inode and directory-entry records as separate shards.
    assert_eq!(published.metadata_object_count(), 4);
    data.crash();

    let replacement_metadata = MemoryStorageIo::new();
    let replacement = GenerationRepository::new(replacement_metadata.clone(), policy());
    let recovered = checkpoints
        .recover_latest(&replacement, &AcceptAllRequiredChunks)
        .expect("recover without the source Metadata tier")
        .expect("one complete DATA-tier checkpoint exists");
    assert_eq!(recovered.record(), committed);
    assert_eq!(recovered.namespace_root(), &namespace);

    replacement_metadata.crash();
    let reopened = GenerationRepository::new(replacement_metadata, policy())
        .recover_latest()
        .expect("the restored Metadata tier reopens")
        .expect("the restored Commit anchor is durable");
    assert_eq!(reopened.record(), committed);
    assert_eq!(reopened.namespace_root(), &namespace);
}

#[test]
fn independent_new_checkpoint_is_not_read_back_and_recovers_after_crash() {
    let metadata = MemoryStorageIo::new();
    let source = GenerationRepository::new(metadata, policy());
    source
        .commit_namespace(&reservation_root())
        .expect("reserve inode identities before visibility");

    let payload = b"checkpoint DATA payload";
    let chunk_id = ChunkId::of(payload);
    let containers = ContainerRepository::new(MemoryStorageIo::new());
    containers
        .publish_raw(
            ContainerId::new([0xa4; 16]).expect("fixture Container ID is nonzero"),
            1,
            &[payload],
        )
        .expect("publish the source DATA Container");
    let manifest = ManifestLeaf::new(
        u64::try_from(payload.len()).expect("fixture payload length fits u64"),
        vec![ManifestExtent::Data {
            logical_length: u64::try_from(payload.len()).expect("fixture length fits u64"),
            chunk_id,
        }],
    )
    .expect("DATA Manifest is valid");
    let manifest_root = source
        .publish_manifest(&manifest)
        .expect("publish source DATA Manifest");

    // Keep enough metadata in the Namespace graph to force multiple checkpoint
    // write batches. The checkpoint path must not hide a fresh-image readback
    // behind the small fixture case.
    let value = vec![0x5a; 60 * 1_024];
    let mut inodes = Vec::new();
    let mut entries = Vec::new();
    for ordinal in 0_u64..64 {
        let inode = ordinal + 2;
        inodes.push(
            DurableInode::new_with_metadata(
                inode,
                0o600,
                1_000,
                1_000,
                1,
                ordinal + 1,
                u64::try_from(payload.len()).expect("fixture length fits u64"),
                manifest_root,
                0,
                vec![
                    DurableXattr::new(b"user.large".to_vec(), value.clone())
                        .expect("fixture xattr is valid"),
                ],
            )
            .expect("large DATA-backed Namespace inode"),
        );
        entries.push(
            NamespaceEntry::new(1, inode, format!("file-{ordinal:04}").into_bytes())
                .expect("Namespace entry is valid"),
        );
    }
    let namespace = NamespaceRoot::new(1_024, 66, 64, inodes, entries)
        .expect("large sharded Namespace graph is valid");
    let committed = source
        .commit_namespace_with_verified_files_using(&namespace, &containers, &containers)
        .expect("commit DATA-backed Namespace graph")
        .record();

    let destination = ReadRecordingStorage::new();
    let checkpoints = RecoveryCheckpointRepository::new(destination.clone());
    let verifier_calls = Arc::new(AtomicUsize::new(0));
    let verifier = CountingRequiredChunkVerifier {
        containers: containers.clone(),
        calls: Arc::clone(&verifier_calls),
    };
    let independent = fastdup_store::ReadIntentScope::enter(fastdup_store::ReadIntent::Independent);
    let summary = checkpoints
        .publish(&source, &verifier)
        .expect("publish the new checkpoint under Independent intent")
        .expect("one committed source generation exists");
    assert!(
        summary.file_length() > 2 * 1024 * 1024,
        "fixture must exercise multiple checkpoint write batches"
    );
    assert_eq!(summary.required_chunk_count(), 1);
    assert_eq!(
        verifier_calls.load(Ordering::Relaxed),
        1,
        "explicit publication verifies the pinned source DATA graph once"
    );
    assert!(
        !destination
            .read_names()
            .iter()
            .any(|(_, name)| name.contains(".fdrc")),
        "fresh checkpoint publication unexpectedly reread storage: {:?}",
        destination.read_names()
    );
    drop(independent);

    destination.crash();
    let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
    let recovered = checkpoints
        .recover_latest(&replacement, &containers)
        .expect("recover the durable checkpoint after a crash")
        .expect("the complete checkpoint remains selected after a crash");
    assert_eq!(recovered.record(), committed);
    assert_eq!(recovered.namespace_root(), &namespace);
}

#[test]
fn unchanged_committed_checkpoint_reuses_receipt_without_graph_or_destination_io() {
    let recording = ReadRecordingStorage::new();
    let (source, committed, namespace) = seed_source_into(recording.clone());
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());

    let first = checkpoints
        .publish_committed(&source)
        .expect("publish the initial committed checkpoint")
        .expect("the source has one committed generation");
    assert_eq!(first.generation(), committed.generation());

    let destination_before = data.operation_count();
    let reads_before = recording.read_names().len();
    let repeated = checkpoints
        .publish_committed(&source)
        .expect("reuse an unchanged committed checkpoint")
        .expect("the receipt remains available");

    assert_eq!(repeated, first);
    assert_eq!(
        data.operation_count(),
        destination_before,
        "an unchanged receipt must avoid all destination checkpoint I/O"
    );
    // Candidate selection validates the source Commit/WAL boundary plus the
    // recovery-side revalidation of the two recorded Namespace roots
    // (descriptor plus shards). A cold shared metadata cache legitimately
    // turns those revalidations into storage reads, so the assertion bounds
    // the authorized name set instead of pinning an exact operation count.
    // The receipt must short-circuit before the Manifest graph walk, which
    // would read names outside this set.
    let allowed = authorized_namespace_names(&reservation_root())
        .into_iter()
        .chain(authorized_namespace_names(&namespace))
        .collect::<std::collections::BTreeSet<_>>();
    let window = &recording.read_names()[reads_before..];
    assert!(
        window.iter().any(|(_, name)| name == "commit.wal"
            || name.starts_with("commit.")
                && std::path::Path::new(name)
                    .extension()
                    .is_some_and(|ext| ext == "wal"))
            && window
                .iter()
                .any(|(_, name)| name != "commit.wal" && name.starts_with("commit.")),
        "both source WAL slots must be checked: {window:?}"
    );
    for (operation, name) in window {
        assert!(
            matches!(
                operation,
                StorageOperation::Read | StorageOperation::ReadExactAt
            ) && ((name == "commit.wal" || name.starts_with("commit.")) || allowed.contains(name)),
            "the receipt path walked beyond the WAL and the recorded Namespace roots: \
             {operation:?} {name}"
        );
    }
}

#[test]
fn a_new_commit_invalidates_the_checkpoint_receipt_and_publishes_again() {
    let (source, first_record, namespace, _source_metadata) = seed_source_with_storage();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    checkpoints
        .publish_committed(&source)
        .expect("publish the initial committed checkpoint")
        .expect("the source has one committed generation");

    let committed = source
        .commit_namespace(&namespace)
        .expect("publish a new Commit Record for the same visible graph");
    assert!(committed.generation() > first_record.generation());
    let destination_before = data.operation_count();
    let published = checkpoints
        .publish_committed(&source)
        .expect("publish the changed committed checkpoint")
        .expect("the new generation has a checkpoint");

    assert_eq!(published.generation(), committed.generation());
    assert!(
        data.operation_count() > destination_before,
        "a changed Commit Record must not reuse the old checkpoint receipt"
    );
}

#[test]
fn independent_scrub_invalidates_the_online_checkpoint_receipt() {
    let (source, _committed, _namespace) = seed_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    checkpoints
        .publish_committed(&source)
        .expect("publish the initial committed checkpoint")
        .expect("the source has one committed generation");

    checkpoints
        .scrub(&AcceptAllRequiredChunks)
        .expect("independently scrub the retained checkpoint");
    let before_republish = data.operation_count();
    checkpoints
        .publish_committed(&source)
        .expect("republish after independent scrub")
        .expect("the source still has one committed generation");

    assert!(
        data.operation_count() > before_republish,
        "independent scrub must revoke the receipt and force fresh destination validation"
    );
}

#[test]
fn failed_independent_recovery_invalidates_the_online_checkpoint_receipt() {
    let (source, committed, _namespace) = seed_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    checkpoints
        .publish_committed(&source)
        .expect("publish the initial committed checkpoint")
        .expect("the source has one committed generation");
    data.inject_durable_torn_write(
        &format!("recovery-checkpoint.{:016x}.fdrc", committed.generation()),
        0,
    )
    .expect("inject a durable checkpoint truncation");
    data.crash();

    let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
    assert!(
        checkpoints
            .recover_latest(&replacement, &AcceptAllRequiredChunks)
            .is_err(),
        "independent recovery must report the torn checkpoint"
    );
    let before_retry = data.operation_count();
    assert!(
        checkpoints.publish_committed(&source).is_err(),
        "the torn checkpoint cannot be reused as a successful receipt"
    );
    assert!(
        data.operation_count() > before_retry,
        "an independent recovery error must revoke the receipt before retry"
    );
}

#[test]
fn metadata_tier_loss_recovers_namespace_spanning_many_metadata_objects() {
    let source = GenerationRepository::new(MemoryStorageIo::new(), policy());
    source
        .commit_namespace(&reservation_root())
        .expect("reserve inode identities before visibility");
    let empty_manifest = source
        .publish_manifest(&ManifestLeaf::new(0, Vec::new()).expect("empty Manifest"))
        .expect("publish empty Manifest");
    let value = vec![0x5A; 60 * 1_024];
    let mut inodes = Vec::new();
    let mut entries = Vec::new();
    for ordinal in 0_u64..280 {
        let inode = ordinal + 2;
        inodes.push(
            DurableInode::new_with_metadata(
                inode,
                0o600,
                1_000,
                1_000,
                1,
                ordinal + 1,
                0,
                empty_manifest,
                0,
                vec![DurableXattr::new(b"user.large".to_vec(), value.clone()).unwrap()],
            )
            .expect("large namespace inode"),
        );
        entries.push(
            NamespaceEntry::new(1, inode, format!("file-{ordinal:04}").into_bytes())
                .expect("large namespace entry"),
        );
    }
    let namespace = NamespaceRoot::new(1_024, 282, 280, inodes, entries)
        .expect("namespace larger than one object");
    let committed = source
        .commit_namespace(&namespace)
        .expect("commit sharded namespace");

    let checkpoint_storage = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(checkpoint_storage.clone());
    let summary = checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish complete sharded graph")
        .expect("committed generation exists");
    assert!(summary.metadata_object_count() > 3);
    checkpoint_storage.crash();

    let replacement_storage = MemoryStorageIo::new();
    let replacement = GenerationRepository::new(replacement_storage.clone(), policy());
    let recovered = checkpoints
        .recover_latest(&replacement, &AcceptAllRequiredChunks)
        .expect("install all Namespace Shards")
        .expect("complete checkpoint exists");
    assert_eq!(recovered.record(), committed);
    assert_eq!(recovered.namespace_root(), &namespace);
    replacement_storage.crash();
    assert_eq!(
        GenerationRepository::new(replacement_storage, policy())
            .recover_latest()
            .expect("reopen installed graph")
            .expect("installed generation exists")
            .namespace_root(),
        &namespace
    );
}

#[test]
fn corrupt_newest_checkpoint_is_rejected_by_scrub_and_recovery_selects_the_previous_one() {
    let (source, first_record, first_namespace) = seed_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish first checkpoint");

    let second_size = 128 * 1_024;
    let second_manifest = ManifestLeaf::new(
        second_size,
        vec![ManifestExtent::Hole {
            logical_length: second_size,
        }],
    )
    .expect("second Manifest is valid");
    let second_manifest_root = source
        .publish_manifest(&second_manifest)
        .expect("publish second Manifest");
    let second_namespace = visible_root_at(second_manifest_root, second_size, 2);
    let second_record = source
        .commit_namespace(&second_namespace)
        .expect("commit second visible generation");
    checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish second checkpoint");

    let newest_name = format!(
        "recovery-checkpoint.{:016x}.fdrc",
        second_record.generation()
    );
    let mut first_header_byte = data
        .read_exact_at(&newest_name, 104, 1)
        .expect("read one authenticated header byte");
    first_header_byte[0] ^= 0x80;
    data.write_at(&newest_name, 104, &first_header_byte)
        .expect("inject durable checkpoint corruption");
    data.sync_file(&newest_name)
        .expect("make corruption durable");
    data.sync_root().expect("retain corrupted published name");
    data.crash();

    assert!(checkpoints.scrub(&AcceptAllRequiredChunks).is_err());
    let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
    let recovered = checkpoints
        .recover_latest(&replacement, &AcceptAllRequiredChunks)
        .expect("recovery falls back by whole checkpoint")
        .expect("the previous checkpoint remains complete");
    assert_eq!(recovered.record(), first_record);
    assert_eq!(recovered.namespace_root(), &first_namespace);
}

#[test]
fn torn_inactive_head_is_repaired_by_the_next_checkpoint_publication() {
    let (source, _, _) = seed_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish first checkpoint");

    let second_size = 128 * 1_024;
    let second_manifest = ManifestLeaf::new(
        second_size,
        vec![ManifestExtent::Hole {
            logical_length: second_size,
        }],
    )
    .expect("second Manifest is valid");
    let second_manifest_root = source
        .publish_manifest(&second_manifest)
        .expect("publish second Manifest");
    let second_namespace = visible_root_at(second_manifest_root, second_size, 2);
    let second_record = source
        .commit_namespace(&second_namespace)
        .expect("commit second visible generation");
    checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish second checkpoint");

    let inactive_head = "recovery-checkpoint.0.head";
    let head_length = data
        .object_len(inactive_head)
        .expect("inactive Head has a durable fixed length");
    let mut corrupted_byte = data
        .read_exact_at(inactive_head, 128, 1)
        .expect("read one inactive Head byte");
    corrupted_byte[0] ^= 0x80;
    data.write_at(inactive_head, 128, &corrupted_byte)
        .expect("tear the inactive Head without changing its length");
    data.sync_file(inactive_head)
        .expect("make the inactive-Head tear durable");
    assert_eq!(
        data.object_len(inactive_head)
            .expect("torn inactive Head remains present"),
        head_length,
        "the fault must preserve the valid-looking Head length"
    );
    data.crash();

    let before_repair = GenerationRepository::new(MemoryStorageIo::new(), policy());
    let recovered = checkpoints
        .recover_latest(&before_repair, &AcceptAllRequiredChunks)
        .expect("the valid active Head remains recoverable")
        .expect("second checkpoint remains selected");
    assert_eq!(recovered.record(), second_record);
    assert_eq!(recovered.namespace_root(), &second_namespace);

    let third_size = 192 * 1_024;
    let third_manifest = ManifestLeaf::new(
        third_size,
        vec![ManifestExtent::Hole {
            logical_length: third_size,
        }],
    )
    .expect("third Manifest is valid");
    let third_manifest_root = source
        .publish_manifest(&third_manifest)
        .expect("publish third Manifest");
    let third_namespace = visible_root_at(third_manifest_root, third_size, 3);
    let third_record = source
        .commit_namespace(&third_namespace)
        .expect("commit third visible generation");
    let published = checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("a torn inactive Head must be reusable")
        .expect("third checkpoint is newer");
    assert_eq!(published.generation(), third_record.generation());
    checkpoints
        .scrub(&AcceptAllRequiredChunks)
        .expect("publication replaces the torn inactive Head with a valid selector");

    data.crash();
    let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
    let recovered = checkpoints
        .recover_latest(&replacement, &AcceptAllRequiredChunks)
        .expect("recover after repairing the inactive Head")
        .expect("third checkpoint remains selected");
    assert_eq!(recovered.record(), third_record);
    assert_eq!(recovered.namespace_root(), &third_namespace);
}

#[test]
fn multi_batch_checkpoint_write_faults_never_select_a_partial_image() {
    let source = GenerationRepository::new(MemoryStorageIo::new(), policy());
    source.commit_namespace(&reservation_root()).unwrap();
    let length = (0..32_000_u64).map(|i| 4096 + i).sum();
    let manifest = ManifestLeaf::new(
        length,
        (0..32_000_u64)
            .map(|i| ManifestExtent::Fill {
                logical_length: 4096 + i,
                value: (i % 2) as u8,
            })
            .collect(),
    )
    .unwrap();
    let id = source.publish_manifest(&manifest).unwrap();
    let namespace = visible_root_at(id, length, 1);
    let committed = source.commit_namespace(&namespace).unwrap();
    let probe = MemoryStorageIo::new();
    let summary = RecoveryCheckpointRepository::new(probe.clone())
        .publish_committed(&source)
        .unwrap()
        .unwrap();
    assert!(summary.file_length() > 2 * 1024 * 1024);
    let writes: Vec<_> = probe
        .operations()
        .iter()
        .enumerate()
        .filter_map(|(i, op)| (*op == StorageOperation::WriteAt).then_some(i))
        .collect();
    assert_eq!(
        writes.len(),
        5,
        "three body batches, header patch, selector head"
    );
    for position in writes {
        for after in [false, true] {
            let storage = if after {
                MemoryStorageIo::with_fail_after(position)
            } else {
                MemoryStorageIo::with_fail_before(position)
            };
            let checkpoints = RecoveryCheckpointRepository::new(storage.clone());
            assert!(checkpoints.publish_committed(&source).is_err());
            storage.crash();
            let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
            assert!(
                checkpoints
                    .recover_latest(&replacement, &AcceptAllRequiredChunks)
                    .unwrap()
                    .is_none()
            );
            // Retry also exercises an orphan whose first full batch may have
            // reached storage before a later batch or header patch failed.
            assert_eq!(
                checkpoints
                    .publish_committed(&source)
                    .unwrap()
                    .unwrap()
                    .generation(),
                committed.generation()
            );
            storage.crash();
            let recovered = checkpoints
                .recover_latest(&replacement, &AcceptAllRequiredChunks)
                .unwrap()
                .unwrap();
            assert_eq!(recovered.record(), committed);
            assert_eq!(recovered.namespace_root(), &namespace);
        }
    }
}

#[test]
fn every_checkpoint_publication_fault_recovers_only_absence_or_the_complete_checkpoint() {
    for committed_only in [false, true] {
        checkpoint_publication_faults(committed_only);
    }
}

fn checkpoint_publication_faults(committed_only: bool) {
    let (source, committed, namespace) = seed_source();
    let publish = |repository: &RecoveryCheckpointRepository<MemoryStorageIo>| {
        if committed_only {
            repository.publish_committed(&source)
        } else {
            repository.publish(&source, &AcceptAllRequiredChunks)
        }
    };
    let probe_storage = MemoryStorageIo::new();
    publish(&RecoveryCheckpointRepository::new(probe_storage.clone()))
        .expect("probe publication succeeds");
    let operation_count = probe_storage.operation_count();
    assert!(operation_count > 0);

    for fail_before in 0..operation_count {
        let data = MemoryStorageIo::with_fail_before(fail_before);
        let checkpoints = RecoveryCheckpointRepository::new(data.clone());
        assert!(
            publish(&checkpoints).is_err(),
            "operation {fail_before} must be interrupted"
        );
        data.crash();
        let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
        let recovered = checkpoints
            .recover_latest(&replacement, &AcceptAllRequiredChunks)
            .unwrap_or_else(|error| panic!("operation {fail_before} recovery failed: {error}"));
        if let Some(recovered) = recovered {
            assert_eq!(recovered.record(), committed);
            assert_eq!(recovered.namespace_root(), &namespace);
        }
    }

    for fail_after in 0..operation_count {
        let data = MemoryStorageIo::with_fail_after(fail_after);
        let checkpoints = RecoveryCheckpointRepository::new(data.clone());
        let result = publish(&checkpoints);
        assert!(
            result.is_err(),
            "operation {fail_after} must report failure"
        );
        data.crash();
        let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
        let recovered = checkpoints
            .recover_latest(&replacement, &AcceptAllRequiredChunks)
            .unwrap_or_else(|error| panic!("operation {fail_after} recovery failed: {error}"));
        if let Some(recovered) = recovered {
            assert_eq!(recovered.record(), committed);
            assert_eq!(recovered.namespace_root(), &namespace);
        }
    }
}

#[test]
fn every_metadata_installation_fault_is_idempotently_retryable() {
    let (source, committed, namespace) = seed_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data);
    checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish stable checkpoint");

    let probe_target = MemoryStorageIo::new();
    let probe_repository = GenerationRepository::new(probe_target.clone(), policy());
    checkpoints
        .recover_latest(&probe_repository, &AcceptAllRequiredChunks)
        .expect("probe installation succeeds");
    let operation_count = probe_target.operation_count();
    assert!(operation_count > 0);

    for fail_before in 0..operation_count {
        let metadata = MemoryStorageIo::with_fail_before(fail_before);
        let target = GenerationRepository::new(metadata.clone(), policy());
        assert!(
            checkpoints
                .recover_latest(&target, &AcceptAllRequiredChunks)
                .is_err(),
            "operation {fail_before} must be interrupted"
        );
        metadata.crash();
        let retry = GenerationRepository::new(metadata, policy());
        let recovered = checkpoints
            .recover_latest(&retry, &AcceptAllRequiredChunks)
            .unwrap_or_else(|error| panic!("operation {fail_before} retry failed: {error}"))
            .expect("retry installs or reuses the complete anchor");
        assert_eq!(recovered.record(), committed);
        assert_eq!(recovered.namespace_root(), &namespace);
    }

    for fail_after in 0..operation_count {
        let metadata = MemoryStorageIo::with_fail_after(fail_after);
        let target = GenerationRepository::new(metadata.clone(), policy());
        let result = checkpoints.recover_latest(&target, &AcceptAllRequiredChunks);
        if result.is_ok() {
            continue;
        }
        metadata.crash();
        let retry = GenerationRepository::new(metadata, policy());
        let recovered = checkpoints
            .recover_latest(&retry, &AcceptAllRequiredChunks)
            .unwrap_or_else(|error| panic!("operation {fail_after} retry failed: {error}"))
            .expect("retry installs or reuses the complete anchor");
        assert_eq!(recovered.record(), committed);
        assert_eq!(recovered.namespace_root(), &namespace);
    }

    assert!(
        probe_target
            .operations()
            .contains(&StorageOperation::SyncRoot),
        "Metadata objects become directory-durable before the Commit anchor"
    );
}

#[test]
fn missing_data_dependency_blocks_metadata_installation_before_any_target_mutation() {
    let metadata = MemoryStorageIo::new();
    let source = GenerationRepository::new(metadata, policy());
    source
        .commit_namespace(&reservation_root())
        .expect("reserve inode identities before visibility");
    let chunk_id = ChunkId::of(b"required recovery payload");
    let manifest = ManifestLeaf::new(
        25,
        vec![ManifestExtent::Data {
            logical_length: 25,
            chunk_id,
        }],
    )
    .expect("DATA Manifest is valid");
    let manifest_root = source
        .publish_manifest(&manifest)
        .expect("publish source Manifest");
    source
        .commit_namespace(&visible_root_at(manifest_root, 25, 1))
        .expect_err("ordinary commit refuses an unverified DATA dependency");
    let committed = source
        .commit_namespace_with_verified_files_using(
            &visible_root_at(manifest_root, 25, 1),
            &ContainerRepository::new(MemoryStorageIo::new()),
            &AcceptAllRequiredChunks,
        )
        .expect("fixture verifier establishes source DATA")
        .record();
    assert_eq!(committed.generation(), 2);

    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data);
    let published = checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish DATA-bearing checkpoint")
        .expect("source generation exists");
    assert_eq!(published.required_chunk_count(), 1);

    let target_storage = MemoryStorageIo::new();
    let target = GenerationRepository::new(target_storage.clone(), policy());
    let rejecting = RejectingRequiredChunks::new(chunk_id);
    assert!(checkpoints.recover_latest(&target, &rejecting).is_err());
    assert!(rejecting.calls() > 0);
    assert_eq!(
        target_storage.operation_count(),
        0,
        "checkpoint and DATA verification precede every Metadata-tier mutation"
    );
}

#[test]
fn healthy_publication_retains_only_the_current_and_previous_complete_checkpoints() {
    let (source, _, _) = seed_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("publish first checkpoint");

    for mutation_sequence in 2..=3 {
        let logical_size = mutation_sequence * 64 * 1_024;
        let manifest = ManifestLeaf::new(
            logical_size,
            vec![ManifestExtent::Hole {
                logical_length: logical_size,
            }],
        )
        .expect("successor Manifest is valid");
        let manifest_root = source
            .publish_manifest(&manifest)
            .expect("publish successor Manifest");
        source
            .commit_namespace(&visible_root_at(
                manifest_root,
                logical_size,
                mutation_sequence,
            ))
            .expect("commit successor Namespace");
        checkpoints
            .publish(&source, &AcceptAllRequiredChunks)
            .expect("publish successor checkpoint");
    }

    let mut names = data
        .list_names()
        .expect("list retained checkpoint publications")
        .into_iter()
        .filter(|name| {
            std::path::Path::new(name)
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("fdrc"))
        })
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(
        names,
        vec![
            "recovery-checkpoint.0000000000000003.fdrc".to_owned(),
            "recovery-checkpoint.0000000000000004.fdrc".to_owned(),
        ]
    );
    let scrub = checkpoints
        .scrub(&AcceptAllRequiredChunks)
        .expect("both retained checkpoints are complete");
    assert_eq!(scrub.checkpoint_count(), 2);
    assert_eq!(scrub.first_generation(), Some(3));
    assert_eq!(scrub.latest_generation(), Some(4));
}

#[test]
fn blocked_hdd_checkpoint_publication_does_not_hold_the_commit_lock() {
    let (source, selected, _) = seed_source();
    let successor_manifest = ManifestLeaf::new(
        4_096,
        vec![ManifestExtent::Fill {
            logical_length: 4_096,
            value: 0x5a,
        }],
    )
    .expect("successor Manifest is valid");
    let successor_manifest_root = source
        .publish_manifest(&successor_manifest)
        .expect("stage successor Manifest before the scheduling probe");
    let successor = visible_root_at(successor_manifest_root, 4_096, 2);

    let data = MemoryStorageIo::new();
    let paused = PausedStorageIo::disarmed_before_name_prefix(
        data,
        StorageOperation::WriteAt,
        ".recovery-checkpoint.",
    );
    let checkpoints = RecoveryCheckpointRepository::new(paused.clone());
    paused.arm();
    let publishing_source = source.clone();
    let publisher_thread =
        thread::spawn(move || checkpoints.publish(&publishing_source, &AcceptAllRequiredChunks));
    assert!(paused.wait_until_reached(Duration::from_secs(1)));

    let (committed_tx, committed_rx) = mpsc::sync_channel(1);
    let committing_source = source.clone();
    let commit_thread = thread::spawn(move || {
        committed_tx
            .send(committing_source.commit_namespace(&successor))
            .expect("commit observer remains alive");
    });
    let received_commit = committed_rx.recv_timeout(Duration::from_secs(1));
    paused.resume();
    let commit = received_commit
        .expect("ordinary Commit must not wait for Recovery-Checkpoint DATA I/O")
        .expect("successor Commit succeeds while DATA publication is paused");
    commit_thread.join().expect("Commit thread does not panic");
    let checkpoint = publisher_thread
        .join()
        .expect("Recovery-Checkpoint thread does not panic")
        .expect("Recovery Checkpoint completes after DATA resumes")
        .expect("selected generation exists");

    assert_eq!(checkpoint.generation(), selected.generation());
    assert_eq!(commit.generation(), selected.generation() + 1);
}

const MIB: u64 = 1_024 * 1_024;
const LARGE_FILE_EXTENTS: u64 = 3_000;

/// Distinct Fill extents, so every leaf window is a distinct object.
fn fill_layout(extents: u64, extent_length: u64, changed_extent: Option<u64>) -> ManifestLeaf {
    ManifestLeaf::new(
        extents * extent_length,
        (0..extents)
            .map(|ordinal| ManifestExtent::Fill {
                logical_length: extent_length,
                value: if changed_extent == Some(ordinal) {
                    255
                } else {
                    u8::try_from(ordinal % 251).expect("fill value fits u8")
                },
            })
            .collect(),
    )
    .expect("Fill layout is valid")
}

/// A 3,000-MiB file whose Manifest tree spans 47 leaves under one inner node.
/// Changing one extent changes exactly one leaf and the root.
fn large_layout(changed_extent: Option<u64>) -> ManifestLeaf {
    fill_layout(LARGE_FILE_EXTENTS, MIB, changed_extent)
}

fn commit_large(
    source: &GenerationRepository<MemoryStorageIo>,
    changed_extent: Option<u64>,
    mutation_sequence: u64,
) -> (fastdup_format::CommitRecord, NamespaceRoot) {
    let manifest_root = source
        .publish_manifest(&large_layout(changed_extent))
        .expect("publish large Manifest tree");
    let namespace = visible_root_at(manifest_root, LARGE_FILE_EXTENTS * MIB, mutation_sequence);
    let record = source
        .commit_namespace(&namespace)
        .expect("commit large Namespace");
    (record, namespace)
}

fn large_source() -> (
    GenerationRepository<MemoryStorageIo>,
    fastdup_format::CommitRecord,
    NamespaceRoot,
) {
    let source = GenerationRepository::new(MemoryStorageIo::new(), policy());
    source
        .commit_namespace(&reservation_root())
        .expect("reserve inode identities before visibility");
    let (record, namespace) = commit_large(&source, None, 1);
    (source, record, namespace)
}

fn checkpoint_names<I: StorageIo>(storage: &I) -> Vec<String> {
    let mut names = storage
        .list_names()
        .expect("list checkpoint publications")
        .into_iter()
        .filter(|name| {
            name.starts_with("recovery-checkpoint.")
                && std::path::Path::new(name)
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("fdrc"))
        })
        .collect::<Vec<_>>();
    names.sort_unstable();
    names
}

fn generation_name(generation: u64) -> String {
    format!("recovery-checkpoint.{generation:016x}.fdrc")
}

#[test]
fn committed_publications_extend_one_chain_with_only_new_objects() {
    let (source, _, _) = large_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    let base = checkpoints
        .publish_committed(&source)
        .expect("publish the chain Base")
        .expect("one committed generation exists");
    assert!(base.is_base());
    assert_eq!(base.chain_file_count(), 1);
    // Graph root, inode shard, entry shard, inner root and 47 leaves.
    assert_eq!(base.metadata_object_count(), 51);

    let (changed, _) = commit_large(&source, Some(1_500), 2);
    let delta = checkpoints
        .publish_committed(&source)
        .expect("publish a Delta")
        .expect("a newer generation exists");
    assert_eq!(delta.generation(), changed.generation());
    assert!(!delta.is_base());
    assert_eq!(delta.chain_file_count(), 2);
    assert_eq!(
        delta.metadata_object_count(),
        4,
        "graph root, inode shard, Manifest root and the one changed leaf"
    );
    assert!(delta.file_length() * 4 < base.file_length());

    let (latest, latest_namespace) = commit_large(&source, Some(1_500), 3);
    let unchanged_tree = checkpoints
        .publish_committed(&source)
        .expect("publish a Namespace-only Delta")
        .expect("a newer generation exists");
    assert_eq!(unchanged_tree.metadata_object_count(), 2);
    assert_eq!(unchanged_tree.chain_file_count(), 3);
    assert_eq!(
        checkpoint_names(&data),
        vec![
            generation_name(base.generation()),
            generation_name(changed.generation()),
            generation_name(latest.generation()),
        ]
    );

    let scrub = checkpoints
        .scrub(&AcceptAllRequiredChunks)
        .expect("both selected tips verify through one chain");
    assert_eq!(scrub.checkpoint_count(), 2);
    assert_eq!(scrub.latest_generation(), Some(latest.generation()));
    data.crash();
    let replacement_metadata = MemoryStorageIo::new();
    let replacement = GenerationRepository::new(replacement_metadata.clone(), policy());
    let recovered = checkpoints
        .recover_latest(&replacement, &AcceptAllRequiredChunks)
        .expect("recover the Delta tip from its chain")
        .expect("the chain tip is complete");
    assert_eq!(recovered.record(), latest);
    assert_eq!(recovered.namespace_root(), &latest_namespace);
    replacement_metadata.crash();
    assert_eq!(
        GenerationRepository::new(replacement_metadata, policy())
            .recover_latest()
            .expect("the restored Metadata tier reopens")
            .expect("the restored anchor is durable")
            .record(),
        latest
    );
}

#[test]
fn a_new_owner_adopts_the_selected_chain_without_reading_payloads() {
    let (source, _, _) = large_source();
    let data = ReadRecordingStorage::new();
    let base = RecoveryCheckpointRepository::new(data.clone())
        .publish_committed(&source)
        .expect("publish the chain Base")
        .expect("one committed generation exists");

    let restarted = RecoveryCheckpointRepository::new(data.clone());
    let ranges_before = data.read_ranges().len();
    let adopted = restarted
        .publish_committed(&source)
        .expect("adopt the unchanged selected chain")
        .expect("the selected generation exists");
    assert_eq!(adopted.generation(), base.generation());
    let table_offset = base.file_length()
        - 4_096
        - base.metadata_object_count()
            * u64::try_from(fastdup_format::RECOVERY_CHECKPOINT_TABLE_RECORD_BYTES).unwrap();
    for (name, offset, length) in &data.read_ranges()[ranges_before..] {
        if name == &generation_name(base.generation()) {
            assert!(
                *offset + u64::try_from(*length).unwrap() <= 8_192 || *offset >= table_offset,
                "adoption must not read the payload region: {offset}+{length}"
            );
        }
    }

    commit_large(&source, Some(7), 2);
    let delta = restarted
        .publish_committed(&source)
        .expect("extend the adopted chain")
        .expect("a newer generation exists");
    assert!(!delta.is_base());
    assert_eq!(delta.chain_file_count(), 2);
    assert_eq!(delta.metadata_object_count(), 4);
}

#[test]
fn every_delta_publication_fault_recovers_the_previous_tip_or_the_complete_delta() {
    let (source, base_record, base_namespace) = large_source();
    let probe = MemoryStorageIo::new();
    let probe_checkpoints = RecoveryCheckpointRepository::new(probe.clone());
    probe_checkpoints
        .publish_committed(&source)
        .expect("probe Base publication succeeds");
    let (delta_record, delta_namespace) = commit_large(&source, Some(42), 2);
    let before = probe.operation_count();
    assert!(
        !probe_checkpoints
            .publish_committed(&source)
            .expect("probe Delta publication succeeds")
            .expect("probe Delta exists")
            .is_base()
    );
    let delta_operations = probe.operation_count() - before;
    assert!(delta_operations > 0);

    for fail_after in [false, true] {
        for position in 0..delta_operations {
            let data = MemoryStorageIo::new();
            let checkpoints = RecoveryCheckpointRepository::new(data.clone());
            // The Base was published for the older Commit; republish it here
            // from a source view pinned to that generation.
            let base_source = GenerationRepository::new(MemoryStorageIo::new(), policy());
            base_source.commit_namespace(&reservation_root()).unwrap();
            let base_manifest = base_source.publish_manifest(&large_layout(None)).unwrap();
            assert_eq!(base_namespace.inodes()[0].manifest_root(), base_manifest);
            base_source.commit_namespace(&base_namespace).unwrap();
            checkpoints
                .publish_committed(&base_source)
                .expect("publish the Base before injecting a Delta fault");
            drop(base_source);
            let base_operations = data.operation_count();
            data.arm_failpoint(fail_after, base_operations + position);
            let result = checkpoints.publish_committed(&source);
            data.crash();
            let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
            let recovered = checkpoints
                .recover_latest(&replacement, &AcceptAllRequiredChunks)
                .unwrap_or_else(|error| {
                    panic!("operation {position} (after={fail_after}) recovery failed: {error}")
                })
                .expect("the Base or the Delta is always selected");
            if recovered.record() == delta_record {
                assert_eq!(recovered.namespace_root(), &delta_namespace);
            } else {
                assert!(
                    result.is_err(),
                    "operation {position} (after={fail_after}) lost a successful Delta"
                );
                assert_eq!(recovered.record().generation(), base_record.generation());
                assert_eq!(recovered.namespace_root(), &base_namespace);
            }
            // A retry from fresh owner state completes the Delta.
            let retried = RecoveryCheckpointRepository::new(data.clone())
                .publish_committed(&source)
                .unwrap_or_else(|error| panic!("operation {position} retry failed: {error}"))
                .expect("the Delta generation exists");
            assert_eq!(retried.generation(), delta_record.generation());
            data.crash();
            let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
            assert_eq!(
                checkpoints
                    .recover_latest(&replacement, &AcceptAllRequiredChunks)
                    .unwrap()
                    .unwrap()
                    .record(),
                delta_record
            );
        }
    }
}

#[test]
fn a_damaged_base_falls_back_to_the_previous_chain() {
    let (source, _, _) = large_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    checkpoints.publish_committed(&source).unwrap();
    let (first_tip, first_namespace) = commit_large(&source, Some(3), 2);
    assert!(
        !checkpoints
            .publish_committed(&source)
            .unwrap()
            .unwrap()
            .is_base()
    );

    let (rebased, _) = commit_large(&source, Some(4), 3);
    let base = checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .expect("explicit publication starts a new Base")
        .expect("a newer generation exists");
    assert!(base.is_base());
    assert_eq!(base.generation(), rebased.generation());
    let (latest, _) = commit_large(&source, Some(5), 4);
    assert!(
        !checkpoints
            .publish_committed(&source)
            .unwrap()
            .unwrap()
            .is_base()
    );
    assert_eq!(
        checkpoint_names(&data).len(),
        4,
        "the previous chain is retained"
    );

    let name = generation_name(rebased.generation());
    let mut payload_byte = data.read_exact_at(&name, 8_192 + 200, 1).unwrap();
    payload_byte[0] ^= 0x40;
    data.write_at(&name, 8_192 + 200, &payload_byte).unwrap();
    data.sync_file(&name).unwrap();
    data.crash();

    assert!(checkpoints.scrub(&AcceptAllRequiredChunks).is_err());
    let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
    let recovered = checkpoints
        .recover_latest(&replacement, &AcceptAllRequiredChunks)
        .expect("recovery falls back to the previous chain")
        .expect("the previous chain tip is complete");
    assert_ne!(recovered.record(), latest);
    assert_eq!(recovered.record(), first_tip);
    assert_eq!(recovered.namespace_root(), &first_namespace);
}

#[test]
fn a_second_base_prunes_the_chain_before_the_previous_one() {
    let (source, first, _) = large_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    checkpoints.publish_committed(&source).unwrap();
    let (second, _) = commit_large(&source, Some(1), 2);
    checkpoints.publish_committed(&source).unwrap();
    let (third, _) = commit_large(&source, Some(2), 3);
    checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .unwrap();
    let (fourth, _) = commit_large(&source, Some(3), 4);
    checkpoints.publish_committed(&source).unwrap();
    assert_eq!(
        checkpoint_names(&data),
        [&first, &second, &third, &fourth]
            .map(|record| generation_name(record.generation()))
            .to_vec()
    );
    let (fifth, _) = commit_large(&source, Some(4), 5);
    checkpoints
        .publish(&source, &AcceptAllRequiredChunks)
        .unwrap();
    assert_eq!(
        checkpoint_names(&data),
        [&third, &fourth, &fifth]
            .map(|record| generation_name(record.generation()))
            .to_vec(),
        "only the current chain and the chain it replaced remain"
    );
    let scrub = checkpoints.scrub(&AcceptAllRequiredChunks).unwrap();
    assert_eq!(scrub.checkpoint_count(), 2);
    assert_eq!(scrub.first_generation(), Some(fourth.generation()));
}

#[test]
fn delta_payload_reaching_the_base_payload_starts_a_new_base() {
    let (source, _, _) = seed_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    let base = checkpoints.publish_committed(&source).unwrap().unwrap();
    assert!(base.is_base());
    let manifest_root = source.publish_manifest(&large_layout(None)).unwrap();
    source
        .commit_namespace(&visible_root_at(manifest_root, LARGE_FILE_EXTENTS * MIB, 2))
        .unwrap();
    let large_delta = checkpoints.publish_committed(&source).unwrap().unwrap();
    assert!(!large_delta.is_base());
    assert!(large_delta.metadata_payload_bytes() >= base.metadata_payload_bytes());
    source
        .commit_namespace(&visible_root_at(manifest_root, LARGE_FILE_EXTENTS * MIB, 3))
        .unwrap();
    let rebased = checkpoints.publish_committed(&source).unwrap().unwrap();
    assert!(
        rebased.is_base(),
        "a chain stops when its Deltas outgrow its Base"
    );
    assert_eq!(rebased.chain_file_count(), 1);
}

#[test]
fn a_full_chain_starts_a_new_base_after_256_files() {
    let (source, _, _) = seed_source();
    let data = MemoryStorageIo::new();
    let checkpoints = RecoveryCheckpointRepository::new(data.clone());
    // A Base of about 5 MB keeps 255 Namespace-only Deltas below its payload.
    let extents = 80_000;
    let length = extents * 4_096;
    let large_root = source
        .publish_manifest(&fill_layout(extents, 4_096, None))
        .unwrap();
    source
        .commit_namespace(&visible_root_at(large_root, length, 2))
        .unwrap();
    assert!(
        checkpoints
            .publish_committed(&source)
            .unwrap()
            .unwrap()
            .is_base()
    );
    for sequence in 3..=257 {
        source
            .commit_namespace(&visible_root_at(large_root, length, sequence))
            .unwrap();
        let summary = checkpoints.publish_committed(&source).unwrap().unwrap();
        assert!(
            !summary.is_base(),
            "file {} still fits the chain",
            sequence - 1
        );
        assert_eq!(summary.chain_file_count(), sequence - 1);
    }
    source
        .commit_namespace(&visible_root_at(large_root, length, 258))
        .unwrap();
    let rebased = checkpoints.publish_committed(&source).unwrap().unwrap();
    assert!(rebased.is_base());
    data.crash();
    let replacement = GenerationRepository::new(MemoryStorageIo::new(), policy());
    assert_eq!(
        checkpoints
            .recover_latest(&replacement, &AcceptAllRequiredChunks)
            .unwrap()
            .unwrap()
            .record()
            .generation(),
        rebased.generation()
    );
}
