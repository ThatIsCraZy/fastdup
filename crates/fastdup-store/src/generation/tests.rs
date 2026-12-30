use super::graph::verify_generation_transition_pair;
use super::metadata::metadata_name;
use super::{GenerationError, GenerationRepository};
use crate::StorageIo;
use fastdup_format::{
    CommitRecord, CommitRecordHash, ManifestExtent, ManifestLeaf, MetadataObjectId, NamespaceRoot,
    PolicySetId,
};
use std::sync::Arc;

use fastdup_format::{DurableInode, NamespaceEntry};

#[test]
fn metadata_publication_bundles_heads_and_body_into_one_write() {
    let path = std::env::temp_dir().join(format!("metadata-batch-{}", std::process::id()));
    let storage = crate::FsStorageIo::open(&path).unwrap();
    let repo = GenerationRepository::new(storage, PolicySetId::new([1; 32]).unwrap());
    let extents = (0..8000)
        .map(|index| ManifestExtent::Fill {
            logical_length: 4096,
            value: u8::try_from(index % 2).unwrap(),
        })
        .collect();
    let bytes = ManifestLeaf::new(8000 * 4096, extents)
        .unwrap()
        .encode()
        .unwrap();
    let before = crate::direct_io::WRITE_CALLS.with(std::cell::Cell::get);
    let id = repo.stage_metadata(&bytes).unwrap();
    let writes = crate::direct_io::WRITE_CALLS.with(std::cell::Cell::get) - before;
    assert_eq!(
        writes, 1,
        "one new immutable image bundles both redundant length heads and its body into one aligned write"
    );
    repo.storage.sync_root().unwrap();
    let _independent = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
    assert_eq!(*repo.read_metadata(id).unwrap(), bytes);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn demand_reuses_manifest_but_independent_tail_read_revalidates_its_path() {
    use fastdup_format::ManifestInnerNode;
    const FILE_INODE: u64 = 2;
    const ROOT_INODE: u64 = 1;
    const RESERVATION_END: u64 = 1_024;
    const WINDOW_BYTES: u64 = 64 * 1_024 * 1_024;
    let policy = PolicySetId::new([0xD1; 32]).expect("policy identity is nonzero");
    let root = std::env::temp_dir().join(format!("manifest-tail-{}", std::process::id()));
    let mut metadata = crate::FsStorageIo::open(root.join("meta")).unwrap();
    let counters = Arc::new(crate::metadata_read_telemetry::MetadataReadCounters::default());
    metadata.metadata_reads = Some(Arc::clone(&counters));
    let reads = || {
        counters
            .rows()
            .iter()
            .map(|row| row.operations)
            .sum::<u64>()
    };
    let containers =
        crate::ContainerRepository::new(crate::FsStorageIo::open(root.join("data")).unwrap());
    let mut repository = GenerationRepository::new(metadata.clone(), policy);
    // Only the decoded Manifest may satisfy the subsequent demand read.
    // The global governor may legitimately reject every admission.
    repository.manifest_cache =
        Arc::new(crate::manifest_cache::ManifestNodeCache::limited(8 << 20));
    repository.metadata_cache = Arc::new(
        crate::metadata_object_cache::MetadataObjectCache::limited(0),
    );
    repository
        .commit_namespace(
            &NamespaceRoot::new(RESERVATION_END, FILE_INODE, 0, Vec::new(), Vec::new())
                .expect("initial reservation root is valid"),
        )
        .expect("reserve inode IDs before visibility");

    let extent_count = 1_025_u64;
    let logical_size = WINDOW_BYTES
        .checked_mul(extent_count)
        .expect("worked logical size fits u64");
    let extents = (0..extent_count)
        .map(|ordinal| ManifestExtent::Fill {
            logical_length: WINDOW_BYTES,
            value: u8::try_from(ordinal % 251).expect("worked fill value fits u8"),
        })
        .collect();
    let manifest = ManifestLeaf::new(logical_size, extents).expect("large sparse recipe is valid");
    let manifest_root = repository
        .publish_manifest(&manifest)
        .expect("publish a multi-level Manifest tree");
    let namespace_root = NamespaceRoot::new(
        RESERVATION_END,
        FILE_INODE + 1,
        1,
        vec![
            DurableInode::new(FILE_INODE, 0o600, 0, 0, 1, 1, logical_size, manifest_root)
                .expect("durable inode is valid"),
        ],
        vec![
            NamespaceEntry::new(ROOT_INODE, FILE_INODE, b"huge".to_vec())
                .expect("directory entry is valid"),
        ],
    )
    .expect("namespace root is valid");
    let committed = repository
        .commit_namespace_with_verified_files(&namespace_root, &containers)
        .expect("commit and verify the complete tree");
    let (_, mut files) = committed.into_parts();
    let file = files.remove(0).into_file();

    // A verified publication may skip speculative warming. Demand the tail
    // explicitly before corrupting its backing bytes.
    assert_eq!(
        file.read_at(logical_size - 1, 1).unwrap(),
        vec![u8::try_from((extent_count - 1) % 251).unwrap()]
    );
    let mut tail_leaf = manifest_root;
    while let Ok(inner) =
        ManifestInnerNode::decode(&metadata.read(&metadata_name(tail_leaf)).unwrap())
    {
        tail_leaf = inner.children().last().unwrap().child();
    }
    let tail_name = metadata_name(tail_leaf);
    let mut tail_bytes = metadata.read(&tail_name).expect("tail leaf exists");
    tail_bytes[4_096 + 24] ^= 1;
    metadata
        .write_at(&tail_name, 4_096 + 24, &tail_bytes[4_096 + 24..4_096 + 25])
        .expect("inject tail leaf corruption");

    let baseline = reads();
    let cached = file
        .read_at(logical_size - 1, 1)
        .expect("demand may reuse the verified Manifest");
    assert_eq!(
        cached,
        vec![u8::try_from((extent_count - 1) % 251).unwrap()]
    );
    assert_eq!(reads(), baseline, "a warm tail needs no storage read");
    let _independent = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
    assert!(
        file.read_at(logical_size - 1, 1).is_err(),
        "independent verification must reread a warm Manifest path"
    );
    let metadata_operations = reads() - baseline;
    assert!(
        (1..=8).contains(&metadata_operations),
        "one tail read must remain depth-bounded, observed {metadata_operations} metadata operations"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn metadata_graph_reads_share_owned_bytes_across_read_paths() {
    let root = std::env::temp_dir().join(format!("metadata-owned-{}", std::process::id()));
    let mut storage = crate::FsStorageIo::open(&root).unwrap();
    let counters = Arc::new(crate::metadata_read_telemetry::MetadataReadCounters::default());
    storage.metadata_reads = Some(Arc::clone(&counters));
    let mut repo = GenerationRepository::new(storage, PolicySetId::new([1; 32]).unwrap());
    repo.metadata_cache = Arc::new(crate::metadata_object_cache::MetadataObjectCache::limited(
        1 << 20,
    ));
    let metadata_reads = || {
        counters
            .rows()
            .iter()
            .map(|row| row.operations)
            .sum::<u64>()
    };
    let layout = ManifestLeaf::new(
        4096,
        vec![ManifestExtent::Fill {
            logical_length: 4096,
            value: 7,
        }],
    )
    .unwrap();
    let before_publication = metadata_reads();
    let id = repo.publish_manifest(&layout).unwrap();
    assert_eq!(
        metadata_reads(),
        before_publication,
        "new metadata publication must not reread its freshly written image"
    );
    let before_first_read = metadata_reads();
    let expected = repo.read_manifest_node(id).unwrap();
    assert_eq!(
        metadata_reads(),
        before_first_read,
        "the first read after publication must use the admitted image"
    );
    let before = metadata_reads();
    for _ in 0..8 {
        assert_eq!(repo.read_metadata(id).unwrap(), expected);
        assert_eq!(repo.read_manifest_node(id).unwrap(), expected);
    }
    let after = metadata_reads();
    assert_eq!(
        after, before,
        "immutable graph reads must not reach storage again"
    );
    // Inject durable corruption after warming the cache. Both independent
    // scrub and publication verification must still reach storage and fail.
    let mut damaged = expected.as_ref().clone();
    damaged[0] ^= 1;
    repo.storage
        .write_at(&metadata_name(id), 0, &damaged)
        .unwrap();
    repo.storage.sync_file(&metadata_name(id)).unwrap();
    assert!(repo.scrub_manifest_tree_metadata(id).is_err());
    assert!(repo.publish_manifest(&layout).is_err());
    assert_eq!(repo.read_metadata(id).unwrap(), expected);
    repo.metadata_cache.invalidate(id);
    assert!(repo.read_metadata(id).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn recovery_rechecks_a_warm_namespace_after_durable_corruption() {
    let path = std::env::temp_dir().join(format!("metadata-recovery-cache-{}", std::process::id()));
    let storage = crate::FsStorageIo::open(&path).unwrap();
    let mut repo = GenerationRepository::new(storage, PolicySetId::new([1; 32]).unwrap());
    repo.metadata_cache = Arc::new(crate::metadata_object_cache::MetadataObjectCache::limited(
        1 << 20,
    ));
    let manifest = ManifestLeaf::new(
        4096,
        vec![ManifestExtent::Fill {
            logical_length: 4096,
            value: 3,
        }],
    )
    .unwrap();
    let id = repo.publish_manifest(&manifest).unwrap();
    let namespace = NamespaceRoot::new(
        4096,
        3,
        1,
        vec![DurableInode::new(2, 0o640, 1000, 1001, 1, 1, 4096, id).unwrap()],
        vec![NamespaceEntry::new(1, 2, b"file".to_vec()).unwrap()],
    )
    .unwrap();
    let initial = repo
        .commit_namespace(&NamespaceRoot::new(4096, 2, 0, vec![], vec![]).unwrap())
        .unwrap();
    let record = repo.commit_namespace(&namespace).unwrap();
    let encoded = repo.read_metadata(record.namespace_root()).unwrap();
    assert!(repo.recover_latest().unwrap().is_some());
    let mut damaged = encoded.as_ref().clone();
    damaged[0] ^= 1;
    repo.storage
        .write_at(&metadata_name(record.namespace_root()), 0, &damaged)
        .unwrap();
    repo.storage
        .sync_file(&metadata_name(record.namespace_root()))
        .unwrap();
    assert_eq!(
        repo.read_metadata(record.namespace_root()).unwrap(),
        encoded
    );
    let recovered = repo.recover_latest().unwrap().unwrap();
    assert_eq!(
        recovered.record(),
        initial,
        "recovery must reject the damaged newer generation despite its warm bytes"
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn successor_edits_reuse_the_proven_predecessor_but_independent_reads_do_not() {
    let path = std::env::temp_dir().join(format!("successor-predecessor-{}", std::process::id()));
    let mut storage = crate::FsStorageIo::open(&path).unwrap();
    let counters = Arc::new(crate::metadata_read_telemetry::MetadataReadCounters::default());
    storage.metadata_reads = Some(Arc::clone(&counters));
    let mut repo = GenerationRepository::new(storage, PolicySetId::new([3; 32]).unwrap());
    // No encoded-object cache: only the installed, already-proven root may
    // avoid a whole Namespace read/decode for every path-local Manifest edit.
    repo.metadata_cache = Arc::new(crate::metadata_object_cache::MetadataObjectCache::limited(
        0,
    ));
    let initial = repo
        .commit_namespace(&NamespaceRoot::new(4096, 2, 0, vec![], vec![]).unwrap())
        .unwrap();
    let manifest = ManifestLeaf::new(
        4096,
        vec![ManifestExtent::Fill {
            logical_length: 4096,
            value: 3,
        }],
    )
    .unwrap();
    let manifest_root = repo.publish_manifest(&manifest).unwrap();
    let namespace = NamespaceRoot::new(
        4096,
        130,
        1,
        (2..130)
            .map(|inode| DurableInode::new(inode, 0o600, 0, 0, 1, 1, 4096, manifest_root).unwrap())
            .collect(),
        (2..130)
            .map(|inode| {
                NamespaceEntry::new(1, inode, format!("file-{inode:04}").into_bytes()).unwrap()
            })
            .collect(),
    )
    .unwrap();
    let record = repo.commit_namespace(&namespace).unwrap();
    let predecessor = super::SuccessorPredecessor::from_committed_record(record);
    let summary = repo.scrub_manifest_tree_metadata(manifest_root).unwrap();
    let namespace_reads = || {
        counters
            .rows()
            .iter()
            .filter(|row| row.reason == "namespace")
            .map(|row| row.operations)
            .sum::<u64>()
    };
    let before = namespace_reads();
    let mut proof = repo.reuse_manifest_successor(predecessor, summary);
    for value in 4..12 {
        proof = repo
            .stage_manifest_replacement_successor(
                proof,
                0..4096,
                &[ManifestExtent::Fill {
                    logical_length: 4096,
                    value,
                }],
            )
            .unwrap();
        proof = repo
            .retain_predecessor_manifest_range_successor(proof, manifest_root, 0..4096)
            .unwrap();
    }
    assert_eq!(
        namespace_reads(),
        before,
        "path-local edits must reuse the single proven Namespace instead of reading/decoding it per edit"
    );

    let name = metadata_name(record.namespace_root());
    repo.storage.write_at(&name, 0, &[0]).unwrap();
    repo.storage.sync_file(&name).unwrap();
    {
        let _independent = crate::ReadIntentScope::enter(crate::ReadIntent::Independent);
        assert!(
            repo.retain_predecessor_manifest_range_successor(proof, manifest_root, 0..4096)
                .is_err()
        );
    }
    assert_eq!(repo.recover_latest().unwrap().unwrap().record(), initial);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn recovery_and_scrub_reject_damaged_storage_heads_despite_warm_manifest_bytes() {
    use std::os::unix::fs::FileExt;
    let path = std::env::temp_dir().join(format!("metadata-head-fault-{}", std::process::id()));
    let storage = crate::FsStorageIo::open(&path).unwrap();
    let repo = GenerationRepository::new(storage, PolicySetId::new([1; 32]).unwrap());
    repo.commit_namespace(&NamespaceRoot::new(4096, 2, 0, vec![], vec![]).unwrap())
        .unwrap();
    let manifest = ManifestLeaf::new(
        4096,
        vec![ManifestExtent::Fill {
            logical_length: 4096,
            value: 5,
        }],
    )
    .unwrap();
    let id = repo.publish_manifest(&manifest).unwrap();
    repo.commit_namespace(
        &NamespaceRoot::new(
            4096,
            3,
            1,
            vec![DurableInode::new(2, 0o640, 1000, 1000, 1, 1, 4096, id).unwrap()],
            vec![NamespaceEntry::new(1, 2, b"file".to_vec()).unwrap()],
        )
        .unwrap(),
    )
    .unwrap();
    let warm = repo.read_metadata(id).unwrap();
    // Fault injection intentionally bypasses StorageIo's logical translation.
    // Damage both physical length-head checksums without changing the payload.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path.join(metadata_name(id)))
        .unwrap();
    for offset in [24, 4096 + 24] {
        let mut byte = [0];
        file.read_exact_at(&mut byte, offset).unwrap();
        byte[0] ^= 1;
        file.write_all_at(&byte, offset).unwrap();
    }
    file.sync_all().unwrap();
    assert_eq!(repo.read_metadata(id).unwrap(), warm);
    assert!(repo.scrub_manifest_tree_metadata(id).is_err());
    assert!(repo.publish_manifest(&manifest).is_err());
    assert!(matches!(
        repo.recover_latest(),
        Err(GenerationError::ManifestTree(crate::manifest_tree::ManifestTreeError::Io(error)))
            if error.kind() == std::io::ErrorKind::InvalidData
    ));
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn online_gc_reuses_warm_graph_bytes_but_keeps_current_generation_binding() {
    let path = std::env::temp_dir().join(format!("online-gc-cache-{}", std::process::id()));
    let mut storage = crate::FsStorageIo::open(&path).unwrap();
    let counters = Arc::new(crate::metadata_read_telemetry::MetadataReadCounters::default());
    storage.metadata_reads = Some(Arc::clone(&counters));
    let repo = GenerationRepository::new(storage, PolicySetId::new([1; 32]).unwrap());
    let manifest = ManifestLeaf::new(
        4096,
        vec![ManifestExtent::Fill {
            logical_length: 4096,
            value: 7,
        }],
    )
    .unwrap();
    let id = repo.publish_manifest(&manifest).unwrap();
    let namespace = NamespaceRoot::new(
        4096,
        3,
        1,
        vec![DurableInode::new(2, 0o640, 1000, 1000, 1, 1, 4096, id).unwrap()],
        vec![NamespaceEntry::new(1, 2, b"file".to_vec()).unwrap()],
    )
    .unwrap();
    let initial = repo
        .commit_namespace(&NamespaceRoot::new(4096, 2, 0, vec![], vec![]).unwrap())
        .unwrap();
    repo.read_namespace_root(initial.namespace_root()).unwrap();
    let committed = repo.commit_namespace(&namespace).unwrap();
    repo.read_namespace_root(committed.namespace_root())
        .unwrap();
    repo.read_manifest_node(id).unwrap();
    let reads = || {
        counters
            .rows()
            .iter()
            .filter(|row| row.object == "metadataObject")
            .map(|row| row.operations)
            .sum::<u64>()
    };
    let before = reads();
    let proof = repo
        .scan_online_liveness_for_candidates(&std::collections::BTreeSet::new())
        .unwrap();
    assert_eq!(reads(), before, "Online GC must reuse the admitted graph");
    assert!(repo.gc_proof_is_current(&proof).unwrap());
    repo.commit_namespace(&namespace).unwrap();
    assert!(
        !repo.gc_proof_is_current(&proof).unwrap(),
        "cached content cannot keep an old GC binding current"
    );
    std::fs::remove_dir_all(path).unwrap();
}

fn inode(inode: u64, mutation_sequence: u64) -> DurableInode {
    DurableInode::new(
        inode,
        0o600,
        1_000,
        1_001,
        1,
        mutation_sequence,
        0,
        MetadataObjectId::new([0xA5; 32]).expect("fixture Manifest ID is nonzero"),
    )
    .expect("fixture regular inode is valid")
}

fn root(
    reservation_end: u64,
    allocation_cursor: u64,
    namespace_mutation_sequence: u64,
    inodes: Vec<DurableInode>,
) -> NamespaceRoot {
    let entries = inodes
        .iter()
        .map(|inode| {
            NamespaceEntry::new(
                1,
                inode.inode(),
                format!("inode-{}", inode.inode()).into_bytes(),
            )
            .expect("fixture root entry is valid")
        })
        .collect();
    NamespaceRoot::new(
        reservation_end,
        allocation_cursor,
        namespace_mutation_sequence,
        inodes,
        entries,
    )
    .expect("fixture Namespace Root is valid")
}

fn record_for(root: &NamespaceRoot) -> CommitRecord {
    CommitRecord::new(
        2,
        CommitRecordHash::from_bytes([0xB6; 32]),
        MetadataObjectId::new([0xC7; 32]).expect("fixture Namespace Root ID is nonzero"),
        PolicySetId::new([0xD8; 32]).expect("fixture Policy Set ID is nonzero"),
        root.namespace_mutation_sequence(),
        root.inode_reservation_end(),
        root.inode_allocation_cursor(),
    )
    .expect("fixture previous Commit Record is valid")
}

#[test]
fn transition_pair_rejects_a_decreasing_per_inode_mutation_sequence() {
    let previous_root = root(128, 16, 20, vec![inode(5, 7)]);
    let previous_record = record_for(&previous_root);
    let proposed_root = root(128, 16, 21, vec![inode(5, 6)]);

    assert!(matches!(
        verify_generation_transition_pair(previous_record, &previous_root, &proposed_root),
        Err(GenerationError::NonMonotonicInodeMutation {
            inode: 5,
            previous: 7,
            proposed: 6,
        })
    ));
}

#[test]
fn transition_pair_rejects_a_removed_inode_reused_below_the_allocation_cursor() {
    let previous_root = root(128, 16, 20, Vec::new());
    let previous_record = record_for(&previous_root);
    let proposed_root = root(128, 16, 21, vec![inode(5, 8)]);

    assert!(matches!(
        verify_generation_transition_pair(previous_record, &previous_root, &proposed_root),
        Err(GenerationError::ReusedInodeId {
            inode: 5,
            previous_allocation_cursor: 16,
        })
    ));
}

#[test]
fn transition_pair_rejects_consuming_a_reservation_first_enlarged_by_the_proposal() {
    let previous_root = root(128, 16, 20, Vec::new());
    let previous_record = record_for(&previous_root);
    let proposed_root = root(256, 129, 21, vec![inode(128, 8)]);

    assert!(matches!(
        verify_generation_transition_pair(previous_record, &previous_root, &proposed_root),
        Err(
            GenerationError::AllocationExceededPreviouslyDurableReservation {
                previous_reservation_end: 128,
                proposed_allocation_cursor: 129,
            }
        )
    ));
}

/// Restaging an object that is already published proves the durable image
/// byte-identical to the caller's encoding. That is the same evidence a first
/// publication carries forward, so the object must stay resident instead of
/// being read from storage again on the next access.
#[test]
fn restaging_a_published_object_retains_its_verified_image() {
    let root = std::env::temp_dir().join(format!("metadata-restage-{}", std::process::id()));
    let mut storage = crate::FsStorageIo::open(&root).unwrap();
    let counters = Arc::new(crate::metadata_read_telemetry::MetadataReadCounters::default());
    storage.metadata_reads = Some(Arc::clone(&counters));
    let mut repo = GenerationRepository::new(storage, PolicySetId::new([1; 32]).unwrap());
    repo.metadata_cache = Arc::new(crate::metadata_object_cache::MetadataObjectCache::limited(
        1 << 20,
    ));
    let metadata_reads = || {
        counters
            .rows()
            .iter()
            .map(|row| row.operations)
            .sum::<u64>()
    };
    let bytes = ManifestLeaf::new(
        4096,
        vec![ManifestExtent::Fill {
            logical_length: 4096,
            value: 11,
        }],
    )
    .unwrap()
    .encode()
    .unwrap();
    let id = repo.stage_metadata(&bytes).unwrap();
    repo.storage.sync_root().unwrap();
    repo.metadata_cache.invalidate(id);

    let before_restage = metadata_reads();
    assert_eq!(repo.stage_metadata(&bytes).unwrap(), id);
    let after_restage = metadata_reads();
    assert!(
        after_restage > before_restage,
        "restaging must verify the durable image independently"
    );

    let first = repo.read_metadata(id).unwrap();
    assert_eq!(
        metadata_reads(),
        after_restage,
        "the verified restaged image must serve the next read"
    );
    let second = repo.read_metadata(id).unwrap();
    assert!(
        Arc::ptr_eq(&first, &second),
        "cached reads must share one owned image instead of copying it"
    );
    assert_eq!(*first, bytes);
    std::fs::remove_dir_all(root).unwrap();
}

/// Flattening a whole Manifest tree reads the same Metadata Objects as every
/// other tree traversal. Reaching past the object cache would make the one
/// public whole-tree reader the only path that rereads published nodes.
#[test]
fn flattening_a_manifest_tree_reuses_published_nodes() {
    let root = std::env::temp_dir().join(format!("metadata-flatten-{}", std::process::id()));
    let mut storage = crate::FsStorageIo::open(&root).unwrap();
    let counters = Arc::new(crate::metadata_read_telemetry::MetadataReadCounters::default());
    storage.metadata_reads = Some(Arc::clone(&counters));
    let mut repo = GenerationRepository::new(storage, PolicySetId::new([1; 32]).unwrap());
    repo.metadata_cache = Arc::new(crate::metadata_object_cache::MetadataObjectCache::limited(
        8 << 20,
    ));
    let metadata_reads = || {
        counters
            .rows()
            .iter()
            .map(|row| row.operations)
            .sum::<u64>()
    };
    let window = 64 * 1_024 * 1_024_u64;
    let layout = ManifestLeaf::new(
        3 * window,
        (0..3)
            .map(|ordinal| ManifestExtent::Fill {
                logical_length: window,
                value: 0x50 + ordinal,
            })
            .collect(),
    )
    .unwrap();
    let id = repo.publish_manifest(&layout).unwrap();
    repo.storage.sync_root().unwrap();
    assert!(
        repo.scrub_manifest_tree_metadata(id).unwrap().root() == id,
        "the fixture publishes a tree with inner nodes"
    );

    let before = metadata_reads();
    let flattened = repo.read_manifest(id).unwrap();
    assert_eq!(
        metadata_reads(),
        before,
        "flattening must reuse the published Metadata Objects"
    );
    assert_eq!(flattened.extents(), layout.extents());
    std::fs::remove_dir_all(root).unwrap();
}
