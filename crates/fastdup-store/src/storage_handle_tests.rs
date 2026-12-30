use super::{FsStorageIo, ReadCacheClass, ReadCacheNamespace, StorageIo};
use std::path::PathBuf;
use std::sync::Arc;

// Production may legitimately reject every idle FD under pressure. Use the
// real per-root registry with a deterministic budget for residency assertions.
fn storage_with_cache(prefix: &str) -> (PathBuf, FsStorageIo) {
    let root = std::env::temp_dir().join(format!("{prefix}-{}", std::process::id()));
    let storage = FsStorageIo::open(&root).unwrap();
    let cache = ReadCacheNamespace::isolated(ReadCacheClass::StorageHandle, 8 << 20);
    storage
        .immutable_leases
        .range_cache
        .set(cache.sibling(ReadCacheClass::StorageRange))
        .unwrap();
    storage.immutable_leases.handles.set(cache).unwrap();
    (root, storage)
}

#[test]
fn cached_container_fds_are_invalidated_across_adapters_before_mutation_and_unlink() {
    let (root, first) = storage_with_cache("fd-cache");
    let other = FsStorageIo::open(&root).unwrap();
    let name = "abababababababababababababababab.fdc";
    if first.exists(name).unwrap() {
        first.remove_file(name).unwrap();
    }
    first.create_new(name).unwrap();
    first.write_at(name, 0, b"abcdefgh").unwrap();
    let a = first.open_read_range(name, 0, 8).unwrap();
    let b = other.open_read_range(name, 0, 8).unwrap();
    assert!(Arc::ptr_eq(&a, &b), "adapters share the cached descriptor");
    let weak = Arc::downgrade(&a);
    drop(a);
    drop(b);
    other.set_len(name, 4).unwrap();
    assert!(
        weak.upgrade().is_none(),
        "mutation releases the cached descriptor"
    );
    assert_eq!(
        first.read_exact_at(name, 0, 8).unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    assert_eq!(first.read_exact_at(name, 0, 4).unwrap(), b"abcd");
    let handle = first.open_read_range(name, 0, 4).unwrap();
    let weak = Arc::downgrade(&handle);
    drop(handle);
    other.remove_file(name).unwrap();
    assert!(
        weak.upgrade().is_none(),
        "GC unlink leaves no cache-held deleted descriptor"
    );
    other.create_new(name).unwrap();
    other.write_at(name, 0, b"new").unwrap();
    assert_eq!(first.read_exact_at(name, 0, 3).unwrap(), b"new");
    other.remove_file(name).unwrap();
    std::fs::remove_dir(root).unwrap();
}

#[test]
fn sharded_fd_cache_keeps_one_global_bound_and_rename_drops_old_name() {
    let (root, storage) = storage_with_cache("fd-capacity");
    let mut handles = Vec::new();
    let names = (1..=160)
        .map(|n| format!("{n:032x}.fdc"))
        .collect::<Vec<_>>();
    for name in &names {
        if storage.exists(name).unwrap() {
            storage.remove_file(name).unwrap();
        }
        storage.create_new(name).unwrap();
        storage.write_at(name, 0, b"live").unwrap();
        let file = storage.open_read_range(name, 0, 4).unwrap();
        handles.push(Arc::downgrade(&file));
    }
    let retained = handles
        .iter()
        .filter(|handle| handle.upgrade().is_some())
        .count();
    assert_eq!(retained, 128);
    let latest = handles[159]
        .upgrade()
        .expect("new demand replaces older FDs at saturation");
    assert!(Arc::ptr_eq(
        &latest,
        &storage.open_read_range(&names[159], 0, 4).unwrap()
    ));
    drop(latest);
    let renamed = "abcdefabcdefabcdefabcdefabcdefab.fdc";
    storage.publish_noreplace(&names[159], renamed).unwrap();
    assert!(handles[159].upgrade().is_none());
    assert_eq!(
        storage.read_exact_at(&names[159], 0, 4).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert_eq!(storage.read_exact_at(renamed, 0, 4).unwrap(), b"live");
    for name in &names[..159] {
        storage.remove_file(name).unwrap();
    }
    storage.remove_file(renamed).unwrap();
    assert!(handles.iter().all(|handle| handle.upgrade().is_none()));
    std::fs::remove_dir(root).unwrap();
}

#[test]
fn one_range_uses_one_layout_but_a_new_read_rechecks_physical_eof() {
    let (root, storage) = storage_with_cache("fd-snapshot");
    let name = "efefefefefefefefefefefefefefefef.fdc";
    let payload = vec![29_u8; 8192];
    storage.create_new(name).unwrap();
    storage.write_at(name, 0, &payload).unwrap();
    let ranges = storage.immutable_leases.range_cache.get().unwrap();
    let handles = storage.immutable_leases.handle_cache();
    let before = ranges.stats();
    assert_eq!(
        storage.read_record_at(name, 0, payload.len()).unwrap(),
        payload
    );
    assert_eq!(handles.stats().misses, 1);
    assert_eq!(ranges.stats().hits - before.hits, 1);
    assert_eq!(ranges.stats().misses, before.misses);
    // Warm a raw page as well. A change outside the cooperating registry
    // must not be hidden by either the retained FD or this page.
    assert_eq!(storage.read_exact_at(name, 0, 4).unwrap(), [29; 4]);
    let file = super::direct_io::open(&root.join(name), true).unwrap();
    file.set_len(4096).unwrap();
    assert_eq!(
        storage.read_exact_at(name, 0, 4).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(handles.stats().hits, 2);
    drop(file);
    storage.remove_file(name).unwrap();
    std::fs::remove_dir(root).unwrap();
}
