//! Prepared raw Zstd prefixes. The wire format still uses the original Base
//! bytes and never requires a trained dictionary or a dictionary ID.

use super::{VerifiedBaseChunk, ZSTD_PREFIX_LEVEL_V1};
use crate::{ReadCacheClass, ReadCacheKey, ReadCacheNamespace, ReadCacheStats};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use zstd::zstd_safe::{CDict, zstd_sys::ZSTD_MAGIC_DICTIONARY};

const SLOTS: usize = 64;
const MAX_TABLE: u64 = 2 << 20;
const REPEATS: u8 = 6;

#[derive(Default)]
struct Slot {
    candidate: Option<(ReadCacheKey, Instant, u8)>,
    resident: Option<ReadCacheKey>,
}

pub(crate) struct PrefixTables {
    tables: ReadCacheNamespace,
    slots: Box<[Mutex<Slot>]>,
}

impl PrefixTables {
    pub(crate) fn new(data: &ReadCacheNamespace) -> Self {
        Self {
            tables: data.sibling(ReadCacheClass::Data),
            slots: (0..SLOTS).map(|_| Mutex::default()).collect(),
        }
    }

    pub(crate) fn stats(&self) -> ReadCacheStats {
        self.tables.stats()
    }

    pub(super) fn prepare(&self, base: VerifiedBaseChunk<'_>) -> Option<Arc<CDict<'static>>> {
        // CDict auto-detects formatted dictionaries. Prefix bytes are arbitrary
        // user data, so keep the raw-only prefix API for a magic collision.
        if base.bytes.len() < 16 * 1024
            || base.bytes.starts_with(&ZSTD_MAGIC_DICTIONARY.to_le_bytes())
            || crate::read_intent::bypass_admission()
        {
            return None;
        }
        let key = ReadCacheKey {
            identity: base.reference.chunk_id.bytes(),
            ordinal: u64::from(base.reference.logical_length),
        };
        if let Some(table) = self.tables.get(key) {
            return Some(table);
        }
        let index = usize::from(key.identity[0]) % SLOTS;
        // Never queue a trial behind a table build. A cold trial uses the
        // ordinary encoder while a peer prepares the same Base.
        let mut slot = self.slots[index].try_lock().ok()?;
        let now = Instant::now();
        let (candidate, since, count) = slot.candidate.get_or_insert((key, now, 0));
        if *candidate != key || now.duration_since(*since) > Duration::from_secs(1) {
            (*candidate, *since, *count) = (key, now, 0);
        }
        *count += 1;
        if *count < REPEATS {
            return None;
        }
        slot.candidate = None;
        // One slot per 128 MiB of shared capacity. Slots hold no payload
        // references, so pressure can reclaim every table independently.
        if (index as u64 + 1) * (128 << 20) > self.tables.capacity() {
            return None;
        }
        if let Some(table) = self.tables.peek(key) {
            return Some(table);
        }
        // This owns a copy of the exact verified Base. Its size, including
        // that copy, competes with other reusable DATA in the common cache.
        let table = Arc::new(CDict::try_create(base.bytes, ZSTD_PREFIX_LEVEL_V1)?);
        let bytes = u64::try_from(table.sizeof()).ok()?;
        if bytes > MAX_TABLE {
            return None;
        }
        if let Some(old) = slot.resident.replace(key) {
            self.tables.remove(old);
        }
        self.tables
            .insert(key, Arc::clone(&table), bytes, key.ordinal);
        Some(table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reduction_prefix::ZstdPrefixCodec;
    use fastdup_format::ChunkId;

    fn cache() -> PrefixTables {
        PrefixTables::new(&ReadCacheNamespace::isolated(
            ReadCacheClass::Data,
            16 << 30,
        ))
    }

    #[test]
    fn only_a_repeated_verified_identity_builds_a_pressure_reclaimable_table() {
        let tables = cache();
        let a = vec![1; 65536];
        let b = vec![2; 65536];
        let base = VerifiedBaseChunk::from_bytes(&a).unwrap();
        for _ in 1..REPEATS {
            assert!(tables.prepare(base).is_none());
        }
        assert_eq!(tables.stats().admissions, 0);
        let held = tables.prepare(base).unwrap();
        let second = tables
            .prepare(VerifiedBaseChunk::from_bytes(&a.clone()).unwrap())
            .unwrap();
        assert!(Arc::ptr_eq(&held, &second));
        assert!(
            tables
                .prepare(VerifiedBaseChunk::from_bytes(&b).unwrap())
                .is_none()
        );
        assert_eq!(tables.stats().hits, 1);
        assert_eq!(tables.stats().admissions, 1);
        assert_eq!(tables.stats().resident_bytes, held.sizeof() as u64 + 512);
        tables.tables.set_capacity(0);
        assert_eq!(tables.stats().resident_bytes, 0);
        for _ in 0..REPEATS * 2 {
            assert!(tables.prepare(base).is_none());
        }
        assert_eq!(tables.stats().admissions, 1);
    }

    #[test]
    fn raw_prefixes_with_dictionary_magic_and_short_bases_never_build_tables() {
        let tables = cache();
        let mut bytes = vec![3; 65536];
        bytes[..4].copy_from_slice(&ZSTD_MAGIC_DICTIONARY.to_le_bytes());
        for source in [&bytes[..], &bytes[4..5000]] {
            let base = VerifiedBaseChunk::from_bytes(source).unwrap();
            for _ in 0..REPEATS * 2 {
                assert!(tables.prepare(base).is_none());
            }
        }
        assert_eq!(tables.stats().admissions, 0);
    }

    #[test]
    fn prepared_trials_survive_tight_caps_context_reuse_and_table_eviction() {
        let tables = cache();
        for n in [16_384, 65_213, 131_072, 262_144] {
            let mut rng = 43_u64;
            let bytes: Vec<_> = (0..n)
                .map(|_| {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    rng.to_le_bytes()[1]
                })
                .collect();
            let base = VerifiedBaseChunk::from_bytes(&bytes).unwrap();
            for _ in 0..REPEATS {
                tables.prepare(base);
            }
            let mut target = bytes[17..].to_vec();
            for byte in target.iter_mut().step_by(1013) {
                *byte ^= 1;
            }
            let encode = |cap, cache| {
                ZstdPrefixCodec::encode_prehashed_trial(
                    base,
                    ChunkId::of(&target),
                    &target,
                    cap,
                    cache,
                )
                .unwrap()
            };
            assert!(encode(33, Some(&tables)).is_none());
            let prepared = encode(n, Some(&tables)).unwrap();
            assert!(prepared.encoded_payload_bytes() < 2048);
            assert_eq!(
                encode(n, None).unwrap().encoding().decode(base).unwrap(),
                target
            );
            tables.tables.set_capacity(0);
            assert_eq!(prepared.encoding().decode(base).unwrap(), target);
            tables.tables.set_capacity(16 << 30);
        }
        assert_eq!(tables.stats().admissions, 4);
        assert_eq!(tables.stats().hits, 8);
    }
}
