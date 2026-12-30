//! x86-64 SIMD kernels for bounded Sparse-XOR encoding.

#![allow(unsafe_code)]

#[must_use]
pub(crate) fn available() -> bool {
    std::arch::is_x86_feature_detected!("avx2") || available_avx512()
}

fn available_avx512() -> bool {
    std::arch::is_x86_feature_detected!("avx512f")
        && std::arch::is_x86_feature_detected!("avx512bw")
}

/// Returns false as soon as the canonical payload cannot fit the cost cap.
/// The caller discards partial output on rejection.
pub(crate) fn scan_sparse_xor_bounded(
    base: &[u8],
    target: &[u8],
    runs: &mut Vec<(usize, usize)>,
    xor_bytes: &mut Vec<u8>,
    maximum_bytes: usize,
) -> bool {
    assert!(
        available(),
        "ASSERT: sparse-XOR AVX2 dispatch is feature-gated"
    );
    assert_eq!(
        base.len(),
        target.len(),
        "ASSERT: sparse-XOR AVX2 inputs have equal lengths"
    );
    // SAFETY: runtime detection above establishes AVX2. The kernel bounds
    // every unaligned load by the equal input lengths and uses safe Vec pushes
    // for all emitted run and payload bytes.
    if available_avx512() {
        // SAFETY: AVX-512F/BW detected; equal lengths checked above and kernel bounds every load.
        unsafe { scan_sparse_xor_avx512(base, target, runs, xor_bytes, maximum_bytes) }
    } else {
        unsafe { scan_sparse_xor_avx2(base, target, runs, xor_bytes, maximum_bytes) }
    }
}

#[target_feature(enable = "avx2")]
#[allow(clippy::cast_ptr_alignment)]
unsafe fn scan_sparse_xor_avx2(
    base: &[u8],
    target: &[u8],
    runs: &mut Vec<(usize, usize)>,
    xor_bytes: &mut Vec<u8>,
    maximum_bytes: usize,
) -> bool {
    use std::arch::x86_64::{__m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_movemask_epi8};

    runs.clear();
    xor_bytes.clear();
    let mut cursor = 0_usize;
    let mut run_start = None;
    let mut encoded_bytes = 36_usize;
    if encoded_bytes > maximum_bytes {
        return false;
    }
    while cursor.saturating_add(32) <= target.len() {
        // SAFETY: the loop condition and equal input lengths prove both
        // unaligned 32-byte loads lie inside their respective slices.
        let (base_lane, target_lane) = unsafe {
            (
                _mm256_loadu_si256(base.as_ptr().add(cursor).cast::<__m256i>()),
                _mm256_loadu_si256(target.as_ptr().add(cursor).cast::<__m256i>()),
            )
        };
        let equal_mask =
            _mm256_movemask_epi8(_mm256_cmpeq_epi8(base_lane, target_lane)).cast_unsigned();
        if equal_mask == u32::MAX {
            if let Some(start) = run_start.take() {
                runs.push((start, cursor - start));
            }
            cursor += 32;
            continue;
        }

        let changed = !equal_mask;
        let starts = (changed & !(changed << 1)) & !u32::from(run_start.is_some());
        encoded_bytes += changed.count_ones() as usize + 8 * starts.count_ones() as usize;
        if encoded_bytes > maximum_bytes {
            return false;
        }
        for lane in 0..32 {
            if equal_mask & (1_u32 << lane) == 0 {
                run_start.get_or_insert(cursor);
                xor_bytes.push(base[cursor] ^ target[cursor]);
            } else if let Some(start) = run_start.take() {
                runs.push((start, cursor - start));
            }
            cursor += 1;
        }
    }
    while cursor < target.len() {
        if base[cursor] != target[cursor] {
            encoded_bytes += 1 + 8 * usize::from(run_start.is_none());
            if encoded_bytes > maximum_bytes {
                return false;
            }
            run_start.get_or_insert(cursor);
            xor_bytes.push(base[cursor] ^ target[cursor]);
        } else if let Some(start) = run_start.take() {
            runs.push((start, cursor - start));
        }
        cursor += 1;
    }
    if let Some(start) = run_start {
        runs.push((start, cursor - start));
    }
    true
}

#[target_feature(enable = "avx512f,avx512bw")]
#[allow(clippy::cast_ptr_alignment)]
unsafe fn scan_sparse_xor_avx512(
    base: &[u8],
    target: &[u8],
    runs: &mut Vec<(usize, usize)>,
    xor_bytes: &mut Vec<u8>,
    maximum_bytes: usize,
) -> bool {
    use std::arch::x86_64::{__m512i, _mm512_cmpeq_epi8_mask, _mm512_loadu_si512};

    runs.clear();
    xor_bytes.clear();
    let mut cursor = 0_usize;
    let mut run_start = None;
    let mut encoded_bytes = 36_usize;
    if encoded_bytes > maximum_bytes {
        return false;
    }
    while cursor.saturating_add(64) <= target.len() {
        // SAFETY: the loop condition and equal input lengths prove both
        // unaligned 64-byte loads lie inside their respective slices.
        let (base_lane, target_lane) = unsafe {
            (
                _mm512_loadu_si512(base.as_ptr().add(cursor).cast::<__m512i>()),
                _mm512_loadu_si512(target.as_ptr().add(cursor).cast::<__m512i>()),
            )
        };
        let equal_mask = _mm512_cmpeq_epi8_mask(base_lane, target_lane);
        if equal_mask == u64::MAX {
            if let Some(start) = run_start.take() {
                runs.push((start, cursor - start));
            }
            cursor += 64;
            continue;
        }

        let changed = !equal_mask;
        let starts = (changed & !(changed << 1)) & !u64::from(run_start.is_some());
        encoded_bytes += changed.count_ones() as usize + 8 * starts.count_ones() as usize;
        if encoded_bytes > maximum_bytes {
            return false;
        }
        let mut lane = 0;
        while lane < 64 {
            let mask = equal_mask >> lane;
            if mask & 1 != 0 {
                if let Some(start) = run_start.take() {
                    runs.push((start, cursor - start));
                }
                let count = (mask.trailing_ones() as usize).min(64 - lane);
                cursor += count;
                lane += count;
            } else {
                run_start.get_or_insert(cursor);
                let count = (mask.trailing_zeros() as usize).min(64 - lane);
                xor_bytes.extend(
                    base[cursor..cursor + count]
                        .iter()
                        .zip(&target[cursor..cursor + count])
                        .map(|(left, right)| left ^ right),
                );
                cursor += count;
                lane += count;
            }
        }
    }
    while cursor < target.len() {
        if base[cursor] != target[cursor] {
            encoded_bytes += 1 + 8 * usize::from(run_start.is_none());
            if encoded_bytes > maximum_bytes {
                return false;
            }
            run_start.get_or_insert(cursor);
            xor_bytes.push(base[cursor] ^ target[cursor]);
        } else if let Some(start) = run_start.take() {
            runs.push((start, cursor - start));
        }
        cursor += 1;
    }
    if let Some(start) = run_start {
        runs.push((start, cursor - start));
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn avx512_matches_avx2_for_sparse_xor_edges() {
        if !available_avx512() {
            return;
        }
        for length in [0, 1, 31, 32, 33, 63, 64, 65, 127, 128, 129, 4096, 262_144] {
            let base: Vec<u8> = (0..length)
                .map(|i| u8::try_from(i % 251).unwrap())
                .collect();
            for stride in [1, 2, 31, 32, 63, 64, 65, 4096] {
                let mut target = base.clone();
                for i in (0..length).step_by(stride) {
                    target[i] ^= 0xa5;
                }
                for cap in [0, 35, 36, 40, 100, usize::MAX] {
                    let (mut er, mut eb, mut ar, mut ab) = (vec![], vec![], vec![], vec![]);
                    // SAFETY: feature gated, equally sized initialized inputs.
                    let (expected, actual) = unsafe {
                        (
                            scan_sparse_xor_avx2(&base, &target, &mut er, &mut eb, cap),
                            scan_sparse_xor_avx512(&base, &target, &mut ar, &mut ab, cap),
                        )
                    };
                    assert_eq!(
                        actual, expected,
                        "length={length} stride={stride} cap={cap}"
                    );
                    if actual {
                        assert_eq!(ar, er);
                        assert_eq!(ab, eb);
                    }
                }
            }
        }
    }

    #[test]
    #[ignore = "release-mode AVX2/AVX-512 A/B on an AVX-512 host"]
    fn avx512_kernel_benchmark() {
        use std::{hint::black_box, time::Instant};
        assert!(available_avx512(), "AVX-512F/BW host required");
        let base = vec![19u8; 262_144];
        let mut target = base.clone();
        for i in (0..target.len()).step_by(4096) {
            target[i] ^= 0xa5;
        }
        for wide in [false, true] {
            let mut samples = vec![];
            let mut runs = vec![];
            let mut bytes = vec![];
            for _ in 0..9 {
                let start = Instant::now();
                for _ in 0..1000 {
                    unsafe {
                        black_box(if wide {
                            scan_sparse_xor_avx512(
                                black_box(&base),
                                black_box(&target),
                                &mut runs,
                                &mut bytes,
                                usize::MAX,
                            )
                        } else {
                            scan_sparse_xor_avx2(
                                black_box(&base),
                                black_box(&target),
                                &mut runs,
                                &mut bytes,
                                usize::MAX,
                            )
                        });
                    }
                }
                samples.push(start.elapsed().as_nanos() / 1000);
            }
            samples.sort_unstable();
            eprintln!("sparse_xor avx512={wide} ns_per_chunk={}", samples[4]);
        }
    }
}
