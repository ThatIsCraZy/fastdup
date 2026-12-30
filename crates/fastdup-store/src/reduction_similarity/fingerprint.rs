//! The v1 rolling hash is serial within a span. Four independent, whole-span
//! stripes expose instruction-level parallelism without changing the set of
//! minimizers. Only minima and vote counts cross stripes, both commutative.

use super::{
    MAX_MINIMIZERS_V1, MINIMIZER_SPAN, SHINGLE_BYTES, SHINGLE_ROTATION, SIMILARITY_PROFILE_V1,
    SKETCH_SEEDS, SUPERFEATURE_SEEDS, SimilarityFingerprint, byte_hash, mix64,
};

const LANES: usize = 4;
const OVERLAP: usize = SHINGLE_BYTES - 1;
const WINDOW: usize = MINIMIZER_SPAN + OVERLAP;

pub(super) fn compute(bytes: &[u8]) -> SimilarityFingerprint {
    let mut acc = Accumulator::default();
    let stride = bytes.len().saturating_sub(OVERLAP) / (LANES * MINIMIZER_SPAN) * MINIMIZER_SPAN;
    if stride > 0 {
        stripes(bytes, stride, &mut acc);
    }
    // Up to three whole spans plus a partial one. The final overlap alone
    // produces no additional shingle. A short Chunk still has one vote.
    let mut tail = &bytes[LANES * stride..];
    if bytes.len() < SHINGLE_BYTES {
        acc.observe(first(bytes));
    }
    while tail.len() >= SHINGLE_BYTES {
        let span = &tail[..tail.len().min(WINDOW)];
        let mut rolling = first(&span[..SHINGLE_BYTES]);
        let mut minimum = rolling;
        for (&old, &new) in span.iter().zip(&span[SHINGLE_BYTES..]) {
            rolling = advance(rolling, old, new);
            minimum = minimum.min(rolling);
        }
        acc.observe(minimum);
        tail = &tail[span.len() - OVERLAP..];
    }
    acc.finish()
}

#[inline]
fn first(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .fold(0_u64, |hash, &b| hash.rotate_left(1) ^ byte_hash(b))
}

#[inline]
fn advance(hash: u64, old: u8, new: u8) -> u64 {
    hash.rotate_left(1) ^ (byte_hash(old).rotate_left(SHINGLE_ROTATION) ^ byte_hash(new))
}

fn stripes(bytes: &[u8], stride: usize, acc: &mut Accumulator) {
    let stripes: [&[u8]; LANES] =
        std::array::from_fn(|i| &bytes[i * stride..(i + 1) * stride + OVERLAP]);
    let mut rolling = stripes.map(|s| first(&s[..SHINGLE_BYTES]));
    for start in (0..stride).step_by(MINIMIZER_SPAN) {
        let windows: [&[u8; WINDOW]; LANES] = stripes.map(|stripe| {
            stripe[start..start + WINDOW]
                .try_into()
                .expect("whole v1 span with overlap")
        });
        if start != 0 {
            for i in 0..LANES {
                rolling[i] = advance(rolling[i], stripes[i][start - 1], windows[i][OVERLAP]);
            }
        }
        let mut minima = rolling;
        for step in 1..MINIMIZER_SPAN {
            for i in 0..LANES {
                rolling[i] = advance(rolling[i], windows[i][step - 1], windows[i][step + OVERLAP]);
                minima[i] = minima[i].min(rolling[i]);
            }
        }
        for minimum in minima {
            acc.observe(minimum);
        }
    }
}

type Sketch = [u64; 8];
const PLANES: usize = MAX_MINIMIZERS_V1.ilog2() as usize + 1;
const PENDING: usize = 4;

// Bit j of plane k is bit k of the number of positive votes for bit j.
// The highest legal count (4096) needs 13 planes. Combine pairs of inputs
// with a full adder, propagating higher carries only once per 16 votes.
struct Accumulator {
    superfeatures: [u64; 4],
    planes: [Sketch; PLANES],
    pending: [Sketch; PENDING],
    count: usize,
}

impl Default for Accumulator {
    fn default() -> Self {
        Self {
            superfeatures: [u64::MAX; 4],
            planes: [[0; 8]; PLANES],
            pending: [[0; 8]; PENDING],
            count: 0,
        }
    }
}

impl Accumulator {
    fn observe(&mut self, minimizer: u64) {
        for (slot, seed) in self.superfeatures.iter_mut().zip(SUPERFEATURE_SEEDS) {
            *slot = (*slot).min(mix64(minimizer ^ seed));
        }
        self.add(SKETCH_SEEDS.map(|seed| mix64(minimizer ^ seed)));
    }

    fn add(&mut self, mut carry: Sketch) {
        self.count += 1;
        debug_assert!(self.count <= MAX_MINIMIZERS_V1);
        for level in 0..PENDING {
            if self.count & (1 << level) != 0 {
                self.pending[level] = carry;
                return;
            }
            let plane = &mut self.planes[level];
            let input = self.pending[level];
            for i in 0..8 {
                let different = plane[i] ^ input[i];
                let high = (plane[i] & input[i]) | (different & carry[i]);
                plane[i] = different ^ carry[i];
                carry[i] = high;
            }
        }
        self.propagate(PENDING, carry);
    }

    fn propagate(&mut self, start: usize, mut carry: Sketch) {
        for plane in &mut self.planes[start..] {
            let mut any = 0;
            for i in 0..8 {
                let high = plane[i] & carry[i];
                plane[i] ^= carry[i];
                carry[i] = high;
                any |= high;
            }
            if any == 0 {
                return;
            }
        }
        debug_assert_eq!(carry, [0; 8]);
    }

    fn finish(mut self) -> SimilarityFingerprint {
        debug_assert_ne!(self.count, 0);
        for level in 0..PENDING {
            if self.count & (1 << level) != 0 {
                self.propagate(level, self.pending[level]);
            }
        }
        // Strict majority is the old signed sum > 0. Ties stay zero.
        let threshold = self.count / 2;
        let mut sketch = [0; 8];
        let mut equal = [u64::MAX; 8];
        for (level, plane) in self.planes.into_iter().enumerate().rev() {
            for i in 0..8 {
                if threshold & (1 << level) == 0 {
                    sketch[i] |= equal[i] & plane[i];
                    equal[i] &= !plane[i];
                } else {
                    equal[i] &= plane[i];
                }
            }
        }
        SimilarityFingerprint {
            profile: SIMILARITY_PROFILE_V1,
            superfeatures: self.superfeatures,
            sketch,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_majority_at_all_carry_boundaries_and_profile_extremes() {
        for n in (1..=35).chain([63, 64, 65, 255, 511, 512, 1024, 2047, 2048, 4095, 4096]) {
            let mut acc = Accumulator::default();
            for i in 0..n {
                let word = if i % 2 == 0 {
                    0xaaaa_aaaa_aaaa_aaaa
                } else {
                    0x5555_5555_5555_5555
                };
                acc.add([0, !0, word, !word, 0, !0, word, !word]);
            }
            let even = n % 2 == 0;
            let a = if even { 0 } else { 0xaaaa_aaaa_aaaa_aaaa };
            let b = if even { 0 } else { !a };
            assert_eq!(acc.finish().sketch, [0, !0, a, b, 0, !0, a, b], "{n}");
        }
    }
}
