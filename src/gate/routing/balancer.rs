//! Weighted power-of-two-choices selection (draft §8).
//!
//! The balancer is a pure function over candidate views: the caller filters
//! targets, snapshots per-backend inflight/EWMA state, and performs the
//! atomic permit acquisition afterwards. Randomness comes from an explicit
//! seedable PRNG so the sampling distribution is machine-verifiable.

use super::config::BalancingAlgorithm;

/// Deterministic xorshift64* PRNG. Not cryptographic — selection only.
#[derive(Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        // splitmix64 scramble so small seeds still diverge.
        let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        Rng((z ^ (z >> 31)).max(1))
    }

    pub fn from_entropy() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let addr = &nanos as *const u64 as u64;
        Rng::new(nanos ^ addr.rotate_left(32))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform-enough draw in `0..bound` via widening multiply.
    fn gen_below(&mut self, bound: u64) -> u64 {
        ((self.next_u64() as u128 * bound as u128) >> 64) as u64
    }
}

/// One selectable target as seen at selection time. `inflight`/`capacity`
/// are a read-only snapshot; the caller still needs an atomic `try_acquire`.
#[derive(Debug, Clone)]
pub struct Candidate {
    /// Caller-side index (into its own filtered target list).
    pub index: usize,
    /// Slow-start-adjusted weight, always >= 1.
    pub effective_weight: u64,
    pub inflight: u64,
    pub capacity: u64,
    pub ewma_first_byte_ms: f64,
}

/// Picks one candidate position (index into `candidates`) or `None` when
/// the slice is empty.
pub fn select(
    algorithm: BalancingAlgorithm,
    candidates: &[Candidate],
    rng: &mut Rng,
) -> Option<usize> {
    match candidates.len() {
        0 => None,
        1 => Some(0),
        _ => match algorithm {
            BalancingAlgorithm::WeightedRandom => weighted_pick(candidates, usize::MAX, rng),
            BalancingAlgorithm::WeightedP2c => {
                let a = weighted_pick(candidates, usize::MAX, rng)?;
                let b = weighted_pick(candidates, a, rng)?;
                Some(prefer(candidates, a, b))
            }
        },
    }
}

/// Weighted sample over all candidates except `exclude` (pass `usize::MAX`
/// to exclude nothing).
fn weighted_pick(candidates: &[Candidate], exclude: usize, rng: &mut Rng) -> Option<usize> {
    let total: u64 = candidates
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != exclude)
        .map(|(_, c)| c.effective_weight)
        .sum();
    if total == 0 {
        return None;
    }
    let mut draw = rng.gen_below(total);
    for (i, candidate) in candidates.iter().enumerate() {
        if i == exclude {
            continue;
        }
        if draw < candidate.effective_weight {
            return Some(i);
        }
        draw -= candidate.effective_weight;
    }
    None
}

/// P2C comparison (draft §8.2): normalized inflight via integer
/// cross-multiplication, then first-byte EWMA, then the first weighted
/// sample (itself weight-distributed, so no fixed-ID bias).
fn prefer(candidates: &[Candidate], a: usize, b: usize) -> usize {
    let (ca, cb) = (&candidates[a], &candidates[b]);
    let norm_a = ca.inflight.saturating_mul(cb.capacity.max(1));
    let norm_b = cb.inflight.saturating_mul(ca.capacity.max(1));
    if norm_a != norm_b {
        return if norm_a < norm_b { a } else { b };
    }
    if ca.ewma_first_byte_ms != cb.ewma_first_byte_ms {
        return if ca.ewma_first_byte_ms < cb.ewma_first_byte_ms {
            a
        } else {
            b
        };
    }
    a
}

/// Slow-start effective weight (draft §8.2): ramps linearly from 10% to
/// 100% of the configured weight over `slow_start_secs`. Never below 1.
pub fn effective_weight(weight: u32, ramp_elapsed_ms: u64, slow_start_ms: u64) -> u64 {
    if slow_start_ms == 0 || ramp_elapsed_ms >= slow_start_ms {
        return u64::from(weight).max(1);
    }
    let base = u64::from(weight) * 100; // permille-ish fixed point
    let floor = base / 10;
    let ramp = (base - floor).saturating_mul(ramp_elapsed_ms) / slow_start_ms;
    ((floor + ramp) / 100).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn candidate(index: usize, weight: u64) -> Candidate {
        Candidate {
            index,
            effective_weight: weight,
            inflight: 0,
            capacity: 8,
            ewma_first_byte_ms: 100.0,
        }
    }

    /// Draft §18.1: 100k weighted samples with a fixed seed stay within
    /// 3 percentage points of the normalized weights.
    #[test]
    fn weighted_sampling_matches_normalized_weights_within_3pp() {
        let candidates: Vec<Candidate> = vec![
            candidate(0, 100),
            candidate(1, 200),
            candidate(2, 300),
            candidate(3, 400),
        ];
        let total: u64 = candidates.iter().map(|c| c.effective_weight).sum();
        let mut rng = Rng::new(42);
        let mut counts: HashMap<usize, u64> = HashMap::new();
        const DRAWS: u64 = 100_000;
        for _ in 0..DRAWS {
            let pick = weighted_pick(&candidates, usize::MAX, &mut rng).expect("pick");
            *counts.entry(pick).or_default() += 1;
        }
        for (i, c) in candidates.iter().enumerate() {
            let observed = *counts.get(&i).unwrap_or(&0) as f64 / DRAWS as f64;
            let expected = c.effective_weight as f64 / total as f64;
            assert!(
                (observed - expected).abs() <= 0.03,
                "candidate {i}: observed {observed:.4}, expected {expected:.4}"
            );
        }
    }

    #[test]
    fn p2c_prefers_lower_normalized_inflight() {
        let mut candidates = vec![candidate(0, 100), candidate(1, 100)];
        candidates[0].inflight = 6; // 6/8
        candidates[1].inflight = 2; // 2/8
        let mut rng = Rng::new(7);
        for _ in 0..1_000 {
            let pick =
                select(BalancingAlgorithm::WeightedP2c, &candidates, &mut rng).expect("selection");
            assert_eq!(pick, 1, "lower normalized inflight must win");
        }
    }

    #[test]
    fn p2c_normalizes_inflight_by_capacity() {
        // 4/64 (6.25%) must beat 2/8 (25%) despite the higher absolute count.
        let mut big = candidate(0, 100);
        big.inflight = 4;
        big.capacity = 64;
        let mut small = candidate(1, 100);
        small.inflight = 2;
        small.capacity = 8;
        let candidates = vec![big, small];
        let mut rng = Rng::new(11);
        for _ in 0..1_000 {
            let pick =
                select(BalancingAlgorithm::WeightedP2c, &candidates, &mut rng).expect("selection");
            assert_eq!(pick, 0);
        }
    }

    #[test]
    fn p2c_breaks_inflight_ties_by_ewma() {
        let mut candidates = vec![candidate(0, 100), candidate(1, 100)];
        candidates[0].ewma_first_byte_ms = 900.0;
        candidates[1].ewma_first_byte_ms = 90.0;
        let mut rng = Rng::new(13);
        for _ in 0..1_000 {
            let pick =
                select(BalancingAlgorithm::WeightedP2c, &candidates, &mut rng).expect("selection");
            assert_eq!(pick, 1, "lower EWMA must win on inflight tie");
        }
    }

    #[test]
    fn single_candidate_is_selected_directly() {
        let candidates = vec![candidate(0, 100)];
        let mut rng = Rng::new(1);
        assert_eq!(
            select(BalancingAlgorithm::WeightedP2c, &candidates, &mut rng),
            Some(0)
        );
        assert_eq!(select(BalancingAlgorithm::WeightedP2c, &[], &mut rng), None);
    }

    #[test]
    fn slow_start_ramps_from_ten_percent_to_full() {
        assert_eq!(effective_weight(100, 0, 30_000), 10);
        assert_eq!(effective_weight(100, 15_000, 30_000), 55);
        assert_eq!(effective_weight(100, 30_000, 30_000), 100);
        assert_eq!(effective_weight(100, 60_000, 30_000), 100);
        // slow start disabled
        assert_eq!(effective_weight(100, 0, 0), 100);
        // tiny weights never hit zero
        assert_eq!(effective_weight(1, 0, 30_000), 1);
    }

    #[test]
    fn fixed_seed_is_reproducible() {
        let candidates = vec![candidate(0, 100), candidate(1, 300)];
        let picks = |seed: u64| -> Vec<usize> {
            let mut rng = Rng::new(seed);
            (0..32)
                .map(|_| weighted_pick(&candidates, usize::MAX, &mut rng).expect("pick"))
                .collect()
        };
        assert_eq!(picks(99), picks(99));
        assert_ne!(picks(99), picks(100));
    }
}
