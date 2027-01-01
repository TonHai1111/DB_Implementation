//! The keys of the three load patterns.
//!
//! Every pattern gives each key once, so the counts of a run follow from its
//! configuration alone: every key that is put is one more entry in the store.

use std::collections::HashSet;

use crate::rng::Rng;
use crate::Pattern;

/// The first key of the sequential pattern is below this.
const SEQUENTIAL_START_RANGE: u64 = 1 << 32;

/// The keys of the random pattern are below this, whatever their number.
const RANDOM_KEY_RANGE_BITS: u32 = 40;

/// How far the position of the drifting pattern moves up with every key.
const DRIFT_STEP: u64 = 100;

/// The spread of the drifting pattern: a key is at its position or less than
/// this above it. With a step of 100, a key can arrive before or after any
/// of the 15 keys on either side of it, and no further out of order.
const DRIFT_SPREAD: u64 = 1_600;

/// The keys of `pattern` for `seed`, in the order they are put. There are
/// `count` of them, and no key is there twice.
///
/// It is public so that the comparison program, `pli-compare`, loads the
/// same keys as this one for the same pattern, count and seed.
pub fn keys(pattern: Pattern, count: usize, seed: u64) -> Vec<u64> {
    let mut rng = Rng::new(seed);
    match pattern {
        Pattern::Sequential => {
            let start = rng.below(SEQUENTIAL_START_RANGE);
            (0..count as u64).map(|position| start + position).collect()
        }
        Pattern::Random => {
            let mut taken = HashSet::with_capacity(count);
            (0..count)
                .map(|_| loop {
                    // The highest bits of the number: a key below 2^40.
                    let key = rng.next() >> (u64::BITS - RANDOM_KEY_RANGE_BITS);
                    if taken.insert(key) {
                        break key;
                    }
                })
                .collect()
        }
        Pattern::Drifting => {
            let mut taken = HashSet::with_capacity(count);
            (0..count as u64)
                .map(|position| loop {
                    let key = position * DRIFT_STEP + rng.below(DRIFT_SPREAD);
                    if taken.insert(key) {
                        break key;
                    }
                })
                .collect()
        }
    }
}

/// The highest key `keys` can give for `count` keys of `pattern`, whatever
/// the seed, or `None` when there is no key. It is a `u128` so that a count
/// no run can hold still has an answer.
pub(crate) fn highest_key(pattern: Pattern, count: usize) -> Option<u128> {
    let last = (count as u128).checked_sub(1)?;
    Some(match pattern {
        // The highest first key, and one more for every key after it.
        Pattern::Sequential => u128::from(SEQUENTIAL_START_RANGE - 1) + last,
        Pattern::Random => (1 << RANDOM_KEY_RANGE_BITS) - 1,
        // The last position, and the widest spread above it.
        Pattern::Drifting => last * u128::from(DRIFT_STEP) + u128::from(DRIFT_SPREAD - 1),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const COUNT: usize = 4_000;

    #[test]
    fn no_key_of_a_pattern_is_above_the_highest_key_of_its_configuration() {
        for pattern in Pattern::ALL {
            assert_eq!(highest_key(pattern, 0), None, "{pattern}");
            for count in [1, 2, COUNT] {
                let limit = highest_key(pattern, count).expect("a key");
                for seed in [0, 7, u64::MAX] {
                    let keys = keys(pattern, count, seed);
                    assert!(keys.iter().all(|&key| u128::from(key) <= limit));
                }
            }
        }
        // The highest key is one a seed can give, not only a limit above it.
        assert_eq!(highest_key(Pattern::Sequential, 1), Some((1 << 32) - 1));
        assert_eq!(highest_key(Pattern::Sequential, 11), Some((1 << 32) + 9));
        assert_eq!(highest_key(Pattern::Random, 5), Some((1 << 40) - 1));
        assert_eq!(highest_key(Pattern::Drifting, 1), Some(1_599));
        assert_eq!(highest_key(Pattern::Drifting, 11), Some(2_599));
    }

    fn is_sorted(keys: &[u64]) -> bool {
        keys.windows(2).all(|pair| pair[0] <= pair[1])
    }

    fn all_different(keys: &[u64]) -> bool {
        keys.iter().collect::<HashSet<_>>().len() == keys.len()
    }

    #[test]
    fn the_same_seed_gives_the_same_keys_in_every_pattern() {
        for pattern in Pattern::ALL {
            let one = keys(pattern, COUNT, 7);
            let two = keys(pattern, COUNT, 7);
            assert_eq!(one.len(), COUNT, "{pattern}");
            assert_eq!(one, two, "{pattern}");
        }
    }

    #[test]
    fn another_seed_gives_other_keys_in_every_pattern() {
        for pattern in Pattern::ALL {
            let one = keys(pattern, COUNT, 7);
            let two = keys(pattern, COUNT, 8);
            assert_ne!(one, two, "{pattern}");
            // Not the same keys in another order either.
            let one: HashSet<u64> = one.into_iter().collect();
            let two: HashSet<u64> = two.into_iter().collect();
            assert_ne!(one, two, "{pattern}");
        }
    }

    #[test]
    fn every_pattern_gives_the_number_of_keys_asked_for_each_key_once() {
        for pattern in Pattern::ALL {
            for count in [0, 1, 2, 999] {
                let keys = keys(pattern, count, 3);
                assert_eq!(keys.len(), count, "{pattern}");
                assert!(all_different(&keys), "{pattern}");
            }
        }
    }

    #[test]
    fn sequential_keys_ascend_one_by_one() {
        for seed in [0, 7, u64::MAX] {
            let keys = keys(Pattern::Sequential, COUNT, seed);
            assert!(keys[0] < SEQUENTIAL_START_RANGE);
            assert!(keys.windows(2).all(|pair| pair[1] == pair[0] + 1));
        }
    }

    #[test]
    fn random_keys_are_spread_evenly_over_the_fixed_range_in_random_order() {
        let range = 1u64 << RANDOM_KEY_RANGE_BITS;
        for seed in [0, 7, u64::MAX] {
            let keys = keys(Pattern::Random, COUNT, seed);
            assert!(keys.iter().all(|&key| key < range));
            assert!(all_different(&keys));
            assert!(!is_sorted(&keys));

            // Each tenth of the range holds about a tenth of the keys: 400,
            // and between 300 and 500 for certain with these seeds.
            let mut tenths = [0usize; 10];
            for &key in &keys {
                tenths[(key as u128 * 10 / range as u128) as usize] += 1;
            }
            for held in tenths {
                assert!((300..=500).contains(&held), "{tenths:?}");
            }

            // The order is random too: the first half of the keys that are
            // put is spread over the whole range, like all of them.
            let low = keys[..COUNT / 2]
                .iter()
                .filter(|&&key| key < range / 2)
                .count();
            assert!((800..=1_200).contains(&low), "{low}");
        }
    }

    #[test]
    fn the_range_of_the_random_keys_does_not_depend_on_their_number() {
        let range = 1u64 << RANDOM_KEY_RANGE_BITS;
        for count in [10, 100, 1_000] {
            let keys = keys(Pattern::Random, count, 5);
            let highest = *keys.iter().max().expect("a key");
            assert!(highest < range);
            assert!(highest > range / 2, "{count} keys reach {highest}");
        }
    }

    #[test]
    fn drifting_keys_move_upward_with_a_spread_around_the_position() {
        for seed in [0, 7, u64::MAX] {
            let keys = keys(Pattern::Drifting, COUNT, seed);
            assert!(all_different(&keys));

            // Every key is at its position or less than the spread above it.
            for (position, &key) in keys.iter().enumerate() {
                let lowest = position as u64 * DRIFT_STEP;
                assert!((lowest..lowest + DRIFT_SPREAD).contains(&key));
            }

            // A little out of order: many keys are below the key before
            // them, and the spread is used up to both of its ends.
            let backward = keys.windows(2).filter(|pair| pair[1] < pair[0]).count();
            assert!(backward > COUNT / 4, "{backward}");
            let offsets = keys
                .iter()
                .enumerate()
                .map(|(position, &key)| key - position as u64 * DRIFT_STEP);
            assert!(offsets.clone().min() < Some(DRIFT_SPREAD / 10));
            assert!(offsets.max() > Some(DRIFT_SPREAD * 9 / 10));

            // Upward over time: a key is above every key that came a whole
            // spread before it.
            let apart = (DRIFT_SPREAD / DRIFT_STEP) as usize;
            for (position, &key) in keys.iter().enumerate().skip(apart) {
                assert!(key > keys[position - apart]);
            }
        }
    }
}
