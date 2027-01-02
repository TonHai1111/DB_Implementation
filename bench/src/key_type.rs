//! The key of each key type for a number of a load pattern.
//!
//! The patterns make their keys as `u64` numbers. A run on a store of
//! another key type turns each number into a key of that type, by a rule
//! that keeps the order: of two numbers, the lower one gives the lower key.
//! So the store sees the same keys in the same places, whatever their type:
//! every key goes to the same open bucket, every bucket fills and splits at
//! the same moment, and every lookup and scan reads the same files. That is
//! why the counts of a run do not depend on the key type, but for the two
//! that count the bytes of the keys themselves: `bytes on disk` and `log
//! bytes at close` are larger with text keys, which are 24 bytes each where
//! the keys of the other three types are 8.
//!
//! This holds for a run whose log stays below the limit of the store,
//! `Options::max_log_bytes`. The program opens the store with the same
//! options for every key type. The store makes a save point when its log
//! has grown past the limit, which is in bytes, and a save point writes the
//! open buckets as they are, full or not. The log records of text keys are
//! larger, so in a run large enough for the log to pass the limit a store
//! of text keys makes its save points at other moments, and its other
//! counts can differ from those of the run of `u64` keys.
//!
//! The four rules are the four `from_number` functions of this file, and no
//! other code of the crate makes a key.

use pli_local::{FloatKey, Key};

/// The numbers from this one on are not all exact as an `f64`: 2^53. An
/// `f64` has 53 bits for the digits of a number, so every whole number
/// below 2^53 is an `f64` of its own, and 2^53 + 1 is not: it becomes 2^53.
pub(crate) const FLOAT_EXACT_LIMIT: u64 = 1 << 53;

/// A key type the performance program can measure: one whose keys are made
/// from the numbers of a load pattern.
pub(crate) trait BenchKey: Key {
    /// The key for `number`. Of two numbers, the lower one gives the lower
    /// key, and two different numbers give two different keys.
    fn from_number(number: u64) -> Self;
}

impl BenchKey for u64 {
    /// The number itself, so the order is kept as it is.
    fn from_number(number: u64) -> u64 {
        number
    }
}

impl BenchKey for i64 {
    /// The number with its highest bit turned over, read as an `i64`.
    ///
    /// It keeps the order because it takes 2^63 off every number: a number
    /// below 2^63 has the highest bit 0, which becomes 1, the sign of a
    /// number below zero, and gives `number - 2^63`; a number from 2^63 on
    /// has the highest bit 1, which becomes 0, and gives `number - 2^63`
    /// too. The lowest number, 0, is the lowest `i64`, and the highest is
    /// the highest. Taking the same amount off two numbers does not change
    /// which one is lower.
    fn from_number(number: u64) -> i64 {
        (number ^ (1 << 63)) as i64
    }
}

impl BenchKey for FloatKey {
    /// The number as an `f64`.
    ///
    /// It keeps the order because every number below 2^53,
    /// [`FLOAT_EXACT_LIMIT`], is exact as an `f64`, and floating-point
    /// numbers are ordered by their value: two different numbers stay two
    /// different values, in the same order. From 2^53 on, two numbers next
    /// to each other can become the same `f64`, and two keys would be one.
    /// [`Config::check`](crate::Config::check) refuses a configuration
    /// that can make such a number, so none arrives here.
    fn from_number(number: u64) -> FloatKey {
        FloatKey::new(number as f64).expect("a whole number is not \"not a number\"")
    }
}

impl BenchKey for String {
    /// The number in 20 decimal digits, with zeros in front.
    ///
    /// Text is ordered by its bytes, from the first one on. It keeps the
    /// order because all these texts have the same length, 20 digits, which
    /// is enough for the highest `u64`, so the first digit in which two of
    /// them differ is the highest decimal place in which the two numbers
    /// differ, and the bytes of the digits `0` to `9` ascend as the digits
    /// do. Without the zeros in front, `10` would be below `9`.
    fn from_number(number: u64) -> String {
        format!("{number:020}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pli_local::KeyType;

    /// Pairs of numbers, the lower one first: at the lowest number the
    /// patterns make, around the middle, where the highest bit changes, and
    /// at the highest number, each below `limit`.
    fn pairs(limit: u128) -> Vec<(u64, u64)> {
        let highest = u64::try_from(limit - 1).expect("a u64");
        let all = [
            (0, 1),
            (0, highest),
            (9, 10),
            (99, 100),
            (1_599, 1_600),
            ((1 << 40) - 1, 1 << 40),
            ((1 << 52) - 1, 1 << 52),
            ((1 << 53) - 2, (1 << 53) - 1),
            ((1 << 63) - 1, 1 << 63),
            (1 << 63, (1 << 63) + 1),
            (9_999_999_999_999_999_999, 10_000_000_000_000_000_000),
            (highest / 2, highest / 2 + 1),
            (highest - 1, highest),
        ];
        all.into_iter()
            .filter(|&(_, high)| u128::from(high) < limit)
            .collect()
    }

    /// Two numbers and their two keys are in the same order.
    fn keeps_the_order<K: BenchKey>(limit: u128) {
        let pairs = pairs(limit);
        assert!(pairs.contains(&(0, 1)));
        let highest = u64::try_from(limit - 1).expect("a u64");
        assert!(pairs.contains(&(highest - 1, highest)));
        for (low, high) in pairs {
            assert!(low < high);
            let (low_key, high_key) = (K::from_number(low), K::from_number(high));
            assert!(low_key < high_key, "{low} {high}");
            assert!(high_key > low_key, "{low} {high}");
            assert!(K::from_number(low) == low_key, "{low}");
            assert!(K::from_number(high) == high_key, "{high}");
        }
    }

    #[test]
    fn the_u64_rule_keeps_the_order_from_the_lowest_to_the_highest_number() {
        keeps_the_order::<u64>(1 << 64);
        assert_eq!(u64::from_number(0), 0);
        assert_eq!(u64::from_number(u64::MAX), u64::MAX);
    }

    #[test]
    fn the_i64_rule_keeps_the_order_from_the_lowest_to_the_highest_number() {
        keeps_the_order::<i64>(1 << 64);
        assert_eq!(i64::from_number(0), i64::MIN);
        assert_eq!(i64::from_number((1 << 63) - 1), -1);
        assert_eq!(i64::from_number(1 << 63), 0);
        assert_eq!(i64::from_number(u64::MAX), i64::MAX);
    }

    #[test]
    fn the_float_rule_keeps_the_order_from_the_lowest_number_up_to_the_exact_limit() {
        keeps_the_order::<FloatKey>(u128::from(FLOAT_EXACT_LIMIT));
        assert_eq!(FloatKey::from_number(0).get(), 0.0);
        assert_eq!(FloatKey::from_number(7).get(), 7.0);
        let highest = FLOAT_EXACT_LIMIT - 1;
        assert_eq!(FloatKey::from_number(highest).get() as u64, highest);
    }

    #[test]
    fn the_limit_of_the_float_rule_is_where_two_numbers_become_one() {
        // Why the limit is there: just above it the order is lost.
        let limit = FLOAT_EXACT_LIMIT;
        assert_eq!(limit, 9_007_199_254_740_992);
        assert!(FloatKey::from_number(limit - 1) < FloatKey::from_number(limit));
        assert!(FloatKey::from_number(limit) == FloatKey::from_number(limit + 1));
    }

    #[test]
    fn the_text_rule_keeps_the_order_from_the_lowest_to_the_highest_number() {
        keeps_the_order::<String>(1 << 64);
        assert_eq!(String::from_number(0), "00000000000000000000");
        assert_eq!(String::from_number(42), "00000000000000000042");
        assert_eq!(String::from_number(u64::MAX), "18446744073709551615");
        assert_eq!(String::from_number(u64::MAX).len(), 20);
    }

    #[test]
    fn many_numbers_sort_the_same_way_as_their_keys_of_each_type() {
        // Numbers all over the range the float rule takes, from a fixed
        // seed, and a few next to each other.
        let mut rng = crate::rng::Rng::new(53);
        let mut numbers: Vec<u64> = (0..2_000)
            .map(|_| rng.below(FLOAT_EXACT_LIMIT))
            .chain(0..50)
            .chain(FLOAT_EXACT_LIMIT - 50..FLOAT_EXACT_LIMIT)
            .collect();
        fn sorted_by_key<K: BenchKey>(numbers: &[u64]) -> Vec<u64> {
            let mut by_key = numbers.to_vec();
            by_key.sort_by_key(|&number| K::from_number(number));
            by_key
        }
        let by_i64 = sorted_by_key::<i64>(&numbers);
        let by_float = sorted_by_key::<FloatKey>(&numbers);
        let by_text = sorted_by_key::<String>(&numbers);
        numbers.sort_unstable();
        assert_eq!(by_i64, numbers);
        assert_eq!(by_float, numbers);
        assert_eq!(by_text, numbers);
    }

    #[test]
    fn each_rule_makes_keys_of_its_own_key_type() {
        assert_eq!(<u64 as Key>::TYPE, KeyType::U64);
        assert_eq!(<i64 as Key>::TYPE, KeyType::I64);
        assert_eq!(<FloatKey as Key>::TYPE, KeyType::Float);
        assert_eq!(<String as Key>::TYPE, KeyType::Text);
    }
}
