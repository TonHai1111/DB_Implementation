//! The range index as a store will use it: one entry for every bucket written
//! out, and a search for the buckets a lookup or a range read has to open.
//! Every answer is checked against one worked out by comparing every range
//! directly. With `u64` keys, and with `i64`, `FloatKey` and `String` keys
//! from a fixed seed.
//!
//! And the buckets nearest first, as a nearest search will read them: for
//! `u64`, `i64` and `FloatKey` keys, the whole order for many keys is checked
//! against one worked out from every range directly.

use pli_engine::{BucketId, FloatKey, Interval, IntervalIndex, Key, NumberKey};

/// A small generator of numbers that look random and are the same on every
/// run, so the test needs no dependency.
struct Numbers(u64);

impl Numbers {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }
}

/// The ids of the ranges that share a key with `[low, high]`, found without
/// the index or `Interval`, in ascending order.
fn expected(ranges: &[(u64, u64, u64)], low: u64, high: u64) -> Vec<BucketId> {
    let mut ids: Vec<u64> = ranges
        .iter()
        .filter(|&&(range_low, range_high, _)| range_low <= high && low <= range_high)
        .map(|&(_, _, id)| id)
        .collect();
    ids.sort_unstable();
    ids.into_iter().map(BucketId).collect()
}

#[test]
fn searches_over_a_few_hundred_bucket_ranges_match_a_direct_comparison() {
    const BUCKETS: u64 = 400;
    const KEYS: u64 = 100_000;
    let mut numbers = Numbers(2017);

    // Bucket ranges of nearly sorted data: they move up the key space, differ
    // in width and overlap their neighbours. Some are one key wide, and every
    // tenth repeats the range before it.
    let mut ranges: Vec<(u64, u64, u64)> = Vec::new();
    for id in 0..BUCKETS {
        if id % 10 == 9 {
            let (low, high, _) = ranges[ranges.len() - 1];
            ranges.push((low, high, id));
            continue;
        }
        let low = id * (KEYS / BUCKETS) + numbers.below(500);
        let high = low + numbers.below(4) * numbers.below(600);
        ranges.push((low, high, id));
    }

    // The buckets do not reach the index in order of id.
    let mut arrival = ranges.clone();
    for i in (1..arrival.len()).rev() {
        let j = numbers.below(i as u64 + 1) as usize;
        arrival.swap(i, j);
    }

    let mut index = IntervalIndex::new();
    assert!(index.is_empty());
    for &(low, high, id) in &arrival {
        index.insert(Interval::new(low, high).expect("low <= high"), BucketId(id));
    }
    assert_eq!(index.len(), BUCKETS as usize);

    let check = |low: u64, high: u64| -> usize {
        let found = index.search(&Interval::new(low, high).expect("low <= high"));
        assert_eq!(
            found,
            expected(&ranges, low, high),
            "search [{low}, {high}]"
        );
        found.len()
    };

    // A search over everything finds every bucket, in order of id.
    assert_eq!(check(0, u64::MAX), BUCKETS as usize);
    // Above every range: nothing.
    assert_eq!(check(KEYS * 2, u64::MAX), 0);
    // A range in the middle finds some buckets and not all.
    let some = check(40_000, 45_000);
    assert!(0 < some && some < BUCKETS as usize);

    // The ends of every bucket's range, as lookups of one key, and the key
    // just outside each end.
    for &(low, high, _) in &ranges {
        assert!(check(low, low) >= 1);
        assert!(check(high, high) >= 1);
        check(low.saturating_sub(1), low.saturating_sub(1));
        check(high + 1, high + 1);
    }

    // Lookups of one key and range reads of several widths, all over the keys.
    let mut none = 0;
    for _ in 0..500 {
        let key = numbers.below(KEYS + 2_000);
        if check(key, key) == 0 {
            none += 1;
        }
        let low = numbers.below(KEYS);
        check(low, low + numbers.below(50));
        check(low, low + numbers.below(5_000));
    }
    assert!(none > 0, "some lookups should find no bucket");
}

#[test]
fn searches_over_100_000_bucket_ranges_match_a_direct_comparison() {
    const BUCKETS: u64 = 100_000;
    const KEYS: u64 = 10_000_000;
    let mut numbers = Numbers(24);

    // Bucket ranges as a store with several open buckets leaves them: most
    // are narrow, some are wide and hold many others inside, some are one
    // key wide, and every tenth repeats the range before it.
    let mut ranges: Vec<(u64, u64, u64)> = Vec::new();
    for id in 0..BUCKETS {
        if id % 10 == 9 {
            let (low, high, _) = ranges[ranges.len() - 1];
            ranges.push((low, high, id));
            continue;
        }
        let low = numbers.below(KEYS);
        let width = match numbers.below(100) {
            0 => numbers.below(KEYS / 10),
            1..=9 => 0,
            _ => numbers.below(300),
        };
        ranges.push((low, low + width, id));
    }

    let mut index = IntervalIndex::new();
    for &(low, high, id) in &ranges {
        index.insert(Interval::new(low, high).expect("low <= high"), BucketId(id));
    }
    assert_eq!(index.len(), BUCKETS as usize);

    let check = |low: u64, high: u64| -> usize {
        let found = index.search(&Interval::new(low, high).expect("low <= high"));
        assert_eq!(
            found,
            expected(&ranges, low, high),
            "search [{low}, {high}]"
        );
        found.len()
    };

    // A search over everything finds every bucket, in order of id.
    assert_eq!(check(0, u64::MAX), BUCKETS as usize);
    // Above every range: nothing.
    assert_eq!(check(KEYS * 2, u64::MAX), 0);
    // The lowest and the highest key there can be.
    check(0, 0);
    check(u64::MAX, u64::MAX);

    // The ends of some buckets' ranges, as lookups of one key, and the key
    // just outside each end.
    for &(low, high, _) in ranges.iter().step_by(1_000) {
        assert!(check(low, low) >= 1);
        assert!(check(high, high) >= 1);
        check(low.saturating_sub(1), low.saturating_sub(1));
        check(high + 1, high + 1);
    }

    // Lookups of one key and range reads of several widths, all over the keys.
    let mut fewest = usize::MAX;
    let mut most = 0;
    for _ in 0..100 {
        let key = numbers.below(KEYS + KEYS / 5);
        let found = check(key, key);
        fewest = fewest.min(found);
        most = most.max(found);
        let low = numbers.below(KEYS);
        check(low, low + numbers.below(50));
        check(low, low + numbers.below(50_000));
    }
    assert_eq!(fewest, 0, "some lookups should find no bucket");
    assert!(most > 1, "some lookups should find several buckets");
}

/// The ids of the ranges that share a key with `[low, high]`, for keys of any
/// type: found without the index or `Interval`, by comparing the keys of
/// every range, in ascending order.
fn expected_of_keys<K: Key>(ranges: &[(K, K, u64)], low: &K, high: &K) -> Vec<BucketId> {
    let mut ids: Vec<u64> = ranges
        .iter()
        .filter(|(range_low, range_high, _)| range_low <= high && low <= range_high)
        .map(|&(_, _, id)| id)
        .collect();
    ids.sort_unstable();
    ids.into_iter().map(BucketId).collect()
}

/// The test of 100,000 `u64` ranges above, for keys of any type and 50,000
/// ranges. `key` gives the key at a place, a number from 0 to three times
/// `KEYS`, and a higher place has a higher key.
fn searches_over_50_000_bucket_ranges_match_a_direct_comparison<K: Key>(
    seed: u64,
    key: impl Fn(u64) -> K,
) {
    const BUCKETS: u64 = 50_000;
    const KEYS: u64 = 5_000_000;
    let mut numbers = Numbers(seed);

    // Bucket ranges as a store with several open buckets leaves them: most
    // are narrow, some are wide and hold many others inside, some are one
    // key wide, and every tenth repeats the range before it.
    let mut places: Vec<(u64, u64)> = Vec::new();
    let mut ranges: Vec<(K, K, u64)> = Vec::new();
    for id in 0..BUCKETS {
        if id % 10 == 9 {
            let (low, high) = places[places.len() - 1];
            places.push((low, high));
            ranges.push((key(low), key(high), id));
            continue;
        }
        let low = numbers.below(KEYS);
        let width = match numbers.below(100) {
            0 => numbers.below(KEYS / 10),
            1..=9 => 0,
            _ => numbers.below(300),
        };
        places.push((low, low + width));
        ranges.push((key(low), key(low + width), id));
    }
    // The keys have the order of their places.
    for &(low, high) in places.iter().step_by(1_000) {
        assert!(key(low) < key(low + 1) && key(high) < key(high + 1));
        assert_eq!(key(low) < key(high), low < high);
    }

    let mut index: IntervalIndex<K> = IntervalIndex::new();
    assert!(index.is_empty());
    for (low, high, id) in &ranges {
        let range = Interval::new(low.clone(), high.clone()).expect("low <= high");
        index.insert(range, BucketId(*id));
    }
    assert_eq!(index.len(), BUCKETS as usize);

    let check = |low: u64, high: u64| -> usize {
        let (low_key, high_key) = (key(low), key(high));
        let wanted = expected_of_keys(&ranges, &low_key, &high_key);
        let found = index.search(&Interval::new(low_key, high_key).expect("low <= high"));
        assert_eq!(found, wanted, "search of the places [{low}, {high}]");
        found.len()
    };

    // A search over everything finds every bucket, in order of id.
    assert_eq!(check(0, KEYS * 3), BUCKETS as usize);
    // Above every range: nothing.
    assert_eq!(check(KEYS * 2, KEYS * 3), 0);
    // The lowest place there is.
    check(0, 0);

    // The ends of some buckets' ranges, as lookups of one key, and the key
    // just outside each end.
    for &(low, high) in places.iter().step_by(1_000) {
        assert!(check(low, low) >= 1);
        assert!(check(high, high) >= 1);
        check(low.saturating_sub(1), low.saturating_sub(1));
        check(high + 1, high + 1);
    }

    // Lookups of one key and range reads of several widths, all over the keys.
    let mut fewest = usize::MAX;
    let mut most = 0;
    for _ in 0..100 {
        let place = numbers.below(KEYS + KEYS / 5);
        let found = check(place, place);
        fewest = fewest.min(found);
        most = most.max(found);
        let low = numbers.below(KEYS);
        check(low, low + numbers.below(50));
        check(low, low + numbers.below(50_000));
    }
    assert_eq!(fewest, 0, "some lookups should find no bucket");
    assert!(most > 1, "some lookups should find several buckets");
}

#[test]
fn searches_over_50_000_ranges_of_i64_keys_match_a_direct_comparison() {
    // Half of the ranges are below zero, and some reach across it.
    searches_over_50_000_bucket_ranges_match_a_direct_comparison::<i64>(109, |place| {
        place as i64 - 2_500_000
    });
}

#[test]
fn searches_over_50_000_ranges_of_float_keys_match_a_direct_comparison() {
    // Keys an eighth apart, below and above zero.
    searches_over_50_000_bucket_ranges_match_a_direct_comparison(110, |place| {
        FloatKey::new((place as f64 - 2_500_000.0) / 8.0).expect("a number")
    });
}

#[test]
fn searches_over_50_000_ranges_of_text_keys_match_a_direct_comparison() {
    // The digits of the place, all of one length, so the order of the bytes
    // of the text is the order of the places.
    searches_over_50_000_bucket_ranges_match_a_direct_comparison(111, |place| {
        format!("key-{place:08}")
    });
}

/// 30,000 bucket ranges from `seed`, and for many keys from the seed the
/// whole order that `nearest_first` gives, checked against a direct
/// computation: every range with its `distance_to`, sorted by distance and
/// then by id. `key` gives the key at a place, a number from 0 to three
/// times `KEYS`, and a higher place has a higher key.
fn the_buckets_nearest_first_match_a_direct_computation<K: NumberKey>(
    seed: u64,
    key: impl Fn(u64) -> K,
) {
    const BUCKETS: u64 = 30_000;
    const KEYS: u64 = 3_000_000;
    let mut numbers = Numbers(seed);

    // Bucket ranges as a store with several open buckets leaves them: most
    // are narrow, some are wide and hold many others inside, some are one
    // key wide, and every tenth repeats the range before it. They start
    // above the lowest place, so that a key can be below them all.
    let mut places: Vec<(u64, u64)> = Vec::new();
    let mut ranges: Vec<(Interval<K>, u64)> = Vec::new();
    for id in 0..BUCKETS {
        let (low, high) = if id % 10 == 9 {
            places[places.len() - 1]
        } else {
            let low = KEYS / 10 + numbers.below(KEYS);
            let width = match numbers.below(100) {
                0 => numbers.below(KEYS / 10),
                1..=9 => 0,
                _ => numbers.below(300),
            };
            (low, low + width)
        };
        places.push((low, high));
        let range = Interval::new(key(low), key(high)).expect("low <= high");
        ranges.push((range, id));
    }

    let mut index: IntervalIndex<K> = IntervalIndex::new();
    assert!(index.nearest_first(&key(0)).next().is_none());
    for (range, id) in &ranges {
        index.insert(range.clone(), BucketId(*id));
    }

    // Returns how many buckets have the key in their range, and how many
    // come at the same distance as the bucket before them.
    let check = |place: u64| -> (usize, usize) {
        let searched = key(place);
        let mut wanted: Vec<(K::Distance, u64)> = ranges
            .iter()
            .map(|(range, id)| (range.distance_to(&searched), *id))
            .collect();
        wanted.sort();
        let wanted: Vec<(BucketId, K::Distance)> = wanted
            .into_iter()
            .map(|(distance, id)| (BucketId(id), distance))
            .collect();
        let found: Vec<(BucketId, K::Distance)> = index.nearest_first(&searched).collect();
        assert_eq!(found.len(), BUCKETS as usize);
        assert!(
            found == wanted,
            "the order for the key at the place {place}"
        );
        let zero = searched.distance(&searched);
        let inside = found
            .iter()
            .filter(|(_, distance)| distance == &zero)
            .count();
        let ties = found.windows(2).filter(|two| two[0].1 == two[1].1).count();
        (inside, ties)
    };

    // Below every range and above every range: no bucket holds the key.
    assert_eq!(check(0).0, 0);
    assert_eq!(check(KEYS * 3).0, 0);
    // The ends of one bucket's range, and the places just outside them.
    let (low, high) = places[0];
    assert!(check(low).0 >= 1);
    assert!(check(high).0 >= 1);
    check(low - 1);
    check(high + 1);

    // Keys all over the ranges, and a little outside them.
    let mut fewest = usize::MAX;
    let mut most = 0;
    for _ in 0..40 {
        let (inside, ties) = check(numbers.below(KEYS + KEYS / 5));
        fewest = fewest.min(inside);
        most = most.max(inside);
        assert!(ties > 0, "some buckets should be at the same distance");
    }
    assert_eq!(fewest, 0, "some keys should be in no bucket");
    assert!(most > 1, "some keys should be in several buckets");
}

#[test]
fn the_buckets_nearest_first_of_u64_keys_match_a_direct_computation() {
    the_buckets_nearest_first_match_a_direct_computation::<u64>(135, |place| place);
}

#[test]
fn the_buckets_nearest_first_of_i64_keys_match_a_direct_computation() {
    // Half of the ranges are below zero, and some reach across it.
    the_buckets_nearest_first_match_a_direct_computation::<i64>(136, |place| {
        place as i64 - 1_800_000
    });
}

#[test]
fn the_buckets_nearest_first_of_float_keys_match_a_direct_computation() {
    // Keys an eighth apart, below and above zero.
    the_buckets_nearest_first_match_a_direct_computation(137, |place| {
        FloatKey::new((place as f64 - 1_800_000.0) / 8.0).expect("a number")
    });
}
