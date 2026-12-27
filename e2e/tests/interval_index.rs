//! The range index as a store will use it: one entry for every bucket written
//! out, and a search for the buckets a lookup or a range read has to open.
//! Every answer is checked against one worked out by comparing every range
//! directly.

use pli_engine::{BucketId, Interval, IntervalIndex};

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
