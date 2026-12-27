//! The index over the buckets' key ranges: which buckets can hold keys in a
//! given range?
//!
//! Inside it is a plain list for now, and a search compares every interval.
//! The IB-Tree replaces the inside later and keeps these functions.

use crate::interval::Interval;

/// The id of a bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BucketId(pub u64);

/// The key intervals of the buckets, each with the id of its bucket.
#[derive(Debug, Clone, Default)]
pub struct IntervalIndex {
    entries: Vec<(Interval, BucketId)>,
}

impl IntervalIndex {
    /// Makes an empty index.
    pub fn new() -> IntervalIndex {
        IntervalIndex::default()
    }

    /// Records that the bucket `id` holds keys in `interval`. Several buckets
    /// may have the same or overlapping intervals.
    pub fn insert(&mut self, interval: Interval, id: BucketId) {
        self.entries.push((interval, id));
    }

    /// The ids of all buckets whose interval overlaps `interval`, in
    /// ascending order of id. An id is listed once, also when it was inserted
    /// with several intervals that overlap.
    pub fn search(&self, interval: &Interval) -> Vec<BucketId> {
        let mut ids: Vec<BucketId> = self
            .entries
            .iter()
            .filter(|(held, _)| held.overlaps(interval))
            .map(|&(_, id)| id)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// The number of intervals recorded.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True when no interval is recorded.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interval(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    fn index_of(ranges: &[(u64, u64, u64)]) -> IntervalIndex {
        let mut index = IntervalIndex::new();
        for &(low, high, id) in ranges {
            index.insert(interval(low, high), BucketId(id));
        }
        index
    }

    fn ids(ids: &[u64]) -> Vec<BucketId> {
        ids.iter().copied().map(BucketId).collect()
    }

    #[test]
    fn a_new_index_is_empty_and_finds_nothing() {
        let index = IntervalIndex::new();
        assert!(index.is_empty());
        assert_eq!(index.len(), 0);
        assert_eq!(index.search(&interval(0, u64::MAX)), []);
    }

    #[test]
    fn len_counts_the_inserted_intervals() {
        let mut index = IntervalIndex::new();
        index.insert(interval(1, 5), BucketId(1));
        assert!(!index.is_empty());
        assert_eq!(index.len(), 1);
        index.insert(interval(1, 5), BucketId(2));
        index.insert(interval(3, 9), BucketId(3));
        assert_eq!(index.len(), 3);
    }

    #[test]
    fn a_bucket_id_wraps_a_u64() {
        let id = BucketId(42);
        assert_eq!(id.0, 42);
        assert!(BucketId(1) < BucketId(2));
    }

    #[test]
    fn intervals_apart_are_found_one_by_one() {
        let index = index_of(&[(0, 9, 1), (20, 29, 2), (40, 49, 3)]);
        assert_eq!(index.search(&interval(0, 9)), ids(&[1]));
        assert_eq!(index.search(&interval(25, 25)), ids(&[2]));
        assert_eq!(index.search(&interval(45, 100)), ids(&[3]));
    }

    #[test]
    fn intervals_touching_at_one_end_are_both_found() {
        let index = index_of(&[(0, 10, 1), (10, 20, 2), (21, 30, 3)]);
        assert_eq!(index.search(&interval(10, 10)), ids(&[1, 2]));
        assert_eq!(index.search(&interval(20, 20)), ids(&[2]));
        assert_eq!(index.search(&interval(20, 21)), ids(&[2, 3]));
    }

    #[test]
    fn nested_intervals_are_found_when_the_search_reaches_them() {
        let index = index_of(&[(0, 100, 1), (40, 60, 2), (45, 50, 3)]);
        assert_eq!(index.search(&interval(47, 48)), ids(&[1, 2, 3]));
        assert_eq!(index.search(&interval(55, 58)), ids(&[1, 2]));
        assert_eq!(index.search(&interval(70, 80)), ids(&[1]));
    }

    #[test]
    fn identical_intervals_are_all_found() {
        let index = index_of(&[(10, 20, 1), (10, 20, 2), (10, 20, 3)]);
        assert_eq!(index.len(), 3);
        assert_eq!(index.search(&interval(10, 20)), ids(&[1, 2, 3]));
        assert_eq!(index.search(&interval(20, 30)), ids(&[1, 2, 3]));
        assert_eq!(index.search(&interval(21, 30)), []);
    }

    #[test]
    fn a_search_matches_none_some_or_all() {
        let index = index_of(&[(10, 20, 1), (15, 30, 2), (40, 50, 3)]);
        assert_eq!(index.search(&interval(0, 9)), []);
        assert_eq!(index.search(&interval(31, 39)), []);
        assert_eq!(index.search(&interval(51, u64::MAX)), []);
        assert_eq!(index.search(&interval(18, 35)), ids(&[1, 2]));
        assert_eq!(index.search(&interval(0, u64::MAX)), ids(&[1, 2, 3]));
    }

    #[test]
    fn the_result_is_in_ascending_order_of_id_whatever_the_insert_order() {
        let index = index_of(&[(0, 9, 7), (0, 9, 2), (5, 6, 9), (1, 3, 1), (2, 8, 4)]);
        assert_eq!(index.search(&interval(0, 9)), ids(&[1, 2, 4, 7, 9]));
        assert_eq!(index.search(&interval(4, 5)), ids(&[2, 4, 7, 9]));
    }

    #[test]
    fn an_id_inserted_with_two_overlapping_intervals_is_listed_once() {
        let index = index_of(&[(0, 9, 5), (5, 15, 5), (0, 3, 2)]);
        assert_eq!(index.len(), 3);
        assert_eq!(index.search(&interval(5, 9)), ids(&[5]));
        assert_eq!(index.search(&interval(0, 9)), ids(&[2, 5]));
    }
}
