//! A bucket: where entries wait in memory before they are written to disk.
//!
//! A bucket keeps its entries in the order they arrive and never sorts them.

use std::fmt;

use crate::interval::Interval;

/// One key with its value, and the sequence number that says how new it is.
///
/// Of two entries with the same key, the one with the higher sequence number
/// is the newer one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    key: u64,
    sequence: u64,
    value: Vec<u8>,
}

impl Entry {
    /// The key of the entry.
    pub fn key(&self) -> u64 {
        self.key
    }

    /// The sequence number of the entry.
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// The value of the entry.
    pub fn value(&self) -> &[u8] {
        &self.value
    }
}

/// The error of `Bucket::insert` on a bucket that is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BucketFull;

impl fmt::Display for BucketFull {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the bucket is full")
    }
}

impl std::error::Error for BucketFull {}

/// Entries in arrival order, up to a fixed number of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bucket {
    capacity: usize,
    entries: Vec<Entry>,
    /// From the smallest to the largest key held. `None` while empty.
    interval: Option<Interval>,
}

impl Bucket {
    /// Makes an empty bucket that holds at most `capacity` entries.
    pub fn new(capacity: usize) -> Bucket {
        Bucket {
            capacity,
            entries: Vec::new(),
            interval: None,
        }
    }

    /// Adds an entry at the end. On a full bucket it returns an error and
    /// changes nothing.
    pub fn insert(&mut self, key: u64, sequence: u64, value: &[u8]) -> Result<(), BucketFull> {
        if self.is_full() {
            return Err(BucketFull);
        }
        self.entries.push(Entry {
            key,
            sequence,
            value: value.to_vec(),
        });
        self.interval = match self.interval {
            Some(held) => Interval::new(held.low().min(key), held.high().max(key)),
            None => Interval::new(key, key),
        };
        Ok(())
    }

    /// The number of entries held.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True when the bucket holds no entry.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// True when the bucket holds as many entries as it can.
    pub fn is_full(&self) -> bool {
        self.entries.len() >= self.capacity
    }

    /// The largest number of entries the bucket can hold.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The range from the smallest to the largest key held. `None` for an
    /// empty bucket.
    pub fn interval(&self) -> Option<Interval> {
        self.interval
    }

    /// The value and the sequence number of the entry with this key that has
    /// the highest sequence number. `None` when no entry has this key.
    pub fn get(&self, key: u64) -> Option<(&[u8], u64)> {
        self.entries
            .iter()
            .filter(|entry| entry.key == key)
            .max_by_key(|entry| entry.sequence)
            .map(|entry| (entry.value(), entry.sequence))
    }

    /// All entries, in the order they arrived.
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interval(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    #[test]
    fn a_new_bucket_is_empty() {
        let bucket = Bucket::new(4);
        assert_eq!(bucket.len(), 0);
        assert!(bucket.is_empty());
        assert!(!bucket.is_full());
        assert_eq!(bucket.capacity(), 4);
        assert_eq!(bucket.interval(), None);
        assert_eq!(bucket.get(1), None);
        assert!(bucket.entries().is_empty());
    }

    #[test]
    fn a_bucket_fills_to_its_capacity_and_refuses_one_more() {
        let mut bucket = Bucket::new(3);
        for key in [5, 1, 9] {
            assert!(!bucket.is_full());
            assert_eq!(bucket.insert(key, key, b"value"), Ok(()));
        }
        assert_eq!(bucket.len(), 3);
        assert!(!bucket.is_empty());
        assert!(bucket.is_full());

        let before = bucket.clone();
        assert_eq!(bucket.insert(100, 100, b"one more"), Err(BucketFull));
        assert_eq!(bucket, before);
        assert_eq!(bucket.len(), 3);
        assert_eq!(bucket.capacity(), 3);
        assert_eq!(bucket.interval(), Some(interval(1, 9)));
        assert_eq!(bucket.get(100), None);
    }

    #[test]
    fn a_bucket_of_capacity_zero_is_empty_and_full() {
        let mut bucket = Bucket::new(0);
        assert!(bucket.is_empty());
        assert!(bucket.is_full());
        assert_eq!(bucket.insert(1, 1, b"a"), Err(BucketFull));
        assert!(bucket.is_empty());
        assert_eq!(bucket.interval(), None);
    }

    #[test]
    fn the_interval_runs_from_the_smallest_to_the_largest_key() {
        let mut bucket = Bucket::new(8);
        bucket.insert(50, 1, b"a").expect("room");
        assert_eq!(bucket.interval(), Some(interval(50, 50)));
        bucket.insert(70, 2, b"b").expect("room");
        assert_eq!(bucket.interval(), Some(interval(50, 70)));
        bucket.insert(20, 3, b"c").expect("room");
        assert_eq!(bucket.interval(), Some(interval(20, 70)));
        bucket.insert(60, 4, b"d").expect("room");
        assert_eq!(bucket.interval(), Some(interval(20, 70)));
        bucket.insert(u64::MAX, 5, b"e").expect("room");
        bucket.insert(0, 6, b"f").expect("room");
        assert_eq!(bucket.interval(), Some(interval(0, u64::MAX)));
    }

    #[test]
    fn get_returns_the_entry_with_the_highest_sequence_number() {
        let mut bucket = Bucket::new(8);
        bucket.insert(7, 20, b"middle").expect("room");
        bucket.insert(3, 99, b"another key").expect("room");
        bucket.insert(7, 30, b"newest").expect("room");
        bucket.insert(7, 10, b"oldest").expect("room");

        assert_eq!(bucket.get(7), Some((&b"newest"[..], 30)));
        assert_eq!(bucket.get(3), Some((&b"another key"[..], 99)));
        assert_eq!(bucket.get(8), None);
    }

    #[test]
    fn entries_keeps_the_arrival_order() {
        let mut bucket = Bucket::new(4);
        bucket.insert(9, 2, b"nine").expect("room");
        bucket.insert(1, 3, b"").expect("room");
        bucket.insert(9, 1, b"nine again").expect("room");

        let entries: Vec<(u64, u64, &[u8])> = bucket
            .entries()
            .iter()
            .map(|entry| (entry.key(), entry.sequence(), entry.value()))
            .collect();
        assert_eq!(
            entries,
            [
                (9, 2, &b"nine"[..]),
                (1, 3, &b""[..]),
                (9, 1, &b"nine again"[..]),
            ]
        );
    }

    #[test]
    fn the_full_error_says_what_happened() {
        assert_eq!(BucketFull.to_string(), "the bucket is full");
    }
}
