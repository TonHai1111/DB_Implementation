//! A bucket: where entries wait in memory before they are written to disk.
//!
//! A bucket keeps its entries in the order they arrive and never sorts them.

use std::fmt;

use crate::interval::Interval;

/// One key with the sequence number that says how new the entry is, and what
/// happened to the key: a put with a value, or a delete with no value.
///
/// Of two entries with the same key, the one with the higher sequence number
/// is the newer one. When the newer one is a delete, the key is gone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    key: u64,
    sequence: u64,
    /// The value of a put. `None` for a delete.
    value: Option<Vec<u8>>,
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

    /// The value of a put. `None` when the entry is a delete.
    pub fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    /// True when the entry is a delete: it says that the key is gone.
    pub fn is_delete(&self) -> bool {
        self.value.is_none()
    }
}

/// The error of `Bucket::insert` and `Bucket::delete` on a bucket that is
/// full.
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

    /// Adds a put entry at the end. On a full bucket it returns an error
    /// and changes nothing.
    pub fn insert(&mut self, key: u64, sequence: u64, value: &[u8]) -> Result<(), BucketFull> {
        self.push(key, sequence, Some(value.to_vec()))
    }

    /// Adds a delete entry at the end: an entry with no value that says the
    /// key is gone. It counts toward the capacity and the interval like any
    /// other entry. On a full bucket it returns an error and changes
    /// nothing.
    pub fn delete(&mut self, key: u64, sequence: u64) -> Result<(), BucketFull> {
        self.push(key, sequence, None)
    }

    /// Adds an entry at the end, a put with `Some` value or a delete with
    /// `None`.
    fn push(&mut self, key: u64, sequence: u64, value: Option<Vec<u8>>) -> Result<(), BucketFull> {
        if self.is_full() {
            return Err(BucketFull);
        }
        self.entries.push(Entry {
            key,
            sequence,
            value,
        });
        self.interval = match self.interval {
            Some(held) => Interval::new((*held.low()).min(key), (*held.high()).max(key)),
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

    /// The newest entry with this key: the one with the highest sequence
    /// number. `None` when no entry has this key. The entry says whether it
    /// is a put, with its value, or a delete: see [`Entry::value`].
    pub fn get(&self, key: u64) -> Option<&Entry> {
        self.entries
            .iter()
            .filter(|entry| entry.key == key)
            .max_by_key(|entry| entry.sequence)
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

    /// The value and the sequence number of the newest entry of the key.
    /// The value is `None` when that entry is a delete.
    fn newest(bucket: &Bucket, key: u64) -> Option<(Option<&[u8]>, u64)> {
        bucket
            .get(key)
            .map(|entry| (entry.value(), entry.sequence()))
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

        assert_eq!(newest(&bucket, 7), Some((Some(&b"newest"[..]), 30)));
        assert_eq!(newest(&bucket, 3), Some((Some(&b"another key"[..]), 99)));
        assert_eq!(bucket.get(8), None);
    }

    #[test]
    fn a_delete_entry_has_a_key_and_a_sequence_number_and_no_value() {
        let mut bucket = Bucket::new(4);
        bucket.insert(5, 1, b"").expect("room");
        assert_eq!(bucket.delete(5, 2), Ok(()));

        let put = &bucket.entries()[0];
        assert!(!put.is_delete());
        assert_eq!(put.value(), Some(&b""[..]));
        let delete = &bucket.entries()[1];
        assert!(delete.is_delete());
        assert_eq!((delete.key(), delete.sequence()), (5, 2));
        assert_eq!(delete.value(), None);
        // A delete is not a put of an empty value.
        assert_ne!(put.value(), delete.value());
    }

    #[test]
    fn a_delete_entry_counts_toward_the_capacity_and_the_interval() {
        let mut bucket = Bucket::new(3);
        bucket.delete(50, 1).expect("room");
        assert_eq!(bucket.len(), 1);
        assert!(!bucket.is_empty());
        assert_eq!(bucket.interval(), Some(interval(50, 50)));
        bucket.insert(40, 2, b"a").expect("room");
        bucket.delete(90, 3).expect("room");
        assert_eq!(bucket.len(), 3);
        assert_eq!(bucket.interval(), Some(interval(40, 90)));
        assert!(bucket.is_full());
    }

    #[test]
    fn a_full_bucket_refuses_a_delete_and_is_not_changed() {
        let mut bucket = Bucket::new(2);
        bucket.insert(5, 1, b"a").expect("room");
        bucket.delete(7, 2).expect("room");
        assert!(bucket.is_full());

        let before = bucket.clone();
        assert_eq!(bucket.delete(100, 3), Err(BucketFull));
        assert_eq!(bucket.insert(100, 3, b"b"), Err(BucketFull));
        assert_eq!(bucket, before);
        assert_eq!(bucket.interval(), Some(interval(5, 7)));

        let mut none = Bucket::new(0);
        assert_eq!(none.delete(1, 1), Err(BucketFull));
        assert!(none.is_empty());
        assert_eq!(none.interval(), None);
    }

    #[test]
    fn get_tells_no_entry_a_put_and_a_delete_apart() {
        let mut bucket = Bucket::new(16);
        // Key 1: the newest entry is a put, and it arrived first.
        bucket.insert(1, 30, b"back again").expect("room");
        bucket.delete(1, 20).expect("room");
        bucket.insert(1, 10, b"first").expect("room");
        // Key 2: the newest entry is a delete, and it arrived in the middle.
        bucket.insert(2, 11, b"old").expect("room");
        bucket.delete(2, 31).expect("room");
        bucket.insert(2, 21, b"newer").expect("room");
        // Key 3: deleted twice, the older delete arrived last.
        bucket.delete(3, 32).expect("room");
        bucket.insert(3, 22, b"between").expect("room");
        bucket.delete(3, 12).expect("room");
        // Key 4: only a delete. Key 5: a put of an empty value.
        bucket.delete(4, 40).expect("room");
        bucket.insert(5, 41, b"").expect("room");

        assert_eq!(newest(&bucket, 1), Some((Some(&b"back again"[..]), 30)));
        assert_eq!(newest(&bucket, 2), Some((None, 31)));
        assert_eq!(newest(&bucket, 3), Some((None, 32)));
        assert_eq!(newest(&bucket, 4), Some((None, 40)));
        assert_eq!(newest(&bucket, 5), Some((Some(&b""[..]), 41)));
        assert_eq!(bucket.get(6), None);

        assert!(!bucket.get(1).expect("an entry").is_delete());
        assert!(bucket.get(2).expect("an entry").is_delete());
        assert!(!bucket.get(5).expect("an entry").is_delete());
    }

    #[test]
    fn entries_keeps_the_arrival_order() {
        let mut bucket = Bucket::new(4);
        bucket.insert(9, 2, b"nine").expect("room");
        bucket.insert(1, 3, b"").expect("room");
        bucket.insert(9, 1, b"nine again").expect("room");
        bucket.delete(1, 4).expect("room");

        let entries: Vec<(u64, u64, Option<&[u8]>)> = bucket
            .entries()
            .iter()
            .map(|entry| (entry.key(), entry.sequence(), entry.value()))
            .collect();
        assert_eq!(
            entries,
            [
                (9, 2, Some(&b"nine"[..])),
                (1, 3, Some(&b""[..])),
                (9, 1, Some(&b"nine again"[..])),
                (1, 4, None),
            ]
        );
    }

    #[test]
    fn the_full_error_says_what_happened() {
        assert_eq!(BucketFull.to_string(), "the bucket is full");
    }
}
