//! A bucket: where entries wait in memory before they are written to disk.
//!
//! A bucket keeps its entries in the order they arrive and never sorts them.

use std::fmt;

use crate::interval::Interval;
use crate::key::Key;

/// One key with the sequence number that says how new the entry is, and what
/// happened to the key: a put with a value, or a delete with no value.
///
/// Of two entries with the same key, the one with the higher sequence number
/// is the newer one. When the newer one is a delete, the key is gone.
///
/// The key is of any type that is a [`Key`]; an `Entry` that names no key
/// type is one of `u64`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry<K: Key = u64> {
    key: K,
    sequence: u64,
    /// The value of a put. `None` for a delete.
    value: Option<Vec<u8>>,
}

impl<K: Key> Entry<K> {
    /// The key of the entry.
    pub fn key(&self) -> &K {
        &self.key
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

/// Entries in arrival order, up to a fixed number of them. The keys are of
/// any type that is a [`Key`]; a `Bucket` that names no key type is one of
/// `u64`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bucket<K: Key = u64> {
    capacity: usize,
    entries: Vec<Entry<K>>,
    /// From the smallest to the largest key held. `None` while empty.
    interval: Option<Interval<K>>,
}

impl<K: Key> Bucket<K> {
    /// Makes an empty bucket that holds at most `capacity` entries.
    pub fn new(capacity: usize) -> Bucket<K> {
        Bucket {
            capacity,
            entries: Vec::new(),
            interval: None,
        }
    }

    /// Adds a put entry at the end. On a full bucket it returns an error
    /// and changes nothing.
    pub fn insert(&mut self, key: K, sequence: u64, value: &[u8]) -> Result<(), BucketFull> {
        self.push(key, sequence, Some(value.to_vec()))
    }

    /// Adds a delete entry at the end: an entry with no value that says the
    /// key is gone. It counts toward the capacity and the interval like any
    /// other entry. On a full bucket it returns an error and changes
    /// nothing.
    pub fn delete(&mut self, key: K, sequence: u64) -> Result<(), BucketFull> {
        self.push(key, sequence, None)
    }

    /// Adds an entry at the end, a put with `Some` value or a delete with
    /// `None`.
    fn push(&mut self, key: K, sequence: u64, value: Option<Vec<u8>>) -> Result<(), BucketFull> {
        if self.is_full() {
            return Err(BucketFull);
        }
        self.interval = match &self.interval {
            Some(held) => {
                Interval::new(held.low().min(&key).clone(), held.high().max(&key).clone())
            }
            None => Interval::new(key.clone(), key.clone()),
        };
        self.entries.push(Entry {
            key,
            sequence,
            value,
        });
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
    pub fn interval(&self) -> Option<Interval<K>> {
        self.interval.clone()
    }

    /// The newest entry with this key: the one with the highest sequence
    /// number. `None` when no entry has this key. The entry says whether it
    /// is a put, with its value, or a delete: see [`Entry::value`].
    pub fn get(&self, key: &K) -> Option<&Entry<K>> {
        self.entries
            .iter()
            .filter(|entry| &entry.key == key)
            .max_by_key(|entry| entry.sequence)
    }

    /// All entries, in the order they arrived.
    pub fn entries(&self) -> &[Entry<K>] {
        &self.entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::FloatKey;

    fn interval(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    /// The value and the sequence number of the newest entry of the key.
    /// The value is `None` when that entry is a delete.
    fn newest(bucket: &Bucket, key: u64) -> Option<(Option<&[u8]>, u64)> {
        bucket
            .get(&key)
            .map(|entry| (entry.value(), entry.sequence()))
    }

    #[test]
    fn a_new_bucket_is_empty() {
        let bucket: Bucket = Bucket::new(4);
        assert_eq!(bucket.len(), 0);
        assert!(bucket.is_empty());
        assert!(!bucket.is_full());
        assert_eq!(bucket.capacity(), 4);
        assert_eq!(bucket.interval(), None);
        assert_eq!(bucket.get(&1), None);
        assert!(bucket.entries().is_empty());
    }

    #[test]
    fn a_bucket_fills_to_its_capacity_and_refuses_one_more() {
        let mut bucket: Bucket = Bucket::new(3);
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
        assert_eq!(bucket.get(&100), None);
    }

    #[test]
    fn a_bucket_of_capacity_zero_is_empty_and_full() {
        let mut bucket: Bucket = Bucket::new(0);
        assert!(bucket.is_empty());
        assert!(bucket.is_full());
        assert_eq!(bucket.insert(1, 1, b"a"), Err(BucketFull));
        assert!(bucket.is_empty());
        assert_eq!(bucket.interval(), None);
    }

    #[test]
    fn the_interval_runs_from_the_smallest_to_the_largest_key() {
        let mut bucket: Bucket = Bucket::new(8);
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
        let mut bucket: Bucket = Bucket::new(8);
        bucket.insert(7, 20, b"middle").expect("room");
        bucket.insert(3, 99, b"another key").expect("room");
        bucket.insert(7, 30, b"newest").expect("room");
        bucket.insert(7, 10, b"oldest").expect("room");

        assert_eq!(newest(&bucket, 7), Some((Some(&b"newest"[..]), 30)));
        assert_eq!(newest(&bucket, 3), Some((Some(&b"another key"[..]), 99)));
        assert_eq!(bucket.get(&8), None);
    }

    #[test]
    fn a_delete_entry_has_a_key_and_a_sequence_number_and_no_value() {
        let mut bucket: Bucket = Bucket::new(4);
        bucket.insert(5, 1, b"").expect("room");
        assert_eq!(bucket.delete(5, 2), Ok(()));

        let put = &bucket.entries()[0];
        assert!(!put.is_delete());
        assert_eq!(put.value(), Some(&b""[..]));
        let delete = &bucket.entries()[1];
        assert!(delete.is_delete());
        assert_eq!((*delete.key(), delete.sequence()), (5, 2));
        assert_eq!(delete.value(), None);
        // A delete is not a put of an empty value.
        assert_ne!(put.value(), delete.value());
    }

    #[test]
    fn a_delete_entry_counts_toward_the_capacity_and_the_interval() {
        let mut bucket: Bucket = Bucket::new(3);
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
        let mut bucket: Bucket = Bucket::new(2);
        bucket.insert(5, 1, b"a").expect("room");
        bucket.delete(7, 2).expect("room");
        assert!(bucket.is_full());

        let before = bucket.clone();
        assert_eq!(bucket.delete(100, 3), Err(BucketFull));
        assert_eq!(bucket.insert(100, 3, b"b"), Err(BucketFull));
        assert_eq!(bucket, before);
        assert_eq!(bucket.interval(), Some(interval(5, 7)));

        let mut none: Bucket = Bucket::new(0);
        assert_eq!(none.delete(1, 1), Err(BucketFull));
        assert!(none.is_empty());
        assert_eq!(none.interval(), None);
    }

    #[test]
    fn get_tells_no_entry_a_put_and_a_delete_apart() {
        let mut bucket: Bucket = Bucket::new(16);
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
        assert_eq!(bucket.get(&6), None);

        assert!(!bucket.get(&1).expect("an entry").is_delete());
        assert!(bucket.get(&2).expect("an entry").is_delete());
        assert!(!bucket.get(&5).expect("an entry").is_delete());
    }

    #[test]
    fn entries_keeps_the_arrival_order() {
        let mut bucket: Bucket = Bucket::new(4);
        bucket.insert(9, 2, b"nine").expect("room");
        bucket.insert(1, 3, b"").expect("room");
        bucket.insert(9, 1, b"nine again").expect("room");
        bucket.delete(1, 4).expect("room");

        let entries: Vec<(u64, u64, Option<&[u8]>)> = bucket
            .entries()
            .iter()
            .map(|entry| (*entry.key(), entry.sequence(), entry.value()))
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

    /// The checks the issue asks of every key type, on five keys in
    /// rising order: `keys[0] < keys[1] < keys[2] < keys[3] < keys[4]`.
    fn check_key_type<K: Key>(keys: [K; 5]) {
        let [a, b, c, d, e] = keys;
        let range =
            |low: &K, high: &K| Interval::new(low.clone(), high.clone()).expect("low <= high");

        // A new bucket.
        let mut bucket: Bucket<K> = Bucket::new(6);
        assert!(bucket.is_empty());
        assert_eq!(bucket.interval(), None);
        assert_eq!(bucket.get(&c), None);

        // The interval grows at both ends, and only when it has to.
        bucket.insert(c.clone(), 2, b"c").expect("room");
        assert_eq!(bucket.interval(), Some(range(&c, &c)));
        bucket.insert(d.clone(), 3, b"d").expect("room");
        assert_eq!(bucket.interval(), Some(range(&c, &d)));
        // A key put twice: the older entry arrives after the newer one.
        bucket.insert(c.clone(), 1, b"c, older").expect("room");
        assert_eq!(bucket.interval(), Some(range(&c, &d)));
        // A delete counts toward the interval like a put.
        bucket.delete(a.clone(), 4).expect("room");
        assert_eq!(bucket.interval(), Some(range(&a, &d)));
        bucket.insert(e.clone(), 5, b"").expect("room");
        assert_eq!(bucket.interval(), Some(range(&a, &e)));
        bucket.delete(d.clone(), 6).expect("room");
        assert_eq!(bucket.interval(), Some(range(&a, &e)));
        assert_eq!(bucket.len(), 6);

        // Entries in arrival order.
        let entries: Vec<(&K, u64, Option<&[u8]>)> = bucket
            .entries()
            .iter()
            .map(|entry| (entry.key(), entry.sequence(), entry.value()))
            .collect();
        assert_eq!(
            entries,
            [
                (&c, 2, Some(&b"c"[..])),
                (&d, 3, Some(&b"d"[..])),
                (&c, 1, Some(&b"c, older"[..])),
                (&a, 4, None),
                (&e, 5, Some(&b""[..])),
                (&d, 6, None),
            ]
        );

        // `get`: the newest entry of a key, a put or a delete, or none.
        let newest = |key: &K| {
            bucket
                .get(key)
                .map(|entry| (entry.key().clone(), entry.value(), entry.sequence()))
        };
        assert_eq!(newest(&c), Some((c.clone(), Some(&b"c"[..]), 2)));
        assert_eq!(newest(&d), Some((d.clone(), None, 6)));
        assert_eq!(newest(&a), Some((a.clone(), None, 4)));
        assert_eq!(newest(&e), Some((e.clone(), Some(&b""[..]), 5)));
        assert_eq!(newest(&b), None);
        assert!(bucket.get(&d).expect("an entry").is_delete());
        assert!(!bucket.get(&e).expect("an entry").is_delete());

        // A full bucket refuses a put and a delete and is not changed.
        assert!(bucket.is_full());
        let before = bucket.clone();
        assert_eq!(bucket.insert(b.clone(), 7, b"one more"), Err(BucketFull));
        assert_eq!(bucket.delete(b.clone(), 7), Err(BucketFull));
        assert_eq!(bucket, before);
        assert_eq!(bucket.len(), 6);
        assert_eq!(bucket.get(&b), None);
        assert_eq!(bucket.interval(), Some(range(&a, &e)));

        // The interval of a bucket with the lowest and the highest key
        // only, whichever of them arrives first.
        let mut ends: Bucket<K> = Bucket::new(2);
        ends.insert(e.clone(), 1, b"high").expect("room");
        assert_eq!(ends.interval(), Some(range(&e, &e)));
        ends.insert(a.clone(), 2, b"low").expect("room");
        assert_eq!(ends.interval(), Some(range(&a, &e)));
        assert_eq!(ends.insert(c.clone(), 3, b"c"), Err(BucketFull));

        // A bucket of capacity zero is empty and full.
        let mut none: Bucket<K> = Bucket::new(0);
        assert_eq!(none.insert(c.clone(), 1, b"c"), Err(BucketFull));
        assert_eq!(none.delete(c.clone(), 1), Err(BucketFull));
        assert!(none.is_empty());
        assert_eq!(none.interval(), None);
    }

    fn float(number: f64) -> FloatKey {
        FloatKey::new(number).expect("a number")
    }

    #[test]
    fn buckets_of_u64_keys() {
        check_key_type::<u64>([0, 1, 2, 3, 4]);
        check_key_type::<u64>([0, 1, 1 << 40, u64::MAX - 1, u64::MAX]);
    }

    #[test]
    fn buckets_of_i64_keys() {
        check_key_type::<i64>([-5, -2, -1, 0, 3]);
        check_key_type::<i64>([-9, -7, -5, -3, -1]);
        check_key_type::<i64>([i64::MIN, i64::MIN + 1, 0, i64::MAX - 1, i64::MAX]);
    }

    #[test]
    fn buckets_of_float_keys() {
        check_key_type([
            float(-1.5),
            float(-0.0),
            float(0.25),
            float(0.5),
            float(7.0),
        ]);
        check_key_type([
            float(f64::NEG_INFINITY),
            float(f64::MIN),
            float(0.0),
            float(f64::MAX),
            float(f64::INFINITY),
        ]);
    }

    #[test]
    fn buckets_of_text_keys() {
        check_key_type(["", "a", "ab", "b", "ba"].map(String::from));
        check_key_type(["Z", "a", "z", "\u{e9}", "\u{4e2d}"].map(String::from));
    }

    #[test]
    fn a_bucket_of_i64_keys_has_an_interval_with_negative_numbers() {
        let mut bucket: Bucket<i64> = Bucket::new(4);
        bucket.insert(-3, 1, b"a").expect("room");
        assert_eq!(bucket.interval(), Interval::new(-3, -3));
        bucket.insert(-40, 2, b"b").expect("room");
        assert_eq!(bucket.interval(), Interval::new(-40, -3));
        bucket.insert(7, 3, b"c").expect("room");
        assert_eq!(bucket.interval(), Interval::new(-40, 7));
        bucket.delete(i64::MIN, 4).expect("room");
        assert_eq!(bucket.interval(), Interval::new(i64::MIN, 7));
        assert_eq!(bucket.get(&-40).and_then(Entry::value), Some(&b"b"[..]));
        assert_eq!(bucket.get(&40), None);
    }

    #[test]
    fn a_bucket_of_float_keys_has_an_interval_with_both_infinities() {
        let mut bucket: Bucket<FloatKey> = Bucket::new(4);
        bucket.insert(float(2.5), 1, b"a").expect("room");
        bucket.insert(float(f64::INFINITY), 2, b"b").expect("room");
        assert_eq!(
            bucket.interval(),
            Interval::new(float(2.5), float(f64::INFINITY))
        );
        bucket
            .insert(float(f64::NEG_INFINITY), 3, b"c")
            .expect("room");
        bucket.insert(float(-0.0), 4, b"d").expect("room");
        assert_eq!(
            bucket.interval(),
            Interval::new(float(f64::NEG_INFINITY), float(f64::INFINITY))
        );
        let newest = |number: f64| bucket.get(&float(number)).and_then(Entry::value);
        assert_eq!(newest(f64::INFINITY), Some(&b"b"[..]));
        assert_eq!(newest(f64::NEG_INFINITY), Some(&b"c"[..]));
        // `-0.0` and `0.0` are one key.
        assert_eq!(newest(0.0), Some(&b"d"[..]));
        assert_eq!(newest(1.0), None);
    }

    #[test]
    fn a_bucket_of_text_keys_has_an_interval_with_the_empty_text() {
        let mut bucket: Bucket<String> = Bucket::new(4);
        bucket.insert("pear".to_string(), 1, b"a").expect("room");
        bucket.insert("apple".to_string(), 2, b"b").expect("room");
        assert_eq!(
            bucket.interval(),
            Interval::new("apple".to_string(), "pear".to_string())
        );
        bucket.insert(String::new(), 3, b"empty").expect("room");
        assert_eq!(
            bucket.interval(),
            Interval::new(String::new(), "pear".to_string())
        );
        let empty = bucket.get(&String::new()).expect("an entry");
        assert_eq!(empty.key(), "");
        assert_eq!(empty.value(), Some(&b"empty"[..]));
        assert_eq!(bucket.get(&"a".to_string()), None);
    }

    #[test]
    fn a_bucket_that_names_no_key_type_is_one_of_u64() {
        let mut bucket: Bucket = Bucket::new(1);
        bucket.insert(3, 1, b"three").expect("room");
        let same: Bucket<u64> = bucket.clone();
        assert_eq!(same, bucket);
        let entry: &Entry = &bucket.entries()[0];
        let same: &Entry<u64> = entry;
        assert_eq!(same.key(), &3);
    }

    #[test]
    fn the_full_error_says_what_happened() {
        assert_eq!(BucketFull.to_string(), "the bucket is full");
    }
}
