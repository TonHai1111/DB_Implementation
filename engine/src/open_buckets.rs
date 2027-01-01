//! The open buckets: the buckets in memory that new entries go into, each
//! owning a part of the key space.
//!
//! A key goes to the open bucket that owns it. The owned ranges never
//! overlap and together cover every key, for every key type, because a
//! range is described without any arithmetic on keys:
//!
//! - every open bucket but the first has a start, its lowest key;
//! - a bucket owns the keys from its start up to the key below the start
//!   of the next bucket;
//! - the first bucket has no start: it owns every key below the start of
//!   the second;
//! - the last bucket owns every key from its start up;
//! - one open bucket, which is what a new `OpenBuckets` has, owns every
//!   key.
//!
//! So the owner of a key is the last bucket whose start is not above the
//! key, or the first bucket when every start is above it.
//!
//! When a put or a delete fills a bucket, the full bucket is handed to the
//! caller, who writes it to disk. Then, while there are fewer open buckets
//! than the highest number, the range the bucket owned is split in two and
//! two empty buckets take the halves. Otherwise one empty bucket takes the
//! same range.
//!
//! # The split
//!
//! With the keys the bucket held in ascending order, a key that is there
//! several times counted every time, the upper half starts at the key in
//! the middle, the upper one of the two when their number is even. So
//! about half of the entries fall in each half. When the key in the middle
//! is the lowest key, the upper half starts at the lowest key above it
//! instead, so that the lower half is not left without a key. A bucket
//! whose keys are all equal is not split.

use crate::bucket::{Bucket, BucketFull};
use crate::key::Key;

/// The open buckets, in the order of the ranges they own. The keys are of
/// any type that is a [`Key`]; an `OpenBuckets` that names no key type is
/// one of `u64`.
///
/// [`OpenBuckets::put`] and [`OpenBuckets::delete`] are the whole of it for
/// a caller that writes a full bucket after it has left the memory: they
/// add an entry and hand out the bucket the entry filled.
///
/// A caller whose readers must find every entry at every moment keeps the
/// full bucket in place while it writes it: [`OpenBuckets::add_put`] and
/// [`OpenBuckets::add_delete`] add an entry and say where it went,
/// [`OpenBuckets::bucket`] shows the bucket there, and
/// [`OpenBuckets::take_and_split`] hands it out when its file is complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenBuckets<K: Key = u64> {
    /// The starts of every bucket but the first, in ascending order, no
    /// two equal: `starts[at - 1]` is the start of the bucket at `at`.
    starts: Vec<K>,
    /// The buckets, one more than there are starts.
    buckets: Vec<Bucket<K>>,
    /// The highest number of open buckets a split may lead to.
    max_open: usize,
    /// The capacity of every bucket.
    capacity: usize,
}

impl<K: Key> OpenBuckets<K> {
    /// Makes one empty open bucket that owns every key. A full bucket is
    /// split while there are fewer open buckets than `max_open`, and every
    /// bucket holds at most `capacity` entries.
    ///
    /// There is always at least one open bucket, so a `max_open` of 0 is
    /// the same as 1: no range is ever split. With a `capacity` of 0 no
    /// bucket takes an entry.
    pub fn new(max_open: usize, capacity: usize) -> OpenBuckets<K> {
        OpenBuckets {
            starts: Vec::new(),
            buckets: vec![Bucket::new(capacity)],
            max_open,
            capacity,
        }
    }

    /// Makes empty open buckets again from the starts that
    /// [`OpenBuckets::starts`] gave: one bucket more than there are
    /// starts. Returns `None` when the starts are not in ascending order
    /// or two of them are equal.
    ///
    /// The starts are kept as they are, also when they make more open
    /// buckets than `max_open` allows. Then no range is split any further.
    pub fn from_starts(starts: Vec<K>, max_open: usize, capacity: usize) -> Option<OpenBuckets<K>> {
        if starts.windows(2).any(|pair| pair[0] >= pair[1]) {
            return None;
        }
        let buckets = (0..=starts.len()).map(|_| Bucket::new(capacity)).collect();
        Some(OpenBuckets {
            starts,
            buckets,
            max_open,
            capacity,
        })
    }

    /// The number of open buckets. It is never 0.
    pub fn count(&self) -> usize {
        self.buckets.len()
    }

    /// The highest number of open buckets a split may lead to.
    pub fn max_open(&self) -> usize {
        self.max_open
    }

    /// The capacity of every open bucket.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The starts of every open bucket but the first, in ascending order:
    /// the start of the bucket at `at` is `starts()[at - 1]`. They describe
    /// the owned ranges completely, and [`OpenBuckets::from_starts`] makes
    /// the open buckets again from them.
    pub fn starts(&self) -> &[K] {
        &self.starts
    }

    /// The position of the open bucket that owns `key`.
    pub fn owner(&self, key: &K) -> usize {
        // The starts are in ascending order, so the owner is the last
        // bucket whose start is not above the key. The bucket at `at` has
        // the start at `at - 1`, and the first bucket has none.
        self.starts.partition_point(|start| start <= key)
    }

    /// The open bucket at `at`.
    ///
    /// # Panics
    ///
    /// When there is no open bucket at `at`.
    pub fn bucket(&self, at: usize) -> &Bucket<K> {
        &self.buckets[at]
    }

    /// Every open bucket, in the order of the owned ranges.
    pub fn buckets(&self) -> &[Bucket<K>] {
        &self.buckets
    }

    /// Adds a put to the open bucket that owns `key`. When that fills the
    /// bucket, the full bucket is handed out: it is returned, and empty
    /// buckets take its place as [`OpenBuckets::take_and_split`] says.
    ///
    /// The error is for a bucket that was full before: one with a capacity
    /// of 0, or one that [`OpenBuckets::add_put`] or
    /// [`OpenBuckets::add_delete`] filled and that was not taken. Nothing
    /// is changed then.
    pub fn put(
        &mut self,
        key: K,
        sequence: u64,
        value: &[u8],
    ) -> Result<Option<Bucket<K>>, BucketFull> {
        let at = self.add_put(key, sequence, value)?;
        Ok(self.take_if_full(at))
    }

    /// Adds a delete to the open bucket that owns `key`: an entry that
    /// says the key is gone. It fills the bucket like a put, and the full
    /// bucket is handed out and the error is returned as
    /// [`OpenBuckets::put`] says.
    pub fn delete(&mut self, key: K, sequence: u64) -> Result<Option<Bucket<K>>, BucketFull> {
        let at = self.add_delete(key, sequence)?;
        Ok(self.take_if_full(at))
    }

    /// Adds a put to the open bucket that owns `key` and returns the
    /// position of that bucket. A bucket that is full now stays where it
    /// is, until [`OpenBuckets::take_and_split`] or [`OpenBuckets::take`]
    /// hands it out. When the bucket was full before, nothing is changed
    /// and the error is returned.
    pub fn add_put(&mut self, key: K, sequence: u64, value: &[u8]) -> Result<usize, BucketFull> {
        let at = self.owner(&key);
        self.buckets[at].insert(key, sequence, value)?;
        Ok(at)
    }

    /// Adds a delete to the open bucket that owns `key`, as
    /// [`OpenBuckets::add_put`] adds a put.
    pub fn add_delete(&mut self, key: K, sequence: u64) -> Result<usize, BucketFull> {
        let at = self.owner(&key);
        self.buckets[at].delete(key, sequence)?;
        Ok(at)
    }

    /// Hands out the open bucket at `at`, which is full. While there are
    /// fewer open buckets than the highest number, the range it owned is
    /// split in two, as the page of this module says, and two empty
    /// buckets take the halves. Otherwise, and when the keys of the bucket
    /// are all equal, one empty bucket takes the same range.
    ///
    /// # Panics
    ///
    /// When there is no open bucket at `at`.
    pub fn take_and_split(&mut self, at: usize) -> Bucket<K> {
        let taken = self.take(at);
        if self.buckets.len() < self.max_open {
            if let Some(start) = start_of_upper_half(&taken) {
                // The keys of the bucket are in the range it owned and
                // the start is above the lowest of them, so it is above
                // the start of this bucket and below the start of the
                // next: the starts stay in ascending order.
                self.starts.insert(at, start);
                self.buckets.insert(at + 1, Bucket::new(self.capacity));
            }
        }
        taken
    }

    /// Hands out the open bucket at `at`, full or not. An empty bucket
    /// takes its place, with the same range: nothing is split.
    ///
    /// # Panics
    ///
    /// When there is no open bucket at `at`.
    pub fn take(&mut self, at: usize) -> Bucket<K> {
        std::mem::replace(&mut self.buckets[at], Bucket::new(self.capacity))
    }

    /// Hands out every open bucket that holds entries, in the order of the
    /// owned ranges, for a save point. Every open bucket is empty after
    /// that, and no range has changed.
    pub fn take_all(&mut self) -> Vec<Bucket<K>> {
        let mut taken = Vec::new();
        for at in 0..self.buckets.len() {
            if !self.buckets[at].is_empty() {
                taken.push(self.take(at));
            }
        }
        taken
    }

    /// Hands out the bucket at `at` when it is full.
    fn take_if_full(&mut self, at: usize) -> Option<Bucket<K>> {
        self.buckets[at].is_full().then(|| self.take_and_split(at))
    }
}

/// Where the upper half starts when the range of `bucket` is split: the
/// key in the middle of its keys in ascending order, the upper one of the
/// two when their number is even, or, when that is the lowest key, the
/// lowest key above it. `None` when the keys are all equal or there is
/// none: then the range is not split.
fn start_of_upper_half<K: Key>(bucket: &Bucket<K>) -> Option<K> {
    let mut keys: Vec<&K> = bucket.entries().iter().map(|entry| entry.key()).collect();
    keys.sort_unstable();
    let lowest = *keys.first()?;
    let middle = keys[keys.len() / 2];
    if middle > lowest {
        return Some(middle.clone());
    }
    keys.into_iter().find(|&key| key > lowest).cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::FloatKey;

    /// The keys of a bucket, in the order they arrived.
    fn keys_of<K: Key>(bucket: &Bucket<K>) -> Vec<K> {
        let entries = bucket.entries().iter();
        entries.map(|entry| entry.key().clone()).collect()
    }

    /// Puts the keys in this order, with sequence numbers from 1, and
    /// returns the keys of every bucket that was handed out.
    fn put_all<K: Key>(open: &mut OpenBuckets<K>, keys: &[&K]) -> Vec<Vec<K>> {
        let mut handed_out = Vec::new();
        for (position, &key) in keys.iter().enumerate() {
            let full = open.put(key.clone(), position as u64 + 1, b"v");
            if let Some(bucket) = full.expect("room") {
                assert!(bucket.is_full());
                handed_out.push(keys_of(&bucket));
            }
        }
        handed_out
    }

    /// True when every open bucket is empty.
    fn all_empty<K: Key>(open: &OpenBuckets<K>) -> bool {
        open.buckets().iter().all(|bucket| bucket.is_empty())
    }

    /// Open buckets with these starts.
    fn with_starts<K: Key>(starts: &[&K], max_open: usize, capacity: usize) -> OpenBuckets<K> {
        let starts = starts.iter().map(|&start| start.clone()).collect();
        OpenBuckets::from_starts(starts, max_open, capacity).expect("ascending starts")
    }

    fn one_open_bucket_takes_every_key<K: Key>(k: &[K; 7]) {
        let mut open = OpenBuckets::<K>::new(4, 100);
        assert_eq!(open.count(), 1);
        assert_eq!(open.max_open(), 4);
        assert_eq!(open.capacity(), 100);
        assert!(open.starts().is_empty());
        for key in k {
            assert_eq!(open.owner(key), 0);
        }
        let all: Vec<&K> = k.iter().rev().collect();
        assert!(put_all(&mut open, &all).is_empty());
        assert_eq!(open.count(), 1);
        assert_eq!(
            keys_of(open.bucket(0)),
            all.into_iter().cloned().collect::<Vec<K>>()
        );
        assert_eq!(open.bucket(0).capacity(), 100);
    }

    fn a_full_bucket_is_handed_out_and_its_range_is_split_at_the_middle_key<K: Key>(k: &[K; 7]) {
        // An even number of keys: the upper of the two in the middle.
        let mut open = OpenBuckets::<K>::new(4, 4);
        assert!(put_all(&mut open, &[&k[5], &k[0], &k[3]]).is_empty());
        assert_eq!(open.count(), 1);
        let full = open.put(k[1].clone(), 4, b"value").expect("room");
        let full = full.expect("the put filled the bucket");
        // The bucket is handed out as it was: the entries in arrival
        // order, puts with their values.
        assert_eq!(
            keys_of(&full),
            [&k[5], &k[0], &k[3], &k[1]].map(Clone::clone)
        );
        assert_eq!(full.entries()[3].sequence(), 4);
        assert_eq!(full.entries()[3].value(), Some(&b"value"[..]));
        assert_eq!(open.starts(), std::slice::from_ref(&k[3]));
        assert_eq!(open.count(), 2);
        assert!(all_empty(&open));
        assert!(open.buckets().iter().all(|bucket| bucket.capacity() == 4));

        // An odd number of keys: the one in the middle.
        let mut open = OpenBuckets::<K>::new(4, 3);
        let handed_out = put_all(&mut open, &[&k[6], &k[1], &k[2]]);
        assert_eq!(handed_out, [[&k[6], &k[1], &k[2]].map(Clone::clone)]);
        assert_eq!(open.starts(), std::slice::from_ref(&k[2]));

        // A key that is there several times counts every time.
        let mut open = OpenBuckets::<K>::new(4, 5);
        put_all(&mut open, &[&k[1], &k[4], &k[4], &k[4], &k[5]]);
        assert_eq!(open.starts(), std::slice::from_ref(&k[4]));

        // A delete fills a bucket as a put does.
        let mut open = OpenBuckets::<K>::new(4, 2);
        assert_eq!(open.delete(k[4].clone(), 1), Ok(None));
        let full = open.delete(k[2].clone(), 2).expect("room");
        let full = full.expect("the delete filled the bucket");
        assert_eq!(keys_of(&full), [&k[4], &k[2]].map(Clone::clone));
        assert!(full.entries().iter().all(|entry| entry.is_delete()));
        assert_eq!(open.starts(), std::slice::from_ref(&k[4]));
    }

    fn the_upper_half_starts_above_a_middle_key_that_is_the_lowest_key<K: Key>(k: &[K; 7]) {
        let mut open = OpenBuckets::<K>::new(4, 5);
        let handed_out = put_all(&mut open, &[&k[1], &k[1], &k[4], &k[1], &k[5]]);
        assert_eq!(handed_out.len(), 1);
        assert_eq!(open.starts(), std::slice::from_ref(&k[4]));
        assert_eq!(open.count(), 2);
    }

    fn a_bucket_whose_keys_are_all_equal_is_not_split<K: Key>(k: &[K; 7]) {
        for key in [&k[0], &k[3], &k[6]] {
            let mut open = OpenBuckets::<K>::new(16, 3);
            let handed_out = put_all(&mut open, &[key, key, key]);
            assert_eq!(handed_out, [[key, key, key].map(Clone::clone)]);
            assert_eq!(open.count(), 1);
            assert!(open.starts().is_empty());
            assert!(all_empty(&open));
        }
        let mut open = OpenBuckets::<K>::new(16, 1);
        assert_eq!(put_all(&mut open, &[&k[3]]).len(), 1);
        assert_eq!(open.count(), 1);

        // The next full bucket has two keys, and is split.
        let mut open = OpenBuckets::<K>::new(16, 3);
        put_all(&mut open, &[&k[3], &k[3], &k[3], &k[3], &k[3], &k[5]]);
        assert_eq!(open.starts(), std::slice::from_ref(&k[5]));
    }

    fn no_range_is_split_at_the_highest_number_of_open_buckets<K: Key>(k: &[K; 7]) {
        let mut open = OpenBuckets::<K>::new(2, 2);
        put_all(&mut open, &[&k[1], &k[4]]);
        assert_eq!(open.starts(), std::slice::from_ref(&k[4]));
        // Both buckets fill again and are handed out. No range changes.
        let handed_out = put_all(&mut open, &[&k[0], &k[5], &k[2], &k[6]]);
        assert_eq!(
            handed_out,
            [
                [&k[0], &k[2]].map(Clone::clone),
                [&k[5], &k[6]].map(Clone::clone)
            ]
        );
        assert_eq!(open.starts(), std::slice::from_ref(&k[4]));
        assert_eq!(open.count(), 2);
        assert!(all_empty(&open));

        // With one open bucket, and with a highest number of 0, no range
        // is ever split.
        for max_open in [1, 0] {
            let mut open = OpenBuckets::<K>::new(max_open, 2);
            let handed_out = put_all(&mut open, &[&k[1], &k[4], &k[0], &k[6], &k[3]]);
            assert_eq!(handed_out.len(), 2);
            assert_eq!(open.count(), 1);
            assert!(open.starts().is_empty());
            assert_eq!(keys_of(open.bucket(0)), [k[3].clone()]);
        }
    }

    /// `k[2]`, `k[3]` and `k[4]` are a key just below a start, the start
    /// and a key just above it.
    fn a_key_at_a_start_and_next_to_it_goes_to_its_owner<K: Key>(k: &[K; 7]) {
        let mut open = with_starts(&[&k[3]], 4, 100);
        assert_eq!(open.owner(&k[2]), 0);
        assert_eq!(open.owner(&k[3]), 1);
        assert_eq!(open.owner(&k[4]), 1);
        assert_eq!(open.add_put(k[4].clone(), 1, b"v"), Ok(1));
        assert_eq!(open.add_delete(k[2].clone(), 2), Ok(0));
        assert_eq!(open.add_put(k[3].clone(), 3, b"v"), Ok(1));
        assert_eq!(keys_of(open.bucket(0)), [k[2].clone()]);
        assert_eq!(keys_of(open.bucket(1)), [k[4].clone(), k[3].clone()]);

        // The same after a split that made the start.
        let mut open = OpenBuckets::<K>::new(4, 2);
        put_all(&mut open, &[&k[3], &k[1], &k[2], &k[3]]);
        assert_eq!(open.starts(), std::slice::from_ref(&k[3]));
        assert_eq!(keys_of(open.bucket(0)), [k[2].clone()]);
        assert_eq!(keys_of(open.bucket(1)), [k[3].clone()]);
        // The key just above the start fills the upper bucket, and that
        // range is split between the two.
        let full = open.put(k[4].clone(), 5, b"v").expect("room");
        let full = full.expect("the put filled the bucket");
        assert_eq!(keys_of(&full), [k[3].clone(), k[4].clone()]);
        assert_eq!(open.starts(), [k[3].clone(), k[4].clone()]);
        assert_eq!(keys_of(open.bucket(0)), [k[2].clone()]);
    }

    /// `k[0]` is the lowest value of the key type and `k[6]` the highest.
    fn the_lowest_and_the_highest_value_have_an_owner<K: Key>(k: &[K; 7]) {
        let open = with_starts(&[&k[2], &k[4]], 4, 100);
        assert_eq!(open.owner(&k[0]), 0);
        assert_eq!(open.owner(&k[6]), 2);

        // A bucket that held only the two: the highest value is a start.
        let mut open = OpenBuckets::<K>::new(4, 2);
        put_all(&mut open, &[&k[6], &k[0]]);
        assert_eq!(open.starts(), std::slice::from_ref(&k[6]));
        assert_eq!(open.owner(&k[0]), 0);
        assert_eq!(open.owner(&k[5]), 0);
        assert_eq!(open.owner(&k[6]), 1);
        // And each of them fills a bucket alone, which is not split.
        let handed_out = put_all(&mut open, &[&k[6], &k[0], &k[0], &k[6]]);
        assert_eq!(
            handed_out,
            [
                [&k[0], &k[0]].map(Clone::clone),
                [&k[6], &k[6]].map(Clone::clone)
            ]
        );
        assert_eq!(open.starts(), std::slice::from_ref(&k[6]));

        // The lowest value as a start: the first bucket owns no key.
        let open = with_starts(&[&k[0]], 4, 100);
        assert_eq!(open.owner(&k[0]), 1);
        assert_eq!(open.owner(&k[6]), 1);
    }

    fn open_buckets_are_made_again_from_their_starts<K: Key>(k: &[K; 7]) {
        let mut first = OpenBuckets::<K>::new(3, 2);
        put_all(&mut first, &[&k[1], &k[3], &k[4], &k[5]]);
        assert_eq!(first.starts(), [k[3].clone(), k[5].clone()]);
        let again = OpenBuckets::from_starts(first.starts().to_vec(), 3, 2);
        assert_eq!(again, Some(first));

        // No start: one open bucket that owns every key.
        let none = OpenBuckets::<K>::from_starts(Vec::new(), 3, 2);
        assert_eq!(none, Some(OpenBuckets::new(3, 2)));

        // More starts than the highest number allows: they are kept, the
        // keys go to their owners, and no range is split any further.
        let mut open = with_starts(&[&k[1], &k[2], &k[4], &k[5]], 2, 2);
        assert_eq!(open.count(), 5);
        assert_eq!(open.max_open(), 2);
        assert!(all_empty(&open));
        assert!(open.buckets().iter().all(|bucket| bucket.capacity() == 2));
        let owners: Vec<usize> = k.iter().map(|key| open.owner(key)).collect();
        assert_eq!(owners, [0, 1, 2, 2, 3, 4, 4]);
        let handed_out = put_all(&mut open, &[&k[2], &k[5], &k[3], &k[6]]);
        assert_eq!(
            handed_out,
            [
                [&k[2], &k[3]].map(Clone::clone),
                [&k[5], &k[6]].map(Clone::clone)
            ]
        );
        assert_eq!(open.count(), 5);
        assert_eq!(
            open.starts(),
            [&k[1], &k[2], &k[4], &k[5]].map(Clone::clone)
        );

        // Starts that are not in ascending order, or are there twice.
        let starts = |starts: &[&K]| starts.iter().map(|&start| start.clone()).collect();
        let refused = |starts: Vec<K>| OpenBuckets::from_starts(starts, 4, 2).is_none();
        assert!(refused(starts(&[&k[3], &k[1]])));
        assert!(refused(starts(&[&k[1], &k[3], &k[2]])));
        assert!(refused(starts(&[&k[1], &k[1]])));
    }

    fn every_bucket_that_holds_entries_is_handed_out_for_a_save_point<K: Key>(k: &[K; 7]) {
        // Three open buckets. The middle one stays empty.
        let mut open = with_starts(&[&k[2], &k[4]], 3, 3);
        assert!(put_all(&mut open, &[&k[5], &k[1], &k[6]]).is_empty());
        let handed_out: Vec<Vec<K>> = open.take_all().iter().map(keys_of).collect();
        assert_eq!(
            handed_out,
            [vec![k[1].clone()], vec![k[5].clone(), k[6].clone()]]
        );
        assert!(all_empty(&open));
        assert_eq!(open.starts(), [k[2].clone(), k[4].clone()]);
        assert!(open.take_all().is_empty());
    }

    fn a_full_bucket_can_stay_in_place_until_it_is_taken<K: Key>(k: &[K; 7]) {
        let mut open = OpenBuckets::<K>::new(4, 2);
        assert_eq!(open.add_put(k[1].clone(), 1, b"v"), Ok(0));
        assert_eq!(open.add_delete(k[4].clone(), 2), Ok(0));
        // The bucket is full and still there, and its range is not split.
        assert!(open.bucket(0).is_full());
        assert_eq!(open.count(), 1);
        // It takes nothing more, and nothing is changed by the try.
        let before = open.clone();
        assert_eq!(open.add_put(k[2].clone(), 3, b"v"), Err(BucketFull));
        assert_eq!(open.add_delete(k[2].clone(), 3), Err(BucketFull));
        assert_eq!(open.put(k[2].clone(), 3, b"v"), Err(BucketFull));
        assert_eq!(open.delete(k[2].clone(), 3), Err(BucketFull));
        assert_eq!(open, before);

        let full = open.take_and_split(0);
        assert_eq!(keys_of(&full), [k[1].clone(), k[4].clone()]);
        assert_eq!(open.starts(), std::slice::from_ref(&k[4]));
        assert!(all_empty(&open));

        // A bucket that is taken without a split keeps its range, and an
        // empty one that is taken and split too.
        assert_eq!(open.add_put(k[5].clone(), 3, b"v"), Ok(1));
        assert_eq!(keys_of(&open.take(1)), [k[5].clone()]);
        assert!(open.take_and_split(0).is_empty());
        assert_eq!(open.starts(), std::slice::from_ref(&k[4]));
        assert_eq!(open.count(), 2);

        // With a capacity of 0 no bucket takes an entry.
        let mut open = OpenBuckets::<K>::new(4, 0);
        assert_eq!(open.put(k[1].clone(), 1, b"v"), Err(BucketFull));
    }

    /// Checks the open buckets with seven keys of one type, in ascending
    /// order and no two equal: the first is the lowest value of the type
    /// and the last the highest, and the third and the fifth are the keys
    /// just below and just above the fourth.
    fn check_key_type<K: Key>(keys: [K; 7]) {
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        one_open_bucket_takes_every_key(&keys);
        a_full_bucket_is_handed_out_and_its_range_is_split_at_the_middle_key(&keys);
        the_upper_half_starts_above_a_middle_key_that_is_the_lowest_key(&keys);
        a_bucket_whose_keys_are_all_equal_is_not_split(&keys);
        no_range_is_split_at_the_highest_number_of_open_buckets(&keys);
        a_key_at_a_start_and_next_to_it_goes_to_its_owner(&keys);
        the_lowest_and_the_highest_value_have_an_owner(&keys);
        open_buckets_are_made_again_from_their_starts(&keys);
        every_bucket_that_holds_entries_is_handed_out_for_a_save_point(&keys);
        a_full_bucket_can_stay_in_place_until_it_is_taken(&keys);
    }

    fn float(number: f64) -> FloatKey {
        FloatKey::new(number).expect("a number")
    }

    #[test]
    fn open_buckets_of_u64_keys() {
        check_key_type([0u64, 7, 29, 30, 31, 1 << 40, u64::MAX]);
        check_key_type([0u64, 1, 2, 3, 4, 5, u64::MAX]);
        check_key_type([
            0u64,
            u64::MAX - 5,
            u64::MAX - 4,
            u64::MAX - 3,
            u64::MAX - 2,
            u64::MAX - 1,
            u64::MAX,
        ]);
    }

    #[test]
    fn open_buckets_of_i64_keys() {
        check_key_type([i64::MIN, -1 << 40, -1, 0, 1, 1 << 40, i64::MAX]);
        check_key_type([i64::MIN, -30, -8, -7, -6, -1, i64::MAX]);
    }

    #[test]
    fn open_buckets_of_float_keys() {
        // The numbers next to 1.5: nothing lies between them and it.
        check_key_type([
            float(f64::NEG_INFINITY),
            float(-2.5),
            float(1.5f64.next_down()),
            float(1.5),
            float(1.5f64.next_up()),
            float(1e300),
            float(f64::INFINITY),
        ]);
        // Around 0.0, with the smallest numbers on both sides of it, and
        // the lowest and the highest number that is not infinite.
        check_key_type([
            float(f64::NEG_INFINITY),
            float(f64::MIN),
            float(0.0f64.next_down()),
            float(-0.0),
            float(0.0f64.next_up()),
            float(f64::MAX),
            float(f64::INFINITY),
        ]);
    }

    #[test]
    fn open_buckets_of_text_keys() {
        // The empty text is the lowest text. No text is the highest: this
        // one is above every text that does not start with four of the
        // highest character. Just above "m" is "m" with the lowest
        // character after it, and nothing lies between the two.
        let text = |text: &str| text.to_string();
        check_key_type([
            text(""),
            text("Zebra"),
            text("l\u{10FFFF}"),
            text("m"),
            text("m\0"),
            text("zebra"),
            text("\u{10FFFF}\u{10FFFF}\u{10FFFF}\u{10FFFF}"),
        ]);
        // Text that is not ASCII, and a text that starts another.
        check_key_type([
            text(""),
            text("a"),
            text("ab"),
            text("ab\0"),
            text("ab\0\0"),
            text("é"),
            text("日本語"),
        ]);
    }

    /// A bucket with these keys, in this order.
    fn bucket_of(keys: &[u64]) -> Bucket {
        let mut bucket = Bucket::new(keys.len().max(1));
        for (position, &key) in keys.iter().enumerate() {
            bucket.insert(key, position as u64 + 1, b"v").expect("room");
        }
        bucket
    }

    #[test]
    fn the_upper_half_starts_at_the_key_in_the_middle() {
        // An even number of keys: the upper of the two in the middle.
        assert_eq!(start_of_upper_half(&bucket_of(&[40, 10, 30, 20])), Some(30));
        // An odd number of keys: the one in the middle.
        assert_eq!(start_of_upper_half(&bucket_of(&[50, 7, 9])), Some(9));
        // Two keys, next to each other and at both ends of the key type.
        assert_eq!(start_of_upper_half(&bucket_of(&[6, 5])), Some(6));
        assert_eq!(
            start_of_upper_half(&bucket_of(&[u64::MAX, 0])),
            Some(u64::MAX)
        );
        // A key that is there several times counts every time.
        assert_eq!(start_of_upper_half(&bucket_of(&[1, 8, 8, 8, 9])), Some(8));
    }

    #[test]
    fn the_upper_half_starts_above_a_middle_key_that_is_the_lowest() {
        assert_eq!(start_of_upper_half(&bucket_of(&[3, 3, 7, 3, 9])), Some(7));
    }

    #[test]
    fn there_is_no_upper_half_when_all_keys_are_equal() {
        assert_eq!(start_of_upper_half(&bucket_of(&[7, 7, 7])), None);
        assert_eq!(start_of_upper_half(&bucket_of(&[7])), None);
        assert_eq!(start_of_upper_half(&bucket_of(&[0, 0])), None);
        assert_eq!(start_of_upper_half(&bucket_of(&[])), None);
    }

    #[test]
    fn the_ranges_always_cover_every_key_without_overlap() {
        let mut open = OpenBuckets::<u64>::new(8, 3);
        // Keys all over the key space, some of them several times, and the
        // two ends of it. The steps are odd, so the keys are well mixed.
        let mut key = 0u64;
        for put in 0..400u64 {
            key = match put % 50 {
                0 => 0,
                1 => u64::MAX,
                7..=9 => key,
                _ => key
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(put | 1),
            };
            let owner = open.owner(&key);
            let starts = open.starts().to_vec();
            let full = open.put(key, put + 1, b"value").expect("room");
            // The owner is the only bucket whose range holds the key.
            assert!(owner == 0 || starts[owner - 1] <= key);
            assert!(owner == starts.len() || key < starts[owner]);
            if let Some(full) = full {
                let keys = keys_of(&full);
                assert!(keys
                    .iter()
                    .all(|key| owner == 0 || starts[owner - 1] <= *key));
                assert!(keys
                    .iter()
                    .all(|key| owner == starts.len() || *key < starts[owner]));
            }
            assert!(open.starts().windows(2).all(|pair| pair[0] < pair[1]));
            assert_eq!(open.count(), open.starts().len() + 1);
            assert!(open.count() <= 8);
        }
        assert_eq!(open.count(), 8);
    }
}
