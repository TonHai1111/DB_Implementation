//! The open buckets through the public API: keys go to the bucket that
//! owns them, a full bucket is handed out and its range is split, and the
//! open buckets are made again from their starts.

use pli_engine::{Bucket, BucketFull, FloatKey, Key, OpenBuckets};

/// The keys of a bucket, in the order they arrived.
fn keys_of<K: Key>(bucket: &Bucket<K>) -> Vec<K> {
    let entries = bucket.entries().iter();
    entries.map(|entry| entry.key().clone()).collect()
}

#[test]
fn a_full_bucket_is_handed_out_and_its_range_is_split_in_two() {
    // An `OpenBuckets` that names no key type is one of `u64` keys.
    let mut open: OpenBuckets = OpenBuckets::new(2, 4);
    assert_eq!((open.count(), open.max_open(), open.capacity()), (1, 2, 4));
    assert_eq!(open.put(40, 1, b"a"), Ok(None));
    assert_eq!(open.delete(10, 2), Ok(None));
    assert_eq!(open.put(30, 3, b"c"), Ok(None));
    let full = open.put(20, 4, b"d").expect("room").expect("a full bucket");
    assert_eq!(keys_of(&full), [40, 10, 30, 20]);
    assert!(full.entries()[1].is_delete());
    assert_eq!(open.starts(), [30]);
    assert_eq!(open.count(), 2);

    // Each key goes to its owner, and the highest number is reached: the
    // next full bucket is handed out and its range stays as it is.
    assert_eq!(
        [0, 29, 30, u64::MAX].map(|key| open.owner(&key)),
        [0, 0, 1, 1]
    );
    for (sequence, key) in [(5, 29), (6, 30), (7, 0)] {
        assert_eq!(open.put(key, sequence, b"v"), Ok(None));
    }
    assert_eq!(keys_of(open.bucket(0)), [29, 0]);
    assert_eq!(keys_of(open.bucket(1)), [30]);
    assert_eq!(open.delete(5, 8), Ok(None));
    let full = open.put(7, 9, b"v").expect("room").expect("a full bucket");
    assert_eq!(keys_of(&full), [29, 0, 5, 7]);
    assert_eq!(open.starts(), [30]);

    // A save point takes the buckets that hold entries.
    let taken: Vec<Vec<u64>> = open.take_all().iter().map(keys_of).collect();
    assert_eq!(taken, [[30]]);
    assert!(open.buckets().iter().all(|bucket| bucket.is_empty()));
}

#[test]
fn open_buckets_of_text_and_of_float_keys_are_made_again_from_their_starts() {
    let text = |text: &str| text.to_string();
    let mut open = OpenBuckets::<String>::new(4, 2);
    assert_eq!(open.put(text("pear"), 1, b"v"), Ok(None));
    let full = open.put(text("apple"), 2, b"v").expect("room");
    assert_eq!(full.map(|bucket| bucket.len()), Some(2));
    assert_eq!(open.starts(), [text("pear")]);

    let again = OpenBuckets::from_starts(open.starts().to_vec(), 1, 2).expect("starts");
    assert_eq!(again.count(), 2);
    assert_eq!(again.owner(&text("")), 0);
    assert_eq!(again.owner(&text("peas")), 1);
    assert!(OpenBuckets::from_starts(vec![text("b"), text("a")], 4, 2).is_none());

    // A full bucket that stays in place until it is taken.
    let float = |number: f64| FloatKey::new(number).expect("a number");
    let mut open = OpenBuckets::<FloatKey>::new(4, 2);
    assert_eq!(open.add_put(float(2.5), 1, b"v"), Ok(0));
    assert_eq!(open.add_delete(float(-1.0), 2), Ok(0));
    assert_eq!(open.add_put(float(0.0), 3, b"v"), Err(BucketFull));
    assert!(open.bucket(0).is_full());
    assert_eq!(open.take_and_split(0).len(), 2);
    assert_eq!(open.starts(), [float(2.5)]);
    assert_eq!(open.add_put(float(f64::INFINITY), 3, b"v"), Ok(1));
    assert_eq!(open.take(1).len(), 1);
    assert_eq!(open.owner(&float(f64::NEG_INFINITY)), 0);
}
