//! The bucket as a store will use it: fill it with puts, read the range of
//! its keys when it is full, and look keys up in it.

use pli_engine::{Bucket, Interval};

#[test]
fn a_store_fills_a_bucket_reads_its_interval_and_looks_keys_up() {
    let capacity = 6;
    let mut bucket = Bucket::new(capacity);
    let puts: [(u64, &[u8]); 7] = [
        (500, b"five hundred"),
        (120, b"one hundred and twenty"),
        (900, b"nine hundred"),
        (120, b"one hundred and twenty, again"),
        (300, b""),
        (500, b"five hundred, again"),
        (7, b"does not fit"),
    ];

    // The store gives every put the next sequence number and stops at the
    // first put that does not fit: that is when it would write the bucket out.
    let mut held = 0;
    for (sequence, (key, value)) in (1u64..).zip(puts) {
        if bucket.is_full() {
            assert!(bucket.insert(key, sequence, value).is_err());
            break;
        }
        bucket.insert(key, sequence, value).expect("room");
        held += 1;
    }
    assert_eq!(held, capacity);
    assert_eq!(bucket.len(), capacity);

    // The range the store would put into its index.
    let range = bucket.interval().expect("a full bucket has a range");
    assert_eq!(range, Interval::new(120, 900).expect("120 <= 900"));
    assert_eq!((*range.low(), *range.high()), (120, 900));

    // A lookup skips the bucket when its range cannot hold the key, and gets
    // the newest value otherwise.
    let lookup = |key: u64| {
        if !range.contains(&key) {
            return None;
        }
        let newest = bucket.get(key)?;
        newest.value().map(|value| value.to_vec())
    };
    assert_eq!(lookup(120), Some(b"one hundred and twenty, again".to_vec()));
    assert_eq!(lookup(500), Some(b"five hundred, again".to_vec()));
    assert_eq!(lookup(300), Some(Vec::new()));
    assert_eq!(lookup(900), Some(b"nine hundred".to_vec()));
    assert_eq!(lookup(400), None);
    assert_eq!(lookup(7), None);
    assert_eq!(bucket.get(500).map(|entry| entry.sequence()), Some(6));

    // What the store would write to disk: every entry, in arrival order.
    let written: Vec<(u64, u64)> = bucket
        .entries()
        .iter()
        .map(|entry| (entry.key(), entry.sequence()))
        .collect();
    assert_eq!(
        written,
        [(500, 1), (120, 2), (900, 3), (120, 4), (300, 5), (500, 6)]
    );
}
