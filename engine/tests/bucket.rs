use pli_engine::{Bucket, BucketFull, Entry, Interval};

#[test]
fn a_bucket_holds_entries_up_to_its_capacity_and_finds_the_newest() {
    let mut bucket = Bucket::new(4);
    assert!(bucket.is_empty());
    assert_eq!(bucket.interval(), None);

    bucket.insert(30, 1, b"thirty").expect("room");
    bucket.insert(10, 2, b"ten").expect("room");
    bucket.insert(30, 4, b"thirty, newer").expect("room");
    bucket.insert(20, 3, b"twenty").expect("room");

    assert!(bucket.is_full());
    assert_eq!(bucket.len(), 4);
    assert_eq!(bucket.capacity(), 4);
    assert_eq!(bucket.insert(40, 5, b"forty"), Err(BucketFull));
    assert_eq!(bucket.len(), 4);

    assert_eq!(bucket.interval(), Interval::new(10, 30));
    assert_eq!(bucket.get(30), Some((&b"thirty, newer"[..], 4)));
    assert_eq!(bucket.get(40), None);

    let keys: Vec<u64> = bucket.entries().iter().map(Entry::key).collect();
    assert_eq!(keys, [30, 10, 30, 20]);
    let first = &bucket.entries()[0];
    assert_eq!(first.sequence(), 1);
    assert_eq!(first.value(), b"thirty");
}
