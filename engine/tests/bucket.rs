use pli_engine::{Bucket, BucketFull, Entry, Interval};

#[test]
fn a_bucket_holds_entries_up_to_its_capacity_and_finds_the_newest() {
    let mut bucket: Bucket = Bucket::new(4);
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
    let newest = bucket.get(&30).expect("an entry");
    assert_eq!(newest.value(), Some(&b"thirty, newer"[..]));
    assert_eq!(newest.sequence(), 4);
    assert_eq!(bucket.get(&40), None);

    let keys: Vec<u64> = bucket.entries().iter().map(Entry::key).copied().collect();
    assert_eq!(keys, [30, 10, 30, 20]);
    let first = &bucket.entries()[0];
    assert_eq!(first.sequence(), 1);
    assert_eq!(first.value(), Some(&b"thirty"[..]));
}

#[test]
fn a_delete_entry_makes_get_tell_three_cases_apart() {
    let mut bucket: Bucket = Bucket::new(3);
    bucket.insert(10, 1, b"ten").expect("room");
    bucket.insert(20, 2, b"twenty").expect("room");
    bucket.delete(10, 3).expect("room");

    // A delete entry counts like any other entry.
    assert!(bucket.is_full());
    assert_eq!(bucket.delete(30, 4), Err(BucketFull));
    assert_eq!(bucket.len(), 3);
    assert_eq!(bucket.interval(), Interval::new(10, 20));

    // No entry, the newest is a put, the newest is a delete.
    assert!(bucket.get(&30).is_none());
    let put = bucket.get(&20).expect("an entry");
    assert!(!put.is_delete());
    assert_eq!(put.value(), Some(&b"twenty"[..]));
    let delete = bucket.get(&10).expect("an entry");
    assert!(delete.is_delete());
    assert_eq!(delete.value(), None);
    assert_eq!(delete.sequence(), 3);
}
