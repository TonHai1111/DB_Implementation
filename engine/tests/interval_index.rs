use pli_engine::{BucketId, Interval, IntervalIndex};

fn interval(low: u64, high: u64) -> Interval {
    Interval::new(low, high).expect("low <= high")
}

#[test]
fn an_empty_index_has_no_bucket_for_any_range() {
    let index = IntervalIndex::new();

    assert!(index.is_empty());
    assert_eq!(index.len(), 0);
    assert_eq!(index.search(&interval(0, u64::MAX)), []);
}

#[test]
fn a_search_lists_the_buckets_whose_range_overlaps_in_order_of_id() {
    let mut index = IntervalIndex::new();
    // Not in order of id, and with ranges that overlap, as buckets of nearly
    // sorted data have.
    index.insert(interval(300, 450), BucketId(3));
    index.insert(interval(100, 200), BucketId(1));
    index.insert(interval(150, 320), BucketId(2));
    index.insert(interval(100, 200), BucketId(4));

    assert!(!index.is_empty());
    assert_eq!(index.len(), 4);

    // None, some and all.
    assert_eq!(index.search(&interval(0, 99)), []);
    assert_eq!(index.search(&interval(451, 1000)), []);
    assert_eq!(
        index.search(&interval(200, 200)),
        [BucketId(1), BucketId(2), BucketId(4)]
    );
    assert_eq!(
        index.search(&interval(201, 300)),
        [BucketId(2), BucketId(3)]
    );
    assert_eq!(index.search(&interval(321, 400)), [BucketId(3)]);
    assert_eq!(
        index.search(&interval(0, u64::MAX)),
        [BucketId(1), BucketId(2), BucketId(3), BucketId(4)]
    );
}

#[test]
fn an_index_of_text_keys_lists_the_buckets_whose_range_overlaps() {
    let text = |low: &str, high: &str| {
        Interval::new(low.to_string(), high.to_string()).expect("low <= high")
    };
    let mut index: IntervalIndex<String> = IntervalIndex::new();
    assert!(index.is_empty());
    assert_eq!(index.search(&text("", "z")), []);

    index.insert(text("pear", "plum"), BucketId(3));
    index.insert(text("apple", "cherry"), BucketId(1));
    index.insert(text("banana", "peach"), BucketId(2));
    assert_eq!(index.len(), 3);

    assert_eq!(index.search(&text("", "a")), []);
    assert_eq!(index.search(&text("quince", "zucchini")), []);
    assert_eq!(
        index.search(&text("cherry", "cherry")),
        [BucketId(1), BucketId(2)]
    );
    assert_eq!(index.search(&text("pear", "pear")), [BucketId(3)]);
    assert_eq!(
        index.search(&text("", "zucchini")),
        [BucketId(1), BucketId(2), BucketId(3)]
    );
}
