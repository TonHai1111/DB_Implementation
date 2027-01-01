use pli_engine::Interval;

#[test]
fn intervals_overlap_when_they_share_a_key() {
    let bucket: Interval = Interval::new(100, 200).expect("100 <= 200");
    let touching = Interval::new(200, 300).expect("200 <= 300");
    let apart = Interval::new(201, 300).expect("201 <= 300");

    assert!(bucket.overlaps(&touching));
    assert!(!bucket.overlaps(&apart));
    assert!(Interval::<u64>::new(200, 100).is_none());
}

#[test]
fn an_interval_tells_its_ends_and_the_keys_it_contains() {
    let range: Interval = Interval::new(100, 200).expect("100 <= 200");

    assert_eq!(*range.low(), 100);
    assert_eq!(*range.high(), 200);
    assert!(range.contains(&100));
    assert!(range.contains(&200));
    assert!(!range.contains(&99));
    assert!(!range.contains(&201));
}
