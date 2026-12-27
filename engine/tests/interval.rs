use pli_engine::Interval;

#[test]
fn intervals_overlap_when_they_share_a_key() {
    let bucket = Interval::new(100, 200).expect("100 <= 200");
    let touching = Interval::new(200, 300).expect("200 <= 300");
    let apart = Interval::new(201, 300).expect("201 <= 300");

    assert!(bucket.overlaps(&touching));
    assert!(!bucket.overlaps(&apart));
    assert!(Interval::new(200, 100).is_none());
}
