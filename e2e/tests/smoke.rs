//! Smoke test: the engine is usable from another crate, as a program
//! built on it would use it.

use pli_engine::Interval;

#[test]
fn a_lookup_range_finds_only_the_buckets_it_overlaps() {
    let buckets = [
        Interval::new(0, 99).expect("0 <= 99"),
        Interval::new(100, 199).expect("100 <= 199"),
        Interval::new(200, 299).expect("200 <= 299"),
    ];
    let lookup = Interval::new(150, 200).expect("150 <= 200");

    let hits: Vec<Interval> = buckets
        .iter()
        .copied()
        .filter(|bucket| bucket.overlaps(&lookup))
        .collect();

    assert_eq!(hits, [buckets[1], buckets[2]]);
}
