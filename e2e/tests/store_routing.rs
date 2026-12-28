//! The portable store with several open buckets on evenly spread random
//! keys: each open bucket owns a part of the key space, so the bucket files
//! get narrow key ranges and a narrow scan reads few of them. With one open
//! bucket every file spans almost the whole key space, and a scan reads
//! almost all of them. The results are the same in both cases, before and
//! after a close and a reopen.

use std::collections::BTreeMap;

use pli_local::{Interval, Options, Store};

const KEYS: usize = 100_000;
const BUCKET_CAPACITY: usize = 100;
const SEED: u64 = 2026;

/// The key space, all of `u64`, is cut into this many ranges of the same
/// width, one after the other. A scan covers one of them.
const RANGES: u64 = 100;

/// The ranges that are scanned: every ninth one, from the lowest range to
/// the highest. With one open bucket every scan reads almost every bucket
/// file, so scans of all hundred ranges would take minutes.
const SCANNED: [u64; 12] = [0, 9, 18, 27, 36, 45, 54, 63, 72, 81, 90, 99];

/// The lookups: this many keys that were put, and as many that were not.
const LOOKUPS: usize = 4;

/// The next random number, evenly spread over all of `u64`. The generator
/// is SplitMix64, so the same seed gives the same keys on every machine.
fn next_random(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn value_of(key: u64) -> Vec<u8> {
    format!("value {key}").into_bytes()
}

/// The `number`-th of the ranges. Together they cover every key once.
fn scan_range(number: u64) -> Interval {
    let width = u64::MAX / RANGES;
    let low = number * width;
    let high = if number == RANGES - 1 {
        u64::MAX
    } else {
        low + width - 1
    };
    Interval::new(low, high).expect("low <= high")
}

/// Runs the scans and compares each with the same range of the map, looks
/// up some keys that were put and some that were not, and returns the part
/// of the bucket files that one scan read, on average.
fn check(store: &Store, expected: &BTreeMap<u64, Vec<u8>>) -> f64 {
    let before = store.counts();
    let mut entries = 0;
    for number in SCANNED {
        let range = scan_range(number);
        let found = store.scan(range).expect("scan");
        let part: Vec<(u64, Vec<u8>)> = expected
            .range(range.low()..=range.high())
            .map(|(&key, value)| (key, value.clone()))
            .collect();
        assert_eq!(found, part, "scan {number}");
        entries += found.len();
    }
    // A hundredth of the keys is 1,000, so twelve scans return about 12,000.
    assert!((11_000..13_000).contains(&entries), "{entries} entries");
    let after = store.counts();
    assert_eq!(after.files_read_by_get, before.files_read_by_get);
    let read = after.files_read_by_scan - before.files_read_by_scan;

    for (&key, value) in expected.iter().step_by(expected.len() / LOOKUPS) {
        assert_eq!(store.get(key).expect("get"), Some(value.clone()), "{key}");
        // The keys are spread over all of u64: the key next to one that was
        // put was not put itself.
        let absent = key ^ 1;
        assert!(!expected.contains_key(&absent));
        assert_eq!(store.get(absent).expect("get"), None, "key {absent}");
    }
    let counts = store.counts();
    assert!(counts.files_read_by_get > after.files_read_by_get);
    assert_eq!(counts.files_read_by_scan, after.files_read_by_scan);

    read as f64 / (SCANNED.len() as u64 * counts.bucket_files) as f64
}

/// Loads the keys into a new store with this many open buckets, checks all
/// results before and after a close and a reopen, and returns the part of
/// the bucket files one scan read, on average, before and after.
fn load_and_scan(max_open_buckets: usize) -> (f64, f64) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let options = Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets,
        ..Options::default()
    };

    let mut store = Store::open_with(&path, options).expect("open the store");
    let mut expected = BTreeMap::new();
    let mut state = SEED;
    for _ in 0..KEYS {
        let key = next_random(&mut state);
        store.put(key, &value_of(key)).expect("put");
        expected.insert(key, value_of(key));
    }
    assert_eq!(expected.len(), KEYS, "the keys are all different");

    // No fewer files than full buckets of all keys would need, and at most
    // one bucket that is not full for every open bucket.
    let files = store.counts().bucket_files as usize;
    let full = KEYS / BUCKET_CAPACITY;
    assert!(files <= full && files + max_open_buckets > full, "{files}");
    let open = check(&store, &expected);
    store.close().expect("close the store");

    let store = Store::open_with(&path, options).expect("open the store again");
    let counts = store.counts();
    assert_eq!(counts.files_read_by_get + counts.files_read_by_scan, 0);
    let files = counts.bucket_files as usize;
    assert!((full..full + max_open_buckets).contains(&files), "{files}");
    let reopened = check(&store, &expected);
    store.close().expect("close the store again");
    (open, reopened)
}

#[test]
fn with_16_open_buckets_a_narrow_scan_reads_at_most_a_quarter_of_the_bucket_files() {
    let (open, reopened) = load_and_scan(16);
    assert!(open <= 0.25, "a scan read {open} of the files");
    assert!(reopened <= 0.25, "a scan read {reopened} of the files");
}

#[test]
fn with_1_open_bucket_a_narrow_scan_reads_at_least_nine_tenths_of_the_bucket_files() {
    let (open, reopened) = load_and_scan(1);
    assert!(open >= 0.9, "a scan read {open} of the files");
    assert!(reopened >= 0.9, "a scan read {reopened} of the files");
}
