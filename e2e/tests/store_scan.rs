//! The portable store with a small bucket capacity and some keys put again:
//! scans over data in memory and on disk, each compared with the same range
//! taken from a sorted map kept beside the store.

use std::collections::BTreeMap;
use std::fs;

use pli_local::{Interval, Options, Store};

const BUCKET_CAPACITY: usize = 8;
/// The keys are multiples of `KEY_STEP` below `KEYS * KEY_STEP`, so there are
/// keys that are never put between the ones that are.
const KEYS: u64 = 300;
const KEY_STEP: u64 = 10;
const PUTS: usize = 1_000;
/// The scans run after this many puts. It is not a multiple of the bucket
/// capacity, so the open bucket is filled differently every time.
const CHECK_EVERY: usize = 197;

/// The key of the `position`-th put: a fixed sequence that looks random, so
/// the test does the same on every run. With more puts than keys, many keys
/// are put again.
fn key_at(position: usize) -> u64 {
    let mixed = (position as u64 + 1)
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    ((mixed >> 33) % KEYS) * KEY_STEP
}

/// The value of the `position`-th put. Every put has a different value.
fn value_at(position: usize, key: u64) -> Vec<u8> {
    format!("key {key}, put {position}").into_bytes()
}

fn bucket_files(path: &std::path::Path) -> usize {
    fs::read_dir(path)
        .expect("the folder is there")
        .map(|entry| entry.expect("a folder entry").file_name())
        .filter(|name| name.to_string_lossy().starts_with("bucket-"))
        .count()
}

/// The ranges that are scanned: `(low, high)`, both ends included.
fn ranges(expected: &BTreeMap<u64, Vec<u8>>) -> Vec<(u64, u64)> {
    let lowest = *expected.keys().next().expect("there are keys");
    let highest = *expected.keys().next_back().expect("there are keys");
    let middle = *expected
        .keys()
        .nth(expected.len() / 2)
        .expect("there are keys");
    let mut ranges = vec![
        // Everything.
        (0, u64::MAX),
        (lowest, highest),
        // No keys: between two keys, and above all of them.
        (middle + 1, middle + KEY_STEP - 1),
        (highest + 1, u64::MAX),
        // One key: one that is there, and the lowest and the highest.
        (middle, middle),
        (lowest, lowest),
        (highest, highest),
        // Keys at both ends, and the same range one key short at each end.
        (lowest, middle),
        (middle, highest),
        (lowest + 1, middle - 1),
    ];
    // Narrow and wide ranges all over the key space, with ends on keys and
    // between keys.
    let top = KEYS * KEY_STEP;
    for start in (0..top).step_by(170) {
        ranges.push((start, start + 5));
        ranges.push((start + 3, start + 95));
        ranges.push((start, (start + 1_000).min(top)));
    }
    ranges
}

#[test]
fn scans_return_what_a_sorted_map_beside_the_store_returns() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let options = Options {
        bucket_capacity: BUCKET_CAPACITY,
        // One open bucket: the buckets fill one after the other.
        max_open_buckets: 1,
        ..Options::default()
    };
    let mut store = Store::open_with(&path, options).expect("open the store");

    // Nothing was put: every scan is an empty list, not an error.
    let everything = Interval::new(0, u64::MAX).expect("low <= high");
    assert_eq!(store.scan(everything).expect("scan"), []);

    // The sorted map beside the store: the newest value of every key.
    let mut expected: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let mut overwrites = 0;
    let mut scans_with_entries = 0;
    let mut scans_without_entries = 0;

    for position in 0..PUTS {
        let key = key_at(position);
        let value = value_at(position, key);
        store.put(key, &value).expect("put");
        if expected.insert(key, value).is_some() {
            overwrites += 1;
        }

        let puts = position + 1;
        if puts % CHECK_EVERY != 0 && puts != PUTS {
            continue;
        }
        // Data on disk and, but for the last check, in memory.
        assert_eq!(bucket_files(&path), puts / BUCKET_CAPACITY);
        for (low, high) in ranges(&expected) {
            let range = Interval::new(low, high).expect("low <= high");
            let from_the_map: Vec<(u64, Vec<u8>)> = expected
                .range(low..=high)
                .map(|(&key, value)| (key, value.clone()))
                .collect();
            let from_the_store = store.scan(range).expect("scan");
            assert_eq!(
                from_the_store, from_the_map,
                "the range {low} to {high} after {puts} puts"
            );
            if from_the_map.is_empty() {
                scans_without_entries += 1;
            } else {
                scans_with_entries += 1;
            }
        }
    }

    // The test did what it says: keys were overwritten, the last check ran
    // with nothing in memory, and scans with and without entries were seen.
    assert!(overwrites >= 500, "{overwrites} overwrites");
    assert_eq!(PUTS % BUCKET_CAPACITY, 0);
    assert!(scans_with_entries >= 100, "{scans_with_entries} scans");
    assert!(scans_without_entries >= 10, "{scans_without_entries} scans");

    store.close().expect("close the store");
}
