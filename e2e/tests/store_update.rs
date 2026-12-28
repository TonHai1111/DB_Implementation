//! The portable store with a small bucket capacity and keys that are put
//! again and again: old and new values land in memory and on disk in every
//! combination, and every key is checked against a plain map kept beside the
//! store.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use pli_local::{Options, Store};

const BUCKET_CAPACITY: usize = 8;
/// The keys are `0..KEYS`. Few keys and many puts, so every key is put again.
const KEYS: u64 = 80;
const PUTS: usize = 1_000;
/// Every key is checked after this many puts. It is not a multiple of the
/// bucket capacity, so the open bucket is filled differently at every check.
const CHECK_EVERY: usize = 97;

/// The key of the `position`-th put: a fixed sequence that looks random, so
/// the test does the same on every run. Every fifth put takes the key of
/// three puts before, so a key is often put again while its old value is
/// still in the same bucket.
fn key_at(position: usize) -> u64 {
    if position % 5 == 4 {
        return mixed_key(position - 3);
    }
    mixed_key(position)
}

fn mixed_key(position: usize) -> u64 {
    let mixed = (position as u64 + 1)
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (mixed >> 33) % KEYS
}

/// The value of the `position`-th put. Every put has a different value, and
/// the lengths differ.
fn value_at(position: usize, key: u64) -> Vec<u8> {
    let mut value = format!("key {key}, put {position}").into_bytes();
    value.extend(std::iter::repeat_n(b'.', position % 13));
    value
}

/// Where the old and the new value of an overwritten key are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Places {
    BothInTheOpenBucket,
    OldInAFileNewInTheOpenBucket,
    BothInDifferentFiles,
    BothInTheSameFile,
}

/// The places of the values put at the positions `old` and `new`, after
/// `puts` puts. The store fills one bucket after the other, so the bucket of
/// a put follows from its position, and a bucket is a file once it is full.
fn places(old: usize, new: usize, puts: usize) -> Places {
    let files = puts / BUCKET_CAPACITY;
    let (old_bucket, new_bucket) = (old / BUCKET_CAPACITY, new / BUCKET_CAPACITY);
    match (old_bucket < files, new_bucket < files) {
        (false, false) => Places::BothInTheOpenBucket,
        (true, false) => Places::OldInAFileNewInTheOpenBucket,
        (true, true) if old_bucket != new_bucket => Places::BothInDifferentFiles,
        (true, true) => Places::BothInTheSameFile,
        (false, true) => unreachable!("the new value is put after the old one"),
    }
}

fn bucket_files(path: &std::path::Path) -> usize {
    fs::read_dir(path)
        .expect("the folder is there")
        .map(|entry| entry.expect("a folder entry").file_name())
        .filter(|name| name.to_string_lossy().starts_with("bucket-"))
        .count()
}

#[test]
fn overwritten_keys_return_their_newest_value_in_memory_and_on_disk() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let options = Options {
        bucket_capacity: BUCKET_CAPACITY,
        // One open bucket: the buckets fill one after the other.
        max_open_buckets: 1,
        ..Options::default()
    };
    let mut store = Store::open_with(&path, options).expect("open the store");

    // The plain map beside the store: the newest value of every key.
    let mut expected: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    // The positions of the puts of every key, oldest first.
    let mut positions: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    // The combinations that were there at a check.
    let mut checked: BTreeSet<Places> = BTreeSet::new();

    for position in 0..PUTS {
        let key = key_at(position);
        let value = value_at(position, key);
        store.put(key, &value).expect("put");
        expected.insert(key, value);
        positions.entry(key).or_default().push(position);

        let puts = position + 1;
        if puts % CHECK_EVERY != 0 && puts != PUTS {
            continue;
        }
        assert_eq!(bucket_files(&path), puts / BUCKET_CAPACITY);
        // Every key, also the ones not put yet, which the map does not have.
        for key in 0..KEYS {
            assert_eq!(
                store.get(key).expect("get"),
                expected.get(&key).cloned(),
                "key {key} after {puts} puts"
            );
        }
        for of_key in positions.values() {
            if let [.., old, new] = of_key[..] {
                checked.insert(places(old, new, puts));
            }
        }
    }

    // The checks saw old and new values in every combination.
    assert_eq!(
        checked.into_iter().collect::<Vec<_>>(),
        [
            Places::BothInTheOpenBucket,
            Places::OldInAFileNewInTheOpenBucket,
            Places::BothInDifferentFiles,
            Places::BothInTheSameFile,
        ]
    );
    // Every key was put again, and some key many times across many flushes.
    assert_eq!(positions.len(), KEYS as usize);
    assert!(positions.values().all(|of_key| of_key.len() >= 2));
    let most_buckets = positions
        .values()
        .map(|of_key| {
            let buckets: BTreeSet<usize> = of_key.iter().map(|p| p / BUCKET_CAPACITY).collect();
            buckets.len()
        })
        .max()
        .expect("there are keys");
    assert!(most_buckets >= 10, "a key in {most_buckets} buckets");

    store.close().expect("close the store");
}
