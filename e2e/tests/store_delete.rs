//! The portable store with a small bucket capacity and keys that are put,
//! deleted and put again: a few thousand operations from a fixed seed, with
//! every `get` and several scans compared with a plain map kept beside the
//! store, before and after the store is closed and opened again.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use pli_local::{Interval, Options, Store};

const BUCKET_CAPACITY: usize = 8;
const MAX_OPEN_BUCKETS: usize = 4;
/// The keys are multiples of `KEY_STEP` below `KEYS * KEY_STEP`, so there are
/// keys that are never put between the ones that are. Few keys and many
/// operations, so every key is put, deleted and put again.
const KEYS: u64 = 200;
const KEY_STEP: u64 = 10;
const OPERATIONS: usize = 3_000;
/// The operations of the second round, after the store is opened again.
const MORE_OPERATIONS: usize = 1_000;
/// The store is compared with the map after this many operations. It is not
/// a multiple of the bucket capacity, so the open buckets are filled
/// differently at every check.
const CHECK_EVERY: usize = 997;
const SEED: u64 = 39;

/// Numbers that look random and are the same on every run.
struct Numbers(u64);

impl Numbers {
    /// The next number below `limit`.
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % limit
    }
}

/// What the test did, counted, so that it can say that it met every case.
#[derive(Debug, Default)]
struct Seen {
    puts: usize,
    deletes: usize,
    /// Puts of a key that was deleted before: the key comes back.
    puts_after_a_delete: usize,
    /// Deletes of a key that is not there: never put, or deleted already.
    deletes_of_a_missing_key: usize,
    /// Keys that were deleted at some time.
    deleted_keys: BTreeSet<u64>,
}

fn options() -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: MAX_OPEN_BUCKETS,
        ..Options::default()
    }
}

fn bucket_files(path: &std::path::Path) -> usize {
    fs::read_dir(path)
        .expect("the folder is there")
        .map(|entry| entry.expect("a folder entry").file_name())
        .filter(|name| name.to_string_lossy().starts_with("bucket-"))
        .count()
}

/// Runs `count` operations on the store and on the map: three puts for
/// every two deletes, on keys that look random. Compares the two every
/// `CHECK_EVERY` operations and at the end.
fn run(
    store: &mut Store,
    expected: &mut BTreeMap<u64, Vec<u8>>,
    numbers: &mut Numbers,
    seen: &mut Seen,
    round: u32,
    count: usize,
) {
    for position in 0..count {
        let key = numbers.below(KEYS) * KEY_STEP;
        if numbers.below(5) < 3 {
            // Every put has a different value, and the lengths differ.
            let mut value = format!("key {key}, round {round}, put {position}").into_bytes();
            value.extend(std::iter::repeat_n(b'.', position % 13));
            store.put(key, &value).expect("put");
            seen.puts += 1;
            if expected.insert(key, value).is_none() && seen.deleted_keys.contains(&key) {
                seen.puts_after_a_delete += 1;
            }
        } else {
            store.delete(key).expect("delete");
            seen.deletes += 1;
            seen.deleted_keys.insert(key);
            if expected.remove(&key).is_none() {
                seen.deletes_of_a_missing_key += 1;
            }
        }
        let done = position + 1;
        if done % CHECK_EVERY == 0 || done == count {
            check(
                store,
                expected,
                &format!("round {round}, {done} operations"),
            );
        }
    }
}

/// Compares every `get` and several scans of the store with the map.
fn check(store: &Store, expected: &BTreeMap<u64, Vec<u8>>, when: &str) {
    // Every key that is used, and some of the keys between them, which
    // are never put.
    let used = (0..KEYS).map(|key| key * KEY_STEP);
    let between = (0..KEYS).step_by(7).map(|key| key * KEY_STEP + 5);
    for key in used.chain(between) {
        assert_eq!(
            store.get(&key).expect("get"),
            expected.get(&key).cloned(),
            "key {key}, {when}"
        );
    }
    let highest = (KEYS - 1) * KEY_STEP;
    let ranges = [
        // Everything.
        (0, u64::MAX),
        (0, highest),
        // The lower half, the upper half and a part in the middle.
        (0, highest / 2),
        (highest / 2 + 1, highest),
        (highest / 4, highest / 4 * 3),
        // A few keys, one key, and no key that is used.
        (500, 590),
        (1_000, 1_000),
        (1_001, 1_009),
        (highest + 1, u64::MAX),
    ];
    for (low, high) in ranges {
        let range = Interval::new(low, high).expect("low <= high");
        let part: Vec<(u64, Vec<u8>)> = expected
            .range(low..=high)
            .map(|(&key, value)| (key, value.clone()))
            .collect();
        assert_eq!(
            store.scan(range).expect("scan"),
            part,
            "scan {low} to {high}, {when}"
        );
    }
}

#[test]
fn puts_deletes_and_puts_again_match_a_plain_map_before_and_after_a_reopen() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let mut store = Store::open_with(&path, options()).expect("open the store");

    // The plain map beside the store: the value of every key that is there.
    let mut expected: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let mut numbers = Numbers(SEED);
    let mut seen = Seen::default();

    run(
        &mut store,
        &mut expected,
        &mut numbers,
        &mut seen,
        1,
        OPERATIONS,
    );

    // Every delete is an entry like a put, so every full bucket is a file,
    // and at most the open buckets hold the rest.
    let files = bucket_files(&path);
    assert!(files <= OPERATIONS / BUCKET_CAPACITY);
    assert!(files + MAX_OPEN_BUCKETS > OPERATIONS / BUCKET_CAPACITY);
    assert_eq!(store.counts().bucket_files, files as u64);

    // The run met every case: keys that are there and keys that are gone,
    // keys that came back, and deletes of keys that were not there.
    assert_eq!(seen.puts + seen.deletes, OPERATIONS);
    assert!(seen.puts > 1_500, "{seen:?}");
    assert!(seen.deletes > 1_000, "{seen:?}");
    assert!(seen.puts_after_a_delete > 500, "{seen:?}");
    assert!(seen.deletes_of_a_missing_key > 200, "{seen:?}");
    assert_eq!(seen.deleted_keys.len(), KEYS as usize);
    assert!(expected.len() > 50, "{} keys are there", expected.len());
    assert!(
        expected.len() < KEYS as usize - 50,
        "{} keys are there",
        expected.len()
    );

    // Close the store, open it again and compare once more.
    store.close().expect("close the store");
    let mut store = Store::open_with(&path, options()).expect("open the closed store");
    check(&store, &expected, "after the reopen");

    // The store goes on as before: the deletes and puts of a second round
    // are newer than everything written before the reopen.
    run(
        &mut store,
        &mut expected,
        &mut numbers,
        &mut seen,
        2,
        MORE_OPERATIONS,
    );
    store.close().expect("close the store again");
    let store = Store::open(&path).expect("open the closed store again");
    check(&store, &expected, "after the second reopen");
    store.close().expect("close the store a last time");
}
