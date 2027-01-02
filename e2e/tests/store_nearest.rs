//! The portable store asked for the k nearest keys, with each key type
//! that is a number: `u64`, `i64` and `FloatKey`.
//!
//! A store with a small bucket capacity and several open buckets runs some
//! thousands of puts, deletes and puts again from a fixed seed, and a
//! sorted map is kept beside it. For many keys and several values of k
//! from the seed, the whole answer of `nearest`, its keys, its values and
//! their order, is checked against the map: the keys of the map sorted by
//! their distance and then by the key. It is checked again after a close
//! and a reopen, when every entry is in a bucket file.
//!
//! A second test puts keys in ascending order and checks that one search
//! for 10 keys reads fewer than a tenth of the bucket files of the store.

use std::collections::BTreeMap;

use pli_local::{FloatKey, NumberKey, Options, Store};

const BUCKET_CAPACITY: usize = 8;
const MAX_OPEN_BUCKETS: usize = 4;
/// Few keys and many operations, so every key is put, deleted and put again.
const KEYS: usize = 400;
/// The operations before the first check. Not a multiple of the bucket
/// capacity, so the open buckets hold entries when the store is searched.
const OPERATIONS: usize = 3_001;
/// The keys that are searched in each check.
const SEARCHES: usize = 60;
/// The keys of the second test, put in ascending order.
const ASCENDING_KEYS: i64 = 5_000;
const SEED: u64 = 136;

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

fn options() -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: MAX_OPEN_BUCKETS,
        ..Options::default()
    }
}

/// The keys of one key type: the key for a whole number, in the order of
/// the numbers, and the lowest and the highest key of the type.
struct Keys<K> {
    at: fn(i64) -> K,
    lowest: K,
    highest: K,
}

fn u64_keys() -> Keys<u64> {
    Keys {
        at: |number| (1_000_000 + number) as u64,
        lowest: 0,
        highest: u64::MAX,
    }
}

/// Keys below zero and above it.
fn i64_keys() -> Keys<i64> {
    Keys {
        at: |number| number - 8_000,
        lowest: i64::MIN,
        highest: i64::MAX,
    }
}

/// Keys a quarter apart, below zero and above it. The lowest and the
/// highest key of the type are the two infinities.
fn float_keys() -> Keys<FloatKey> {
    Keys {
        at: |number| FloatKey::new((number - 8_000) as f64 * 0.25).expect("a number"),
        lowest: FloatKey::new(f64::NEG_INFINITY).expect("a number"),
        highest: FloatKey::new(f64::INFINITY).expect("a number"),
    }
}

/// The `k` keys of the map nearest to `key`, each with its value, worked
/// out directly: every key with its distance, sorted by the distance and
/// then by the key.
fn nearest_of<K: NumberKey>(
    expected: &BTreeMap<K, Vec<u8>>,
    key: &K,
    k: usize,
) -> Vec<(K, Vec<u8>)> {
    let mut all: Vec<(K::Distance, &K, &Vec<u8>)> = expected
        .iter()
        .map(|(held, value)| (key.distance(held), held, value))
        .collect();
    all.sort_by(|one, other| (&one.0, one.1).cmp(&(&other.0, other.1)));
    all.into_iter()
        .take(k)
        .map(|(_, held, value)| (held.clone(), value.clone()))
        .collect()
}

/// Runs puts, deletes and puts again on the keys of `numbers_of_keys` from
/// the seed, on the store and on the map: of every ten operations about
/// three are deletes. Returns how many puts and how many deletes there
/// were.
fn write<K: NumberKey>(
    store: &Store<K>,
    expected: &mut BTreeMap<K, Vec<u8>>,
    keys: &Keys<K>,
    numbers_of_keys: &[i64],
    numbers: &mut Numbers,
) -> (usize, usize) {
    let (mut puts, mut deletes) = (0, 0);
    for operation in 0..OPERATIONS {
        let number = numbers_of_keys[numbers.below(numbers_of_keys.len() as u64) as usize];
        let key = (keys.at)(number);
        if numbers.below(10) < 3 {
            store.delete(key.clone()).expect("delete");
            expected.remove(&key);
            deletes += 1;
        } else {
            let value = format!("{number} at {operation} of {}", numbers.0);
            store.put(key.clone(), value.as_bytes()).expect("put");
            expected.insert(key, value.into_bytes());
            puts += 1;
        }
    }
    (puts, deletes)
}

/// Compares the answers of `nearest` with the map. The keys that are
/// searched come from the seed: keys that are in the store, keys that are
/// deleted, keys that never were put, between the others, below them all
/// and above them all, and the lowest and the highest key of the type.
/// Each is searched with several values of k: 1, 2 and two from the seed,
/// and some also with the number of keys in the store and with more than
/// that.
fn check<K: NumberKey>(
    store: &Store<K>,
    expected: &BTreeMap<K, Vec<u8>>,
    keys: &Keys<K>,
    numbers_of_keys: &[i64],
    numbers: &mut Numbers,
) {
    let mut searched = vec![keys.lowest.clone(), keys.highest.clone()];
    for search in 0..SEARCHES {
        let number = if search % 2 == 0 {
            numbers_of_keys[numbers.below(numbers_of_keys.len() as u64) as usize]
        } else {
            // From below the lowest key that is written to above the
            // highest.
            numbers.below(20_000) as i64 - 2_000
        };
        searched.push((keys.at)(number));
    }
    for (search, key) in searched.iter().enumerate() {
        let mut ks = vec![
            1,
            2,
            3 + numbers.below(10) as usize,
            13 + numbers.below(60) as usize,
        ];
        // A search for every key of the store reads every bucket file, so
        // only some of the keys are searched that way: the two ends of
        // the type, and every sixteenth of the others.
        if search % 16 < 2 {
            ks.extend([expected.len(), expected.len() + 7]);
        }
        for k in ks {
            let found = store.nearest(key, k).expect("nearest");
            assert_eq!(found, nearest_of(expected, key, k), "{key:?} {k}");
            assert_eq!(found.len(), k.min(expected.len()));
        }
        assert_eq!(store.nearest(key, 0).expect("nearest"), []);
    }
}

/// The whole scenario for a store of `K` keys.
fn a_store_of<K: NumberKey>(keys: Keys<K>) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path();
    let mut numbers = Numbers(SEED);
    let mut expected = BTreeMap::new();
    // The numbers of the keys that are written, each once: 40 apart at
    // most, and not in a regular pattern, so that some keys have two
    // neighbours at the same distance and others do not.
    let numbers_of_keys: Vec<i64> = (0..KEYS as i64)
        .map(|at| at * 40 + numbers.below(40) as i64)
        .collect();

    let store = Store::<K>::open_with(path, options()).expect("open");
    assert_eq!(store.nearest(&(keys.at)(0), 5).expect("nearest"), []);
    let (puts, deletes) = write(&store, &mut expected, &keys, &numbers_of_keys, &mut numbers);
    assert!(puts > 1_500 && deletes > 600, "{puts} {deletes}");
    assert!(expected.len() > 100 && expected.len() < KEYS);
    let stats = store.stats().expect("stats");
    assert_eq!(stats.open_buckets, MAX_OPEN_BUCKETS as u64);
    assert!(stats.bucket_files > 300, "{stats:?}");
    assert!(stats.entries_in_memory > 0, "{stats:?}");
    check(&store, &expected, &keys, &numbers_of_keys, &mut numbers);
    assert!(store.counts().files_read_by_nearest > 0);

    // After a close and a reopen every entry is in a bucket file.
    store.close().expect("close");
    let store = Store::<K>::open_existing_with(path, options()).expect("open after a close");
    assert_eq!(store.stats().expect("stats").entries_in_memory, 0);
    assert_eq!(store.counts().files_read_by_nearest, 0);
    check(&store, &expected, &keys, &numbers_of_keys, &mut numbers);

    // More writes on the store that was opened again, and once more.
    write(&store, &mut expected, &keys, &numbers_of_keys, &mut numbers);
    check(&store, &expected, &keys, &numbers_of_keys, &mut numbers);
    store.close().expect("close");
    let store = Store::<K>::open_existing_with(path, options()).expect("open after a close");
    check(&store, &expected, &keys, &numbers_of_keys, &mut numbers);
    store.close().expect("close");
}

#[test]
fn the_nearest_keys_of_a_store_of_u64_keys_are_those_of_a_sorted_map() {
    a_store_of(u64_keys());
}

#[test]
fn the_nearest_keys_of_a_store_of_i64_keys_are_those_of_a_sorted_map() {
    a_store_of(i64_keys());
}

#[test]
fn the_nearest_keys_of_a_store_of_float_keys_are_those_of_a_sorted_map() {
    a_store_of(float_keys());
}

/// Keys put in ascending order, and one search for 10 keys in the middle
/// of them, before and after a close and a reopen.
fn a_search_on_ascending_keys_reads_few_files<K: NumberKey>(keys: Keys<K>) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::<K>::open_with(folder.path(), options()).expect("open");
    let mut expected = BTreeMap::new();
    for number in 0..ASCENDING_KEYS {
        let value = format!("value of {number}").into_bytes();
        store.put((keys.at)(number * 3), &value).expect("put");
        expected.insert((keys.at)(number * 3), value);
    }
    let searched = (keys.at)(ASCENDING_KEYS * 3 / 2 + 1);

    let search = |store: &Store<K>| {
        let before = store.counts();
        let found = store.nearest(&searched, 10).expect("nearest");
        assert_eq!(found.len(), 10);
        assert_eq!(found, nearest_of(&expected, &searched, 10));
        let after = store.counts();
        assert_eq!(after.bucket_files, before.bucket_files);
        assert!(
            after.bucket_files >= (ASCENDING_KEYS as u64 - 100) / BUCKET_CAPACITY as u64,
            "{after:?}"
        );
        let read = after.files_read_by_nearest - before.files_read_by_nearest;
        assert!(read > 0);
        assert!(
            read < after.bucket_files / 10,
            "{read} of {} bucket files were read",
            after.bucket_files
        );
        // The search is not counted as a lookup or as a scan.
        assert_eq!(after.files_read_by_get, before.files_read_by_get);
        assert_eq!(after.files_read_by_scan, before.files_read_by_scan);
        read
    };
    let read = search(&store);
    // The keys arrived in order, so the files around a key are few: the
    // one or two that hold the ten keys, and their neighbours.
    assert!(read <= 4, "{read} bucket files were read");

    store.close().expect("close");
    let store = Store::<K>::open_existing_with(folder.path(), options()).expect("open");
    assert_eq!(store.counts().files_read_by_nearest, 0);
    search(&store);
}

#[test]
fn one_search_for_10_keys_put_in_ascending_order_reads_under_a_tenth_of_the_files() {
    a_search_on_ascending_keys_reads_few_files(u64_keys());
    a_search_on_ascending_keys_reads_few_files(i64_keys());
    a_search_on_ascending_keys_reads_few_files(float_keys());
}
