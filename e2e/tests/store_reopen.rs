//! The portable store across a clean close: keys are written, the store is
//! closed and opened again, and everything is read back with `get` and
//! `scan`. Then more keys are written and some are overwritten, the store is
//! closed and opened once more, and all of it is checked against a sorted map
//! kept beside the store. At the end a damaged list is refused.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_local::{Error, Interval, Options, Store};

/// Not a divisor of the number of puts of either round, so each close writes
/// an open bucket that is partly filled.
const BUCKET_CAPACITY: usize = 16;
const FIRST_KEYS: u64 = 300;
const MORE_KEYS: u64 = 150;

/// The name of the file `close` writes the list of the store's state to.
const LIST: &str = "store-list";

/// The `position`-th key of a round: a fixed order that is not sorted. 7
/// shares no factor with 300 or 150, so every key of the round comes once.
fn mixed(position: u64, keys: u64) -> u64 {
    (position * 7 + 3) % keys
}

fn value_of(key: u64, round: u32) -> Vec<u8> {
    format!("key {key}, round {round}").into_bytes()
}

fn options() -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        // One open bucket: the buckets fill one after the other.
        max_open_buckets: 1,
        ..Options::default()
    }
}

fn range(low: u64, high: u64) -> Interval {
    Interval::new(low, high).expect("low <= high")
}

/// Checks the store against the map: every key with `get`, keys that were
/// never put, a scan of everything and scans of narrow ranges.
fn check(store: &Store, expected: &BTreeMap<u64, Vec<u8>>) {
    for (&key, value) in expected {
        assert_eq!(store.get(key).expect("get"), Some(value.clone()), "{key}");
    }
    // The keys are multiples of 3: the keys between them were never put.
    for key in (0..2_000u64).filter(|key| key % 3 != 0).step_by(11) {
        assert_eq!(store.get(key).expect("get"), None, "key {key}");
    }

    let all: Vec<(u64, Vec<u8>)> = expected.iter().map(|(&k, v)| (k, v.clone())).collect();
    assert_eq!(store.scan(range(0, u64::MAX)).expect("scan"), all);
    for low in (0..2_000u64).step_by(271) {
        let high = low + 150;
        let part: Vec<(u64, Vec<u8>)> = expected
            .range(low..=high)
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        assert_eq!(store.scan(range(low, high)).expect("scan"), part);
    }
}

/// The name and the bytes of every file in the folder, beside the file
/// `lock`: it holds no data, and on Windows it cannot be read while a store
/// holds the lock on it.
fn contents(folder: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry"))
        .filter(|entry| entry.file_name() != "lock")
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).expect("read the file"))
        })
        .collect()
}

#[test]
fn the_data_is_there_after_close_and_open_and_a_damaged_list_is_refused() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let mut expected: BTreeMap<u64, Vec<u8>> = BTreeMap::new();

    // Round 1: write keys and close.
    let mut store = Store::open_with(&path, options()).expect("open a new store");
    for position in 0..FIRST_KEYS {
        let key = mixed(position, FIRST_KEYS) * 3;
        store.put(key, &value_of(key, 1)).expect("put");
        expected.insert(key, value_of(key, 1));
    }
    assert_eq!(expected.len(), FIRST_KEYS as usize);
    store.close().expect("close");

    // 300 entries in buckets of 16: 18 full buckets, one bucket with the
    // last 12 entries, the list, and the log, which is empty after a close:
    // the 12 bytes of its header.
    let files = contents(&path);
    assert_eq!(files.len(), 21);
    assert!(files.contains_key(LIST));
    assert_eq!(files["store-log"].len(), 12);
    assert_eq!(
        files.keys().filter(|n| n.starts_with("bucket-")).count(),
        19
    );

    // Reopen and read everything back.
    let mut store = Store::open_with(&path, options()).expect("open the closed store");
    check(&store, &expected);

    // Round 2: write new keys, overwrite every fourth old key, and close.
    for position in 0..MORE_KEYS {
        let key = (FIRST_KEYS + mixed(position, MORE_KEYS)) * 3;
        store.put(key, &value_of(key, 2)).expect("put");
        expected.insert(key, value_of(key, 2));
    }
    for position in (0..FIRST_KEYS).step_by(4) {
        let key = mixed(position, FIRST_KEYS) * 3;
        store.put(key, &value_of(key, 2)).expect("put");
        expected.insert(key, value_of(key, 2));
    }
    assert_eq!(expected.len(), (FIRST_KEYS + MORE_KEYS) as usize);
    check(&store, &expected);
    store.close().expect("close");

    // Reopen again, with the default options this time, and check all of it.
    let mut store = Store::open(&path).expect("open the closed store again");
    check(&store, &expected);

    // A value put now is newer than every value written before the reopens.
    store.put(0, b"newest").expect("put");
    expected.insert(0, b"newest".to_vec());
    check(&store, &expected);
    store.close().expect("close");

    // A damaged list is refused, and nothing in the folder is changed.
    let list = path.join(LIST);
    let good = fs::read(&list).expect("read the list");
    let mut damaged = good.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x40;
    fs::write(&list, &damaged).expect("damage the list");
    let before = contents(&path);
    assert!(matches!(Store::open(&path), Err(Error::StoreList(_))));
    assert_eq!(contents(&path), before, "open changed the folder");

    // So is a list that is cut short.
    fs::write(&list, &good[..good.len() - 1]).expect("cut the list");
    assert!(matches!(Store::open(&path), Err(Error::StoreList(_))));

    // With the list as it was written, the store opens again.
    fs::write(&list, &good).expect("restore the list");
    let store = Store::open(&path).expect("open with the good list");
    check(&store, &expected);
    store.close().expect("close");
}
