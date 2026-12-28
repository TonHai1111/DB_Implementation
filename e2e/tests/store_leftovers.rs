//! The portable store and the temporary files of a write that did not
//! finish: a store is written and closed, leftover temporary files that hold
//! damaged bytes are added to its folder, and the store is opened again.
//! Every key is read back with `get` and `scan`, checked against a sorted
//! map kept beside the store. The leftovers are gone, the other files are as
//! they were, and the store goes on writing and closes again.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_local::{Interval, Options, Store};

const BUCKET_CAPACITY: usize = 16;
const KEYS: u64 = 300;
const MORE_KEYS: u64 = 100;

/// The `position`-th key: a fixed order that is not sorted. 7 shares no
/// factor with 300, so every key comes once.
fn mixed(position: u64) -> u64 {
    (position * 7 + 3) % KEYS
}

fn value_of(key: u64, round: u32) -> Vec<u8> {
    format!("key {key}, round {round}").into_bytes()
}

fn options() -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: 4,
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
    for key in (0..1_500u64).filter(|key| key % 3 != 0).step_by(11) {
        assert_eq!(store.get(key).expect("get"), None, "key {key}");
    }

    let all: Vec<(u64, Vec<u8>)> = expected.iter().map(|(&k, v)| (k, v.clone())).collect();
    assert_eq!(store.scan(range(0, u64::MAX)).expect("scan"), all);
    for low in (0..1_500u64).step_by(271) {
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

/// The bytes of a file, damaged: cut in the middle, with one byte changed.
fn damaged(bytes: &[u8]) -> Vec<u8> {
    let mut half = bytes[..bytes.len() / 2].to_vec();
    half[0] ^= 0xFF;
    half
}

#[test]
fn a_store_with_leftover_temporary_files_opens_and_reads_every_key() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut expected = BTreeMap::new();

    let mut store = Store::open_with(folder.path(), options()).expect("open");
    for position in 0..KEYS {
        let key = mixed(position) * 3;
        store.put(key, &value_of(key, 1)).expect("put");
        expected.insert(key, value_of(key, 1));
    }
    // Some keys are deleted, so the files hold deletes too.
    for key in (0..KEYS * 3).step_by(51) {
        store.delete(key).expect("delete");
        expected.remove(&key);
    }
    let bucket_files = store.counts().bucket_files;
    store.close().expect("close");

    let before = contents(folder.path());
    assert!(before.len() as u64 > bucket_files, "close wrote the list");
    assert!(
        before.keys().all(|name| !name.ends_with(".tmp")),
        "a closed store has no temporary file: {:?}",
        before.keys()
    );

    // The leftovers: of the first bucket file, of the last one, of the one
    // the store writes next, and of the list. Each holds damaged bytes.
    let first = "bucket-000001";
    let last = before
        .keys()
        .rfind(|name| name.starts_with("bucket-"))
        .expect("the store has bucket files")
        .clone();
    let next = format!("bucket-{:06}", before.len());
    assert!(!before.contains_key(&next));
    let leftovers = [
        (format!("{first}.tmp"), damaged(&before[first])),
        (format!("{last}.tmp"), damaged(&before[&last])),
        (format!("{next}.tmp"), b"not a bucket file".to_vec()),
        ("store-list.tmp".to_string(), damaged(&before["store-list"])),
    ];
    for (name, bytes) in &leftovers {
        fs::write(folder.path().join(name), bytes).expect("write a leftover");
    }

    let mut store = Store::open_with(folder.path(), options()).expect("open with leftovers");
    assert_eq!(
        contents(folder.path()),
        before,
        "only the leftovers are gone"
    );
    check(&store, &expected);

    // The store goes on: new keys, overwritten keys, and a clean close.
    for position in 0..MORE_KEYS {
        let key = (KEYS + position * 2) * 3;
        store.put(key, &value_of(key, 2)).expect("put");
        expected.insert(key, value_of(key, 2));
    }
    check(&store, &expected);
    store.close().expect("close");

    let after = contents(folder.path());
    assert!(
        after.keys().all(|name| !name.ends_with(".tmp")),
        "no temporary file is left: {:?}",
        after.keys()
    );
    for (name, bytes) in &before {
        if name != "store-list" {
            assert_eq!(&after[name], bytes, "{name} was changed");
        }
    }

    let store = Store::open_with(folder.path(), options()).expect("open again");
    check(&store, &expected);
    store.close().expect("close");
}
