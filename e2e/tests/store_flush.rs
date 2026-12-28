//! The portable store with a small bucket capacity: full buckets are written
//! into the folder as files, and every key is still found.

use std::collections::HashSet;
use std::fs;

use pli_local::{Options, Store};

const KEYS: u64 = 10_000;
const BUCKET_CAPACITY: usize = 100;

/// The keys of one stretch of the key space. The stretches arrive one after
/// the other, as with data that drifts, so the ranges of the bucket files
/// stay narrow and a lookup reads few of them.
const STRETCH: u64 = 200;

/// The `position`-th key that is put. Inside a stretch the keys arrive in a
/// mixed order, and the stretches themselves arrive in a mixed order too.
/// Every key is a multiple of 3, so the keys between them are never put.
fn key_at(position: u64) -> u64 {
    let stretches = KEYS / STRETCH;
    // 7 and 50 share no factor, and neither do 197 and 200, so both steps
    // visit every number once.
    let stretch = (position / STRETCH * 7 + 3) % stretches;
    let inside = (position % STRETCH * 197 + 11) % STRETCH;
    (stretch * STRETCH + inside) * 3
}

fn value_of(key: u64) -> Vec<u8> {
    format!("the value of key {key}").into_bytes()
}

#[test]
fn ten_thousand_keys_are_flushed_to_bucket_files_and_all_come_back() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let options = Options {
        bucket_capacity: BUCKET_CAPACITY,
        // One open bucket: the buckets fill one after the other.
        max_open_buckets: 1,
        ..Options::default()
    };
    let mut store = Store::open_with(&path, options).expect("open the store");

    let keys: Vec<u64> = (0..KEYS).map(key_at).collect();
    let different: HashSet<u64> = keys.iter().copied().collect();
    assert_eq!(different.len(), KEYS as usize, "the keys are all different");
    assert!(
        keys.windows(2).any(|pair| pair[0] > pair[1]) && keys.windows(2).any(|p| p[0] < p[1]),
        "the keys are in a mixed order"
    );

    for &key in &keys {
        store.put(key, &value_of(key)).expect("put");
    }

    // Every full bucket is one file in the folder, beside the log and the
    // lock file.
    let mut files: Vec<String> = fs::read_dir(&path)
        .expect("the folder is there")
        .map(|entry| entry.expect("a folder entry").file_name())
        .map(|name| name.to_string_lossy().into_owned())
        .collect();
    files.sort();
    assert_eq!(files.pop().as_deref(), Some("store-log"));
    assert_eq!(files.pop().as_deref(), Some("lock"));
    assert_eq!(files.len(), KEYS as usize / BUCKET_CAPACITY);
    assert!(files.iter().all(|name| name.starts_with("bucket-")));

    for &key in &keys {
        assert_eq!(store.get(key).expect("get"), Some(value_of(key)));
    }

    // Keys that were not put: between the keys, and above all of them.
    for key in (0..KEYS * 3).filter(|key| key % 3 != 0).step_by(7) {
        assert_eq!(store.get(key).expect("get"), None, "key {key}");
    }
    for key in [KEYS * 3, KEYS * 3 + 1, 1 << 40, u64::MAX] {
        assert_eq!(store.get(key).expect("get"), None, "key {key}");
    }

    store.close().expect("close the store");
}
