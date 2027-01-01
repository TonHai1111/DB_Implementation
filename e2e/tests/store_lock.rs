//! One program per store folder: a store is opened, a second open of the
//! same folder is refused with the error that says the store is in use, and
//! the folder opens again when the first store is closed. Then the same
//! with a store that is dropped and not closed. Then two stores on two
//! different folders, which are both open at once.

use std::path::Path;

use pli_local::{Error, Interval, Store};

const KEYS: u64 = 500;

fn value_of(key: u64, round: u32) -> Vec<u8> {
    format!("key {key}, round {round}").into_bytes()
}

/// Checks that the folder cannot be opened now, and why.
fn assert_in_use(folder: &Path) {
    let error = Store::<u64>::open(folder).expect_err("the folder is open");
    assert!(matches!(error, Error::InUse), "{error:?}");
    assert_eq!(
        error.to_string(),
        "the store is in use: a store is already open on this folder, \
         in this program or in another"
    );
}

/// Checks that the store holds every key with its value of this round.
fn check(store: &Store, round: u32) {
    let everything = Interval::new(0, u64::MAX).expect("low <= high");
    let expected: Vec<(u64, Vec<u8>)> = (0..KEYS).map(|key| (key, value_of(key, round))).collect();
    assert_eq!(store.scan(everything).expect("scan"), expected);
}

#[test]
fn a_folder_is_open_in_one_store_at_a_time() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");

    // A store that is closed.
    let first = Store::open(&path).expect("open");
    for key in 0..KEYS {
        first.put(key, &value_of(key, 1)).expect("put");
    }
    assert_in_use(&path);
    // The refused open has not disturbed the open store.
    check(&first, 1);
    first.close().expect("close");

    let second = Store::open(&path).expect("open after the close");
    check(&second, 1);

    // A store that is dropped and not closed.
    for key in 0..KEYS {
        second.put(key, &value_of(key, 2)).expect("put");
    }
    assert_in_use(&path);
    check(&second, 2);
    drop(second);

    let third = Store::open(&path).expect("open after the drop");
    assert_eq!(third.counts().log_records_applied, KEYS);
    check(&third, 2);
    assert_in_use(&path);
    third.close().expect("close");

    // The lock file stays, and holds no data.
    let lock = std::fs::metadata(path.join("lock")).expect("the lock file is there");
    assert_eq!(lock.len(), 0);

    // Two different folders at once: both open, and each is in use.
    let other_path = folder.path().join("other store");
    let one = Store::<u64>::open(&path).expect("open the first folder");
    let other = Store::<u64>::open(&other_path).expect("open the second folder");
    one.put(0, b"in the first folder").expect("put");
    other.put(0, b"in the second folder").expect("put");
    assert_in_use(&path);
    assert_in_use(&other_path);
    assert_eq!(
        one.get(&0).expect("get"),
        Some(b"in the first folder".to_vec())
    );
    assert_eq!(
        other.get(&0).expect("get"),
        Some(b"in the second folder".to_vec())
    );
    one.close().expect("close");
    assert_in_use(&other_path);
    other.close().expect("close");
}
