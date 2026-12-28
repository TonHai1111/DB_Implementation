//! The tests every adapter must pass. They are written once, over the
//! trait `KvStore`, and run for each store that is compared: `pli`,
//! `memory` and `redb`, and `rocksdb` when the program is built with the
//! feature `rocksdb`.
//!
//! A test gets a closed store and a new folder, and uses the store through
//! the trait only. A store that is closed and opened again is the same
//! store on the same folder: that is how the program uses a store, and the
//! plain map keeps its entries in the store, not in the folder.

use std::path::Path;

#[cfg(feature = "rocksdb")]
use pli_compare::RocksdbStore;
use pli_compare::{KvStore, MemoryStore, PliStore, RedbStore};

/// Runs `test` on the store, in a new folder that is removed afterwards.
/// The store is closed before the folder is removed.
fn in_a_new_folder(mut store: Box<dyn KvStore>, test: fn(&mut dyn KvStore, &Path)) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    test(store.as_mut(), folder.path());
    drop(store);
}

fn put_and_get(store: &mut dyn KvStore, folder: &Path) {
    store.open(folder).expect("open");
    store.put(7, b"seven").expect("put");
    store.put(3, b"three").expect("put");
    store.put(1_000_000, b"a million").expect("put");
    assert_eq!(store.get(7), Ok(Some(b"seven".to_vec())));
    assert_eq!(store.get(3), Ok(Some(b"three".to_vec())));
    assert_eq!(store.get(1_000_000), Ok(Some(b"a million".to_vec())));
    store.close().expect("close");
}

fn a_put_that_replaces_a_value(store: &mut dyn KvStore, folder: &Path) {
    store.open(folder).expect("open");
    store.put(7, b"old").expect("put");
    // Other keys between the two puts, so the old value is not the last
    // thing the store was given.
    for key in 100..150 {
        store.put(key, b"filler").expect("put");
    }
    store.put(7, b"new, and longer").expect("put");
    assert_eq!(store.get(7), Ok(Some(b"new, and longer".to_vec())));
    // The key is there once.
    assert_eq!(
        store.scan(0, 99),
        Ok(vec![(7, b"new, and longer".to_vec())])
    );
    assert_eq!(store.scan(0, u64::MAX).expect("scan").len(), 51);
    store.close().expect("close");
}

fn a_key_that_is_not_there(store: &mut dyn KvStore, folder: &Path) {
    store.open(folder).expect("open");
    // In a store with no entry, and next to keys that are there.
    assert_eq!(store.get(7), Ok(None));
    store.put(6, b"six").expect("put");
    store.put(8, b"eight").expect("put");
    assert_eq!(store.get(7), Ok(None));
    assert_eq!(store.get(0), Ok(None));
    assert_eq!(store.get(u64::MAX), Ok(None));
    store.close().expect("close");
}

fn a_scan_in_key_order_with_both_ends_included(store: &mut dyn KvStore, folder: &Path) {
    store.open(folder).expect("open");
    // Not put in key order.
    for key in [50u64, 10, 40, 20, 30, 60, 5] {
        store.put(key, &[key as u8]).expect("put");
    }
    assert_eq!(
        store.scan(10, 40),
        Ok(vec![
            (10, vec![10]),
            (20, vec![20]),
            (30, vec![30]),
            (40, vec![40])
        ])
    );
    // Ends that are not keys, and a range of one key.
    assert_eq!(store.scan(11, 39), Ok(vec![(20, vec![20]), (30, vec![30])]));
    assert_eq!(store.scan(30, 30), Ok(vec![(30, vec![30])]));
    let all: Vec<u64> = store
        .scan(0, u64::MAX)
        .expect("scan")
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(all, [5, 10, 20, 30, 40, 50, 60]);
    store.close().expect("close");
}

fn a_scan_of_an_empty_range(store: &mut dyn KvStore, folder: &Path) {
    store.open(folder).expect("open");
    // A store with no entry.
    assert_eq!(store.scan(0, u64::MAX), Ok(Vec::new()));
    for key in [10u64, 20, 30] {
        store.put(key, b"value").expect("put");
    }
    // A range with no key in it: between two keys, below them all and
    // above them all.
    assert_eq!(store.scan(11, 19), Ok(Vec::new()));
    assert_eq!(store.scan(0, 9), Ok(Vec::new()));
    assert_eq!(store.scan(31, u64::MAX), Ok(Vec::new()));
    // A range with its low end above its high end holds nothing.
    assert_eq!(store.scan(30, 10), Ok(Vec::new()));
    assert_eq!(store.scan(u64::MAX, 0), Ok(Vec::new()));
    store.close().expect("close");
}

fn the_keys_0_and_the_highest(store: &mut dyn KvStore, folder: &Path) {
    store.open(folder).expect("open");
    store.put(u64::MAX, b"highest").expect("put");
    store.put(0, b"lowest").expect("put");
    store.put(u64::MAX - 1, b"below the highest").expect("put");
    store.put(1, b"above the lowest").expect("put");
    assert_eq!(store.get(0), Ok(Some(b"lowest".to_vec())));
    assert_eq!(store.get(u64::MAX), Ok(Some(b"highest".to_vec())));
    assert_eq!(
        store.scan(0, u64::MAX),
        Ok(vec![
            (0, b"lowest".to_vec()),
            (1, b"above the lowest".to_vec()),
            (u64::MAX - 1, b"below the highest".to_vec()),
            (u64::MAX, b"highest".to_vec()),
        ])
    );
    assert_eq!(store.scan(0, 0), Ok(vec![(0, b"lowest".to_vec())]));
    assert_eq!(
        store.scan(u64::MAX, u64::MAX),
        Ok(vec![(u64::MAX, b"highest".to_vec())])
    );
    store.close().expect("close");
    store.open(folder).expect("open again");
    assert_eq!(store.get(0), Ok(Some(b"lowest".to_vec())));
    assert_eq!(store.get(u64::MAX), Ok(Some(b"highest".to_vec())));
    store.close().expect("close");
}

/// A value of 100,000 bytes that are not all the same.
fn large_value() -> Vec<u8> {
    (0..100_000u32).map(|at| (at % 251) as u8).collect()
}

fn a_value_of_no_bytes_and_a_value_of_100_000_bytes(store: &mut dyn KvStore, folder: &Path) {
    let large = large_value();
    store.open(folder).expect("open");
    store.put(1, b"").expect("put");
    store.put(2, &large).expect("put");
    store.put(3, b"small").expect("put");
    // A value of no bytes is a value: the key is there.
    assert_eq!(store.get(1), Ok(Some(Vec::new())));
    assert_eq!(store.get(2), Ok(Some(large.clone())));
    let entries = vec![(1, Vec::new()), (2, large.clone()), (3, b"small".to_vec())];
    assert_eq!(store.scan(1, 3), Ok(entries.clone()));
    store.close().expect("close");
    store.open(folder).expect("open again");
    assert_eq!(store.get(1), Ok(Some(Vec::new())));
    assert_eq!(store.get(2), Ok(Some(large)));
    assert_eq!(store.scan(0, u64::MAX), Ok(entries));
    store.close().expect("close");
}

fn close_and_open_again_with_the_data_still_there(store: &mut dyn KvStore, folder: &Path) {
    let value = |key: u64| format!("the value of {key}").into_bytes();
    store.open(folder).expect("open");
    for key in 0..200u64 {
        store.put(key * 3, &value(key * 3)).expect("put");
    }
    store.put(30, b"put again").expect("put");
    store.close().expect("close");

    store.open(folder).expect("open again");
    for key in 0..200u64 {
        let expected = if key == 10 {
            b"put again".to_vec()
        } else {
            value(key * 3)
        };
        assert_eq!(store.get(key * 3), Ok(Some(expected)), "{key}");
    }
    assert_eq!(store.get(1), Ok(None));
    let keys: Vec<u64> = store
        .scan(0, u64::MAX)
        .expect("scan")
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(keys, (0..200u64).map(|key| key * 3).collect::<Vec<u64>>());
    // The store that was opened again takes puts, and keeps them too.
    store.put(1, b"after the reopen").expect("put");
    store.close().expect("close");
    store.open(folder).expect("open a third time");
    assert_eq!(store.get(1), Ok(Some(b"after the reopen".to_vec())));
    assert_eq!(store.scan(0, u64::MAX).expect("scan").len(), 201);
    store.close().expect("close");
}

/// The tests of this file for one store: a module with the name of the
/// store, with one test for each function above.
macro_rules! every_adapter_test {
    ($name:ident, $store:expr) => {
        mod $name {
            use super::*;

            fn store() -> Box<dyn KvStore> {
                Box::new($store)
            }

            #[test]
            fn the_store_has_this_name() {
                assert_eq!(store().name(), stringify!($name));
            }

            #[test]
            fn put_and_get() {
                in_a_new_folder(store(), super::put_and_get);
            }

            #[test]
            fn a_put_that_replaces_a_value() {
                in_a_new_folder(store(), super::a_put_that_replaces_a_value);
            }

            #[test]
            fn a_key_that_is_not_there() {
                in_a_new_folder(store(), super::a_key_that_is_not_there);
            }

            #[test]
            fn a_scan_in_key_order_with_both_ends_included() {
                in_a_new_folder(store(), super::a_scan_in_key_order_with_both_ends_included);
            }

            #[test]
            fn a_scan_of_an_empty_range() {
                in_a_new_folder(store(), super::a_scan_of_an_empty_range);
            }

            #[test]
            fn the_keys_0_and_the_highest() {
                in_a_new_folder(store(), super::the_keys_0_and_the_highest);
            }

            #[test]
            fn a_value_of_no_bytes_and_a_value_of_100_000_bytes() {
                in_a_new_folder(
                    store(),
                    super::a_value_of_no_bytes_and_a_value_of_100_000_bytes,
                );
            }

            #[test]
            fn close_and_open_again_with_the_data_still_there() {
                in_a_new_folder(
                    store(),
                    super::close_and_open_again_with_the_data_still_there,
                );
            }
        }
    };
}

// A small bucket capacity, so this project's store writes bucket files.
every_adapter_test!(pli, PliStore::new(8, 2));
every_adapter_test!(memory, MemoryStore::new());
every_adapter_test!(redb, RedbStore::new());
#[cfg(feature = "rocksdb")]
every_adapter_test!(rocksdb, RocksdbStore::new());
