//! A closed store is opened again on its folder and gives the same data back.
//! So does a store that was dropped without a close: `store_recovery.rs` has
//! the tests of that.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_local::{Error, Interval, Options, Store, StoreListError};

/// The options of a store with this bucket capacity and one open bucket,
/// which owns every key: the buckets fill one after the other.
fn one_open_bucket(bucket_capacity: usize) -> Options {
    Options {
        bucket_capacity,
        max_open_buckets: 1,
        ..Options::default()
    }
}

/// The name of the file `close` writes the list of the store's state to.
const LIST: &str = "store-list";

/// The name of the log of the store.
const LOG: &str = "store-log";

fn everything() -> Interval {
    Interval::new(0, u64::MAX).expect("0 is not above the highest key")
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

/// A closed store with a capacity of 2 that holds the keys 1, 2 and 3: two
/// bucket files, the list and the empty log.
fn closed_store(folder: &Path) -> Result<(), Error> {
    let store = Store::<u64>::open_with(folder, one_open_bucket(2))?;
    store.put(1, b"one")?;
    store.put(2, b"two")?;
    store.put(3, b"three")?;
    store.close()
}

/// The error `open` gives on the folder, after a check that it changed
/// nothing in the folder.
fn refused(folder: &Path) -> Error {
    let before = contents(folder);
    let error = match Store::<u64>::open(folder) {
        Ok(_) => panic!("the folder must be refused"),
        Err(error) => error,
    };
    assert_eq!(contents(folder), before, "open changed the folder");
    error
}

#[test]
fn a_closed_store_gives_its_data_back_when_it_is_opened_again() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = one_open_bucket(4);

    // Ten entries: two full buckets, and two entries in the open bucket.
    let store = Store::open_with(folder.path(), options)?;
    for key in [50u64, 10, 90, 30, 70, 20, 80, 40, 60, 0] {
        store.put(key, format!("value {key}").as_bytes())?;
    }
    store.close()?;

    let store = Store::open_with(folder.path(), options)?;
    for key in (0..=90u64).step_by(10) {
        assert_eq!(store.get(&key)?, Some(format!("value {key}").into_bytes()));
    }
    assert_eq!(store.get(&55)?, None);
    assert_eq!(store.scan(everything())?.len(), 10);

    // A value put after the reopen is newer than every value put before it.
    store.put(50, b"newer")?;
    store.put(55, b"new key")?;
    assert_eq!(store.get(&50)?, Some(b"newer".to_vec()));
    store.close()?;

    let store = Store::open(folder.path())?;
    assert_eq!(store.get(&50)?, Some(b"newer".to_vec()));
    assert_eq!(store.get(&55)?, Some(b"new key".to_vec()));
    assert_eq!(store.get(&10)?, Some(b"value 10".to_vec()));
    assert_eq!(store.scan(everything())?.len(), 11);
    store.close()
}

#[test]
fn an_empty_store_is_closed_and_opened_again() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    Store::<u64>::open(folder.path())?.close()?;
    let store = Store::open(folder.path())?;
    assert_eq!(store.scan(everything())?, []);
    store.close()
}

#[test]
fn a_store_that_is_dropped_without_close_keeps_what_it_wrote_since_open() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path())?;

    // Three more entries, two of them in a bucket file, and no close.
    let store = Store::<u64>::open_with(folder.path(), one_open_bucket(2))?;
    store.put(1, b"newer")?;
    store.put(7, b"seven")?;
    store.put(8, b"eight")?;
    drop(store);

    let store = Store::open_with(folder.path(), one_open_bucket(2))?;
    assert_eq!(store.counts().log_records_applied, 3);
    let expected = [
        (1u64, b"newer".to_vec()),
        (2, b"two".to_vec()),
        (3, b"three".to_vec()),
        (7, b"seven".to_vec()),
        (8, b"eight".to_vec()),
    ];
    assert_eq!(store.scan(everything())?, expected);

    // The store works on: it writes full buckets again, and closes.
    store.put(4, b"four")?;
    store.put(5, b"five")?;
    store.put(6, b"six")?;
    store.close()?;
    let store = Store::open(folder.path())?;
    assert_eq!(store.counts().log_records_applied, 0);
    assert_eq!(store.scan(everything())?.len(), 8);
    assert_eq!(store.get(&1)?, Some(b"newer".to_vec()));
    assert_eq!(store.get(&7)?, Some(b"seven".to_vec()));
    store.close()
}

#[test]
fn open_refuses_bucket_files_with_neither_a_list_nor_a_log() -> Result<(), Error> {
    // What a store of the format before the log left when it was not
    // closed.
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path())?;
    fs::remove_file(folder.path().join(LIST)).expect("remove the list");
    fs::remove_file(folder.path().join(LOG)).expect("remove the log");

    let error = refused(folder.path());
    assert!(matches!(error, Error::MissingList));
    assert!(!error.to_string().is_empty());
    Ok(())
}

#[test]
fn open_refuses_a_damaged_list() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path())?;
    let list = folder.path().join(LIST);
    let mut bytes = fs::read(&list).expect("read the list");
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x01;
    fs::write(&list, &bytes).expect("write the list");

    let error = refused(folder.path());
    assert!(matches!(
        error,
        Error::StoreList(StoreListError::ChecksumMismatch)
    ));
    Ok(())
}

#[test]
fn open_refuses_a_list_that_is_cut_short() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path())?;
    let list = folder.path().join(LIST);
    let bytes = fs::read(&list).expect("read the list");
    fs::write(&list, &bytes[..bytes.len() - 5]).expect("write the list");

    let error = refused(folder.path());
    assert!(matches!(error, Error::StoreList(StoreListError::Truncated)));
    Ok(())
}

#[test]
fn open_refuses_a_list_with_an_unknown_version() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path())?;
    let list = folder.path().join(LIST);
    let mut bytes = fs::read(&list).expect("read the list");
    // The version is the four bytes after the marker of eight bytes.
    bytes[8..12].copy_from_slice(&4u32.to_le_bytes());
    fs::write(&list, &bytes).expect("write the list");

    let error = refused(folder.path());
    assert!(matches!(
        error,
        Error::StoreList(StoreListError::UnknownVersion(4))
    ));
    Ok(())
}

#[test]
fn open_refuses_a_list_that_names_a_missing_bucket_file() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path())?;
    fs::remove_file(folder.path().join("bucket-000002")).expect("remove a bucket file");

    let error = refused(folder.path());
    assert!(matches!(&error, Error::MissingBucketFile(name) if name == "bucket-000002"));
    assert!(error.to_string().contains("bucket-000002"));
    Ok(())
}
