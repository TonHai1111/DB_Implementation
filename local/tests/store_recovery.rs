//! A store that is dropped without a close, which is what a crash of its
//! program looks like, is opened again and has lost nothing that a put or a
//! delete had confirmed.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_local::{Error, Interval, Options, Store};

/// The name of the list of the store's state.
const LIST: &str = "store-list";

/// The name of the log of the store.
const LOG: &str = "store-log";

/// The bytes of a log with no record: its header.
const EMPTY_LOG_LEN: usize = 12;

/// A store with buckets of 4 entries and up to 3 open buckets, which makes
/// no save point by itself in these tests.
fn options() -> Options {
    Options {
        bucket_capacity: 4,
        max_open_buckets: 3,
        ..Options::default()
    }
}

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

/// The names of the files in the folder beside the file `lock`, sorted.
fn names(folder: &Path) -> Vec<String> {
    contents(folder).into_keys().collect()
}

/// The number of bucket files in the folder.
fn bucket_files(folder: &Path) -> usize {
    let names = names(folder);
    names.iter().filter(|n| n.starts_with("bucket-")).count()
}

/// The value the tests put for a key.
fn value_of(key: u64) -> Vec<u8> {
    format!("value {key}").into_bytes()
}

/// The pairs a scan returns for these keys, each with the value of the
/// tests.
fn pairs(keys: &[u64]) -> Vec<(u64, Vec<u8>)> {
    keys.iter().map(|&key| (key, value_of(key))).collect()
}

/// The error `open` gives on the folder, after a check that it changed
/// nothing in the folder.
fn refused(folder: &Path) -> Error {
    let before = contents(folder);
    let error = match Store::open_with(folder, options()) {
        Ok(_) => panic!("the folder must be refused"),
        Err(error) => error,
    };
    assert_eq!(contents(folder), before, "open changed the folder");
    error
}

/// A store that was closed with the keys 10 to 60 and then dropped with the
/// keys 70 to 110 and a delete of key 10: the list of the close does not
/// name the bucket file of the keys 70 to 100, and the log holds the six
/// writes since the close.
fn dropped_store(folder: &Path) -> Result<(), Error> {
    let mut store = Store::open_with(folder, options())?;
    for key in [10u64, 20, 30, 40, 50, 60] {
        store.put(key, &value_of(key))?;
    }
    store.close()?;
    let files_of_the_close = bucket_files(folder);
    let mut store = Store::open_with(folder, options())?;
    for key in [70u64, 80, 90, 100, 110] {
        store.put(key, &value_of(key))?;
    }
    store.delete(10)?;
    drop(store);
    assert_eq!(bucket_files(folder), files_of_the_close + 1);
    Ok(())
}

/// What the store of `dropped_store` holds.
fn kept_by_the_dropped_store() -> Vec<(u64, Vec<u8>)> {
    pairs(&[20, 30, 40, 50, 60, 70, 80, 90, 100, 110])
}

#[test]
fn a_store_dropped_before_its_first_save_point_holds_what_its_log_holds() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), options())?;
    // Six puts: one full bucket in a file, and two entries in memory.
    for key in [30u64, 10, 40, 20, 5, 35] {
        store.put(key, &value_of(key))?;
    }
    store.delete(40)?;
    store.put(10, b"newer")?;
    drop(store);
    // A log and a bucket file, and no list: dropping made no save point.
    assert_eq!(names(folder.path()), ["bucket-000001", LOG]);

    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 8);
    let mut expected = pairs(&[5, 10, 20, 30, 35]);
    expected[1].1 = b"newer".to_vec();
    assert_eq!(store.scan(everything())?, expected);
    assert_eq!(store.get(40)?, None);
    assert_eq!(store.get(10)?, Some(b"newer".to_vec()));
    // The folder is as it was: the bucket file was written again from the
    // log, with the same bytes, and the log is kept.
    assert_eq!(names(folder.path()), ["bucket-000001", LOG]);
    store.close()?;

    // The close was a save point: the data is there without the log.
    assert_eq!(contents(folder.path())[LOG].len(), EMPTY_LOG_LEN);
    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 0);
    assert_eq!(store.scan(everything())?, expected);
    store.close()
}

#[test]
fn a_store_dropped_after_a_save_point_holds_the_list_and_the_log() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    dropped_store(folder.path())?;
    let before = contents(folder.path());

    let store = Store::open_with(folder.path(), options())?;
    // Only the six writes since the close are applied.
    assert_eq!(store.counts().log_records_applied, 6);
    assert_eq!(store.scan(everything())?, kept_by_the_dropped_store());
    assert_eq!(store.get(10)?, None);
    // The recovery left the folder as the dropped store had it: the bucket
    // file that the list does not name was removed and written again.
    assert_eq!(contents(folder.path()), before);
    drop(store);

    // Dropped again with nothing written: the same once more.
    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 6);
    assert_eq!(store.scan(everything())?, kept_by_the_dropped_store());
    store.close()
}

#[test]
fn bucket_ids_and_sequence_numbers_go_on_after_a_recovery() -> Result<(), Error> {
    let one_bucket = Options {
        bucket_capacity: 2,
        max_open_buckets: 1,
        ..Options::default()
    };
    // One store is dropped and opened again in the middle, the other is
    // not. Both get the same writes.
    let recovered = tempfile::tempdir().expect("a temporary folder");
    let straight = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(recovered.path(), one_bucket)?;
    let mut other = Store::open_with(straight.path(), one_bucket)?;
    for key in [1u64, 2, 3, 4, 5] {
        store.put(key, &value_of(key))?;
        other.put(key, &value_of(key))?;
    }
    drop(store);
    let mut store = Store::open_with(recovered.path(), one_bucket)?;
    assert_eq!(store.counts().bucket_files, 2);
    for key in [6u64, 7, 8, 1] {
        store.put(key, &value_of(key + 100))?;
        other.put(key, &value_of(key + 100))?;
    }
    store.close()?;
    other.close()?;

    // Every file has the same name and the same bytes in both folders: the
    // same bucket ids, each used once, and the same sequence numbers in
    // the entries and in the list.
    let files = contents(recovered.path());
    assert_eq!(files, contents(straight.path()));
    let expected = [
        "bucket-000001",
        "bucket-000002",
        "bucket-000003",
        "bucket-000004",
        "bucket-000005",
        LIST,
        LOG,
    ];
    assert_eq!(names(recovered.path()), expected);

    // The newest value of key 1 is the one put after the recovery.
    let store = Store::open(recovered.path())?;
    assert_eq!(store.get(1)?, Some(value_of(101)));
    assert_eq!(store.scan(everything())?.len(), 8);
    store.close()
}

#[test]
fn the_store_makes_save_points_by_itself_when_the_log_is_large() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    // Every put here is a record of 8 + 17 + 8 bytes, so with its header
    // the log passes 100 bytes at its third record.
    let options = Options {
        bucket_capacity: 1000,
        max_open_buckets: 1,
        max_log_bytes: 100,
        ..Options::default()
    };
    let mut store = Store::open_with(folder.path(), options)?;
    store.put(1, b"value 01")?;
    store.put(2, b"value 02")?;
    // No save point yet: no list, and no bucket is full.
    assert_eq!(names(folder.path()), [LOG]);
    assert_eq!(contents(folder.path())[LOG].len(), EMPTY_LOG_LEN + 2 * 33);

    store.put(3, b"value 03")?;
    assert_eq!(names(folder.path()), ["bucket-000001", LIST, LOG]);
    assert_eq!(contents(folder.path())[LOG].len(), EMPTY_LOG_LEN);
    assert_eq!(store.counts().bucket_files, 1);

    // Seven more puts: two more save points, and one record in the log.
    for key in 4..=10u64 {
        store.put(key, format!("value {key:02}").as_bytes())?;
    }
    assert_eq!(store.counts().bucket_files, 3);
    assert_eq!(contents(folder.path())[LOG].len(), EMPTY_LOG_LEN + 33);
    assert_eq!(store.scan(everything())?.len(), 10);
    drop(store);

    let store = Store::open_with(folder.path(), options)?;
    assert_eq!(store.counts().log_records_applied, 1);
    assert_eq!(store.counts().bucket_files, 3);
    assert_eq!(store.scan(everything())?.len(), 10);
    assert_eq!(store.get(10)?, Some(b"value 10".to_vec()));
    store.close()
}

#[test]
fn a_log_size_of_zero_is_an_error() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        max_log_bytes: 0,
        ..Options::default()
    };
    let error = match Store::open_with(folder.path(), options) {
        Ok(_) => panic!("the options must be refused"),
        Err(error) => error,
    };
    assert!(matches!(error, Error::ZeroMaxLogBytes));
    assert!(error.to_string().contains("at least 1 byte"));
    assert_eq!(Options::default().max_log_bytes, 64 * 1024 * 1024);
}

#[test]
fn a_log_with_a_wrong_marker_is_refused_and_nothing_is_changed() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    dropped_store(folder.path())?;
    let log = folder.path().join(LOG);
    let mut bytes = fs::read(&log).expect("read the log");
    bytes[3] ^= 0x20;
    fs::write(&log, &bytes).expect("write the log");

    let error = refused(folder.path());
    assert!(matches!(error, Error::Log(_)));
    assert_eq!(
        error.to_string(),
        "the log of the store: the file is not a log file"
    );

    // With the marker as it was, the store opens with everything.
    bytes[3] ^= 0x20;
    fs::write(&log, &bytes).expect("write the log");
    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.scan(everything())?, kept_by_the_dropped_store());
    store.close()
}

#[test]
fn a_log_with_an_unknown_version_is_refused_and_nothing_is_changed() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    dropped_store(folder.path())?;
    let log = folder.path().join(LOG);
    let mut bytes = fs::read(&log).expect("read the log");
    // The version is the four bytes after the marker of eight bytes.
    bytes[8..12].copy_from_slice(&9u32.to_le_bytes());
    fs::write(&log, &bytes).expect("write the log");

    let error = refused(folder.path());
    assert!(matches!(error, Error::Log(_)));
    assert_eq!(
        error.to_string(),
        "the log of the store: the log file has the unknown version 9"
    );
    Ok(())
}

#[test]
fn bucket_files_with_neither_a_list_nor_a_log_are_refused_as_before() -> Result<(), Error> {
    // A store of the format before the log that was not closed: its full
    // buckets are files, and nothing else is in the folder.
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), options())?;
    for key in [1u64, 2, 3, 4, 5] {
        store.put(key, &value_of(key))?;
    }
    drop(store);
    fs::remove_file(folder.path().join(LOG)).expect("remove the log");
    assert_eq!(names(folder.path()), ["bucket-000001"]);

    let error = refused(folder.path());
    assert!(matches!(error, Error::MissingList));
    assert!(error.to_string().contains("the store was not closed"));
    // Its message is not the one of a log that is refused.
    assert!(!error.to_string().contains("the log of the store"));
    Ok(())
}

#[test]
fn a_failed_open_removes_no_bucket_file_that_the_list_does_not_name() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    dropped_store(folder.path())?;
    // The list is damaged: the bucket file that it does not name, and a
    // leftover temporary file, stay where they are.
    fs::write(folder.path().join("bucket-000009.tmp"), b"half").expect("a leftover");
    let list = folder.path().join(LIST);
    let mut bytes = fs::read(&list).expect("read the list");
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x01;
    fs::write(&list, &bytes).expect("write the list");
    assert!(matches!(refused(folder.path()), Error::StoreList(_)));

    // With the list as it was, the store opens with everything, and the
    // leftover is gone.
    bytes[middle] ^= 0x01;
    fs::write(&list, &bytes).expect("write the list");
    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.scan(everything())?, kept_by_the_dropped_store());
    assert!(!folder.path().join("bucket-000009.tmp").exists());
    store.close()
}

#[test]
fn a_store_closed_before_the_store_had_a_log_opens_as_before() -> Result<(), Error> {
    // A list and no log: what a close of the earlier code left.
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), options())?;
    for key in [10u64, 20, 30, 40, 50, 60] {
        store.put(key, &value_of(key))?;
    }
    store.close()?;
    fs::remove_file(folder.path().join(LOG)).expect("remove the log");
    let before = contents(folder.path());

    let mut store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 0);
    assert_eq!(store.scan(everything())?, pairs(&[10, 20, 30, 40, 50, 60]));
    // No file of the closed store was changed, and it has a log now.
    let mut now = contents(folder.path());
    assert_eq!(now.remove(LOG).map(|log| log.len()), Some(EMPTY_LOG_LEN));
    assert_eq!(now, before);

    store.put(70, &value_of(70))?;
    drop(store);
    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 1);
    assert_eq!(store.scan(everything())?.len(), 7);
    store.close()
}

#[test]
fn a_log_that_ends_in_a_half_written_record_opens_without_that_record() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), options())?;
    for key in [10u64, 20, 30] {
        store.put(key, &value_of(key))?;
    }
    store.delete(20)?;
    drop(store);
    // The delete is a record of 25 bytes. Without its last byte it is not
    // complete, and was never confirmed.
    let log = folder.path().join(LOG);
    let bytes = fs::read(&log).expect("read the log");
    fs::write(&log, &bytes[..bytes.len() - 1]).expect("cut the log");

    let mut store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 3);
    assert_eq!(store.scan(everything())?, pairs(&[10, 20, 30]));
    // The damaged end was cut off, and new records follow the good ones.
    assert_eq!(
        fs::read(&log).expect("read the log"),
        bytes[..bytes.len() - 25]
    );
    store.put(40, &value_of(40))?;
    drop(store);
    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 4);
    assert_eq!(store.scan(everything())?, pairs(&[10, 20, 30, 40]));
    store.close()
}

#[test]
fn the_counts_say_how_many_log_records_open_applied() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 0);
    store.put(1, b"one")?;
    store.delete(1)?;
    // The count is of the records `open` applied, not of the writes since.
    assert_eq!(store.counts().log_records_applied, 0);
    drop(store);
    let mut store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 2);
    store.put(2, b"two")?;
    assert_eq!(store.counts().log_records_applied, 2);
    store.close()?;
    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(store.counts().log_records_applied, 0);
    store.close()
}
