//! A key that is deleted: it is gone from `get` and from `scan`, wherever
//! its entries are, until it is put again.

use pli_local::{Error, Interval, Options, Store};

/// The options of a store with this bucket capacity and one open bucket,
/// which owns every key: the buckets fill one after the other.
fn one_open_bucket(bucket_capacity: usize) -> Options {
    Options {
        bucket_capacity,
        max_open_buckets: 1,
        ..Options::default()
    }
}

fn bucket_files(folder: &std::path::Path) -> usize {
    std::fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry").file_name())
        .filter(|name| name.to_string_lossy().starts_with("bucket-"))
        .count()
}

fn get(store: &Store, key: u64) -> Result<Option<String>, Error> {
    let value = store.get(key)?;
    Ok(value.map(|bytes| String::from_utf8(bytes).expect("the values are text")))
}

/// The keys and values of a scan of every key.
fn scan_all(store: &Store) -> Result<Vec<(u64, String)>, Error> {
    let all = Interval::new(0, u64::MAX).expect("0 is not above the highest key");
    let entries = store.scan(all)?;
    Ok(entries
        .into_iter()
        .map(|(key, bytes)| (key, String::from_utf8(bytes).expect("the values are text")))
        .collect())
}

fn pairs(entries: &[(u64, &str)]) -> Vec<(u64, String)> {
    entries
        .iter()
        .map(|&(key, value)| (key, value.to_string()))
        .collect()
}

#[test]
fn a_deleted_key_is_gone_wherever_its_entries_are_and_a_put_brings_it_back() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), one_open_bucket(3))?;

    // The put and the delete are both in the open bucket.
    store.put(1, b"one")?;
    store.delete(1)?;
    assert_eq!(bucket_files(folder.path()), 0);
    assert_eq!(get(&store, 1)?, None);
    assert_eq!(scan_all(&store)?, []);

    // The third entry fills the bucket: put and delete are in one file.
    store.put(2, b"two")?;
    assert_eq!(bucket_files(folder.path()), 1);
    assert_eq!(get(&store, 1)?, None);
    assert_eq!(scan_all(&store)?, pairs(&[(2, "two")]));

    // The put is in a bucket file, the delete in the open bucket.
    store.delete(2)?;
    assert_eq!(bucket_files(folder.path()), 1);
    assert_eq!(get(&store, 2)?, None);
    assert_eq!(scan_all(&store)?, []);

    // A put after the delete brings the key back, with the new value: the
    // delete and the new put are in the open bucket, the old put in a file.
    store.put(2, b"two again")?;
    assert_eq!(get(&store, 2)?.as_deref(), Some("two again"));
    assert_eq!(scan_all(&store)?, pairs(&[(2, "two again")]));

    // A delete fills and flushes the bucket: everything is in files now.
    store.delete(1)?;
    assert_eq!(bucket_files(folder.path()), 2);
    assert_eq!(get(&store, 1)?, None);
    assert_eq!(get(&store, 2)?.as_deref(), Some("two again"));

    // The put and the delete are in different files, nothing in memory.
    store.put(3, b"three")?;
    store.delete(2)?;
    store.put(4, b"four")?;
    assert_eq!(bucket_files(folder.path()), 3);
    assert_eq!(get(&store, 2)?, None);
    assert_eq!(scan_all(&store)?, pairs(&[(3, "three"), (4, "four")]));

    // The delete is in a file, the put that brings the key back in memory.
    store.put(2, b"two, a third time")?;
    assert_eq!(bucket_files(folder.path()), 3);
    assert_eq!(get(&store, 2)?.as_deref(), Some("two, a third time"));
    assert_eq!(
        scan_all(&store)?,
        pairs(&[(2, "two, a third time"), (3, "three"), (4, "four")])
    );
    // A scan of a part of the keys leaves the deleted key out too.
    store.delete(3)?;
    let part = store.scan(Interval::new(3, 4).expect("3 <= 4"))?;
    assert_eq!(part, [(4, b"four".to_vec())]);
    store.close()
}

#[test]
fn deleting_a_key_never_put_or_deleting_it_twice_is_not_an_error() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), one_open_bucket(2))?;

    // Never put, in an empty store.
    store.delete(7)?;
    assert_eq!(get(&store, 7)?, None);
    assert_eq!(scan_all(&store)?, []);

    // Twice, with both deletes in memory, and with them in files.
    store.put(8, b"eight")?;
    store.put(9, b"nine")?;
    store.delete(8)?;
    store.delete(8)?;
    assert_eq!(get(&store, 8)?, None);
    store.delete(8)?;
    store.delete(8)?;
    assert_eq!(get(&store, 8)?, None);
    assert_eq!(get(&store, 7)?, None);
    assert_eq!(scan_all(&store)?, pairs(&[(9, "nine")]));

    // Every delete is an entry: seven entries in buckets of two.
    assert_eq!(bucket_files(folder.path()), 3);

    // The key comes back after all of them.
    store.put(8, b"eight again")?;
    assert_eq!(get(&store, 8)?.as_deref(), Some("eight again"));
    store.put(7, b"seven")?;
    assert_eq!(
        scan_all(&store)?,
        pairs(&[(7, "seven"), (8, "eight again"), (9, "nine")])
    );
    store.close()
}

#[test]
fn deletes_hold_after_close_and_open() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), one_open_bucket(4))?;
    for key in 1..=6u64 {
        store.put(key, format!("value {key}").as_bytes())?;
    }
    // Key 1 and key 2 are in a file. Key 5 and key 6 are in the open bucket.
    store.delete(1)?;
    store.delete(5)?;
    // Key 2 is deleted and put again before the close.
    store.delete(2)?;
    store.put(2, b"value 2, again")?;
    let before = scan_all(&store)?;
    assert_eq!(
        before,
        pairs(&[
            (2, "value 2, again"),
            (3, "value 3"),
            (4, "value 4"),
            (6, "value 6")
        ])
    );
    store.close()?;

    let mut store = Store::open_with(folder.path(), one_open_bucket(4))?;
    assert_eq!(scan_all(&store)?, before);
    assert_eq!(get(&store, 1)?, None);
    assert_eq!(get(&store, 5)?, None);
    assert_eq!(get(&store, 2)?.as_deref(), Some("value 2, again"));

    // After the reopen: a delete of a key that is in a file, a put that
    // brings back a key that was deleted before the close, and a second
    // delete of a key that was deleted before the close.
    store.delete(3)?;
    store.put(1, b"value 1, again")?;
    store.delete(5)?;
    let after = pairs(&[
        (1, "value 1, again"),
        (2, "value 2, again"),
        (4, "value 4"),
        (6, "value 6"),
    ]);
    assert_eq!(scan_all(&store)?, after);
    assert_eq!(get(&store, 3)?, None);
    store.close()?;

    let store = Store::open(folder.path())?;
    assert_eq!(scan_all(&store)?, after);
    assert_eq!(get(&store, 3)?, None);
    assert_eq!(get(&store, 5)?, None);
    assert_eq!(get(&store, 1)?.as_deref(), Some("value 1, again"));
    store.close()
}

#[test]
fn deletes_work_with_several_open_buckets() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_capacity: 4,
        max_open_buckets: 4,
        ..Options::default()
    };
    let mut store = Store::open_with(folder.path(), options)?;
    for key in 0..40u64 {
        store.put(key * 10, format!("value {key}").as_bytes())?;
    }
    // Every other key is deleted, from the highest down, so the deletes go
    // to other open buckets than the ones that are filling with puts.
    for key in (0..40u64).rev().step_by(2) {
        store.delete(key * 10)?;
    }
    let expected: Vec<(u64, String)> = (0..40u64)
        .step_by(2)
        .map(|key| (key * 10, format!("value {key}")))
        .collect();
    assert_eq!(scan_all(&store)?, expected);
    for key in 0..40u64 {
        let there = key % 2 == 0;
        assert_eq!(get(&store, key * 10)?.is_some(), there, "key {key}");
    }
    store.close()?;

    let store = Store::open_with(folder.path(), options)?;
    assert_eq!(scan_all(&store)?, expected);
    store.close()
}
