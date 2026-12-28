//! A key that is put again: the newest value is the one that comes back,
//! wherever the old and the new value are.

use pli_local::{Error, Options, Store};

/// The options of a store with this bucket capacity and one open bucket,
/// which owns every key: the buckets fill one after the other.
fn one_open_bucket(bucket_capacity: usize) -> Options {
    Options {
        bucket_capacity,
        max_open_buckets: 1,
        ..Options::default()
    }
}

/// The number of files in the folder beside the log, `store-log`, and the
/// lock file, `lock`, which are there from the first open on.
fn files_in(folder: &std::path::Path) -> usize {
    std::fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry").file_name())
        .filter(|name| name != "store-log" && name != "lock")
        .count()
}

fn get(store: &Store, key: u64) -> Result<Option<String>, Error> {
    let value = store.get(key)?;
    Ok(value.map(|bytes| String::from_utf8(bytes).expect("the values are text")))
}

#[test]
fn the_newest_value_comes_back_wherever_the_old_and_the_new_one_are() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), one_open_bucket(3))?;

    // Old and new value are both in the open bucket.
    store.put(1, b"first")?;
    store.put(1, b"second")?;
    assert_eq!(files_in(folder.path()), 0);
    assert_eq!(get(&store, 1)?.as_deref(), Some("second"));

    // The old values are in a bucket file, the new one in the open bucket.
    store.put(2, b"two")?;
    assert_eq!(files_in(folder.path()), 1);
    store.put(1, b"third")?;
    assert_eq!(files_in(folder.path()), 1);
    assert_eq!(get(&store, 1)?.as_deref(), Some("third"));

    // Old and new value are in two bucket files, nothing in memory.
    store.put(3, b"three")?;
    store.put(4, b"four")?;
    assert_eq!(files_in(folder.path()), 2);
    assert_eq!(get(&store, 1)?.as_deref(), Some("third"));

    // The keys that were put once are not disturbed.
    assert_eq!(get(&store, 2)?.as_deref(), Some("two"));
    assert_eq!(get(&store, 3)?.as_deref(), Some("three"));
    assert_eq!(get(&store, 4)?.as_deref(), Some("four"));
    store.close()
}

#[test]
fn a_key_put_many_times_across_many_flushes_returns_the_last_value() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), one_open_bucket(4))?;

    // Three keys take turns, 40 puts each: 120 entries, 30 bucket files.
    for round in 0..40u64 {
        for key in [10u64, 20, 30] {
            store.put(key, format!("key {key} round {round}").as_bytes())?;
            assert_eq!(get(&store, key)?, Some(format!("key {key} round {round}")));
        }
    }
    assert_eq!(files_in(folder.path()), 30);
    for key in [10u64, 20, 30] {
        assert_eq!(get(&store, key)?, Some(format!("key {key} round 39")));
    }
    assert_eq!(get(&store, 15)?, None);
    store.close()
}

#[test]
fn a_newer_value_can_be_shorter_longer_or_empty() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), one_open_bucket(2))?;
    store.put(1, b"a value of some length")?;
    store.put(1, b"x")?;
    assert_eq!(store.get(1)?, Some(b"x".to_vec()));
    store.put(1, b"")?;
    assert_eq!(store.get(1)?, Some(Vec::new()));
    store.put(1, b"a longer value again")?;
    assert_eq!(store.get(1)?, Some(b"a longer value again".to_vec()));
    store.close()
}
