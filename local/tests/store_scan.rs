//! Scan a key range: the entries whose keys are in the range, sorted by key,
//! one per key with its newest value, from memory and from bucket files.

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

/// The number of files in the folder beside the log, `store-log`, and the
/// lock file, `lock`, which are there from the first open on.
fn files_in(folder: &std::path::Path) -> usize {
    std::fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry").file_name())
        .filter(|name| name != "store-log" && name != "lock")
        .count()
}

fn range(low: u64, high: u64) -> Interval {
    Interval::new(low, high).expect("low <= high")
}

/// A scan with the values as text.
fn scan(store: &Store, low: u64, high: u64) -> Result<Vec<(u64, String)>, Error> {
    let entries = store.scan(range(low, high))?;
    Ok(entries
        .into_iter()
        .map(|(key, value)| (key, String::from_utf8(value).expect("the values are text")))
        .collect())
}

fn pairs(expected: &[(u64, &str)]) -> Vec<(u64, String)> {
    expected
        .iter()
        .map(|&(key, value)| (key, value.to_string()))
        .collect()
}

#[test]
fn a_scan_of_a_new_store_is_an_empty_list() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::open(folder.path())?;
    assert_eq!(store.scan(range(0, u64::MAX))?, []);
    assert_eq!(store.scan(range(7, 7))?, []);
    store.close()
}

#[test]
fn a_scan_returns_the_keys_in_the_range_sorted_from_memory_and_from_files() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), one_open_bucket(4))?;

    // Ten entries: two full buckets on disk, two entries in memory.
    for key in [50u64, 10, 90, 30, 70, 20, 80, 40, 60, 0] {
        store.put(key, format!("value {key}").as_bytes())?;
    }
    assert_eq!(files_in(folder.path()), 2);

    // A range that covers everything.
    let all: Vec<(u64, String)> = (0..=90u64)
        .step_by(10)
        .map(|key| (key, format!("value {key}")))
        .collect();
    assert_eq!(scan(&store, 0, u64::MAX)?, all);

    // Keys at both ends of the range, and one past each end.
    assert_eq!(
        scan(&store, 20, 50)?,
        pairs(&[
            (20, "value 20"),
            (30, "value 30"),
            (40, "value 40"),
            (50, "value 50"),
        ])
    );
    assert_eq!(
        scan(&store, 21, 49)?,
        pairs(&[(30, "value 30"), (40, "value 40")])
    );

    // A range of one key: on disk, in memory, and never put.
    assert_eq!(scan(&store, 90, 90)?, pairs(&[(90, "value 90")]));
    assert_eq!(scan(&store, 0, 0)?, pairs(&[(0, "value 0")]));
    assert_eq!(scan(&store, 55, 55)?, []);

    // Ranges with no keys.
    assert_eq!(scan(&store, 1, 9)?, []);
    assert_eq!(scan(&store, 91, u64::MAX)?, []);
    store.close()
}

#[test]
fn a_scan_returns_an_overwritten_key_once_with_its_newest_value() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), one_open_bucket(3))?;

    // Old and new value in the open bucket.
    store.put(1, b"first")?;
    store.put(1, b"second")?;
    assert_eq!(scan(&store, 0, 9)?, pairs(&[(1, "second")]));

    // The old values in a bucket file, the new one in the open bucket.
    store.put(2, b"two")?;
    store.put(1, b"third")?;
    assert_eq!(files_in(folder.path()), 1);
    assert_eq!(scan(&store, 0, 9)?, pairs(&[(1, "third"), (2, "two")]));

    // Old and new value in two bucket files, nothing in memory.
    store.put(3, b"three")?;
    store.put(2, b"two again")?;
    assert_eq!(files_in(folder.path()), 2);
    assert_eq!(
        scan(&store, 0, 9)?,
        pairs(&[(1, "third"), (2, "two again"), (3, "three")])
    );
    assert_eq!(scan(&store, 2, 2)?, pairs(&[(2, "two again")]));
    store.close()
}
