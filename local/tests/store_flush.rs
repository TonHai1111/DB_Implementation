//! The store writes full buckets into its folder and reads them back.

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

#[test]
fn the_default_bucket_capacity_is_1000() {
    assert_eq!(Options::default().bucket_capacity, 1000);
}

#[test]
fn full_buckets_become_files_and_every_key_is_still_found() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = one_open_bucket(4);
    let mut store = Store::open_with(folder.path(), options)?;

    // Ten entries: two full buckets on disk, two entries in memory.
    for key in [50u64, 10, 90, 30, 70, 20, 80, 40, 60, 0] {
        store.put(key, format!("value {key}").as_bytes())?;
    }
    assert_eq!(files_in(folder.path()), 2);

    for key in (0..=90u64).step_by(10) {
        assert_eq!(store.get(key)?, Some(format!("value {key}").into_bytes()));
    }
    assert_eq!(store.get(55)?, None);
    assert_eq!(store.get(1000)?, None);

    // A newer value in memory wins over the older one in a file.
    store.put(50, b"newer")?;
    assert_eq!(store.get(50)?, Some(b"newer".to_vec()));
    store.close()
}
