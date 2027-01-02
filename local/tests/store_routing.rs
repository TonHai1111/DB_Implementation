//! Several open buckets, each owning a part of the key space: a key goes to
//! the bucket that owns it, a full bucket splits its range, and the store
//! counts the bucket files it reads.

use std::path::Path;

use pli_local::{Counts, Error, Interval, Options, Store};

fn bucket_files_in(folder: &Path) -> usize {
    std::fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry").file_name())
        .filter(|name| name.to_string_lossy().starts_with("bucket-"))
        .count()
}

fn everything() -> Interval {
    Interval::new(0, u64::MAX).expect("0 is not above the highest key")
}

fn range(low: u64, high: u64) -> Interval {
    Interval::new(low, high).expect("low <= high")
}

/// A bucket capacity of 4 and at most two open buckets.
fn two_open_buckets() -> Options {
    Options {
        bucket_capacity: 4,
        max_open_buckets: 2,
        ..Options::default()
    }
}

#[test]
fn the_default_number_of_open_buckets_is_16() {
    assert_eq!(Options::default().max_open_buckets, 16);
}

#[test]
fn a_limit_of_zero_open_buckets_is_refused() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        max_open_buckets: 0,
        ..Options::default()
    };
    let error = match Store::<u64>::open_with(folder.path(), options) {
        Ok(_) => panic!("the options must be refused"),
        Err(error) => error,
    };
    assert!(matches!(error, Error::ZeroMaxOpenBuckets));
    assert!(!error.to_string().is_empty());
}

#[test]
fn keys_go_to_the_bucket_that_owns_them_before_and_after_a_reopen() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::open_with(folder.path(), two_open_buckets())?;

    // The first bucket owns every key. It is full after four keys, is
    // written, and its range is split at the median, 30.
    for key in [40u64, 10, 30, 20] {
        store.put(key, b"first")?;
    }
    assert_eq!(bucket_files_in(folder.path()), 1);

    // Three keys below 30 and three from 30 up: six entries, and neither
    // bucket of four is full. One bucket would have been written again.
    for key in [1u64, 50, 2, 60, 3, 70] {
        store.put(key, b"second")?;
    }
    assert_eq!(bucket_files_in(folder.path()), 1);
    // The fourth key below 30 fills the lower bucket.
    store.put(4, b"second")?;
    assert_eq!(bucket_files_in(folder.path()), 2);
    // The store is at its limit of two open buckets: the lower one starts
    // empty again with the same range, and takes three keys below 30.
    for key in [29u64, 0, 15] {
        store.put(key, b"third")?;
    }
    assert_eq!(bucket_files_in(folder.path()), 2);
    assert_eq!(store.scan(everything())?.len(), 14);
    assert_eq!(store.get(&29)?, Some(b"third".to_vec()));
    assert_eq!(store.get(&70)?, Some(b"second".to_vec()));

    // Close writes both open buckets, each with three entries.
    store.close()?;
    assert_eq!(bucket_files_in(folder.path()), 4);

    // The reopened store has the same two ranges: three keys on each side
    // of 30 fill no bucket, and the fourth on one side does.
    let store = Store::open_with(folder.path(), two_open_buckets())?;
    for key in [5u64, 80, 6, 90, 7, 100] {
        store.put(key, b"fourth")?;
    }
    assert_eq!(bucket_files_in(folder.path()), 4);
    store.put(30, b"fourth")?;
    assert_eq!(bucket_files_in(folder.path()), 5);

    let entries = store.scan(everything())?;
    let keys: Vec<u64> = entries.iter().map(|(key, _)| *key).collect();
    let expected = [
        0u64, 1, 2, 3, 4, 5, 6, 7, 10, 15, 20, 29, 30, 40, 50, 60, 70, 80, 90, 100,
    ];
    assert_eq!(keys, expected);
    assert_eq!(store.get(&30)?, Some(b"fourth".to_vec()));
    store.close()
}

#[test]
fn with_one_open_bucket_the_buckets_fill_one_after_the_other() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_capacity: 4,
        max_open_buckets: 1,
        ..Options::default()
    };
    let store = Store::open_with(folder.path(), options)?;
    // The same ten keys as above: with one open bucket, every fourth put
    // writes a file, wherever its key is.
    for (position, key) in [40u64, 10, 30, 20, 1, 50, 2, 60, 3, 70]
        .into_iter()
        .enumerate()
    {
        store.put(key, b"value")?;
        assert_eq!(bucket_files_in(folder.path()), (position + 1) / 4);
    }
    assert_eq!(store.scan(everything())?.len(), 10);
    store.close()?;
    assert_eq!(bucket_files_in(folder.path()), 3);
    Ok(())
}

#[test]
fn the_store_counts_the_bucket_files_it_reads_and_the_ones_on_disk() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::open_with(folder.path(), two_open_buckets())?;
    let none = Counts {
        files_read_by_get: 0,
        files_read_by_scan: 0,
        files_read_by_nearest: 0,
        bucket_files: 0,
        log_records_applied: 0,
        log_written_to: 0,
        log_forced_to_disk: 0,
    };
    assert_eq!(store.counts(), none);

    // Two bucket files: the keys 10 to 40, and the keys 1 to 4. The keys 50
    // and 60 are in memory.
    for key in [40u64, 10, 30, 20, 1, 2, 3, 4, 50, 60] {
        store.put(key, b"value")?;
    }
    assert_eq!(store.counts().bucket_files, 2);
    assert_eq!(store.counts().files_read_by_get, 0);

    // The range of a bucket file is that of the keys it holds, not the
    // range its bucket owned: the first bucket owned every key, and still a
    // lookup outside 10 to 40 does not read its file.
    assert_eq!(store.get(&50)?, Some(b"value".to_vec()));
    assert_eq!(store.get(&5)?, None);
    assert_eq!(store.get(&u64::MAX)?, None);
    assert_eq!(store.counts().files_read_by_get, 0);
    assert_eq!(store.get(&2)?, Some(b"value".to_vec()));
    assert_eq!(store.counts().files_read_by_get, 1);
    assert_eq!(store.get(&20)?, Some(b"value".to_vec()));
    assert_eq!(store.get(&25)?, None);
    assert_eq!(store.counts().files_read_by_get, 3);

    assert_eq!(store.scan(range(41, 1_000))?.len(), 2);
    assert_eq!(store.counts().files_read_by_scan, 0);
    assert_eq!(store.scan(range(0, 9))?.len(), 4);
    assert_eq!(store.counts().files_read_by_scan, 1);
    assert_eq!(store.scan(everything())?.len(), 10);
    assert_eq!(store.counts().files_read_by_scan, 3);
    assert_eq!(store.counts().files_read_by_get, 3);
    store.close()?;

    // The counts of files read start again when the store is opened. The
    // close wrote the bucket with 50 and 60.
    let store = Store::<u64>::open(folder.path())?;
    let reopened = Counts {
        files_read_by_get: 0,
        files_read_by_scan: 0,
        files_read_by_nearest: 0,
        bucket_files: 3,
        log_records_applied: 0,
        log_written_to: 0,
        log_forced_to_disk: 0,
    };
    assert_eq!(store.counts(), reopened);
    assert_eq!(store.get(&60)?, Some(b"value".to_vec()));
    assert_eq!(store.counts().files_read_by_get, 1);
    store.close()
}
