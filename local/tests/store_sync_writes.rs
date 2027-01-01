//! The option to force writes to disk, under both settings: the store
//! holds the same data, and it counts the times the log was forced to disk
//! for a write.
//!
//! No test here cuts the power. The tests show that the forcing happens, by
//! its count, and not that the disk kept the data.

use pli_local::{Error, Interval, Options, Store};

/// A store with buckets of 4 entries, with or without the forcing.
fn options(sync_writes: bool) -> Options {
    Options {
        bucket_capacity: 4,
        sync_writes,
        ..Options::default()
    }
}

fn everything() -> Interval {
    Interval::new(0, u64::MAX).expect("0 is not above the highest key")
}

#[test]
fn writes_are_not_forced_to_disk_unless_the_option_is_on() -> Result<(), Error> {
    assert!(!Options::default().sync_writes);
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::<u64>::open(folder.path())?;
    store.put(1, b"one")?;
    store.delete(1)?;
    assert_eq!(store.counts().log_forced_to_disk, 0);
    store.close()
}

#[test]
fn the_count_of_forcings_is_0_with_the_option_off_and_the_writes_with_it_on() -> Result<(), Error> {
    for sync_writes in [false, true] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let store = Store::open_with(folder.path(), options(sync_writes))?;
        assert_eq!(store.counts().log_forced_to_disk, 0);

        // 10 puts and 3 deletes: full buckets are written on the way.
        let mut writes = 0;
        for key in 0..10u64 {
            store.put(key, &key.to_le_bytes())?;
            writes += 1;
            let forced = if sync_writes { writes } else { 0 };
            assert_eq!(store.counts().log_forced_to_disk, forced, "put {key}");
        }
        for key in [2u64, 5, 99] {
            store.delete(key)?;
            writes += 1;
        }
        assert_eq!(writes, 13);
        let forced = if sync_writes { 13 } else { 0 };
        assert_eq!(store.counts().log_forced_to_disk, forced);
        assert!(store.counts().bucket_files >= 2);

        // Reading forces nothing.
        assert_eq!(store.get(&3)?, Some(3u64.to_le_bytes().to_vec()));
        assert_eq!(store.get(&5)?, None);
        assert_eq!(store.scan(everything())?.len(), 8);
        assert_eq!(store.counts().log_forced_to_disk, forced);
        store.close()?;
    }
    Ok(())
}

#[test]
fn a_dropped_store_has_its_writes_under_both_settings_and_counts_from_0_again() -> Result<(), Error>
{
    for sync_writes in [false, true] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let store = Store::open_with(folder.path(), options(sync_writes))?;
        for key in 0..6u64 {
            store.put(key, b"value")?;
        }
        store.delete(4)?;
        // A crash of the program: no close.
        drop(store);

        let store = Store::open_with(folder.path(), options(sync_writes))?;
        // Applying the log again is not a write that forces it.
        assert_eq!(store.counts().log_records_applied, 7);
        assert_eq!(store.counts().log_forced_to_disk, 0);
        let keys: Vec<u64> = store.scan(everything())?.into_iter().map(|e| e.0).collect();
        assert_eq!(keys, [0, 1, 2, 3, 5], "sync_writes: {sync_writes}");

        store.put(4, b"again")?;
        let forced = if sync_writes { 1 } else { 0 };
        assert_eq!(store.counts().log_forced_to_disk, forced);
        store.close()?;
    }
    Ok(())
}

#[test]
fn the_setting_is_that_of_the_open_and_a_folder_takes_either() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::<u64>::open_with(folder.path(), options(true))?;
    store.put(1, b"one")?;
    store.put(2, b"two")?;
    assert_eq!(store.counts().log_forced_to_disk, 2);
    drop(store);

    let store = Store::<u64>::open_with(folder.path(), options(false))?;
    store.put(3, b"three")?;
    assert_eq!(store.counts().log_forced_to_disk, 0);
    store.close()?;

    let store = Store::open_with(folder.path(), options(true))?;
    store.put(4, b"four")?;
    assert_eq!(store.counts().log_forced_to_disk, 1);
    assert_eq!(store.scan(everything())?.len(), 4);
    store.close()
}

#[test]
fn a_save_point_the_store_makes_by_itself_is_not_counted() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        // A record of these puts is 33 bytes, so the log passes the limit
        // every few writes.
        max_log_bytes: 100,
        ..options(true)
    };
    let store = Store::open_with(folder.path(), options)?;
    for key in 0..50u64 {
        store.put(key, &key.to_le_bytes())?;
    }
    assert_eq!(store.counts().log_forced_to_disk, 50);
    store.close()
}

/// The length of the log of the store in `folder`, in bytes.
fn log_len(folder: &std::path::Path) -> u64 {
    std::fs::metadata(folder.join("store-log"))
        .expect("the log is there")
        .len()
}

#[test]
fn an_open_with_the_option_does_not_build_on_the_log_of_the_store_before() -> Result<(), Error> {
    // The records an earlier store left may never have reached the disk,
    // and a record behind them would be lost with them. So with the option
    // the open makes a save point, and the log starts empty. Without it
    // the log is kept.
    for sync_writes in [false, true] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let empty = {
            let store = Store::<u64>::open_with(folder.path(), options(false))?;
            let empty = log_len(folder.path());
            drop(store);
            empty
        };
        let store = Store::<u64>::open_with(folder.path(), options(false))?;
        store.put(1, b"one")?;
        store.delete(2)?;
        drop(store);
        let left = log_len(folder.path());
        assert!(left > empty);

        let store = Store::<u64>::open_with(folder.path(), options(sync_writes))?;
        assert_eq!(store.counts().log_records_applied, 2);
        assert_eq!(store.counts().log_forced_to_disk, 0);
        let list = folder.path().join("store-list");
        if sync_writes {
            assert_eq!(log_len(folder.path()), empty);
            assert!(list.is_file());
            assert_eq!(store.counts().bucket_files, 1);
        } else {
            assert_eq!(log_len(folder.path()), left);
            assert!(!list.exists());
            assert_eq!(store.counts().bucket_files, 0);
        }
        assert_eq!(store.get(&1)?, Some(b"one".to_vec()));
        store.put(3, b"three")?;
        drop(store);

        // Nothing is applied twice and nothing is lost after the next open.
        let store = Store::open_with(folder.path(), options(sync_writes))?;
        let applied = if sync_writes { 1 } else { 3 };
        assert_eq!(store.counts().log_records_applied, applied);
        let keys: Vec<u64> = store.scan(everything())?.into_iter().map(|e| e.0).collect();
        assert_eq!(keys, [1, 3], "sync_writes: {sync_writes}");
        store.close()?;
    }
    Ok(())
}

#[test]
fn a_new_store_in_folders_that_are_missing_opens_under_both_settings() -> Result<(), Error> {
    for sync_writes in [false, true] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("a").join("b");
        let store = Store::<u64>::open_with(&path, options(sync_writes))?;
        store.put(1, b"one")?;
        drop(store);
        let store = Store::<u64>::open_with(&path, options(sync_writes))?;
        assert_eq!(store.get(&1)?, Some(b"one".to_vec()));
        store.close()?;
    }
    Ok(())
}
