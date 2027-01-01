//! A store folder with temporary files left by a write that did not finish
//! opens: the leftovers are removed, and every other file is untouched.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_local::{Error, Interval, Options, Store};

/// The temporary name of the list of the store's state.
const LIST_LEFTOVER: &str = "store-list.tmp";

fn options() -> Options {
    Options {
        bucket_capacity: 2,
        max_open_buckets: 1,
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

/// A closed store with a capacity of 2 that holds the keys 1, 2 and 3: the
/// files `bucket-000001`, `bucket-000002`, `store-list` and the empty log,
/// `store-log`.
fn closed_store(folder: &Path) -> Result<(), Error> {
    let store = Store::<u64>::open_with(folder, options())?;
    store.put(1, b"one")?;
    store.put(2, b"two")?;
    store.put(3, b"three")?;
    store.close()
}

#[test]
fn open_removes_the_leftovers_and_leaves_every_other_file_untouched() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path())?;
    // Files that are not the store's, two of them with names close to its
    // temporary names.
    for name in ["notes.txt", "notes.tmp", "bucket-000003.tmp.bak"] {
        fs::write(folder.path().join(name), name).expect("write a file");
    }
    let before = contents(folder.path());
    assert_eq!(before.len(), 7);

    // The leftovers: of a bucket file that is there, of the bucket file the
    // store writes next, and of the list.
    for name in ["bucket-000002.tmp", "bucket-000003.tmp", LIST_LEFTOVER] {
        fs::write(folder.path().join(name), b"half-written").expect("a leftover");
    }

    let store = Store::open_with(folder.path(), options())?;
    assert_eq!(contents(folder.path()), before);
    let expected = [
        (1u64, b"one".to_vec()),
        (2, b"two".to_vec()),
        (3, b"three".to_vec()),
    ];
    assert_eq!(store.scan(everything())?, expected);

    // The store works on: the two puts fill one bucket, `bucket-000003`,
    // whose leftover was removed. No temporary file stays behind.
    store.put(4, b"four")?;
    store.put(5, b"five")?;
    store.close()?;
    let after = contents(folder.path());
    let mut names: Vec<&str> = after.keys().map(String::as_str).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "bucket-000001",
            "bucket-000002",
            "bucket-000003",
            "bucket-000003.tmp.bak",
            "notes.tmp",
            "notes.txt",
            "store-list",
            "store-log",
        ]
    );
    for (name, bytes) in &before {
        if name != "store-list" {
            assert_eq!(&after[name], bytes, "{name} was changed");
        }
    }
    let store = Store::open(folder.path())?;
    assert_eq!(store.scan(everything())?.len(), 5);
    store.close()
}

#[test]
fn a_folder_with_leftovers_and_nothing_else_of_a_store_opens_as_a_new_store() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    for name in ["bucket-000001.tmp", LIST_LEFTOVER] {
        fs::write(folder.path().join(name), b"half-written").expect("a leftover");
    }

    let store = Store::open(folder.path())?;
    // The leftovers are gone. The new store has its log, and nothing else.
    let names: Vec<String> = contents(folder.path()).into_keys().collect();
    assert_eq!(names, ["store-log"]);
    assert_eq!(store.scan(everything())?, []);
    store.put(7, b"seven")?;
    store.close()?;
    assert_eq!(
        Store::<u64>::open(folder.path())?.get(&7)?,
        Some(b"seven".to_vec())
    );
    Ok(())
}
