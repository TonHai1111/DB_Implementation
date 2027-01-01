//! One program per store folder, through the public API only: an open store
//! holds a lock on its folder, and a second open of the folder fails at once
//! with `Error::InUse`, from the same program and from another one.
//!
//! The other program is this test program, started again: see
//! `another_program_holds_a_store_open`.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use pli_local::{Error, Options, Store};

/// The name of the lock file in the store's folder.
const LOCK: &str = "lock";

/// Set, to the folder of the store, in the program that
/// `another_program_holds_a_store_open` starts.
const HOLD_FOLDER: &str = "PLI_STORE_LOCK_TEST_FOLDER";

/// Set with `HOLD_FOLDER`: the file the other program creates when it has
/// opened the store.
const HOLD_READY: &str = "PLI_STORE_LOCK_TEST_READY";

/// The longest the tests wait for the other program.
const PATIENCE: Duration = Duration::from_secs(60);

/// The name and the bytes of every file in the folder, beside the file
/// `lock`: it holds no data, and on Windows it cannot be read while a store
/// holds the lock on it.
fn contents(folder: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry"))
        .filter(|entry| entry.file_name() != LOCK)
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).expect("read the file"))
        })
        .collect()
}

/// The size of the lock file, which must be there.
fn lock_len(folder: &Path) -> u64 {
    fs::metadata(folder.join(LOCK))
        .expect("the lock file is there")
        .len()
}

/// Checks that the folder cannot be opened now, with the error that says
/// the store is in use, and that trying changed nothing in the folder.
fn assert_in_use(folder: &Path) {
    let before = contents(folder);
    for result in [
        Store::<u64>::open(folder),
        Store::open_with(folder, Options::default()),
    ] {
        let error = result.expect_err("the folder is open");
        assert!(matches!(error, Error::InUse), "{error:?}");
        assert!(error.to_string().contains("the store is in use"));
    }
    assert_eq!(contents(folder), before);
    assert_eq!(lock_len(folder), 0);
}

#[test]
fn a_second_open_fails_until_the_first_store_is_closed() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let first = Store::<u64>::open(folder.path())?;
    first.put(1, b"one")?;
    assert_in_use(folder.path());

    // The store that holds the lock is not disturbed.
    first.put(2, b"two")?;
    assert_eq!(first.get(&1)?, Some(b"one".to_vec()));
    first.close()?;

    let second = Store::<u64>::open(folder.path())?;
    assert_eq!(second.get(&2)?, Some(b"two".to_vec()));
    assert_in_use(folder.path());
    second.close()
}

#[test]
fn a_second_open_fails_until_the_first_store_is_dropped() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let first = Store::<u64>::open(folder.path())?;
    first.put(1, b"one")?;
    assert_in_use(folder.path());
    drop(first);

    let second = Store::<u64>::open(folder.path())?;
    assert_eq!(second.get(&1)?, Some(b"one".to_vec()));
    Ok(())
}

#[test]
fn a_refused_open_does_not_wait() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let _first = Store::<u64>::open(folder.path())?;
    let start = Instant::now();
    for _ in 0..100 {
        assert!(matches!(
            Store::<u64>::open(folder.path()),
            Err(Error::InUse)
        ));
    }
    // A hundred refusals take far less than this when none of them waits.
    assert!(start.elapsed() < Duration::from_secs(10));
    Ok(())
}

#[test]
fn the_lock_is_taken_before_anything_in_the_folder_is_read_or_removed() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_capacity: 2,
        ..Options::default()
    };
    let first = Store::open_with(folder.path(), options)?;
    // A bucket file the list does not name, and a log with records.
    for key in [1u64, 2, 3] {
        first.put(key, b"value")?;
    }
    // What an open that did not look at the lock first would stumble over
    // or remove: a list that is not a list, and leftover temporary files.
    fs::write(folder.path().join("store-list"), b"not a list").expect("write a list");
    for name in ["store-list.tmp", "bucket-000002.tmp"] {
        fs::write(folder.path().join(name), b"half-written").expect("a leftover");
    }
    let names: Vec<String> = contents(folder.path()).into_keys().collect();
    assert_eq!(
        names,
        [
            "bucket-000001",
            "bucket-000002.tmp",
            "store-list",
            "store-list.tmp",
            "store-log"
        ]
    );

    // In use, and not the error of the list: nothing was read. Nothing was
    // removed or written.
    assert_in_use(folder.path());
    drop(first);

    // Now the folder is read, and the list is refused. That failed open has
    // changed nothing either, and holds no lock afterwards.
    let before = contents(folder.path());
    for _ in 0..2 {
        let error = Store::<u64>::open(folder.path()).expect_err("the list is not a list");
        assert!(matches!(error, Error::StoreList(_)), "{error:?}");
    }
    assert_eq!(contents(folder.path()), before);
    assert_eq!(lock_len(folder.path()), 0);

    fs::remove_file(folder.path().join("store-list")).expect("remove the list");
    let store = Store::<u64>::open_with(folder.path(), options)?;
    assert_eq!(store.counts().log_records_applied, 3);
    store.close()
}

#[test]
fn the_lock_file_holds_no_data_and_is_never_removed() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");

    let store = Store::<u64>::open(&path)?;
    assert_eq!(lock_len(&path), 0);
    store.put(1, b"one")?;
    store.close()?;
    assert_eq!(lock_len(&path), 0);

    let store = Store::<u64>::open(&path)?;
    store.put(2, b"two")?;
    drop(store);
    assert_eq!(lock_len(&path), 0);

    // A lock file that is there already, with or without a lock on it in
    // the past, does not stop an open.
    let store = Store::<u64>::open(&path)?;
    assert_eq!(store.get(&1)?, Some(b"one".to_vec()));
    assert_eq!(store.get(&2)?, Some(b"two".to_vec()));
    assert_eq!(lock_len(&path), 0);
    Ok(())
}

#[test]
fn two_folders_are_two_locks() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let one = Store::<u64>::open(folder.path().join("one"))?;
    let two = Store::<u64>::open(folder.path().join("two"))?;
    one.put(1, b"in one")?;
    two.put(1, b"in two")?;
    assert_eq!(one.get(&1)?, Some(b"in one".to_vec()));
    assert_eq!(two.get(&1)?, Some(b"in two".to_vec()));
    one.close()?;
    assert_in_use(&folder.path().join("two"));
    two.close()
}

/// Not a test of its own: the body of the other program in
/// `another_program_holds_a_store_open`, which starts this test program
/// again with only this test and with `HOLD_FOLDER` set. Then it opens the
/// store, puts a key, says that it is ready and never closes the store: it
/// waits to be killed. Without `HOLD_FOLDER` it does nothing.
#[test]
fn the_other_program() {
    let (Some(folder), Some(ready)) = (std::env::var_os(HOLD_FOLDER), std::env::var_os(HOLD_READY))
    else {
        return;
    };
    let store = Store::<u64>::open(folder).expect("open the store in the other program");
    store.put(7, b"from the other program").expect("put");
    fs::write(ready, b"ready").expect("say that the store is open");
    // Longer than the test waits, and not for ever: a test that failed must
    // not leave this program behind.
    sleep(PATIENCE * 2);
    drop(store);
}

#[test]
fn another_program_holds_a_store_open() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let ready = folder.path().join("ready");

    let this_program = std::env::current_exe().expect("the path of this test program");
    let mut other = Command::new(this_program)
        .args(["--exact", "the_other_program", "--nocapture"])
        .env(HOLD_FOLDER, &path)
        .env(HOLD_READY, &ready)
        .stdout(Stdio::null())
        .spawn()
        .expect("start the other program");

    let start = Instant::now();
    while !ready.exists() {
        let ended = other.try_wait().expect("ask for the other program");
        assert_eq!(ended, None, "the other program ended early");
        assert!(start.elapsed() < PATIENCE, "the other program is not ready");
        sleep(Duration::from_millis(10));
    }

    // The other program holds the store open: this one is refused.
    let refused = Store::<u64>::open(&path).map(drop);
    let before = contents(&path);

    // The other program ends without a close and without a drop, as in a
    // crash: it is killed. The operating system releases its lock.
    other.kill().expect("kill the other program");
    other.wait().expect("wait for the other program");

    let error = refused.expect_err("the folder is open in the other program");
    assert!(matches!(error, Error::InUse), "{error:?}");
    assert_eq!(contents(&path), before);

    // The lock is released when the operating system has closed the files
    // of the program that ended, which can be a moment after its end.
    let start = Instant::now();
    let store = loop {
        match Store::<u64>::open(&path) {
            Ok(store) => break store,
            Err(Error::InUse) if start.elapsed() < PATIENCE => sleep(Duration::from_millis(10)),
            Err(error) => panic!("open after the other program ended: {error}"),
        }
    };
    assert_eq!(
        store.get(&7).expect("get"),
        Some(b"from the other program".to_vec())
    );
    assert_eq!(store.counts().log_records_applied, 1);
    store.close().expect("close");
}
