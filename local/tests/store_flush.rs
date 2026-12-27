//! The store writes full buckets into its folder and reads them back.

use pli_local::{Error, Options, Store};

fn files_in(folder: &std::path::Path) -> usize {
    std::fs::read_dir(folder).expect("read the folder").count()
}

#[test]
fn the_default_bucket_capacity_is_1000() {
    assert_eq!(Options::default().bucket_capacity, 1000);
}

#[test]
fn full_buckets_become_files_and_every_key_is_still_found() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options { bucket_capacity: 4 };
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

#[test]
fn open_refuses_a_folder_that_already_holds_bucket_files() -> Result<(), Error> {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let mut store = Store::open_with(folder.path(), Options { bucket_capacity: 1 })?;
    store.put(1, b"one")?;
    store.close()?;

    let error = match Store::open(folder.path()) {
        Ok(_) => panic!("reopening is not supported yet"),
        Err(error) => error,
    };
    assert!(matches!(error, Error::ReopenNotSupported));
    assert!(error.to_string().contains("not supported yet"));
    Ok(())
}
