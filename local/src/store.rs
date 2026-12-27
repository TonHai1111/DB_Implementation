//! The store a program opens on a folder.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use crate::Error;

/// A key-value store opened on a folder. Keys are `u64`, values are bytes.
///
/// For now the data is kept in memory only. Nothing about the data is written
/// into the folder, so a store that is closed and opened again is empty.
#[derive(Debug)]
pub struct Store {
    entries: HashMap<u64, Vec<u8>>,
}

impl Store {
    /// Opens the store on `folder`, and creates the folder if it is missing.
    pub fn open(folder: impl AsRef<Path>) -> Result<Store, Error> {
        fs::create_dir_all(folder)?;
        Ok(Store {
            entries: HashMap::new(),
        })
    }

    /// Stores `value` under `key`. An earlier value of the same key is
    /// replaced.
    pub fn put(&mut self, key: u64, value: &[u8]) -> Result<(), Error> {
        self.entries.insert(key, value.to_vec());
        Ok(())
    }

    /// Returns the value stored under `key`, or `None` when the key was
    /// never put.
    pub fn get(&self, key: u64) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.entries.get(&key).cloned())
    }

    /// Closes the store. The data in memory is dropped.
    pub fn close(self) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(folder: &tempfile::TempDir) -> Store {
        Store::open(folder.path()).expect("open the store")
    }

    fn folder() -> tempfile::TempDir {
        tempfile::tempdir().expect("a temporary folder")
    }

    #[test]
    fn get_returns_the_value_that_was_put() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"five").expect("put");
        store.put(6, b"six").expect("put");
        assert_eq!(store.get(5).expect("get"), Some(b"five".to_vec()));
        assert_eq!(store.get(6).expect("get"), Some(b"six".to_vec()));
    }

    #[test]
    fn get_returns_none_for_a_key_that_was_never_put() {
        let folder = folder();
        let mut store = open(&folder);
        assert_eq!(store.get(5).expect("get"), None);
        store.put(5, b"five").expect("put");
        assert_eq!(store.get(4).expect("get"), None);
    }

    #[test]
    fn put_replaces_an_earlier_value_of_the_same_key() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"old").expect("put");
        store.put(5, b"new and longer").expect("put");
        assert_eq!(store.get(5).expect("get"), Some(b"new and longer".to_vec()));
    }

    #[test]
    fn an_empty_value_is_a_value() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"").expect("put");
        assert_eq!(store.get(5).expect("get"), Some(Vec::new()));
    }

    #[test]
    fn the_lowest_and_the_highest_key_are_stored() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(0, b"lowest").expect("put");
        store.put(u64::MAX, b"highest").expect("put");
        assert_eq!(store.get(0).expect("get"), Some(b"lowest".to_vec()));
        assert_eq!(store.get(u64::MAX).expect("get"), Some(b"highest".to_vec()));
    }

    #[test]
    fn open_creates_a_missing_folder() {
        let parent = folder();
        let missing = parent.path().join("a").join("b");
        let store = Store::open(&missing).expect("open the store");
        assert!(missing.is_dir());
        store.close().expect("close");
    }

    #[test]
    fn open_fails_when_the_path_is_a_file() {
        let parent = folder();
        let file = parent.path().join("file");
        std::fs::write(&file, b"x").expect("write a file");
        assert!(matches!(Store::open(&file), Err(Error::Io(_))));
    }

    #[test]
    fn nothing_is_written_into_the_folder() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"five").expect("put");
        store.close().expect("close");
        let entries = std::fs::read_dir(folder.path()).expect("read the folder");
        assert_eq!(entries.count(), 0);
    }

    #[test]
    fn a_store_closed_and_opened_again_is_empty() {
        let folder = folder();
        let mut store = open(&folder);
        store.put(5, b"five").expect("put");
        store.close().expect("close");
        let store = open(&folder);
        assert_eq!(store.get(5).expect("get"), None);
    }
}
