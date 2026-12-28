//! The adapter for a plain map in memory.

use std::collections::BTreeMap;
use std::path::Path;

use crate::store::{not_open, KvStore};

const NAME: &str = "memory";

/// A `BTreeMap` behind [`KvStore`]: what every other store is measured
/// against. It ignores the folder and writes nothing; a close keeps the
/// map, so the store that is opened again holds what was put.
#[derive(Debug, Default)]
pub struct MemoryStore {
    entries: BTreeMap<u64, Vec<u8>>,
    open: bool,
}

impl MemoryStore {
    /// A closed store with no entry.
    pub fn new() -> MemoryStore {
        MemoryStore::default()
    }

    fn opened(&mut self) -> Result<&mut BTreeMap<u64, Vec<u8>>, String> {
        if !self.open {
            return Err(not_open(NAME));
        }
        Ok(&mut self.entries)
    }
}

impl KvStore for MemoryStore {
    fn name(&self) -> &'static str {
        NAME
    }

    fn settings(&self) -> String {
        "a BTreeMap of the standard library, in memory; nothing is written to disk".to_string()
    }

    fn open(&mut self, _folder: &Path) -> Result<(), String> {
        if self.open {
            return Err(format!("the store {NAME} is open already"));
        }
        self.open = true;
        Ok(())
    }

    fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String> {
        self.opened()?.insert(key, value.to_vec());
        Ok(())
    }

    fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String> {
        Ok(self.opened()?.get(&key).cloned())
    }

    fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String> {
        let entries = self.opened()?;
        if low > high {
            return Ok(Vec::new());
        }
        Ok(entries
            .range(low..=high)
            .map(|(&key, value)| (key, value.clone()))
            .collect())
    }

    fn close(&mut self) -> Result<(), String> {
        self.opened()?;
        self.open = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// An open store. The folder is not there, and is never made.
    fn open_store() -> MemoryStore {
        let mut store = MemoryStore::new();
        store.open(Path::new("no-such-folder")).expect("open");
        store
    }

    #[test]
    fn the_name_and_the_settings() {
        let store = MemoryStore::new();
        assert_eq!(store.name(), "memory");
        assert!(store.settings().contains("BTreeMap"));
        assert_eq!(store.settings().lines().count(), 1);
    }

    #[test]
    fn put_get_and_a_key_that_is_not_there() {
        let mut store = open_store();
        store.put(7, b"seven").expect("put");
        store.put(u64::MAX, b"").expect("put");
        assert_eq!(store.get(7), Ok(Some(b"seven".to_vec())));
        assert_eq!(store.get(u64::MAX), Ok(Some(Vec::new())));
        assert_eq!(store.get(8), Ok(None));
    }

    #[test]
    fn a_put_of_a_key_that_is_there_replaces_its_value() {
        let mut store = open_store();
        store.put(7, b"old").expect("put");
        store.put(7, b"new").expect("put");
        assert_eq!(store.get(7), Ok(Some(b"new".to_vec())));
        assert_eq!(store.scan(0, u64::MAX), Ok(vec![(7, b"new".to_vec())]));
    }

    #[test]
    fn a_scan_has_both_ends_and_is_in_key_order() {
        let mut store = open_store();
        for key in [50, 10, 40, 20, 30, 60, 5] {
            store.put(key, &[key as u8]).expect("put");
        }
        assert_eq!(
            store.scan(10, 40),
            Ok(vec![
                (10, vec![10]),
                (20, vec![20]),
                (30, vec![30]),
                (40, vec![40])
            ])
        );
        assert_eq!(store.scan(11, 19), Ok(Vec::new()));
        assert_eq!(store.scan(0, u64::MAX).expect("scan").len(), 7);
        // A range with its low end above its high end holds nothing.
        assert_eq!(store.scan(40, 10), Ok(Vec::new()));
    }

    #[test]
    fn a_closed_store_is_opened_again_with_its_data() {
        let mut store = open_store();
        store.put(1, b"one").expect("put");
        store.close().expect("close");
        store.open(Path::new("another-folder")).expect("open again");
        assert_eq!(store.get(1), Ok(Some(b"one".to_vec())));
    }

    #[test]
    fn the_folder_is_ignored_and_nothing_is_written() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = MemoryStore::new();
        store.open(folder.path()).expect("open");
        store.put(1, b"one").expect("put");
        store.close().expect("close");
        assert_eq!(fs::read_dir(folder.path()).expect("read").count(), 0);
        assert!(!Path::new("no-such-folder").exists());
    }

    #[test]
    fn a_store_that_is_not_open_is_an_error_and_so_is_a_second_open() {
        let mut store = MemoryStore::new();
        let not_open = Err("the store memory is not open".to_string());
        assert_eq!(store.put(1, b"one"), not_open);
        assert_eq!(store.get(1).map(|_| ()), not_open);
        assert_eq!(store.scan(1, 2).map(|_| ()), not_open);
        assert_eq!(store.close(), not_open);
        store.open(Path::new("no-such-folder")).expect("open");
        let again = store.open(Path::new("no-such-folder"));
        assert!(again.expect_err("open already").contains("open already"));
    }
}
