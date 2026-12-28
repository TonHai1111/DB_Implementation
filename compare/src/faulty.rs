//! A store that answers wrongly on purpose, for testing the check.

use std::path::Path;

use crate::memory::MemoryStore;
use crate::store::KvStore;

const NAME: &str = "faulty";

/// The plain map, but with a wrong value for one key: the first key that
/// was put. A lookup and a scan return the value of that key with its first
/// byte changed. It is there to show that the check catches a store that
/// answers wrongly, and it is never in the default list of stores.
#[derive(Debug, Default)]
pub struct FaultyStore {
    map: MemoryStore,
    /// The key with the wrong value: the first that was put.
    wrong_key: Option<u64>,
}

impl FaultyStore {
    /// A closed store with no entry.
    pub fn new() -> FaultyStore {
        FaultyStore::default()
    }
}

/// Makes `value` another value.
fn spoil(value: &mut Vec<u8>) {
    match value.first_mut() {
        Some(byte) => *byte = !*byte,
        None => value.push(0xFF),
    }
}

impl KvStore for FaultyStore {
    fn name(&self) -> &'static str {
        NAME
    }

    fn settings(&self) -> String {
        "the plain map of memory, with a wrong value for the first key that is put; \
         for testing the check"
            .to_string()
    }

    fn open(&mut self, folder: &Path) -> Result<(), String> {
        self.map.open(folder).map_err(renamed)
    }

    fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String> {
        self.map.put(key, value).map_err(renamed)?;
        self.wrong_key.get_or_insert(key);
        Ok(())
    }

    fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String> {
        let mut answer = self.map.get(key).map_err(renamed)?;
        if self.wrong_key == Some(key) {
            if let Some(value) = &mut answer {
                spoil(value);
            }
        }
        Ok(answer)
    }

    fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String> {
        let mut entries = self.map.scan(low, high).map_err(renamed)?;
        for (key, value) in &mut entries {
            if self.wrong_key == Some(*key) {
                spoil(value);
            }
        }
        Ok(entries)
    }

    fn close(&mut self) -> Result<(), String> {
        self.map.close().map_err(renamed)
    }
}

/// An error of the map inside, with the name of this store in it.
fn renamed(error: String) -> String {
    error.replace("the store memory", "the store faulty")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_store() -> FaultyStore {
        let mut store = FaultyStore::new();
        store.open(Path::new("no-such-folder")).expect("open");
        store
    }

    #[test]
    fn the_name_and_the_settings() {
        let store = FaultyStore::new();
        assert_eq!(store.name(), "faulty");
        assert!(store.settings().contains("wrong value"));
        assert!(store.settings().contains("for testing the check"));
        assert_eq!(store.settings().lines().count(), 1);
    }

    #[test]
    fn the_first_key_that_was_put_has_a_wrong_value_and_no_other_key() {
        let mut store = open_store();
        store.put(7, b"seven").expect("put");
        store.put(3, b"three").expect("put");
        store.put(9, b"").expect("put");
        let wrong = store.get(7).expect("get").expect("the key is there");
        assert_ne!(wrong, b"seven");
        assert_eq!(wrong.len(), 5);
        assert_eq!(store.get(3), Ok(Some(b"three".to_vec())));
        assert_eq!(store.get(9), Ok(Some(Vec::new())));
        assert_eq!(store.get(8), Ok(None));
        // A scan gives the same wrong value, in key order.
        assert_eq!(
            store.scan(0, u64::MAX),
            Ok(vec![(3, b"three".to_vec()), (7, wrong), (9, Vec::new())])
        );
    }

    #[test]
    fn the_value_stays_wrong_when_the_key_is_put_again_and_after_a_reopen() {
        let mut store = open_store();
        store.put(7, b"").expect("put");
        // A value with no byte is made wrong too.
        assert_eq!(store.get(7), Ok(Some(vec![0xFF])));
        store.put(7, b"new").expect("put");
        store.close().expect("close");
        store.open(Path::new("no-such-folder")).expect("open again");
        let wrong = store.get(7).expect("get").expect("the key is there");
        assert_ne!(wrong, b"new");
    }

    #[test]
    fn a_store_that_is_not_open_is_an_error_that_names_this_store() {
        let mut store = FaultyStore::new();
        let not_open = Err("the store faulty is not open".to_string());
        assert_eq!(store.put(1, b"one"), not_open);
        assert_eq!(store.get(1).map(|_| ()), not_open);
        assert_eq!(store.scan(1, 2).map(|_| ()), not_open);
        assert_eq!(store.close(), not_open);
    }
}
