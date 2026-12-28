//! The one interface every store is used through.

use std::path::Path;

use crate::args::Config;
use crate::faulty::FaultyStore;
use crate::memory::MemoryStore;
use crate::pli::PliStore;
use crate::redb::RedbStore;

/// A key-value store, as the comparison program uses it. The program uses a
/// store through this trait and in no other way.
///
/// A store is made closed. [`open`](KvStore::open) opens it on a folder,
/// and [`close`](KvStore::close) closes it; what was put is still there
/// when it is opened on the same folder again. Every other function needs
/// an open store. An error is a message of one line.
pub trait KvStore {
    /// The name of the store on the command line and in the table.
    fn name(&self) -> &'static str;

    /// The settings the store runs with, as text of one line.
    fn settings(&self) -> String;

    /// Opens the store on `folder`. A store that keeps nothing on disk
    /// ignores the folder.
    fn open(&mut self, folder: &Path) -> Result<(), String>;

    /// Puts `value` under `key`. A put of a key that is there replaces its
    /// value.
    fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String>;

    /// The value of `key`, or `None` when the key is not there.
    fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String>;

    /// The entries with a key from `low` to `high`, both included, in
    /// ascending order of key. Nothing when `low` is above `high`.
    fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String>;

    /// Closes the store. A store that keeps its data on disk has written it
    /// when this returns.
    fn close(&mut self) -> Result<(), String>;
}

/// The names of the stores there are, in the order the program lists them.
/// The last is there for testing the check, and is never a default.
pub(crate) const STORE_NAMES: [&str; 4] = ["pli", "memory", "redb", "faulty"];

/// The store of this name, closed, with the settings of `config`. `None`
/// for a name that is not in [`STORE_NAMES`].
pub(crate) fn store_by_name(name: &str, config: &Config) -> Option<Box<dyn KvStore>> {
    match name {
        "pli" => Some(Box::new(PliStore::new(
            config.bucket_capacity,
            config.open_buckets,
        ))),
        "memory" => Some(Box::new(MemoryStore::new())),
        "redb" => Some(Box::new(RedbStore::new())),
        "faulty" => Some(Box::new(FaultyStore::new())),
        _ => None,
    }
}

/// The error of a function that needs an open store.
pub(crate) fn not_open(name: &str) -> String {
    format!("the store {name} is not open")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_name_gives_the_store_of_that_name() {
        for name in STORE_NAMES {
            let store = store_by_name(name, &Config::default()).expect("a store");
            assert_eq!(store.name(), name);
        }
        assert!(store_by_name("leveldb", &Config::default()).is_none());
    }

    #[test]
    fn this_store_gets_its_settings_from_the_configuration() {
        let config = Config {
            bucket_capacity: 77,
            open_buckets: 5,
            ..Config::default()
        };
        let settings = store_by_name("pli", &config).expect("a store").settings();
        assert!(settings.contains("bucket capacity 77"), "{settings}");
        assert!(settings.contains("open buckets 5"), "{settings}");
    }
}
