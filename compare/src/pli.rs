//! The adapter for this project's store, `pli_local::Store`.

use std::path::Path;

use pli_local::{Interval, Options, Store};

use crate::store::{not_open, KvStore};

const NAME: &str = "pli";

/// This project's store behind [`KvStore`]. Its bucket capacity and its
/// number of open buckets are given; every other setting is the default of
/// the store, so it keeps its log and does not force a write to disk.
#[derive(Debug)]
pub struct PliStore {
    options: Options,
    store: Option<Store>,
}

impl PliStore {
    /// A closed store with these two settings.
    pub fn new(bucket_capacity: usize, open_buckets: usize) -> PliStore {
        PliStore {
            options: Options {
                bucket_capacity,
                max_open_buckets: open_buckets,
                ..Options::default()
            },
            store: None,
        }
    }

    fn opened(&self) -> Result<&Store, String> {
        self.store.as_ref().ok_or_else(|| not_open(NAME))
    }
}

fn message(error: pli_local::Error) -> String {
    format!("the store {NAME}: {error}")
}

impl KvStore for PliStore {
    fn name(&self) -> &'static str {
        NAME
    }

    fn settings(&self) -> String {
        let options = &self.options;
        format!(
            "bucket capacity {}, open buckets {}, a save point at {} bytes of log, \
             writes {} to disk",
            options.bucket_capacity,
            options.max_open_buckets,
            options.max_log_bytes,
            if options.sync_writes {
                "forced"
            } else {
                "not forced"
            }
        )
    }

    fn open(&mut self, folder: &Path) -> Result<(), String> {
        if self.store.is_some() {
            return Err(format!("the store {NAME} is open already"));
        }
        self.store = Some(Store::open_with(folder, self.options).map_err(message)?);
        Ok(())
    }

    fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String> {
        self.opened()?.put(key, value).map_err(message)
    }

    fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String> {
        self.opened()?.get(&key).map_err(message)
    }

    fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String> {
        let store = self.opened()?;
        match Interval::new(low, high) {
            Some(range) => store.scan(range).map_err(message),
            None => Ok(Vec::new()),
        }
    }

    fn close(&mut self) -> Result<(), String> {
        let store = self.store.take().ok_or_else(|| not_open(NAME))?;
        store.close().map_err(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn value(text: &str) -> Vec<u8> {
        text.as_bytes().to_vec()
    }

    #[test]
    fn the_name_and_the_settings() {
        let store = PliStore::new(64, 8);
        assert_eq!(store.name(), "pli");
        let settings = store.settings();
        assert!(settings.contains("bucket capacity 64"), "{settings}");
        assert!(settings.contains("open buckets 8"), "{settings}");
        assert!(settings.contains("67108864 bytes of log"), "{settings}");
        assert!(settings.contains("writes not forced to disk"), "{settings}");
        assert_eq!(settings.lines().count(), 1);
    }

    #[test]
    fn put_get_and_a_key_that_is_not_there() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = PliStore::new(4, 2);
        store.open(folder.path()).expect("open");
        store.put(7, b"seven").expect("put");
        store.put(u64::MAX, b"").expect("put");
        assert_eq!(store.get(7), Ok(Some(value("seven"))));
        assert_eq!(store.get(u64::MAX), Ok(Some(Vec::new())));
        assert_eq!(store.get(8), Ok(None));
        store.close().expect("close");
    }

    #[test]
    fn a_put_of_a_key_that_is_there_replaces_its_value() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = PliStore::new(4, 2);
        store.open(folder.path()).expect("open");
        store.put(7, b"old").expect("put");
        // Enough keys for the old value to be in a bucket file.
        for key in 100..120 {
            store.put(key, b"filler").expect("put");
        }
        store.put(7, b"new").expect("put");
        assert_eq!(store.get(7), Ok(Some(value("new"))));
        assert_eq!(store.scan(7, 7), Ok(vec![(7, value("new"))]));
        store.close().expect("close");
    }

    #[test]
    fn a_scan_has_both_ends_and_is_in_key_order() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = PliStore::new(4, 2);
        store.open(folder.path()).expect("open");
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
        store.close().expect("close");
    }

    #[test]
    fn a_closed_store_is_opened_again_with_its_data_in_bucket_files() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = PliStore::new(4, 2);
        store.open(folder.path()).expect("open");
        for key in 0..10 {
            store.put(key, &[key as u8]).expect("put");
        }
        store.close().expect("close");
        let bucket_files = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").file_name())
            .filter(|name| name.to_string_lossy().starts_with("bucket-"))
            .count();
        assert!(bucket_files >= 2, "{bucket_files}");

        store.open(folder.path()).expect("open again");
        for key in 0..10 {
            assert_eq!(store.get(key), Ok(Some(vec![key as u8])));
        }
        assert_eq!(store.scan(0, 100).expect("scan").len(), 10);
        store.close().expect("close");
    }

    #[test]
    fn a_store_that_is_not_open_is_an_error_and_so_is_a_second_open() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = PliStore::new(4, 2);
        let not_open = Err("the store pli is not open".to_string());
        assert_eq!(store.put(1, b"one"), not_open);
        assert_eq!(store.get(1).map(|_| ()), not_open);
        assert_eq!(store.scan(1, 2).map(|_| ()), not_open);
        assert_eq!(store.close(), not_open);
        store.open(folder.path()).expect("open");
        let again = store.open(folder.path()).expect_err("open already");
        assert!(again.contains("open already"), "{again}");
        store.close().expect("close");
    }

    #[test]
    fn an_error_of_the_store_names_the_store_and_the_reason() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = PliStore::new(0, 2);
        let error = store.open(folder.path()).expect_err("no capacity");
        assert!(error.starts_with("the store pli: "), "{error}");
        assert!(error.contains("bucket capacity"), "{error}");
    }
}
