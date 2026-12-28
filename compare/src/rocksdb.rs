//! The adapter for RocksDB, an LSM tree written in C++. It is part of the
//! crate only with the Cargo feature `rocksdb`.

use std::fs;
use std::path::Path;

use rocksdb::{DBCompressionType, Options, WriteOptions, DB};

use crate::store::{not_open, KvStore};

const NAME: &str = "rocksdb";

/// The version of RocksDB this adapter is built with, for the settings
/// text. The crate `librocksdb-sys` carries the source of RocksDB and has
/// its version after the `+` of its own. A test compares both with
/// `Cargo.lock`.
const VERSION: &str = "11.8.1";

/// The version of the crate `rocksdb`, the Rust interface to RocksDB.
const CRATE_VERSION: &str = "0.25.0";

/// RocksDB behind [`KvStore`]: one database in the store's folder.
///
/// The options are the defaults of RocksDB, with two changes only: the
/// database is created when it is missing, and compression is off, because
/// this project's store does not compress. A key is stored as its 8 bytes
/// with the highest byte first, so that RocksDB's order of keys, which is
/// the order of the bytes, is the order of the numbers. A put is written
/// with the log of RocksDB on and is not forced to disk, so it survives the
/// program ending, and not a power cut. That is the promise of pli.
#[derive(Default)]
pub struct RocksdbStore {
    database: Option<DB>,
}

impl RocksdbStore {
    /// A closed store.
    pub fn new() -> RocksdbStore {
        RocksdbStore::default()
    }

    fn opened(&self) -> Result<&DB, String> {
        self.database.as_ref().ok_or_else(|| not_open(NAME))
    }
}

/// The message of an error of RocksDB, as one line.
fn message(error: rocksdb::Error) -> String {
    let error = error.into_string();
    format!("the store {NAME}: {}", error.replace(['\n', '\r'], " "))
}

/// The options of the database: the defaults of RocksDB, with the two
/// changes of this adapter.
fn options() -> Options {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.set_compression_type(DBCompressionType::None);
    options
}

/// The options of a put: the log of RocksDB is on, and the write is not
/// forced to disk. These are the defaults of RocksDB, written out.
fn write_options() -> WriteOptions {
    let mut options = WriteOptions::default();
    options.disable_wal(false);
    options.set_sync(false);
    options
}

/// A key as RocksDB stores it: 8 bytes, the highest byte first.
fn stored_key(key: u64) -> [u8; 8] {
    key.to_be_bytes()
}

/// The key of 8 stored bytes. The adapter stores no other key.
fn key_of(stored: &[u8]) -> Result<u64, String> {
    let bytes: [u8; 8] = stored.try_into().map_err(|_| {
        format!(
            "the store {NAME}: a key of {} bytes, and not of 8",
            stored.len()
        )
    })?;
    Ok(u64::from_be_bytes(bytes))
}

impl KvStore for RocksdbStore {
    fn name(&self) -> &'static str {
        NAME
    }

    fn settings(&self) -> String {
        format!(
            "RocksDB {VERSION} through the crate rocksdb {CRATE_VERSION}, the default options \
             of RocksDB with two changes: the database is created when it is missing, and \
             compression is off, because pli does not compress; a key is stored as its 8 \
             bytes with the highest byte first, so the order of the keys is the order of the \
             numbers; the log of RocksDB is on, and no write is forced to disk; a scan is an \
             iterator from the low key to the high key, both included"
        )
    }

    fn open(&mut self, folder: &Path) -> Result<(), String> {
        if self.database.is_some() {
            return Err(format!("the store {NAME} is open already"));
        }
        fs::create_dir_all(folder).map_err(|error| {
            format!("the store {NAME}: the folder {}: {error}", folder.display())
        })?;
        self.database = Some(DB::open(&options(), folder).map_err(message)?);
        Ok(())
    }

    fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String> {
        self.opened()?
            .put_opt(stored_key(key), value, &write_options())
            .map_err(message)
    }

    fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String> {
        self.opened()?.get(stored_key(key)).map_err(message)
    }

    fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String> {
        let database = self.opened()?;
        let mut entries = Vec::new();
        // The iterator starts at the first key that is not below the low
        // key, and is read until a key is above the high key.
        let mut iterator = database.raw_iterator();
        iterator.seek(stored_key(low));
        while let (Some(stored), Some(value)) = (iterator.key(), iterator.value()) {
            let key = key_of(stored)?;
            if key > high {
                break;
            }
            entries.push((key, value.to_vec()));
            iterator.next();
        }
        // An iterator that ended has either no more keys or an error.
        iterator.status().map_err(message)?;
        Ok(entries)
    }

    fn close(&mut self) -> Result<(), String> {
        // Dropping the database closes it. Every put is in the log of
        // RocksDB already: nothing is forced to disk here either.
        self.database.take().map(drop).ok_or_else(|| not_open(NAME))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_name_and_the_settings() {
        let store = RocksdbStore::new();
        assert_eq!(store.name(), "rocksdb");
        let settings = store.settings();
        assert!(settings.starts_with("RocksDB 11."), "{settings}");
        for choice in [
            "the default options of RocksDB with two changes",
            "the database is created when it is missing",
            "compression is off, because pli does not compress",
            "a key is stored as its 8 bytes with the highest byte first",
            "the log of RocksDB is on, and no write is forced to disk",
            "a scan is an iterator from the low key to the high key, both included",
        ] {
            assert!(settings.contains(choice), "{choice}: {settings}");
        }
        assert_eq!(settings.lines().count(), 1);
    }

    #[test]
    fn the_versions_in_the_settings_are_those_the_program_is_built_with() {
        // Cargo.lock names the version of every crate that is built.
        let lock = include_str!("../../Cargo.lock");
        let version_of = |name: &str| {
            let mut lines = lock
                .lines()
                .skip_while(|line| *line != format!("name = \"{name}\""));
            lines.next().expect("the crate in Cargo.lock");
            lines.next().expect("the line of the version").to_string()
        };
        assert_eq!(
            version_of("rocksdb"),
            format!("version = \"{CRATE_VERSION}\"")
        );
        // The crate with the source of RocksDB has the version of RocksDB
        // after the + of its own.
        let of_source = version_of("librocksdb-sys");
        assert!(of_source.ends_with(&format!("+{VERSION}\"")), "{of_source}");
        assert!(RocksdbStore::new().settings().starts_with(&format!(
            "RocksDB {VERSION} through the crate rocksdb {CRATE_VERSION}, "
        )));
    }

    #[test]
    fn the_options_are_the_defaults_with_the_two_changes() {
        // RocksDB writes the options it runs with to a file in its folder.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = RocksdbStore::new();
        store.open(folder.path()).expect("open");
        store.put(1, b"one").expect("put");
        store.close().expect("close");
        let file = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").path())
            .find(|path| {
                let name = path.file_name().expect("a name").to_string_lossy();
                name.starts_with("OPTIONS-")
            })
            .expect("the file of the options");
        let written = fs::read_to_string(file).expect("the options");
        let has = |line: &str| written.lines().any(|written| written.trim() == line);
        assert!(has("create_if_missing=true"), "{written}");
        assert!(has("compression=kNoCompression"), "{written}");
        // The log and the forcing to disk are not in this file: they are
        // chosen for each write, and the next two tests cover them.
    }

    /// The files in the folder whose name ends with the given text.
    fn files_ending_with(folder: &Path, end: &str) -> Vec<std::path::PathBuf> {
        fs::read_dir(folder)
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").path())
            .filter(|path| path.to_string_lossy().ends_with(end))
            .collect()
    }

    #[test]
    fn a_put_is_in_the_log_of_rocksdb_before_the_close() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = RocksdbStore::new();
        store.open(folder.path()).expect("open");
        let value = b"a value to find in the log of RocksDB";
        store.put(0x0102_0304_0506_0708, value).expect("put");

        // The store is still open. RocksDB has written no table file yet,
        // so the folder holds the put only if it is in the log.
        assert_eq!(files_ending_with(folder.path(), ".sst").len(), 0);
        let logs = files_ending_with(folder.path(), ".log");
        assert_eq!(logs.len(), 1, "{logs:?}");
        let log = fs::read(&logs[0]).expect("read the log");
        let holds = |bytes: &[u8]| log.windows(bytes.len()).any(|window| window == bytes);
        assert!(holds(value), "the log of {} bytes", log.len());
        assert!(
            holds(&[1, 2, 3, 4, 5, 6, 7, 8]),
            "the key is not in the log"
        );
        store.close().expect("close");
    }

    #[test]
    fn a_write_is_logged_and_is_not_forced_to_disk() {
        use rocksdb::statistics::Ticker;

        // A database with the options of the adapter, which also counts
        // what RocksDB does: the writes that went to the log, and the
        // times the log was forced to disk.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut counting = options();
        counting.enable_statistics();
        let database = DB::open(&counting, folder.path()).expect("open");
        let logged = || counting.get_ticker_count(Ticker::WriteWithWal);
        let forced = || counting.get_ticker_count(Ticker::WalFileSynced);

        for key in 0..10u64 {
            database
                .put_opt(stored_key(key), b"value", &write_options())
                .expect("put");
        }
        assert_eq!(logged(), 10);
        assert_eq!(forced(), 0);

        // The counts do tell the choices apart: a write that is forced to
        // disk is counted, and a write with the log off is not logged.
        let mut forcing = WriteOptions::default();
        forcing.set_sync(true);
        database
            .put_opt(stored_key(10), b"value", &forcing)
            .expect("put");
        assert_eq!(logged(), 11);
        assert_eq!(forced(), 1);
        let mut without_log = WriteOptions::default();
        without_log.disable_wal(true);
        database
            .put_opt(stored_key(11), b"value", &without_log)
            .expect("put");
        assert_eq!(logged(), 11);
        assert_eq!(forced(), 1);
    }

    #[test]
    fn a_key_is_stored_with_its_highest_byte_first() {
        assert_eq!(stored_key(1), [0, 0, 0, 0, 0, 0, 0, 1]);
        assert_eq!(stored_key(0x0102_0304_0506_0708), [1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(key_of(&stored_key(u64::MAX)), Ok(u64::MAX));
        // The order of the stored bytes is the order of the numbers, also
        // where the lowest byte alone would say otherwise.
        assert!(stored_key(255) < stored_key(256));
        assert!(stored_key(u64::MAX - 1) < stored_key(u64::MAX));
        let error = key_of(b"short").expect_err("not a key of this adapter");
        assert_eq!(error, "the store rocksdb: a key of 5 bytes, and not of 8");

        // What is in the database is those 8 bytes.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = RocksdbStore::new();
        store.open(folder.path()).expect("open");
        store.put(258, b"value").expect("put");
        let database = store.opened().expect("open");
        let stored = database.get([0, 0, 0, 0, 0, 0, 1, 2]).expect("get");
        assert_eq!(stored, Some(b"value".to_vec()));
        store.close().expect("close");
    }

    #[test]
    fn a_scan_is_in_the_order_of_the_numbers_with_both_ends_included() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = RocksdbStore::new();
        store.open(folder.path()).expect("open");
        // Keys whose bytes with the lowest byte first are in another order.
        for key in [256u64, 1, 65_536, 255, 2, u64::MAX, 0] {
            store.put(key, &key.to_le_bytes()).expect("put");
        }
        let keys = |entries: Vec<(u64, Vec<u8>)>| -> Vec<u64> {
            entries.into_iter().map(|(key, _)| key).collect()
        };
        assert_eq!(
            keys(store.scan(0, u64::MAX).expect("scan")),
            [0, 1, 2, 255, 256, 65_536, u64::MAX]
        );
        assert_eq!(keys(store.scan(1, 256).expect("scan")), [1, 2, 255, 256]);
        assert_eq!(keys(store.scan(3, 254).expect("scan")), [0u64; 0]);
        assert_eq!(keys(store.scan(256, 1).expect("scan")), [0u64; 0]);
        store.close().expect("close");
    }

    #[test]
    fn a_folder_that_is_not_there_is_made() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let of_store = folder.path().join("deep").join("store");
        let mut store = RocksdbStore::new();
        store.open(&of_store).expect("open");
        store.put(1, b"one").expect("put");
        store.close().expect("close");
        assert!(of_store.join("CURRENT").is_file());
    }

    #[test]
    fn another_store_on_the_folder_finds_what_was_put_before_the_close() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = RocksdbStore::new();
        store.open(folder.path()).expect("open");
        store.put(7, b"seven").expect("put");
        store.put(7, b"seven again").expect("put");
        store.put(u64::MAX, b"").expect("put");
        store.close().expect("close");

        // Not the store that was closed: only the folder holds the entries.
        let mut other = RocksdbStore::new();
        other.open(folder.path()).expect("open");
        assert_eq!(
            other.scan(0, u64::MAX),
            Ok(vec![(7, b"seven again".to_vec()), (u64::MAX, Vec::new())])
        );
        other.close().expect("close");
    }

    #[test]
    fn a_store_that_is_not_open_is_an_error_and_so_is_a_second_open() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = RocksdbStore::new();
        let not_open = Err("the store rocksdb is not open".to_string());
        assert_eq!(store.put(1, b"one"), not_open);
        assert_eq!(store.get(1).map(|_| ()), not_open);
        assert_eq!(store.scan(1, 2).map(|_| ()), not_open);
        assert_eq!(store.close(), not_open);
        // Nothing was made by the calls that failed.
        assert_eq!(fs::read_dir(folder.path()).expect("read").count(), 0);
        store.open(folder.path()).expect("open");
        let again = store.open(folder.path()).expect_err("open already");
        assert!(again.contains("open already"), "{again}");
        store.close().expect("close");
    }

    #[test]
    fn an_error_of_rocksdb_names_the_store_and_is_one_line() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // A file that is not of RocksDB, under the name of the file that
        // says which list of files is the current one.
        fs::write(folder.path().join("CURRENT"), b"this is not of RocksDB\n").expect("write");
        let mut store = RocksdbStore::new();
        let error = store.open(folder.path()).expect_err("not a database");
        assert!(error.starts_with("the store rocksdb: "), "{error}");
        assert_eq!(error.lines().count(), 1, "{error}");
        // The store stays closed.
        assert_eq!(
            store.close(),
            Err("the store rocksdb is not open".to_string())
        );
    }
}
