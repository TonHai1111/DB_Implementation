//! The adapter for redb, a B-tree store written in Rust.

use std::fs;
use std::path::Path;

use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};

use crate::store::{not_open, KvStore};

const NAME: &str = "redb";

/// The version of the crate `redb` this adapter is built with, for the
/// settings text. A test compares it with `Cargo.lock`.
const VERSION: &str = "5.0.1";

/// The one file of the store, in the store's folder.
const FILE_NAME: &str = "store.redb";

/// The one table: from a key to a value of bytes.
const TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("entries");

/// redb behind [`KvStore`]: one table in one file in the store's folder.
///
/// Each put is its own write transaction, committed with
/// `Durability::None`, the setting of redb that does not force the commit
/// to disk. Close makes everything durable. This is a weaker promise than
/// the one of pli, whose confirmed writes survive the program ending in
/// any way: redb does not persist such a commit until a commit that is
/// forced to disk follows it, so the puts since the last durable commit
/// are lost if the program ends without close. Every other setting is the
/// default of redb.
#[derive(Debug, Default)]
pub struct RedbStore {
    database: Option<Database>,
}

impl RedbStore {
    /// A closed store.
    pub fn new() -> RedbStore {
        RedbStore::default()
    }

    fn opened(&self) -> Result<&Database, String> {
        self.database.as_ref().ok_or_else(|| not_open(NAME))
    }
}

/// The message of an error of redb, as one line.
fn message(error: impl Into<redb::Error>) -> String {
    let error = error.into().to_string();
    format!("the store {NAME}: {}", error.replace(['\n', '\r'], " "))
}

/// A write transaction with nothing in it, committed and forced to disk.
/// It makes every commit before it durable.
fn force_to_disk(database: &Database) -> Result<(), redb::Error> {
    let mut transaction = database.begin_write()?;
    transaction.set_durability(Durability::Immediate)?;
    transaction.commit()?;
    Ok(())
}

impl KvStore for RedbStore {
    fn name(&self) -> &'static str {
        NAME
    }

    fn settings(&self) -> String {
        format!(
            "redb {VERSION}, one table from a u64 key to bytes in the file {FILE_NAME}, \
             each put its own write transaction, committed with Durability::None, which \
             does not force it to disk; close makes everything durable; the puts since \
             the last durable commit are lost if the program ends without close, which is \
             weaker than pli"
        )
    }

    fn open(&mut self, folder: &Path) -> Result<(), String> {
        if self.database.is_some() {
            return Err(format!("the store {NAME} is open already"));
        }
        fs::create_dir_all(folder).map_err(|error| {
            format!("the store {NAME}: the folder {}: {error}", folder.display())
        })?;
        let database = Database::create(folder.join(FILE_NAME)).map_err(message)?;
        // The table is made here, so that a lookup in a store with no
        // entry finds a table.
        let transaction = database.begin_write().map_err(message)?;
        transaction.open_table(TABLE).map_err(message)?;
        transaction.commit().map_err(message)?;
        self.database = Some(database);
        Ok(())
    }

    fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String> {
        let mut transaction = self.opened()?.begin_write().map_err(message)?;
        transaction
            .set_durability(Durability::None)
            .map_err(message)?;
        {
            let mut table = transaction.open_table(TABLE).map_err(message)?;
            table.insert(key, value).map_err(message)?;
        }
        transaction.commit().map_err(message)
    }

    fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String> {
        let transaction = self.opened()?.begin_read().map_err(message)?;
        let table = transaction.open_table(TABLE).map_err(message)?;
        let value = table.get(key).map_err(message)?;
        Ok(value.map(|value| value.value().to_vec()))
    }

    fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String> {
        let database = self.opened()?;
        if low > high {
            return Ok(Vec::new());
        }
        let transaction = database.begin_read().map_err(message)?;
        let table = transaction.open_table(TABLE).map_err(message)?;
        let mut entries = Vec::new();
        for entry in table.range(low..=high).map_err(message)? {
            let (key, value) = entry.map_err(message)?;
            entries.push((key.value(), value.value().to_vec()));
        }
        Ok(entries)
    }

    fn close(&mut self) -> Result<(), String> {
        let database = self.database.take().ok_or_else(|| not_open(NAME))?;
        force_to_disk(&database).map_err(message)?;
        database.close().map_err(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_name_and_the_settings() {
        let store = RedbStore::new();
        assert_eq!(store.name(), "redb");
        let settings = store.settings();
        assert!(settings.starts_with("redb 5."), "{settings}");
        assert!(settings.contains("each put its own write transaction"));
        assert!(settings.contains("does not force it to disk"), "{settings}");
        assert!(settings.contains("close makes everything durable"));
        // The text must not promise what redb does not give: a put is
        // lost when the program ends without close.
        assert!(
            settings.contains(
                "the puts since the last durable commit are lost if the program ends \
                 without close, which is weaker than pli"
            ),
            "{settings}"
        );
        assert!(!settings.contains("survives"), "{settings}");
        assert_eq!(settings.lines().count(), 1);
    }

    #[test]
    fn the_version_in_the_settings_is_the_one_the_program_is_built_with() {
        // Cargo.lock names the version of every crate that is built.
        let lock = include_str!("../../Cargo.lock");
        let mut lines = lock.lines().skip_while(|line| *line != "name = \"redb\"");
        lines.next().expect("redb in Cargo.lock");
        let version = lines.next().expect("the line of the version");
        assert_eq!(version, format!("version = \"{VERSION}\""));
        assert!(RedbStore::new()
            .settings()
            .starts_with(&format!("redb {VERSION}, ")));
    }

    #[test]
    fn the_store_is_one_file_in_its_folder() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = RedbStore::new();
        store.open(folder.path()).expect("open");
        for key in 0..100 {
            store.put(key, b"value").expect("put");
        }
        store.close().expect("close");
        let names: Vec<_> = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").file_name())
            .collect();
        assert_eq!(names, ["store.redb"]);
        assert!(folder.path().join("store.redb").is_file());
    }

    #[test]
    fn a_folder_that_is_not_there_is_made() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let of_store = folder.path().join("deep").join("store");
        let mut store = RedbStore::new();
        store.open(&of_store).expect("open");
        store.put(1, b"one").expect("put");
        store.close().expect("close");
        assert!(of_store.join("store.redb").is_file());
    }

    #[test]
    fn another_store_on_the_folder_finds_what_was_put_before_the_close() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = RedbStore::new();
        store.open(folder.path()).expect("open");
        store.put(7, b"seven").expect("put");
        store.put(7, b"seven again").expect("put");
        store.put(u64::MAX, b"").expect("put");
        store.close().expect("close");

        // Not the store that was closed: only the file holds the entries.
        let mut other = RedbStore::new();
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
        let mut store = RedbStore::new();
        let not_open = Err("the store redb is not open".to_string());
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
    fn an_error_of_redb_names_the_store_and_is_one_line() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // A file that is not a redb file, under the name of the store's.
        fs::write(folder.path().join(FILE_NAME), b"this is not a redb file").expect("write");
        let mut store = RedbStore::new();
        let error = store.open(folder.path()).expect_err("not a redb file");
        assert!(error.starts_with("the store redb: "), "{error}");
        assert_eq!(error.lines().count(), 1, "{error}");
        // The store stays closed.
        assert_eq!(store.close(), Err("the store redb is not open".to_string()));
    }
}
