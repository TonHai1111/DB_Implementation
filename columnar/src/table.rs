//! The table: a folder with the description of a table in it.
//!
//! [`Table::create`] makes a table on a folder from a [`Description`], and
//! [`Table::open`] opens the table of a folder. A table holds no rows yet.
//!
//! # The folder
//!
//! A table is one folder with two files:
//!
//! - `table-description`: the description the table was made with. The
//!   module `description_file` has its format. `create` writes it, under
//!   the temporary name `table-description.tmp` first, and it is never
//!   changed after that.
//! - `lock`: the lock file. It is empty.
//!
//! `create` makes a table only in a folder that is empty or not there yet:
//! a folder with a table, or with any other file or folder in it, is
//! refused, and nothing in it is changed. `open` opens only a table that
//! is there: a folder that is missing, and one with no file
//! `table-description`, is refused with [`Error::NoTable`], and nothing is
//! created.
//!
//! # The lock
//!
//! Two tables that are open on one folder at the same time would damage
//! it, so a table holds a lock on its folder from `create` or `open` on,
//! as a store of `pli-local` does: an exclusive lock of the operating
//! system on the file `lock` in the folder, taken with `File::try_lock` of
//! the standard library. The lock is taken before the description is read
//! or written. When a table is open on the folder, in this program or in
//! another, `open` does not wait: it fails at once with [`Error::InUse`],
//! and has read and changed nothing in the folder.
//!
//! The lock is released when the table is closed or dropped, and by the
//! operating system when the program ends in any way, a crash included. So
//! no lock is ever left behind, and the file says nothing by being there.
//! The file `lock` holds no data: it is empty, nothing is ever written to
//! it, and nothing is read from it. It is never removed: a table that
//! removed it could take it away from under a table that had just locked
//! it.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::Path;

use crate::description_file::{self, read_description, write_description};
use crate::{Description, Error};

/// The name of the lock file in the table's folder.
const LOCK_FILE_NAME: &str = "lock";

/// A table that is open on a folder. See the top of this module.
#[derive(Debug)]
pub struct Table {
    description: Description,
    /// The lock file of the folder. The table holds the lock on it for as
    /// long as it has the file.
    _lock: File,
}

impl Table {
    /// Makes a table with the description `description` on `folder`, and
    /// opens it. The folder is made when it is missing, and so are the
    /// folders above it.
    ///
    /// Fails with [`Error::TableExists`] on a folder that already holds a
    /// table, and with [`Error::FolderNotEmpty`] on a folder that holds
    /// anything else. Nothing is changed then.
    pub fn create(folder: impl AsRef<Path>, description: Description) -> Result<Table, Error> {
        let folder = folder.as_ref();
        match fs::read_dir(folder) {
            Ok(entries) => check_empty(entries, false)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => fs::create_dir_all(folder)?,
            Err(error) => return Err(Error::Io(error)),
        }
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(folder.join(LOCK_FILE_NAME))?;
        let lock = lock_file(lock)?;
        // Another `create` may have made a table here since the folder was
        // looked at: the lock is held now, so this look is the one that
        // counts.
        check_empty(fs::read_dir(folder)?, true)?;
        write_description(folder, &description)?;
        sync_folder(folder)?;
        Ok(Table {
            description,
            _lock: lock,
        })
    }

    /// Opens the table in `folder`.
    ///
    /// Fails with [`Error::NoTable`] on a folder that is missing or holds
    /// no table, and creates nothing. Fails with [`Error::InUse`] when a
    /// table is open on the folder, and with [`Error::DescriptionFile`]
    /// when the description of the table cannot be used.
    pub fn open(folder: impl AsRef<Path>) -> Result<Table, Error> {
        let folder = folder.as_ref();
        let description_path = folder.join(description_file::FILE_NAME);
        let lock = match File::open(folder.join(LOCK_FILE_NAME)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // No lock file: the folder is missing or holds no table,
                // or the lock file of a table was removed by hand. Only
                // for a table is a new one made.
                if !description_path.try_exists()? {
                    return Err(Error::NoTable);
                }
                OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(folder.join(LOCK_FILE_NAME))?
            }
            Err(error) => return Err(Error::Io(error)),
        };
        let lock = lock_file(lock)?;
        let description = read_description(folder)?.ok_or(Error::NoTable)?;
        Ok(Table {
            description,
            _lock: lock,
        })
    }

    /// The description of the table: the one it was made with.
    pub fn description(&self) -> &Description {
        &self.description
    }

    /// Closes the table, and gives up the lock on its folder. A table that
    /// is dropped gives it up too.
    pub fn close(self) -> Result<(), Error> {
        Ok(())
    }
}

/// Checks that a folder with these entries holds nothing: no table, and no
/// other file or folder. With `but_the_lock`, the file `lock` may be there.
fn check_empty(entries: fs::ReadDir, but_the_lock: bool) -> Result<(), Error> {
    let mut empty = true;
    for entry in entries {
        let name = entry?.file_name();
        if name == description_file::FILE_NAME {
            return Err(Error::TableExists);
        }
        if !(but_the_lock && name == LOCK_FILE_NAME) {
            empty = false;
        }
    }
    if empty {
        Ok(())
    } else {
        Err(Error::FolderNotEmpty)
    }
}

/// Takes the exclusive lock on the open lock file, without waiting. When a
/// table holds the lock, in this program or in another, the error is
/// [`Error::InUse`] at once.
fn lock_file(file: File) -> Result<File, Error> {
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::InUse),
        Err(TryLockError::Error(error)) => Err(Error::Io(error)),
    }
}

/// Forces `folder` itself to disk, so that the files created in it and
/// renamed in it keep their names after a power loss. Does nothing on
/// Windows: a folder cannot be forced to disk there.
fn sync_folder(folder: &Path) -> io::Result<()> {
    #[cfg(not(windows))]
    {
        File::open(folder)?.sync_all()
    }
    #[cfg(windows)]
    {
        let _ = folder;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnType, DescriptionFileError, Projection, TableColumn};

    /// A table of one projection.
    fn one_projection() -> Description {
        Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("name", ColumnType::Text),
            ],
            [Projection::new("all", ["id", "name"], "id")],
        )
        .expect("a description")
    }

    /// A table of three projections.
    fn three_projections() -> Description {
        Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("vendor", ColumnType::Text),
                TableColumn::new("pickup_time", ColumnType::Int),
                TableColumn::new("distance", ColumnType::Float),
                TableColumn::new("passengers", ColumnType::Int),
                TableColumn::new("amount", ColumnType::Float),
            ],
            [
                Projection::new("by_id", ["id", "vendor", "pickup_time"], "id"),
                Projection::new("by_distance", ["distance", "passengers"], "distance"),
                Projection::new("by_amount", ["amount"], "amount"),
            ],
        )
        .expect("a description")
    }

    /// The name and the bytes of every file in `folder`, sorted by name.
    /// It is for a folder no table holds open: Windows does not let the
    /// locked file `lock` be read.
    fn files(folder: &Path) -> Vec<(String, Vec<u8>)> {
        let mut files: Vec<(String, Vec<u8>)> = fs::read_dir(folder)
            .expect("read the folder")
            .map(|entry| {
                let entry = entry.expect("an entry");
                let name = entry.file_name().into_string().expect("a name");
                (name, fs::read(entry.path()).expect("read the file"))
            })
            .collect();
        files.sort();
        files
    }

    /// The name of every file in `folder`, sorted. It reads no file, and
    /// so it works on a folder a table holds open too.
    fn names(folder: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(folder)
            .expect("read the folder")
            .map(|entry| {
                let entry = entry.expect("an entry");
                entry.file_name().into_string().expect("a name")
            })
            .collect();
        names.sort();
        names
    }

    #[test]
    fn create_makes_the_folder_and_writes_the_description_into_it() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("above").join("table");
        let table = Table::create(&path, three_projections()).expect("create");
        assert_eq!(table.description(), &three_projections());
        assert_eq!(names(&path), ["lock", "table-description"]);
        table.close().expect("close");
        // The lock file is empty, and it stays.
        assert_eq!(fs::metadata(path.join("lock")).expect("the lock").len(), 0);
        assert_eq!(
            read_description(&path).expect("read"),
            Some(three_projections())
        );
    }

    #[test]
    fn create_makes_a_table_in_a_folder_that_is_there_and_empty() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = Table::create(folder.path(), one_projection()).expect("create");
        assert_eq!(table.description(), &one_projection());
    }

    #[test]
    fn a_table_that_was_closed_is_opened_with_its_description() {
        for description in [one_projection(), three_projections()] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = Table::create(folder.path(), description.clone()).expect("create");
            table.close().expect("close");
            let before = files(folder.path());

            let table = Table::open(folder.path()).expect("open");
            assert_eq!(table.description(), &description);
            table.close().expect("close");
            // Opening a table changes nothing in its folder.
            assert_eq!(files(folder.path()), before);
        }
    }

    #[test]
    fn create_on_a_folder_with_a_table_fails_and_changes_nothing() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        Table::create(folder.path(), three_projections())
            .expect("create")
            .close()
            .expect("close");
        let before = files(folder.path());

        let error = Table::create(folder.path(), one_projection()).expect_err("a table is there");
        assert!(matches!(error, Error::TableExists), "{error:?}");
        assert_eq!(files(folder.path()), before);
        let table = Table::open(folder.path()).expect("open");
        assert_eq!(table.description(), &three_projections());

        // While the table is open too.
        let error = Table::create(folder.path(), one_projection()).expect_err("a table is there");
        assert!(matches!(error, Error::TableExists), "{error:?}");
    }

    #[test]
    fn create_on_a_folder_with_another_file_fails_and_changes_nothing() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        fs::write(folder.path().join("notes.txt"), b"not a table").expect("write");
        let before = files(folder.path());
        let error = Table::create(folder.path(), one_projection()).expect_err("a file is there");
        assert!(matches!(error, Error::FolderNotEmpty), "{error:?}");
        assert_eq!(files(folder.path()), before);

        // A folder in the folder is in the way as a file is.
        let folder = tempfile::tempdir().expect("a temporary folder");
        fs::create_dir(folder.path().join("inside")).expect("a folder");
        let error = Table::create(folder.path(), one_projection()).expect_err("a folder is there");
        assert!(matches!(error, Error::FolderNotEmpty), "{error:?}");
        assert_eq!(
            fs::read_dir(folder.path())
                .expect("read the folder")
                .count(),
            1
        );

        // And so is a file with the name of the lock file.
        let folder = tempfile::tempdir().expect("a temporary folder");
        fs::write(folder.path().join("lock"), b"").expect("write");
        let error = Table::create(folder.path(), one_projection()).expect_err("a file is there");
        assert!(matches!(error, Error::FolderNotEmpty), "{error:?}");
        assert_eq!(names(folder.path()), ["lock"]);
    }

    #[test]
    fn open_on_a_missing_folder_fails_and_creates_nothing() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("missing");
        let error = Table::open(&path).expect_err("no folder");
        assert!(matches!(error, Error::NoTable), "{error:?}");
        assert!(!path.exists());
    }

    #[test]
    fn open_on_an_empty_folder_fails_and_creates_nothing() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let error = Table::open(folder.path()).expect_err("no table");
        assert!(matches!(error, Error::NoTable), "{error:?}");
        assert_eq!(names(folder.path()), Vec::<String>::new());
    }

    #[test]
    fn open_on_a_folder_with_other_files_and_no_table_fails_and_changes_nothing() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        fs::write(folder.path().join("lock"), b"").expect("write");
        fs::write(folder.path().join("notes.txt"), b"not a table").expect("write");
        let before = files(folder.path());
        let error = Table::open(folder.path()).expect_err("no table");
        assert!(matches!(error, Error::NoTable), "{error:?}");
        assert_eq!(files(folder.path()), before);
    }

    #[test]
    fn a_table_whose_lock_file_was_removed_is_opened() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        Table::create(folder.path(), one_projection())
            .expect("create")
            .close()
            .expect("close");
        fs::remove_file(folder.path().join("lock")).expect("remove the lock file");

        let table = Table::open(folder.path()).expect("open");
        assert_eq!(table.description(), &one_projection());
        let error = Table::open(folder.path()).expect_err("the table is open");
        assert!(matches!(error, Error::InUse), "{error:?}");
    }

    #[test]
    fn a_second_open_fails_while_the_first_is_held_and_works_after_it_is_dropped() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let created = Table::create(folder.path(), three_projections()).expect("create");
        // The table holds the lock from `create` on.
        let error = Table::open(folder.path()).expect_err("the table is open");
        assert!(matches!(error, Error::InUse), "{error:?}");
        drop(created);

        let first = Table::open(folder.path()).expect("open after the drop");
        let before = names(folder.path());
        let error = Table::open(folder.path()).expect_err("the table is open");
        assert!(matches!(error, Error::InUse), "{error:?}");
        // The refused open has changed nothing, and the open table is as
        // it was.
        assert_eq!(names(folder.path()), before);
        assert_eq!(first.description(), &three_projections());
        drop(first);

        let second = Table::open(folder.path()).expect("open after the drop");
        assert_eq!(second.description(), &three_projections());
        second.close().expect("close");
        Table::open(folder.path()).expect("open after the close");
    }

    #[test]
    fn a_second_open_reads_nothing_while_the_first_is_held() {
        // The description file is damaged under the open table: a second
        // open that read it would say so, and it says the table is in use.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = Table::create(folder.path(), one_projection()).expect("create");
        fs::write(folder.path().join("table-description"), b"damaged").expect("write");
        let error = Table::open(folder.path()).expect_err("the table is open");
        assert!(matches!(error, Error::InUse), "{error:?}");
        drop(table);
        let error = Table::open(folder.path()).expect_err("a damaged file");
        assert!(matches!(error, Error::DescriptionFile(_)), "{error:?}");
    }

    #[test]
    fn two_tables_on_two_folders_are_open_at_once() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let one = Table::create(folder.path().join("one"), one_projection()).expect("create");
        let other =
            Table::create(folder.path().join("other"), three_projections()).expect("create");
        assert_eq!(one.description(), &one_projection());
        assert_eq!(other.description(), &three_projections());
    }

    /// Opens the table of a folder whose description file holds `bytes`.
    fn open_with_description_file(bytes: &[u8]) -> Error {
        let folder = tempfile::tempdir().expect("a temporary folder");
        fs::write(folder.path().join("table-description"), bytes).expect("write");
        Table::open(folder.path()).expect_err("a file that cannot be used")
    }

    /// The bytes of the description file of a table with `description`.
    fn description_file_of(description: Description) -> Vec<u8> {
        let folder = tempfile::tempdir().expect("a temporary folder");
        Table::create(folder.path(), description)
            .expect("create")
            .close()
            .expect("close");
        fs::read(folder.path().join("table-description")).expect("read")
    }

    #[test]
    fn open_refuses_a_description_file_that_is_cut_off() {
        let bytes = description_file_of(three_projections());
        for len in [0, 1, 7, 8, 11, 12, 16, bytes.len() / 2, bytes.len() - 1] {
            let error = open_with_description_file(&bytes[..len]);
            assert!(
                matches!(
                    error,
                    Error::DescriptionFile(DescriptionFileError::Truncated)
                ),
                "cut to {len} bytes: {error:?}"
            );
            assert_eq!(
                error.to_string(),
                "the description file of the table: the end of the file is cut off"
            );
        }
    }

    #[test]
    fn open_refuses_a_description_file_with_one_byte_changed() {
        let bytes = description_file_of(three_projections());
        // A byte of the name of the first column, and the last byte.
        for at in [20, bytes.len() - 1] {
            let mut changed = bytes.clone();
            changed[at] ^= 0x01;
            let error = open_with_description_file(&changed);
            assert!(
                matches!(
                    error,
                    Error::DescriptionFile(DescriptionFileError::ChecksumMismatch)
                ),
                "byte {at}: {error:?}"
            );
            assert_eq!(
                error.to_string(),
                "the description file of the table: \
                 the checksum of the file does not fit its bytes"
            );
        }
    }

    #[test]
    fn open_refuses_a_description_file_with_a_wrong_marker() {
        let mut bytes = description_file_of(one_projection());
        bytes[..8].copy_from_slice(b"PLISTORE");
        let error = open_with_description_file(&bytes);
        assert!(
            matches!(
                error,
                Error::DescriptionFile(DescriptionFileError::BadMarker)
            ),
            "{error:?}"
        );
    }

    #[test]
    fn open_refuses_a_description_file_of_an_unknown_version() {
        let mut bytes = description_file_of(one_projection());
        bytes[8] = 2;
        let error = open_with_description_file(&bytes);
        assert!(
            matches!(
                error,
                Error::DescriptionFile(DescriptionFileError::UnknownVersion(2))
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "the description file of the table: the file has the unknown format version 2"
        );
    }
}
